package cascade.coordinator

import cascade.cluster.{ClusterNode, CoordinatorMetadata, QuorumMembership}
import cascade.group.{CommittedOffset, GroupCodec, GroupImage, GroupOffsetKey, GroupShardCodec, OffsetCommitValue}
import cascade.protocol.Errors
import java.nio.file.Files
import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}
import java.util.concurrent.atomic.AtomicReference
import munit.FunSuite

final class CoordinatorShardQuorumSuite extends FunSuite:
  private val nodes = Vector(
    ClusterNode(1, "node-1", 9092),
    ClusterNode(2, "node-2", 9092),
    ClusterNode(3, "node-3", 9092)
  )
  private val membership = QuorumMembership.bootstrap(nodes)

  test("commits prepare decision and finalize to a voter majority") {
    val fixture = QuorumFixture(nodes)
    try
      val delta = groupDelta("orders", 51L, 10L)
      val quorum = fixture.quorum()
      try
        assert(quorum.commit(delta))
        assertEquals(fixture.stores.map(_.metadata.groupImage.offsets.head.value.offset), Vector(51L, 51L, 51L))
        assertEquals(quorum.snapshot.committed, 1L)
        assertEquals(quorum.snapshot.prepareMessages, 3L)
        assertEquals(quorum.snapshot.decisionMessages, 3L)
        assertEquals(quorum.snapshot.certificateMessages, 3L)
        assertEquals(quorum.snapshot.finalizeMessages, 3L)
        assertEquals(quorum.snapshot.store.pending, 0)
      finally quorum.close()
    finally fixture.closeRemotes()
  }

  test("commits with one failed voter and aborts without a majority") {
    val oneFailure = QuorumFixture(nodes, failedNodes = Set(3))
    try
      val quorum = oneFailure.quorum()
      try assert(quorum.commit(groupDelta("available", 61L, 10L)))
      finally quorum.close()
    finally oneFailure.closeRemotes()

    val twoFailures = QuorumFixture(nodes, failedNodes = Set(2, 3))
    try
      val quorum = twoFailures.quorum()
      try
        assert(!quorum.commit(groupDelta("unavailable", 71L, 10L)))
        assertEquals(quorum.metadata.groupImage.offsets, Vector.empty)
        assertEquals(quorum.snapshot.failed, 1L)
        assertEquals(quorum.snapshot.store.aborted, 1L)
      finally quorum.close()
    finally twoFailures.closeRemotes()
  }

  test("disjoint shard commits enter replication concurrently") {
    val first = groupDelta("parallel-a", 81L, 10L)
    val second = Iterator.from(0).map(index => groupDelta(s"parallel-b-$index", 82L, 10L))
      .find(_.updates.head.id != first.updates.head.id).get
    val entered = CountDownLatch(2)
    val release = CountDownLatch(1)
    val fixture = QuorumFixture(nodes, prepareBarrier = Some(entered -> release))
    val quorum = fixture.quorum()
    val executor = Executors.newFixedThreadPool(2)
    try
      val a = executor.submit(() => quorum.commit(first))
      val b = executor.submit(() => quorum.commit(second))
      assert(entered.await(5L, TimeUnit.SECONDS), "disjoint commits did not overlap in replication")
      release.countDown()
      assert(a.get(5L, TimeUnit.SECONDS))
      assert(b.get(5L, TimeUnit.SECONDS))
      assertEquals(quorum.snapshot.committed, 2L)
      assert(quorum.snapshot.peakInflight >= 2)
    finally
      release.countDown()
      executor.shutdownNow(): Unit
      quorum.close()
      fixture.closeRemotes()
  }

  test("a follower installs only a finalized quorum transaction") {
    val store = CoordinatorShardStore(Files.createTempDirectory("cascade-quorum-follower"), CoordinatorMetadata.Empty)
    val installed = AtomicReference(CoordinatorMetadata.Empty)
    val follower = CoordinatorShardQuorum(
      2,
      store,
      CoordinatorQuorumConfig(),
      () => membership,
      () => 10L,
      (_, _) => Map.empty,
      installed.set
    )
    val delta = groupDelta("follower", 91L, 10L)
    val transaction = CoordinatorTransactionId(90L, 91L)
    try
      assertEquals(follower.receive(CoordinatorQuorumRecord.prepare(transaction, delta), 10L), Errors.None)
      assertEquals(follower.receive(CoordinatorQuorumRecord.marker(transaction, CoordinatorQuorumPhase.Decide), 10L), Errors.None)
      val certificate = CoordinatorDecisionCertificate.from(membership, Set(1, 2))
      assertEquals(follower.receive(CoordinatorQuorumRecord.commit(transaction, certificate), 10L), Errors.None)
      assertEquals(installed.get(), CoordinatorMetadata.Empty)
      assertEquals(follower.receive(CoordinatorQuorumRecord.marker(transaction, CoordinatorQuorumPhase.Finalize), 10L), Errors.None)
      assertEquals(installed.get().groupImage.offsets.head.value.offset, 91L)
      assertEquals(follower.receive(CoordinatorQuorumRecord.prepare(transaction, delta), 9L), Errors.CoordinatorLoadInProgress)
    finally follower.close()
  }

  test("the owner stays on its acknowledged image until remote finalization completes") {
    val entered = CountDownLatch(1)
    val release = CountDownLatch(1)
    val fixture = QuorumFixture(nodes, finalizeBarrier = Some(entered -> release))
    val quorum = fixture.quorum()
    val executor = Executors.newSingleThreadExecutor()
    try
      val commit = executor.submit(() => quorum.commit(groupDelta("terminal-order", 101L, 10L)))
      assert(entered.await(5L, TimeUnit.SECONDS), "remote finalization did not start")
      assertEquals(quorum.metadata.groupImage.offsets, Vector.empty)
      release.countDown()
      assert(commit.get(5L, TimeUnit.SECONDS))
      assertEquals(quorum.metadata.groupImage.offsets.head.value.offset, 101L)
    finally
      release.countDown()
      executor.shutdownNow(): Unit
      quorum.close()
      fixture.closeRemotes()
  }

  test("a surviving voter resolves a certified transaction after owner loss") {
    val fixture = QuorumFixture(nodes)
    val transaction = CoordinatorTransactionId(500L, 600L)
    val delta = groupDelta("owner-loss", 111L, 10L)
    val certificate = CoordinatorDecisionCertificate.from(membership, Set(1, 2))
    try
      fixture.stores.take(2).foreach { store =>
        assertEquals(store.prepare(transaction, delta, 10L), Errors.None)
        assertEquals(store.decide(transaction), Errors.None)
        assertEquals(store.commitDecision(transaction, certificate), Errors.None)
      }
      assertEquals(fixture.stores(2).prepare(transaction, delta, 10L), Errors.None)
      val survivor = fixture.quorum(localNodeId = 2)
      try
        assertEquals(survivor.resolvePending(Long.MaxValue), 1)
        assertEquals(fixture.stores.map(_.metadata.groupImage.offsets.head.value.offset), Vector(111L, 111L, 111L))
        assertEquals(survivor.snapshot.recoveredTransactions, 1L)
      finally survivor.close()
    finally
      fixture.stores.zipWithIndex.filter(_._2 != 1).foreach { case (store, _) => store.close() }
  }

  test("a survivor can finish with just one already-finalized peer after owner loss") {
    val fixture = QuorumFixture(nodes, failedNodes = Set(1))
    val transaction = CoordinatorTransactionId(510L, 610L)
    val delta = groupDelta("lost-finalize-ack", 112L, 10L)
    val certificate = CoordinatorDecisionCertificate.from(membership, Set(2, 3))
    val survivor = fixture.quorum(localNodeId = 2)
    try
      fixture.stores.drop(1).foreach { store =>
        assertEquals(store.recoverCertified(transaction, delta, certificate), Errors.None)
      }
      val peer = fixture.stores(2)
      val committed = peer.finalizeTransaction(transaction).toOption.get
      val before = peer.snapshot
      assertEquals(survivor.resolvePending(Long.MaxValue), 1)
      assertEquals(survivor.metadata, committed)
      assertEquals(survivor.snapshot.store.pending, 0)
      assertEquals(peer.snapshot.finalized, before.finalized)
      assertEquals(peer.snapshot.journalBytes, before.journalBytes)
    finally
      survivor.close()
      fixture.stores.head.close()
      fixture.stores.last.close()
  }

  test("a stale prepared transaction aborts only after a query quorum") {
    val fixture = QuorumFixture(nodes)
    val transaction = CoordinatorTransactionId(700L, 800L)
    val delta = groupDelta("stale-prepare", 121L, 10L)
    try
      fixture.stores.take(2).foreach(store => assertEquals(store.prepare(transaction, delta, 10L), Errors.None))
      val survivor = fixture.quorum(localNodeId = 2)
      try
        assertEquals(survivor.resolvePending(Long.MaxValue), 1)
        assertEquals(fixture.stores.take(2).map(_.transactionStatus(transaction).status), Vector.fill(2)(CoordinatorTransactionStatus.Aborted))
        assertEquals(survivor.snapshot.recoveryAborts, 1L)
      finally survivor.close()
    finally
      fixture.stores.zipWithIndex.filter(_._2 != 1).foreach { case (store, _) => store.close() }
  }

  private def groupDelta(seed: String, offset: Long, term: Long): CoordinatorDelta =
    val group = s"$seed-group"
    val shard = CoordinatorShard.group(group)
    val value = OffsetCommitValue(GroupOffsetKey(group, "events", 0), CommittedOffset(offset, -1, None, 1L))
    val image = GroupCodec.encode(GroupImage(0L, Vector.empty, Vector(value))).toVector
    CoordinatorDelta(term, Vector(CoordinatorShardUpdate(shard, 0L, GroupShardCodec.split(image)(shard))))

  private final case class QuorumFixture(
      clusterNodes: Vector[ClusterNode],
      failedNodes: Set[Int] = Set.empty,
      prepareBarrier: Option[(CountDownLatch, CountDownLatch)] = None,
      finalizeBarrier: Option[(CountDownLatch, CountDownLatch)] = None
  ):
    val stores: Vector[CoordinatorShardStore] = clusterNodes.map(node =>
      CoordinatorShardStore(Files.createTempDirectory(s"cascade-quorum-${node.id}"), CoordinatorMetadata.Empty)
    )
    private val installed = AtomicReference(CoordinatorMetadata.Empty)

    def quorum(localNodeId: Int = 1): CoordinatorShardQuorum = CoordinatorShardQuorum(
      localNodeId,
      stores(localNodeId - 1),
      CoordinatorQuorumConfig(
        maxInflightTransactions = 8,
        admissionTimeoutMillis = 1000L,
        resolutionIntervalMillis = 60000L,
        resolutionDelayMillis = 300000L
      ),
      () => membership,
      () => 10L,
      (targets, record) =>
        if record.phase == CoordinatorQuorumPhase.Prepare then
          prepareBarrier.foreach { case (entered, release) =>
            entered.countDown()
            release.await(5L, TimeUnit.SECONDS): Unit
          }
        if record.phase == CoordinatorQuorumPhase.Finalize then
          finalizeBarrier.foreach { case (entered, release) =>
            entered.countDown()
            release.await(5L, TimeUnit.SECONDS): Unit
          }
        targets.map { node =>
          val code = if failedNodes(node.id) then Errors.RequestTimedOut else apply(stores(node.id - 1), record)
          node.id -> code
        }.toMap,
      installed.set,
      (targets, transactionId) => targets.map(node => node.id -> stores(node.id - 1).transactionStatus(transactionId)).toMap
    )

    def closeRemotes(): Unit = stores.drop(1).foreach(_.close())

    private def apply(store: CoordinatorShardStore, record: CoordinatorQuorumRecord): Short = record.phase match
      case CoordinatorQuorumPhase.Prepare => store.prepare(record.transactionId, record.delta.get, 10L)
      case CoordinatorQuorumPhase.Decide  => store.decide(record.transactionId)
      case CoordinatorQuorumPhase.Commit  => store.commitDecision(record.transactionId, record.certificate.get)
      case CoordinatorQuorumPhase.Recover => store.recoverCertified(record.transactionId, record.delta.get, record.certificate.get)
      case CoordinatorQuorumPhase.Checkpoint => Errors.InvalidRequest
      case CoordinatorQuorumPhase.Finalize => store.finalizeTransaction(record.transactionId).fold(identity, _ => Errors.None)
      case CoordinatorQuorumPhase.Abort =>
        store.abort(record.transactionId)
        Errors.None
