package cascade.coordinator

import cascade.cluster.{ClusterNode, CoordinatorMetadata, QuorumMembership}
import cascade.delivery.{DeliveryImage, DeliveryShardCodec, ProducerRegistration}
import cascade.group.{CommittedOffset, GroupCodec, GroupImage, GroupOffsetKey, GroupShardCodec, OffsetCommitValue}
import cascade.protocol.{ByteWriter, Errors}
import java.nio.file.{Files, Path}
import munit.FunSuite
import scala.jdk.CollectionConverters.*
import scala.util.Using

final class CoordinatorShardStoreSuite extends FunSuite:
  private val baseline = CoordinatorMetadata.Empty
  private val certificate = CoordinatorDecisionCertificate.from(
    QuorumMembership.bootstrap(Vector(ClusterNode(1, "one", 1), ClusterNode(2, "two", 2), ClusterNode(3, "three", 3))),
    Set(1, 2)
  )

  private def certify(store: CoordinatorShardStore, transaction: CoordinatorTransactionId): Unit =
    assertEquals(store.decide(transaction), Errors.None)
    assertEquals(store.commitDecision(transaction, certificate), Errors.None)

  test("finalizes one shard without rewriting unrelated shard journals") {
    val directory = Files.createTempDirectory("cascade-coordinator-store")
    val (group, delta) = groupDelta("orders", 41L, 7L)
    val transaction = CoordinatorTransactionId(1L, 1L)
    val store = CoordinatorShardStore(directory, baseline)
    try
      assertEquals(store.prepare(transaction, delta, 7L), Errors.None)
      certify(store, transaction)
      val committed = store.finalizeTransaction(transaction).toOption.get
      assertEquals(committed.shardVersion(CoordinatorShard.group(group)), 1L)
      assertEquals(committed.groupImage.offsets.map(_.value.offset), Vector(41L))
      assertEquals(Files.list(directory).count(), 1L)
      assertEquals(store.snapshot.finalized, 1L)
      assertEquals(store.snapshot.pending, 0)
    finally store.close()
  }

  test("recovers a decided transaction and finalizes it after restart") {
    val directory = Files.createTempDirectory("cascade-coordinator-decided")
    val (_, delta) = groupDelta("payments", 82L, 9L)
    val transaction = CoordinatorTransactionId(2L, 2L)
    val first = CoordinatorShardStore(directory, baseline)
    try
      assertEquals(first.prepare(transaction, delta, 9L), Errors.None)
      certify(first, transaction)
    finally first.close()

    val recovered = CoordinatorShardStore(directory, baseline)
    try
      assertEquals(recovered.snapshot.pending, 1)
      assertEquals(recovered.transactionStatus(transaction).status, CoordinatorTransactionStatus.Committed)
      assertEquals(recovered.finalizeTransaction(transaction).toOption.get.groupImage.offsets.head.value.offset, 82L)
    finally recovered.close()
  }

  test("multi-shard transactions recover atomically only after every finalize marker") {
    val directory = Files.createTempDirectory("cascade-coordinator-atomic")
    val (_, groupChange) = groupDelta("atomic", 123L, 11L)
    val allocator = CoordinatorShardUpdate(
      CoordinatorShard.Allocator,
      baseline.shardVersion(CoordinatorShard.Allocator),
      ByteWriter().writeLong(2L).result().toVector
    )
    val delta = groupChange.copy(updates = groupChange.updates :+ allocator)
    val transaction = CoordinatorTransactionId(3L, 3L)
    val store = CoordinatorShardStore(directory, baseline)
    try
      assertEquals(store.prepare(transaction, delta, 11L), Errors.None)
      certify(store, transaction)
      val committed = store.finalizeTransaction(transaction).toOption.get
      assertEquals(committed.groupImage.offsets.head.value.offset, 123L)
      assertEquals(committed.deliveryImage.nextProducerId, 2L)
      assertEquals(Files.list(directory).count(), 2L)
    finally store.close()

    val recovered = CoordinatorShardStore(directory, baseline)
    try
      assertEquals(recovered.metadata.groupImage.offsets.head.value.offset, 123L)
      assertEquals(recovered.metadata.deliveryImage.nextProducerId, 2L)
    finally recovered.close()
  }

  test("rejects overlap and releases a shard after an abort") {
    val directory = Files.createTempDirectory("cascade-coordinator-conflict")
    val (_, first) = groupDelta("conflict", 1L, 4L)
    val second = first.copy(updates = first.updates.map(_.copy(payload = first.updates.head.payload.updated(0, 1.toByte))))
    val firstId = CoordinatorTransactionId(4L, 1L)
    val secondId = CoordinatorTransactionId(4L, 2L)
    val store = CoordinatorShardStore(directory, baseline)
    try
      assertEquals(store.prepare(firstId, first, 4L), Errors.None)
      assertEquals(store.prepare(secondId, second, 4L), Errors.CoordinatorLoadInProgress)
      store.abort(firstId)
      assertEquals(store.prepare(secondId, second, 4L), Errors.None)
      assertEquals(store.snapshot.aborted, 1L)
      assertEquals(store.snapshot.conflicts, 1L)
    finally store.close()
  }

  test("resumes a prepare interrupted between shard journal forces") {
    val directory = Files.createTempDirectory("cascade-coordinator-partial-prepare")
    val (_, groupChange) = groupDelta("partial", 211L, 13L)
    val allocator = CoordinatorShardUpdate(
      CoordinatorShard.Allocator,
      baseline.shardVersion(CoordinatorShard.Allocator),
      ByteWriter().writeLong(2L).result().toVector
    )
    val delta = groupChange.copy(updates = groupChange.updates :+ allocator)
    val transaction = CoordinatorTransactionId(5L, 5L)
    val firstShard = delta.updates.map(_.id).min
    val partial = CoordinatorShardJournal(CoordinatorShardJournal.path(directory, firstShard), firstShard)
    try partial.append(CoordinatorQuorumRecord.prepare(transaction, delta))
    finally partial.close()

    val recovered = CoordinatorShardStore(directory, baseline)
    try
      assertEquals(recovered.snapshot.pending, 1)
      assertEquals(recovered.prepare(transaction, delta, 13L), Errors.None)
      certify(recovered, transaction)
      val committed = recovered.finalizeTransaction(transaction).toOption.get
      assertEquals(committed.groupImage.offsets.head.value.offset, 211L)
      assertEquals(committed.deliveryImage.nextProducerId, 2L)
      assertEquals(Files.list(directory).count(), 2L)
    finally recovered.close()
  }

  test("accepts monotonic metadata checkpoints and rejects crossing baselines") {
    val directory = Files.createTempDirectory("cascade-coordinator-baseline")
    val store = CoordinatorShardStore(directory, baseline)
    val versions = Vector.fill(CoordinatorShard.Count)(2L)
    try
      store.installBaseline(baseline.copy(version = 2L, shardVersions = versions))
      assertEquals(store.metadata.version, 2L)
      store.installBaseline(baseline)
      assertEquals(store.metadata.version, 2L)
      val crossing = versions.updated(0, 1L).updated(1, 3L)
      intercept[IllegalArgumentException](store.installBaseline(baseline.copy(version = 3L, shardVersions = crossing)))
    finally store.close()
  }

  test("repairs a producer and its allocator atomically before replaying subsequent local deltas") {
    withRepairDirectory { directory =>
      val producer = ProducerRegistration(10L, 0, Some("repair"), 30000)
      val shard = CoordinatorShard.transaction("repair")
      val payloads = DeliveryShardCodec.split(DeliveryImage.Empty.copy(nextProducerId = 11L, producers = Vector(producer)))
      val updates = Vector(shard, CoordinatorShard.Allocator).map { id =>
        CoordinatorShardUpdate(id, 0L, payloads(id - CoordinatorShard.Buckets))
      }
      val peer = CoordinatorShardState.merge(baseline, CoordinatorDelta(11L, updates), 11L).toOption.get
      Using.resource(CoordinatorShardStore(directory, baseline)) { store =>
        assertEquals(store.repairBaseline(peer), Some(peer))
        assertEquals(store.repairBaseline(peer), None)
        val txn = CoordinatorTransactionId(100L, 1L)
        val next = DeliveryShardCodec.split(peer.deliveryImage.copy(producers = Vector(producer.copy(producerEpoch = 1))))
        val delta = CoordinatorDelta(11L, Vector(CoordinatorShardUpdate(shard, 1L, next(shard - CoordinatorShard.Buckets))))
        assertEquals(store.prepare(txn, delta, 11L), Errors.None)
        certify(store, txn)
        assert(store.finalizeTransaction(txn).isRight)
      }
      Using.resource(CoordinatorShardStore(directory, baseline)) { recovered =>
        assertEquals(recovered.metadata.deliveryImage.producers, Vector(producer.copy(producerEpoch = 1)))
        assertEquals(recovered.metadata.deliveryImage.nextProducerId, 11L)
        assertEquals(recovered.metadata.shardVersion(shard), 2L)
      }
    }
  }

  test("repair never replaces pending shards or divergent payloads at an equal version") {
    withRepairDirectory { directory =>
      val (_, delta) = groupDelta("pending", 12L, 11L)
      val (_, conflict) = groupDelta("pending", 13L, 11L)
      val peer = CoordinatorShardState.merge(baseline, delta, 11L).toOption.get
      val divergent = CoordinatorShardState.merge(baseline, conflict, 11L).toOption.get
      val txn = CoordinatorTransactionId(101L, 2L)
      Using.resource(CoordinatorShardStore(directory, baseline)) { store =>
        assertEquals(store.prepare(txn, delta, 11L), Errors.None)
        certify(store, txn)
        assertEquals(store.repairBaseline(peer), None)
        assertEquals(store.snapshot.pending, 1)
        assertEquals(store.metadata, baseline)
        assertEquals(store.finalizeTransaction(txn), Right(peer))
        assertEquals(store.repairBaseline(divergent), None)
        assertEquals(store.metadata, peer)
        assert(!Files.exists(directory.resolve("repair")))
      }
    }
  }

  test("repairs preserve disjoint local advances even when peer image versions are equal") {
    withRepairDirectory { directory =>
      val (_, delta) = groupDelta("local", 12L, 11L)
      val local = CoordinatorShardState.merge(baseline, delta, 11L).toOption.get
      val allocator = CoordinatorShardUpdate(CoordinatorShard.Allocator, 0L, ByteWriter().writeLong(8L).result().toVector)
      val peer = CoordinatorShardState.merge(baseline, CoordinatorDelta(11L, Vector(allocator)), 11L).toOption.get
      Using.resource(CoordinatorShardStore(directory, baseline, compactionBytes = 1024L)) { store =>
        assertEquals(store.repairBaseline(local), Some(local))
        assert(store.repairBaseline(peer).isDefined)
        assertEquals(store.repairBaseline(local), None)
      }
      Using.resource(CoordinatorShardStore(directory, baseline)) { recovered =>
        assertEquals(recovered.metadata.groupImage.offsets.head.value.offset, 12L)
        assertEquals(recovered.metadata.deliveryImage.nextProducerId, 8L)
      }
    }
  }

  test("repair rejects a newer allocator shard that would reuse producer IDs") {
    withRepairDirectory { directory =>
      def allocated(nextId: Long, version: Long): CoordinatorMetadata =
        val update = CoordinatorShardUpdate(CoordinatorShard.Allocator, 0L, ByteWriter().writeLong(nextId).result().toVector)
        val image = CoordinatorShardState.merge(baseline, CoordinatorDelta(11L, Vector(update)), 11L).toOption.get
        image.copy(version = version, shardVersions = image.shardVersions.updated(CoordinatorShard.Allocator, version))
      val local = allocated(12L, 1L)
      Using.resource(CoordinatorShardStore(directory, local)) { store =>
        assertEquals(store.repairBaseline(allocated(3L, 2L)), None)
        assertEquals(store.metadata, local)
        assert(store.isHealthy)
      }
    }
  }

  test("a repair journal failure after the write fences the store until restart") {
    withRepairDirectory { directory =>
      val (_, delta) = groupDelta("force", 19L, 11L)
      val initial = CoordinatorShardState.merge(baseline, delta, 11L).toOption.get
      val advance = CoordinatorShardUpdate(CoordinatorShard.Allocator, 0L, ByteWriter().writeLong(8L).result().toVector)
      val peer = CoordinatorShardState.merge(initial, CoordinatorDelta(11L, Vector(advance)), 11L).toOption.get
      val blocked = directory.resolve("repair/repair.log.cleaned")
      Using.resource(CoordinatorShardStore(directory, baseline, compactionBytes = 1024L)) { store =>
        assertEquals(store.repairBaseline(initial), Some(initial))
        Files.createDirectories(blocked)
        Files.createFile(blocked.resolve("busy"))
        intercept[java.io.IOException](store.repairBaseline(peer))
        assertEquals(store.metadata, initial)
        assert(!store.isHealthy)
      }
      Files.delete(blocked.resolve("busy"))
      Files.delete(blocked)
      Using.resource(CoordinatorShardStore(directory, baseline)) { reopened =>
        assert(reopened.isHealthy)
        assertEquals(reopened.metadata, peer)
      }
    }
  }

  test("a failed repair write leaves the published image unchanged") {
    withRepairDirectory { directory =>
      val (_, delta) = groupDelta("io", 12L, 11L)
      val peer = CoordinatorShardState.merge(baseline, delta, 11L).toOption.get
      Using.resource(CoordinatorShardStore(directory, baseline)) { store =>
        Files.createDirectories(directory.resolve("repair").resolve("repair.log"))
        intercept[java.io.IOException](store.repairBaseline(peer))
        assertEquals(store.metadata, baseline)
      }
    }
  }

  test("restart joins the repair floor with newer metadata without touching sibling replacement files") {
    withRepairDirectory { directory =>
      val (_, delta) = groupDelta("floor", 27L, 11L)
      val floor = CoordinatorShardState.merge(baseline, delta, 11L).toOption.get
      val unrelated = Files.createFile(directory.resolve("unrelated.cleaned"))
      val repairLog = directory.resolve("repair").resolve("repair.log")
      Using.resource(CoordinatorShardStore(directory, baseline)) { store =>
        assertEquals(store.repairBaseline(floor), Some(floor))
        assertEquals(store.snapshot.journalBytes, Files.size(repairLog))
        assert(store.snapshot.journalBytes > 0L)
      }
      val allocator = CoordinatorShardUpdate(CoordinatorShard.Allocator, 0L, ByteWriter().writeLong(17L).result().toVector)
      val latest = CoordinatorShardState.merge(baseline, CoordinatorDelta(12L, Vector(allocator)), 12L).toOption.get
      Using.resource(CoordinatorShardStore(directory, latest)) { recovered =>
        assertEquals(recovered.metadata.groupImage.offsets.head.value.offset, 27L)
        assertEquals(recovered.metadata.deliveryImage.nextProducerId, 17L)
        assertEquals(recovered.metadata.ownerTerm, 12L)
        assertEquals(recovered.snapshot.journalBytes, Files.size(repairLog))
        assert(Files.exists(unrelated))
      }
    }
  }

  private def withRepairDirectory(body: Path => Unit): Unit =
    val directory = Files.createTempDirectory("cascade-coordinator-repair")
    try body(directory)
    finally Using.resource(Files.walk(directory))(_.iterator().asScala.toVector.reverse).foreach(Files.delete)

  test("a checkpoint covering a certified decision releases the shard without advancing it twice") {
    val directory = Files.createTempDirectory("cascade-checkpoint-finalize")
    val (_, delta) = groupDelta("covered", 215L, 15L)
    val id = CoordinatorTransactionId(25L, 42L)
    val store = CoordinatorShardStore(directory, baseline)
    try
      assertEquals(store.prepare(id, delta, 15L), Errors.None)
      certify(store, id)
      val checkpoint = CoordinatorShardState.merge(baseline, delta, 15L).toOption.get
      store.installBaseline(checkpoint)
      assertEquals(store.finalizeTransaction(id), Right(checkpoint))
      assertEquals(store.finalizeTransaction(id), Right(checkpoint))
      assertEquals(store.snapshot.pending, 0)
      assertEquals(store.snapshot.finalized, 1L)
      assertEquals(store.finalizeTransaction(CoordinatorTransactionId(33L, 99L)), Left(Errors.CoordinatorLoadInProgress))
    finally store.close()
    val recovered = CoordinatorShardStore(directory, baseline)
    try
      assertEquals(recovered.snapshot.pending, 0)
      assertEquals(recovered.metadata.groupImage.offsets.head.value.offset, 215L)
    finally recovered.close()
  }

  test("does not finalize an uncertified decision vote") {
    val directory = Files.createTempDirectory("cascade-coordinator-uncertified")
    val (_, delta) = groupDelta("uncertified", 301L, 15L)
    val transaction = CoordinatorTransactionId(6L, 6L)
    val store = CoordinatorShardStore(directory, baseline)
    try
      assertEquals(store.prepare(transaction, delta, 15L), Errors.None)
      assertEquals(store.decide(transaction), Errors.None)
      assertEquals(store.finalizeTransaction(transaction), Left(Errors.InvalidRequest))
      assertEquals(store.transactionStatus(transaction).status, CoordinatorTransactionStatus.Voted)
    finally store.close()
  }

  test("a certified recovery can fill a missing participant under a later controller term") {
    val directory = Files.createTempDirectory("cascade-coordinator-certified-recovery")
    val (_, delta) = groupDelta("recover", 401L, 17L)
    val transaction = CoordinatorTransactionId(7L, 7L)
    val store = CoordinatorShardStore(directory, baseline)
    try
      assertEquals(store.recoverCertified(transaction, delta, certificate), Errors.None)
      assertEquals(store.transactionStatus(transaction).status, CoordinatorTransactionStatus.Committed)
      assertEquals(store.finalizeTransaction(transaction).toOption.get.groupImage.offsets.head.value.offset, 401L)
    finally store.close()
  }

  test("journal checkpoints bound churn and recover the latest shard image") {
    val directory = Files.createTempDirectory("cascade-coordinator-checkpoint")
    val group = "checkpoint-group"
    val shard = CoordinatorShard.group(group)
    val store = CoordinatorShardStore(directory, baseline, compactionBytes = 1024L)
    try
      (1L to 40L).foreach { offset =>
        val value = OffsetCommitValue(GroupOffsetKey(group, "events", 0), CommittedOffset(offset, -1, None, offset))
        val payload = GroupShardCodec.split(GroupCodec.encode(GroupImage(offset, Vector.empty, Vector(value))).toVector)(shard)
        val delta = CoordinatorDelta(21L, Vector(CoordinatorShardUpdate(shard, store.metadata.shardVersion(shard), payload)))
        val transaction = CoordinatorTransactionId(1000L, offset)
        assertEquals(store.prepare(transaction, delta, 21L), Errors.None)
        certify(store, transaction)
        assert(store.finalizeTransaction(transaction).isRight)
      }
      assertEquals(store.metadata.groupImage.offsets.head.value.offset, 40L)
      assert(store.snapshot.compactions > 0L)
      assert(store.snapshot.reclaimedBytes > 0L)
      assert(store.snapshot.journalBytes < 1024L)
    finally store.close()

    val recovered = CoordinatorShardStore(directory, baseline, compactionBytes = 1024L)
    try
      assertEquals(recovered.metadata.groupImage.offsets.head.value.offset, 40L)
      assertEquals(recovered.metadata.shardVersion(shard), 40L)
      assertEquals(recovered.snapshot.pending, 0)
    finally recovered.close()
  }

  private def groupDelta(seed: String, offset: Long, term: Long): (String, CoordinatorDelta) =
    val group = Iterator.from(0).map(index => s"$seed-$index").find(value => CoordinatorShard.group(value) != 0).get
    val shard = CoordinatorShard.group(group)
    val value = OffsetCommitValue(GroupOffsetKey(group, "events", 0), CommittedOffset(offset, -1, None, 1L))
    val image = GroupCodec.encode(GroupImage(0L, Vector.empty, Vector(value))).toVector
    val payload = GroupShardCodec.split(image)(shard)
    group -> CoordinatorDelta(term, Vector(CoordinatorShardUpdate(shard, baseline.shardVersion(shard), payload)))
