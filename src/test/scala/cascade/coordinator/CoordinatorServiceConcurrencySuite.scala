package cascade.coordinator

import cascade.broker.BrokerConfig
import cascade.cluster.{ClusterManager, ClusterNode, CoordinatorMetadata, PeerClient}
import cascade.delivery.{CompletedTransaction, DeliveryCodec, DeliveryCoordinator, DeliveryImage, TransactionRange}
import cascade.group.{CommittedOffset, GroupCoordinator, GroupOffsetKey, OffsetCommitValue}
import cascade.protocol.Errors
import cascade.storage.{FlushPolicy, RecordBatchMetadata, TopicRegistry}
import java.nio.file.{Files, Path}
import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}
import munit.FunSuite
import scala.jdk.CollectionConverters.*

final class CoordinatorServiceConcurrencySuite extends FunSuite:
  test("a local group acknowledgement cannot suppress a queued transaction repair at the same version") {
    val directory = Files.createTempDirectory("cascade-service-repair")
    val registry = TopicRegistry(directory.resolve("data"), 1024 * 1024, FlushPolicy.Sync)
    val groups = GroupCoordinator(directory.resolve("offsets.log"), durableLocal = false, scheduleExpiration = false)
    val delivery = DeliveryCoordinator(
      directory.resolve("delivery.log"), registry, groups, durableLocal = false, scheduleExpiration = false
    )
    val peers = PeerClient()
    val cluster = ClusterManager(BrokerConfig(dataDirectory = directory), registry, ClusterNode(1, "localhost", 9092), peers)
    val machine = CoordinatorStateMachine(cluster, groups, delivery)
    try
      val group = CoordinatorShard.group("local")
      val transaction = CoordinatorShard.transaction("remote")
      val completed = CompletedTransaction("remote", 1L, 0, true, true, Vector(TransactionRange("events", 0, 0L, 0L)), Vector.empty)
      val image = DeliveryImage.Empty.copy(version = 2L, completedTransactions = Vector(completed))
      val versions = Vector.fill(CoordinatorShard.Count)(0L).updated(group, 1L).updated(transaction, 1L)
      val latest = CoordinatorMetadata(2L, 0L, Vector.empty, DeliveryCodec.encode(image).toVector, versions)
      val batch = RecordBatchMetadata(0L, 0L, 1L, 0, 0, 0, 1, true, false, 0L, 0)
      // The group checkpoint saw the repaired store before the queued installer ran.
      machine.recordLatest(latest, Vector(group))
      assert(!delivery.visible("events", 0, batch))
      machine.install(latest)
      assert(delivery.visible("events", 0, batch))
      machine.install(CoordinatorMetadata.Empty)
      assert(delivery.visible("events", 0, batch))
    finally
      machine.close()
      cluster.close()
      peers.close()
      delivery.close()
      groups.close()
      registry.close()
      deleteTree(directory)
  }

  test("group and delivery mutations reach independent checkpoints concurrently") {
    val directory = Files.createTempDirectory("cascade-service-concurrency")
    val registry = TopicRegistry(directory.resolve("data"), 1024 * 1024, FlushPolicy.Sync)
    val groups = GroupCoordinator(directory.resolve("offsets.log"), durableLocal = false, scheduleExpiration = false)
    val delivery = DeliveryCoordinator(
      directory.resolve("delivery.log"), registry, groups, durableLocal = false, scheduleExpiration = false
    )
    val entered = CountDownLatch(2)
    val release = CountDownLatch(1)
    val checkpoint: CoordinatorCheckpoint = () =>
      entered.countDown()
      release.await(5L, TimeUnit.SECONDS)
    groups.attachCheckpoint(checkpoint)
    delivery.attachCheckpoint(checkpoint)
    val executor = Executors.newFixedThreadPool(2)
    try
      val groupCommit = executor.submit(() => groups.commitOffsets(
        "parallel-group",
        -1,
        "",
        Vector(OffsetCommitValue(
          GroupOffsetKey("parallel-group", "events", 0),
          CommittedOffset(10L, -1, None, committedAtMillis = 1L)
        ))
      ))
      val producer = executor.submit(() => delivery.initProducerId(Some("parallel-transaction"), 30000))
      assert(entered.await(5L, TimeUnit.SECONDS), "group and delivery checkpoints remained serialized")
      release.countDown()
      assertEquals(groupCommit.get(5L, TimeUnit.SECONDS), Errors.None)
      assertEquals(producer.get(5L, TimeUnit.SECONDS).errorCode, Errors.None)
    finally
      release.countDown()
      executor.shutdownNow(): Unit
      delivery.close()
      groups.close()
      registry.close()
      deleteTree(directory)
  }

  private def deleteTree(root: Path): Unit =
    if Files.exists(root) then
      val paths = Files.walk(root)
      try paths.iterator().asScala.toVector.sortBy(_.getNameCount).reverse.foreach(path => Files.deleteIfExists(path): Unit)
      finally paths.close()
