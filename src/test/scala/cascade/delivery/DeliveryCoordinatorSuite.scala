package cascade.delivery

import cascade.TestRecordBatch
import cascade.cluster.{ReplicatedAppendResult, ReplicatedAppender}
import cascade.coordinator.CoordinatorCheckpoint
import cascade.group.{CommittedOffset, GroupCoordinator, GroupOffsetKey, OffsetCommitValue}
import cascade.protocol.Errors
import cascade.storage.*
import munit.FunSuite

import java.nio.file.Files
import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}
import scala.jdk.CollectionConverters.*

final class DeliveryCoordinatorSuite extends FunSuite:
  test("transaction administration reports stable empty and ongoing states") {
    val directory = Files.createTempDirectory("cascade-delivery-administration")
    try
      withCoordinator(directory) { (delivery, _, _) =>
        val producer = delivery.initProducerId(Some("orders"), 30_000)
        val empty = delivery.describeTransaction("orders").getOrElse(fail("missing transaction"))
        assertEquals(empty.state, TransactionState.Empty)
        assertEquals(empty.transactionStartTimeMillis, -1L)
        assertEquals(empty.partitions, Vector.empty)
        assertEquals(delivery.describeTransaction("missing"), None)

        assertEquals(
          delivery.addPartitions(
            "orders",
            producer.producerId,
            producer.producerEpoch,
            Vector(TopicPartition("events", 0), TopicPartition("events", 0))
          ),
          Errors.None
        )
        val ongoing = delivery.describeTransaction("orders").getOrElse(fail("missing active transaction"))
        assertEquals(ongoing.state, TransactionState.Ongoing)
        assertEquals(ongoing.partitions, Vector(TopicPartition("events", 0)))
        assert(ongoing.transactionStartTimeMillis > 0L)
        assertEquals(
          delivery.listTransactions(ongoing.transactionStartTimeMillis + 25L),
          Vector(TransactionListing("orders", producer.producerId, TransactionState.Ongoing, Some(25L)))
        )
      }
    finally deleteTree(directory)
  }

  test("producer descriptions combine durable sequences with acknowledged transaction starts") {
    val directory = Files.createTempDirectory("cascade-producer-administration")
    try
      withCoordinator(directory) { (delivery, _, registry) =>
        val producer = delivery.initProducerId(Some("described"), 30_000)
        assertEquals(
          delivery.addPartitions(
            "described",
            producer.producerId,
            producer.producerEpoch,
            Vector(TopicPartition("events", 0))
          ),
          Errors.None
        )
        val records = TestRecordBatch.producer(producer.producerId, producer.producerEpoch, 0, transactional = true)
        val appended = delivery.append(
          Some("described"),
          "events",
          0,
          records,
          -1,
          30_000,
          new ReplicatedAppender:
            override def append(
                                 topic: String,
                                 partition: Int,
                                 records: Array[Byte],
                                 acknowledgements: Short,
                                 timeoutMillis: Int
                               ): ReplicatedAppendResult =
              val result = registry.partition(topic, partition).get.append(records)
              ReplicatedAppendResult(Errors.None, result.baseOffset)
        )
        assertEquals(appended, DeliveryAppendResult(Errors.None, 0L))
        assertEquals(
          delivery.describeProducers("events", 0),
          Some(Vector(ProducerStateDescription(producer.producerId, producer.producerEpoch, 0, 0L, Some(0L))))
        )
        assertEquals(delivery.describeProducers("events", 9), None)
      }
    finally deleteTree(directory)
  }

  test("non-transactional idempotent producers accept Kafka's timeout sentinel") {
    val directory = Files.createTempDirectory("cascade-idempotent-timeout-sentinel")
    try
      withCoordinator(directory) { (delivery, _, _) =>
        val idempotent = delivery.initProducerId(None, Int.MaxValue)
        assertEquals(idempotent.errorCode, Errors.None)
        assertEquals(idempotent.producerEpoch, 0.toShort)
        assertEquals(delivery.initProducerId(Some("bounded"), Int.MaxValue).errorCode, Errors.InvalidTransactionTimeout)
      }
    finally deleteTree(directory)
  }

  test("producer epochs fence old owners and survive coordinator restart") {
    val directory = Files.createTempDirectory("cascade-delivery-fencing")
    try
      withCoordinator(directory) { (delivery, _, _) =>
        val first = delivery.initProducerId(Some("orders"), 30_000)
        assertEquals(first.errorCode, Errors.None)
        assertEquals(first.producerEpoch, 0.toShort)

        val second = delivery.initProducerId(Some("orders"), 30_000)
        assertEquals(second.producerId, first.producerId)
        assertEquals(second.producerEpoch, 1.toShort)
        assertEquals(
          delivery.addPartitions("orders", first.producerId, first.producerEpoch, Vector(TopicPartition("events", 0))),
          Errors.ProducerFenced
        )
        assertEquals(
          delivery.addPartitions("orders", second.producerId, second.producerEpoch, Vector(TopicPartition("events", 0))),
          Errors.None
        )
      }

      withCoordinator(directory) { (delivery, _, _) =>
        val recovered = delivery.initProducerId(Some("orders"), 30_000)
        assertEquals(recovered.producerId, 1L)
        assertEquals(recovered.producerEpoch, 2.toShort)
        assert(delivery.image.completedTransactions.exists(transaction => !transaction.committed))
      }
    finally deleteTree(directory)
  }

  test("transaction v2 completion bumps the epoch and retries return the durable identity") {
    val directory = Files.createTempDirectory("cascade-delivery-tv2-end")
    try
      withCoordinator(directory) { (delivery, _, _) =>
        val producer = delivery.initProducerId(Some("tv2-end"), 30_000)
        val active = ActiveTransaction(
          "tv2-end",
          producer.producerId,
          producer.producerEpoch,
          30_000,
          System.currentTimeMillis(),
          Vector.empty,
          Vector.empty,
          Vector.empty,
          Vector.empty,
          TransactionProtocol.Version2
        )
        delivery.installSnapshot(DeliveryCodec.encode(delivery.image.copy(activeTransactions = Vector(active))).toVector)

        val ended = delivery.endTransaction(
          "tv2-end",
          producer.producerId,
          producer.producerEpoch,
          committed = true,
          TransactionProtocol.Version2
        )
        assertEquals(ended, EndTransactionResult(Errors.None, producer.producerId, 1))
        assertEquals(delivery.image.producerByTransactionalId("tv2-end").producerEpoch, 1.toShort)
        assertEquals(
          delivery.endTransaction(
            "tv2-end",
            producer.producerId,
            producer.producerEpoch,
            committed = true,
            TransactionProtocol.Version2
          ),
          ended
        )
        assertEquals(
          delivery.endTransaction(
            "tv2-end",
            producer.producerId,
            producer.producerEpoch,
            committed = false,
            TransactionProtocol.Version2
          ).errorCode,
          Errors.InvalidTxnState
        )
      }
    finally deleteTree(directory)
  }

  test("transaction v2 rotates the producer id before the epoch is exhausted") {
    val directory = Files.createTempDirectory("cascade-delivery-tv2-overflow")
    try
      withCoordinator(directory) { (delivery, _, _) =>
        val producer = delivery.initProducerId(Some("tv2-overflow"), 30_000)
        val exhaustedEpoch = (Short.MaxValue - 1).toShort
        val registration = delivery.image.producerByTransactionalId("tv2-overflow").copy(producerEpoch = exhaustedEpoch)
        val active = ActiveTransaction(
          "tv2-overflow",
          producer.producerId,
          exhaustedEpoch,
          30_000,
          System.currentTimeMillis(),
          Vector.empty,
          Vector.empty,
          Vector.empty,
          Vector.empty,
          TransactionProtocol.Version2
        )
        delivery.installSnapshot(
          DeliveryCodec.encode(delivery.image.copy(producers = Vector(registration), activeTransactions = Vector(active))).toVector
        )
        val nextProducerId = delivery.image.nextProducerId

        val ended = delivery.endTransaction(
          "tv2-overflow",
          producer.producerId,
          exhaustedEpoch,
          committed = false,
          TransactionProtocol.Version2
        )
        assertEquals(ended, EndTransactionResult(Errors.None, nextProducerId, 0))
        assertEquals(delivery.image.nextProducerId, nextProducerId + 1L)
        assertEquals(delivery.image.producerByTransactionalId("tv2-overflow").producerId, nextProducerId)
        assertEquals(
          delivery.endTransaction(
            "tv2-overflow",
            producer.producerId,
            exhaustedEpoch,
            committed = false,
            TransactionProtocol.Version2
          ),
          ended
        )
      }
    finally deleteTree(directory)
  }

  test("transaction v2 timeout aborts and fences the expired epoch") {
    val directory = Files.createTempDirectory("cascade-delivery-tv2-timeout")
    try
      withCoordinator(directory) { (delivery, _, _) =>
        val producer = delivery.initProducerId(Some("tv2-timeout"), 30_000)
        val active = ActiveTransaction(
          "tv2-timeout",
          producer.producerId,
          producer.producerEpoch,
          1,
          0L,
          Vector.empty,
          Vector.empty,
          Vector.empty,
          Vector.empty,
          TransactionProtocol.Version2
        )
        delivery.installSnapshot(DeliveryCodec.encode(delivery.image.copy(activeTransactions = Vector(active))).toVector)
        delivery.expireNow()

        assertEquals(delivery.image.activeTransactions, Vector.empty)
        assertEquals(delivery.image.producerByTransactionalId("tv2-timeout").producerEpoch, 1.toShort)
        assertEquals(
          delivery.endTransaction(
            "tv2-timeout",
            producer.producerId,
            producer.producerEpoch,
            committed = false,
            TransactionProtocol.Version2
          ),
          EndTransactionResult(Errors.None, producer.producerId, 1)
        )
        assertEquals(
          delivery.endTransaction(
            "tv2-timeout",
            producer.producerId,
            producer.producerEpoch,
            committed = true,
            TransactionProtocol.Version2
          ).errorCode,
          Errors.InvalidTxnState
        )
      }
    finally deleteTree(directory)
  }

  test("producer reinitialization durably aborts an open transaction v2 epoch") {
    val directory = Files.createTempDirectory("cascade-delivery-tv2-reinitialize")
    try
      withCoordinator(directory) { (delivery, _, registry) =>
        val producer = delivery.initProducerId(Some("tv2-reinitialize"), 30_000)
        assertEquals(
          delivery.append(
            Some("tv2-reinitialize"),
            "events",
            0,
            TestRecordBatch.producer(producer.producerId, producer.producerEpoch, 0, transactional = true),
            -1,
            30_000,
            new ReplicatedAppender:
              override def append(
                                   topic: String,
                                   partition: Int,
                                   records: Array[Byte],
                                   acknowledgements: Short,
                                   timeoutMillis: Int
                                 ): ReplicatedAppendResult =
                val result = registry.partition(topic, partition).get.append(records)
                ReplicatedAppendResult(Errors.None, result.baseOffset)

              ,
              TransactionProtocol.Version2
        ).errorCode
        ,
        Errors.None
        )

        val replacement = delivery.initProducerId(Some("tv2-reinitialize"), 30_000)
        assertEquals(replacement, InitProducerIdResult(Errors.None, producer.producerId, 1))
        val completed = delivery.image.completedTransactions.last
        assertEquals(completed.protocolVersion, TransactionProtocol.Version2)
        assertEquals(completed.resultingProducerId, replacement.producerId)
        assertEquals(completed.resultingProducerEpoch, replacement.producerEpoch)
        assertEquals(
          delivery.endTransaction(
            "tv2-reinitialize",
            producer.producerId,
            producer.producerEpoch,
            committed = false,
            TransactionProtocol.Version2
          ),
          EndTransactionResult(Errors.None, replacement.producerId, replacement.producerEpoch)
        )
      }
    finally deleteTree(directory)
  }

  test("transaction v2 completion identity survives coordinator restart") {
    val directory = Files.createTempDirectory("cascade-delivery-tv2-restart")
    var originalProducer = InitProducerIdResult(Errors.None, -1L, -1)
    var originalResult = EndTransactionResult(Errors.None)
    try
      withCoordinator(directory) { (delivery, _, _) =>
        originalProducer = delivery.initProducerId(Some("tv2-restart"), 30_000)
        val active = ActiveTransaction(
          "tv2-restart",
          originalProducer.producerId,
          originalProducer.producerEpoch,
          30_000,
          System.currentTimeMillis(),
          Vector.empty,
          Vector.empty,
          Vector.empty,
          Vector.empty,
          TransactionProtocol.Version2
        )
        delivery.installSnapshot(DeliveryCodec.encode(delivery.image.copy(activeTransactions = Vector(active))).toVector)
        originalResult = delivery.endTransaction(
          "tv2-restart",
          originalProducer.producerId,
          originalProducer.producerEpoch,
          committed = true,
          TransactionProtocol.Version2
        )
        assertEquals(originalResult.errorCode, Errors.None)
      }

      withCoordinator(directory) { (delivery, _, _) =>
        assertEquals(
          delivery.image.producerByTransactionalId("tv2-restart").producerEpoch,
          originalResult.producerEpoch
        )
        assertEquals(
          delivery.endTransaction(
            "tv2-restart",
            originalProducer.producerId,
            originalProducer.producerEpoch,
            committed = true,
            TransactionProtocol.Version2
          ),
          originalResult
        )
      }
    finally deleteTree(directory)
  }

  test("expected producer epochs make initialization retries stable") {
    val directory = Files.createTempDirectory("cascade-delivery-init-retry")
    try
      withCoordinator(directory) { (delivery, _, _) =>
        val first = delivery.initProducerId(Some("retrying"), 30_000)
        val bumped = delivery.initProducerId(Some("retrying"), 30_000, Some(first.producerId -> first.producerEpoch))
        assertEquals(bumped.producerEpoch, 1.toShort)
        assertEquals(
          delivery.initProducerId(Some("retrying"), 30_000, Some(first.producerId -> first.producerEpoch)),
          bumped
        )
        val next = delivery.initProducerId(Some("retrying"), 30_000, Some(bumped.producerId -> bumped.producerEpoch))
        assertEquals(next.producerEpoch, 2.toShort)
        assertEquals(
          delivery.initProducerId(Some("retrying"), 30_000, Some(next.producerId -> 0.toShort)).errorCode,
          Errors.ProducerFenced
        )
        assertEquals(
          delivery.initProducerId(Some("missing"), 30_000, Some(99L -> 1.toShort)).errorCode,
          Errors.ProducerFenced
        )
      }
    finally deleteTree(directory)
  }

  test("verify-only partition enrollment reports transaction-abortable gaps") {
    val directory = Files.createTempDirectory("cascade-delivery-verify-partitions")
    try
      withCoordinator(directory) { (delivery, _, _) =>
        val producer = delivery.initProducerId(Some("verifier"), 30_000)
        val enrolled = TopicPartition("events", 0)
        val missing = TopicPartition("events", 1)
        assertEquals(delivery.addPartitions("verifier", producer.producerId, producer.producerEpoch, Vector(enrolled)), Errors.None)
        assertEquals(
          delivery.verifyPartitions("verifier", producer.producerId, producer.producerEpoch, Vector(enrolled, missing)),
          Vector(enrolled -> Errors.None, missing -> Errors.TransactionAbortable)
        )
        assertEquals(
          delivery.verifyPartitions("verifier", producer.producerId, 9.toShort, Vector(enrolled)),
          Vector(enrolled -> Errors.ProducerFenced)
        )
      }
    finally deleteTree(directory)
  }

  test("transaction v2 produce enrolls its partition without AddPartitionsToTxn") {
    val directory = Files.createTempDirectory("cascade-delivery-tv2-implicit-partition")
    try
      withCoordinator(directory) { (delivery, _, registry) =>
        val producer = delivery.initProducerId(Some("tv2-implicit"), 30_000)
        val appended = delivery.append(
          Some("tv2-implicit"),
          "events",
          0,
          TestRecordBatch.producer(producer.producerId, producer.producerEpoch, 0, transactional = true),
          -1,
          30_000,
          new ReplicatedAppender:
            override def append(
                                 topic: String,
                                 partition: Int,
                                 records: Array[Byte],
                                 acknowledgements: Short,
                                 timeoutMillis: Int
                               ): ReplicatedAppendResult =
              val result = registry.partition(topic, partition).get.append(records)
              ReplicatedAppendResult(Errors.None, result.baseOffset)

            ,
            TransactionProtocol.Version2
        )
        assertEquals(appended, DeliveryAppendResult(Errors.None, 0L))
        val active = delivery.image.activeByTransactionalId("tv2-implicit")
        assertEquals(active.protocolVersion, TransactionProtocol.Version2)
        assertEquals(active.partitions, Vector(TopicPartition("events", 0)))
        assertEquals(active.ranges, Vector(TransactionRange("events", 0, 0L, 0L)))
      }
    finally deleteTree(directory)
  }

  test("transactional range publication survives a concurrent coordinator image install") {
    val directory = Files.createTempDirectory("cascade-delivery-range-install-race")
    try
      withCoordinator(directory) { (delivery, _, registry) =>
        val producer = delivery.initProducerId(Some("range-race"), 30_000)
        val appended = delivery.append(
          Some("range-race"),
          "events",
          0,
          TestRecordBatch.producer(producer.producerId, producer.producerEpoch, 0, transactional = true),
          -1,
          30_000,
          new ReplicatedAppender:
            override def append(
                                 topic: String,
                                 partition: Int,
                                 records: Array[Byte],
                                 acknowledgements: Short,
                                 timeoutMillis: Int
                               ): ReplicatedAppendResult =
              val concurrentlyInstalled = delivery.snapshotBytes.toVector
              delivery.installSnapshot(concurrentlyInstalled)
              val result = registry.partition(topic, partition).get.append(records)
              ReplicatedAppendResult(Errors.None, result.baseOffset)

            ,
            TransactionProtocol.Version2
        )
        assertEquals(appended, DeliveryAppendResult(Errors.None, 0L))
        assertEquals(
          delivery.image.activeByTransactionalId("range-race").ranges,
          Vector(TransactionRange("events", 0, 0L, 0L))
        )
      }
    finally deleteTree(directory)
  }

  test("transactional offsets commit once and are not replayed over a newer offset") {
    val directory = Files.createTempDirectory("cascade-delivery-offsets")
    val key = GroupOffsetKey("workers", "events", 0)
    try
      withCoordinator(directory) { (delivery, groups, _) =>
        val producer = delivery.initProducerId(Some("processor"), 30_000)
        assertEquals(
          delivery.addPartitions("processor", producer.producerId, producer.producerEpoch, Vector(TopicPartition("events", 0))),
          Errors.None
        )
        assertEquals(
          delivery.addOffsets("processor", producer.producerId, producer.producerEpoch, "workers"),
          Errors.None
        )
        assertEquals(
          delivery.stageOffsets(
            "processor",
            producer.producerId,
            producer.producerEpoch,
            "workers",
            Vector(PendingOffset("workers", "events", 0, 12L, 4, Some("transactional")))
          ),
          Errors.None
        )
        assertEquals(delivery.endTransaction("processor", producer.producerId, producer.producerEpoch, committed = true), Errors.None)
        assertEquals(groups.fetchOffset(key).map(_.offset), Some(12L))
        assert(delivery.image.completedTransactions.forall(_.offsetsApplied))

        assertEquals(
          groups.commitOffsets(
            "workers",
            -1,
            "",
            Vector(OffsetCommitValue(key, CommittedOffset(99L, 5, Some("newer"), System.currentTimeMillis())))
          ),
          Errors.None
        )
      }

      withCoordinator(directory) { (delivery, groups, _) =>
        assertEquals(groups.fetchOffset(key).map(_.offset), Some(99L))
        assert(delivery.image.completedTransactions.forall(_.offsetsApplied))
      }
    finally deleteTree(directory)
  }

  test("transaction v2 offset commit enrolls its consumer group implicitly") {
    val directory = Files.createTempDirectory("cascade-delivery-tv2-implicit-group")
    val key = GroupOffsetKey("tv2-workers", "events", 0)
    try
      withCoordinator(directory) { (delivery, groups, _) =>
        val producer = delivery.initProducerId(Some("tv2-offsets"), 30_000)
        val offset = PendingOffset("tv2-workers", "events", 0, 17L, 4, Some("v2"))
        assertEquals(
          delivery.stageOffsets(
            "tv2-offsets",
            producer.producerId,
            producer.producerEpoch,
            "tv2-workers",
            Vector(offset),
            TransactionProtocol.Version2
          ),
          Errors.None
        )
        val active = delivery.image.activeByTransactionalId("tv2-offsets")
        assertEquals(active.protocolVersion, TransactionProtocol.Version2)
        assertEquals(active.groups, Vector("tv2-workers"))
        assertEquals(active.pendingOffsets, Vector(offset))

        val ended = delivery.endTransaction(
          "tv2-offsets",
          producer.producerId,
          producer.producerEpoch,
          committed = true,
          TransactionProtocol.Version2
        )
        assertEquals(ended.errorCode, Errors.None)
        assertEquals(groups.fetchOffset(key).map(_.offset), Some(17L))
      }
    finally deleteTree(directory)
  }

  test("active transactions reject mixed v1 and v2 mutation paths") {
    val directory = Files.createTempDirectory("cascade-delivery-transaction-version-mixing")
    try
      withCoordinator(directory) { (delivery, _, _) =>
        val producer = delivery.initProducerId(Some("version-mixing"), 30_000)
        val active = ActiveTransaction(
          "version-mixing",
          producer.producerId,
          producer.producerEpoch,
          30_000,
          System.currentTimeMillis(),
          Vector(TopicPartition("events", 0)),
          Vector.empty,
          Vector.empty,
          Vector.empty,
          TransactionProtocol.Version2
        )
        delivery.installSnapshot(DeliveryCodec.encode(delivery.image.copy(activeTransactions = Vector(active))).toVector)

        assertEquals(
          delivery.addPartitions(
            "version-mixing",
            producer.producerId,
            producer.producerEpoch,
            Vector(TopicPartition("events", 0))
          ),
          Errors.InvalidTxnState
        )
        assertEquals(
          delivery.addOffsets("version-mixing", producer.producerId, producer.producerEpoch, "workers"),
          Errors.InvalidTxnState
        )
        assertEquals(
          delivery.stageOffsets(
            "version-mixing",
            producer.producerId,
            producer.producerEpoch,
            "workers",
            Vector.empty,
            TransactionProtocol.Version1
          ),
          Errors.InvalidTxnState
        )
        assertEquals(
          delivery.endTransaction(
            "version-mixing",
            producer.producerId,
            producer.producerEpoch,
            committed = false,
            TransactionProtocol.Version1
          ).errorCode,
          Errors.InvalidTxnState
        )
      }
    finally deleteTree(directory)
  }

  test("startup completes only an interrupted transactional-offset application") {
    val directory = Files.createTempDirectory("cascade-delivery-offset-replay")
    val key = GroupOffsetKey("workers", "events", 0)
    val pending = PendingOffset("workers", "events", 0, 21L, 6, Some("recover"))
    try
      val store = DeliveryStore(directory.resolve("delivery.log"))
      try
        store.commit(
          DeliveryImage.Empty.copy(
            version = 1L,
            completedTransactions = Vector(
              CompletedTransaction(
                "interrupted",
                4L,
                2,
                committed = true,
                offsetsApplied = false,
                ranges = Vector.empty,
                pendingOffsets = Vector(pending)
              )
            )
          )
        )
      finally store.close()

      withCoordinator(directory) { (delivery, groups, _) =>
        assertEquals(groups.fetchOffset(key).map(_.offset), Some(21L))
        assert(delivery.image.completedTransactions.forall(_.offsetsApplied))
      }
    finally deleteTree(directory)
  }

  test("expired transactions abort and reject further state transitions") {
    val directory = Files.createTempDirectory("cascade-delivery-timeout")
    try
      withCoordinator(directory) { (delivery, _, _) =>
        val producer = delivery.initProducerId(Some("expiring"), 1)
        assertEquals(
          delivery.addPartitions("expiring", producer.producerId, producer.producerEpoch, Vector(TopicPartition("events", 0))),
          Errors.None
        )
        Thread.sleep(10L)
        assertEquals(
          delivery.addOffsets("expiring", producer.producerId, producer.producerEpoch, "workers"),
          Errors.InvalidTxnState
        )
        assertEquals(delivery.image.activeTransactions, Vector.empty)
        assertEquals(delivery.image.completedTransactions.map(_.committed), Vector(false))
      }
    finally deleteTree(directory)
  }

  test("commit waits for an in-flight append and keeps its reserved transaction range") {
    val directory = Files.createTempDirectory("cascade-delivery-inflight")
    try
      withCoordinator(directory) { (delivery, _, _) =>
        val producer = delivery.initProducerId(Some("concurrent"), 30_000)
        assertEquals(
          delivery.addPartitions("concurrent", producer.producerId, producer.producerEpoch, Vector(TopicPartition("events", 0))),
          Errors.None
        )

        val appendEntered = CountDownLatch(1)
        val releaseAppend = CountDownLatch(1)
        val endStarted = CountDownLatch(1)
        val appender = new ReplicatedAppender:
          override def append(
                               topic: String,
                               partition: Int,
                               records: Array[Byte],
                               acknowledgements: Short,
                               timeoutMillis: Int
                             ): ReplicatedAppendResult =
            appendEntered.countDown()
            if !releaseAppend.await(5L, TimeUnit.SECONDS) then throw IllegalStateException("append release timed out")
            ReplicatedAppendResult(Errors.None, 0L)

        val executor = Executors.newFixedThreadPool(2)
        try
          val appendResult = executor.submit[DeliveryAppendResult](() =>
            delivery.append(
              Some("concurrent"),
              "events",
              0,
              TestRecordBatch.producer(producer.producerId, producer.producerEpoch, 0, transactional = true),
              -1,
              30_000,
              appender
            )
          )
          assert(appendEntered.await(5L, TimeUnit.SECONDS))

          val endResult = executor.submit[Short](() =>
            endStarted.countDown()
            delivery.endTransaction("concurrent", producer.producerId, producer.producerEpoch, committed = true)
          )
          assert(endStarted.await(5L, TimeUnit.SECONDS))
          Thread.sleep(50L)
          assert(!endResult.isDone, "EndTxn completed before its in-flight append")

          releaseAppend.countDown()
          assertEquals(appendResult.get(5L, TimeUnit.SECONDS), DeliveryAppendResult(Errors.None, 0L))
          assertEquals(endResult.get(5L, TimeUnit.SECONDS), Errors.None)
          val completed = delivery.image.completedTransactions.last
          assertEquals(completed.ranges, Vector(TransactionRange("events", 0, 0L, 0L)))
          assert(completed.committed)
        finally
          releaseAppend.countDown()
          executor.shutdownNow(): Unit
          executor.awaitTermination(5L, TimeUnit.SECONDS): Unit
      }
    finally deleteTree(directory)
  }

  for accepted <- Vector(true, false) do
    test(s"read_committed visibility remains acknowledged while an outcome is publishing: accepted=$accepted") {
      val directory = Files.createTempDirectory("cascade-delivery-read-view")
      val registry = TopicRegistry(directory.resolve("data"), 1024 * 1024, FlushPolicy.Sync)
      val groups = GroupCoordinator(directory.resolve("offsets.log"), scheduleExpiration = false)
      val delivery = DeliveryCoordinator(
        directory.resolve("delivery.log"),
        registry,
        groups,
        scheduleExpiration = false
      )
      val executor = Executors.newFixedThreadPool(2)
      val entered = CountDownLatch(1)
      val release = CountDownLatch(1)
      try
        registry.getOrCreate("events")
        val producer = delivery.initProducerId(Some("read-view"), 30_000)
        assertEquals(
          delivery.addPartitions(
            "read-view",
            producer.producerId,
            producer.producerEpoch,
            Vector(TopicPartition("events", 0))
          ),
          Errors.None
        )
        val records = TestRecordBatch.producer(producer.producerId, producer.producerEpoch, 0, transactional = true)
        val appended = delivery.append(
          Some("read-view"),
          "events",
          0,
          records,
          -1,
          30_000,
          new ReplicatedAppender:
            override def append(
                                 topic: String,
                                 partition: Int,
                                 records: Array[Byte],
                                 acknowledgements: Short,
                                 timeoutMillis: Int
                               ): ReplicatedAppendResult = ReplicatedAppendResult(Errors.None, 0L)
        )
        assertEquals(appended.errorCode, Errors.None)
        val batch = RecordBatch.metadata(records)
        val baseline = delivery.snapshotBytes.toVector
        delivery.attachCheckpoint(new CoordinatorCheckpoint:
          override def commit(): Boolean =
            entered.countDown()
            if !release.await(5L, TimeUnit.SECONDS) then throw IllegalStateException("outcome publication timed out")
            if !accepted then delivery.installSnapshot(baseline)
            accepted
        )

        val outcome = executor.submit[Short](() =>
          delivery.endTransaction("read-view", producer.producerId, producer.producerEpoch, committed = true)
        )
        assert(entered.await(5L, TimeUnit.SECONDS))
        val captured = delivery.acknowledgedReadView
        val read = executor.submit[(Long, Boolean)](() =>
          (delivery.lastStableOffset("events", 0, 1L), delivery.visible("events", 0, batch))
        )
        assertEquals(read.get(1L, TimeUnit.SECONDS), (0L, false))

        release.countDown()
        assertEquals(outcome.get(5L, TimeUnit.SECONDS), if accepted then Errors.None else Errors.CoordinatorNotAvailable)
        val expected = if accepted then (1L, true) else (0L, false)
        assertEquals((delivery.lastStableOffset("events", 0, 1L), delivery.visible("events", 0, batch)), expected)
        assertEquals(
          (delivery.lastStableOffset(captured, "events", 0, 1L), delivery.visible(captured, "events", 0, batch)),
          (0L, false)
        )
      finally
        release.countDown()
        executor.shutdownNow(): Unit
        executor.awaitTermination(5L, TimeUnit.SECONDS): Unit
        delivery.close()
        groups.close()
        registry.close()
        deleteTree(directory)
    }

  test("producer fencing and active transactions continue from an installed snapshot") {
    val directory = Files.createTempDirectory("cascade-delivery-install")
    val registry = TopicRegistry(directory.resolve("data"), 1024 * 1024, FlushPolicy.Sync)
    val sourceGroups = GroupCoordinator(directory.resolve("source-offsets.log"), scheduleExpiration = false)
    val targetGroups = GroupCoordinator(directory.resolve("target-offsets.log"), scheduleExpiration = false)
    val source = DeliveryCoordinator(
      directory.resolve("source-delivery.log"),
      registry,
      sourceGroups,
      scheduleExpiration = false
    )
    val target = DeliveryCoordinator(
      directory.resolve("target-delivery.log"),
      registry,
      targetGroups,
      scheduleExpiration = false
    )
    try
      registry.getOrCreate("events")
      val producer = source.initProducerId(Some("failover-producer"), 30_000)
      assertEquals(
        source.addPartitions(
          "failover-producer",
          producer.producerId,
          producer.producerEpoch,
          Vector(TopicPartition("events", 0))
        ),
        Errors.None
      )

      target.installSnapshot(source.snapshotBytes.toVector)
      assertEquals(target.image.activeTransactions.map(_.transactionalId), Vector("failover-producer"))
      val fenced = target.initProducerId(Some("failover-producer"), 30_000)
      assertEquals(fenced.producerId, producer.producerId)
      assertEquals(fenced.producerEpoch, (producer.producerEpoch + 1).toShort)
      assertEquals(target.image.activeTransactions, Vector.empty)
      assert(target.image.completedTransactions.lastOption.exists(!_.committed))
    finally
      source.close()
      target.close()
      sourceGroups.close()
      targetGroups.close()
      registry.close()
      deleteTree(directory)
  }

  test("cluster mode commits a transaction outcome and its consumer offsets in one checkpoint") {
    val directory = Files.createTempDirectory("cascade-delivery-atomic-image")
    val stateLock = cascade.concurrent.IoLock()
    val registry = TopicRegistry(directory.resolve("data"), 1024 * 1024, FlushPolicy.Sync)
    val groups = GroupCoordinator(
      directory.resolve("offsets.log"),
      stateLock,
      durableLocal = false,
      scheduleExpiration = false
    )
    val delivery = DeliveryCoordinator(
      directory.resolve("delivery.log"),
      registry,
      groups,
      stateLock,
      durableLocal = false,
      scheduleExpiration = false
    )
    var checkpoints = 0
    var combinedCheckpoints = 0
    val checkpoint = new CoordinatorCheckpoint:
      override def commit(): Boolean =
        checkpoints += 1
        true

      override def commitCombined(): Boolean =
        checkpoints += 1
        combinedCheckpoints += 1
        true
    groups.attachCheckpoint(checkpoint)
    delivery.attachCheckpoint(checkpoint)
    try
      registry.getOrCreate("events")
      val producer = delivery.initProducerId(Some("atomic"), 30_000)
      assertEquals(
        delivery.addPartitions("atomic", producer.producerId, producer.producerEpoch, Vector(TopicPartition("events", 0))),
        Errors.None
      )
      assertEquals(delivery.addOffsets("atomic", producer.producerId, producer.producerEpoch, "workers"), Errors.None)
      assertEquals(
        delivery.stageOffsets(
          "atomic",
          producer.producerId,
          producer.producerEpoch,
          "workers",
          Vector(PendingOffset("workers", "events", 0, 44L, 2, Some("atomic")))
        ),
        Errors.None
      )
      val beforeEnd = checkpoints

      assertEquals(delivery.endTransaction("atomic", producer.producerId, producer.producerEpoch, committed = true), Errors.None)
      assertEquals(checkpoints - beforeEnd, 1)
      assertEquals(combinedCheckpoints, 1)
      assertEquals(groups.fetchOffset(GroupOffsetKey("workers", "events", 0)).map(_.offset), Some(44L))
      assert(delivery.image.completedTransactions.last.offsetsApplied)
    finally
      delivery.close()
      groups.close()
      registry.close()
      deleteTree(directory)
  }

  test("a transactional append is not acknowledged when its range misses the coordinator quorum") {
    val directory = Files.createTempDirectory("cascade-delivery-range-quorum")
    val stateLock = cascade.concurrent.IoLock()
    val registry = TopicRegistry(directory.resolve("data"), 1024 * 1024, FlushPolicy.Sync)
    val groups = GroupCoordinator(directory.resolve("offsets.log"), stateLock, durableLocal = false, scheduleExpiration = false)
    val delivery = DeliveryCoordinator(
      directory.resolve("delivery.log"),
      registry,
      groups,
      stateLock,
      durableLocal = false,
      scheduleExpiration = false
    )
    var reject = false
    var committedGroup = groups.snapshotBytes.toVector
    var committedDelivery = delivery.snapshotBytes.toVector
    val checkpoint: CoordinatorCheckpoint = () =>
      if reject then
        groups.installSnapshot(committedGroup)
        delivery.installSnapshot(committedDelivery)
        false
      else
        committedGroup = groups.snapshotBytes.toVector
        committedDelivery = delivery.snapshotBytes.toVector
        true
    groups.attachCheckpoint(checkpoint)
    delivery.attachCheckpoint(checkpoint)
    try
      registry.getOrCreate("events")
      val producer = delivery.initProducerId(Some("range-quorum"), 30_000)
      assertEquals(
        delivery.addPartitions(
          "range-quorum",
          producer.producerId,
          producer.producerEpoch,
          Vector(TopicPartition("events", 0))
        ),
        Errors.None
      )
      reject = true
      val appended = delivery.append(
        Some("range-quorum"),
        "events",
        0,
        TestRecordBatch.producer(producer.producerId, producer.producerEpoch, 0, transactional = true),
        -1,
        30_000,
        new ReplicatedAppender:
          override def append(
                               topic: String,
                               partition: Int,
                               records: Array[Byte],
                               acknowledgements: Short,
                               timeoutMillis: Int
                             ): ReplicatedAppendResult = ReplicatedAppendResult(Errors.None, 0L)
      )
      assertEquals(appended.errorCode, Errors.CoordinatorNotAvailable)
      assertEquals(delivery.image.activeTransactions.head.ranges, Vector.empty)
    finally
      delivery.close()
      groups.close()
      registry.close()
      deleteTree(directory)
  }

  test("idempotent duplicate and sequence validation survives compaction restart") {
    val directory = Files.createTempDirectory("cascade-idempotent-compaction-restart")
    val dataDirectory = directory.resolve("data")
    val value = Array.fill[Byte](700)(5)
    var producer = InitProducerIdResult(Errors.None, -1L, -1)
    try
      val registry = TopicRegistry(
        dataDirectory,
        maxSegmentBytes = 1024,
        flushPolicy = FlushPolicy.Sync,
        lifecycleConfig = StorageLifecycleConfig(
          cleanupPolicy = CleanupPolicy.Compact,
          retentionMillis = -1L,
          lifecycleIntervalMillis = 20L
        )
      )
      val groups = GroupCoordinator(directory.resolve("offsets.log"))
      val delivery = DeliveryCoordinator(directory.resolve("delivery.log"), registry, groups)
      try
        registry.getOrCreate("events")
        producer = delivery.initProducerId(None, Int.MaxValue)
        val appender = localAppender(registry)
        val first = TestRecordBatch.keyedProducer(
          Vector(TestRecordBatch.Record(Some("shared".getBytes), Some(value), 1000L)),
          producer.producerId,
          producer.producerEpoch,
          baseSequence = 0
        )
        assertEquals(delivery.append(None, "events", 0, first, -1, 30_000, appender), DeliveryAppendResult(Errors.None, 0L))
        val log = registry.partition("events", 0).getOrElse(fail("missing partition"))
        log.append(TestRecordBatch.keyed(Vector(TestRecordBatch.Record(Some("shared".getBytes), Some(value), 1001L))))
        log.append(TestRecordBatch.keyed(Vector(TestRecordBatch.Record(Some("anchor".getBytes), Some(value), 1002L))))

        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L)
        while registry.lifecycleStatistics.compactedBatches == 0L && System.nanoTime() < deadline do Thread.sleep(5L)
        assert(registry.lifecycleStatistics.compactedBatches > 0L)
        assertEquals(log.logStartOffset, 1L)
      finally
        delivery.close()
        groups.close()
        registry.close()

      val recoveredRegistry = TopicRegistry(dataDirectory, 1024, FlushPolicy.Sync)
      val recoveredGroups = GroupCoordinator(directory.resolve("offsets.log"))
      val recoveredDelivery = DeliveryCoordinator(directory.resolve("delivery.log"), recoveredRegistry, recoveredGroups)
      try
        val appender = localAppender(recoveredRegistry)
        val duplicate = TestRecordBatch.keyedProducer(
          Vector(TestRecordBatch.Record(Some("shared".getBytes), Some(value), 1000L)),
          producer.producerId,
          producer.producerEpoch,
          baseSequence = 0
        )
        assertEquals(
          recoveredDelivery.append(None, "events", 0, duplicate, -1, 30_000, appender),
          DeliveryAppendResult(Errors.None, 0L)
        )
        val next = TestRecordBatch.keyedProducer(
          Vector(TestRecordBatch.Record(Some("next".getBytes), Some(value), 1003L)),
          producer.producerId,
          producer.producerEpoch,
          baseSequence = 1
        )
        assertEquals(
          recoveredDelivery.append(None, "events", 0, next, -1, 30_000, appender),
          DeliveryAppendResult(Errors.None, 3L)
        )
        val gap = TestRecordBatch.keyedProducer(
          Vector(TestRecordBatch.Record(Some("gap".getBytes), Some(value), 1004L)),
          producer.producerId,
          producer.producerEpoch,
          baseSequence = 3
        )
        assertEquals(recoveredDelivery.append(None, "events", 0, gap, -1, 30_000, appender).errorCode, Errors.OutOfOrderSequenceNumber)
      finally
        recoveredDelivery.close()
        recoveredGroups.close()
        recoveredRegistry.close()
    finally deleteTree(directory)
  }

  private def localAppender(registry: TopicRegistry): ReplicatedAppender = new ReplicatedAppender:
    override def append(
                         topic: String,
                         partition: Int,
                         records: Array[Byte],
                         acknowledgements: Short,
                         timeoutMillis: Int
                       ): ReplicatedAppendResult =
      val result = registry.partition(topic, partition).getOrElse(fail("missing partition")).append(records)
      ReplicatedAppendResult(Errors.None, result.baseOffset)

  private def withCoordinator(directory: java.nio.file.Path)(
    test: (DeliveryCoordinator, GroupCoordinator, TopicRegistry) => Unit
  ): Unit =
    val registry = TopicRegistry(directory.resolve("data"), 1024 * 1024, FlushPolicy.Sync)
    val groups = GroupCoordinator(directory.resolve("offsets.log"))
    val delivery = DeliveryCoordinator(directory.resolve("delivery.log"), registry, groups)
    try
      registry.getOrCreate("events")
      test(delivery, groups, registry)
    finally
      delivery.close()
      groups.close()
      registry.close()

  private def deleteTree(root: java.nio.file.Path): Unit =
    val paths = Files.walk(root)
    try paths.iterator().asScala.toVector.sortBy(_.getNameCount).reverse.foreach(Files.deleteIfExists)
    finally paths.close()
