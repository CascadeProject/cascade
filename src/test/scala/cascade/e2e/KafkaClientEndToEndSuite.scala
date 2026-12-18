package cascade.e2e

import cascade.TestRecordBatch
import cascade.broker.{BrokerConfig, KafkaBroker}
import cascade.cluster.*
import cascade.protocol.{ByteWriter, Errors}
import cascade.storage.*
import munit.FunSuite
import org.apache.kafka.clients.admin.*
import org.apache.kafka.clients.consumer.*
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig, ProducerRecord}
import org.apache.kafka.common.config.ConfigResource
import org.apache.kafka.common.errors.*
import org.apache.kafka.common.serialization.{ByteArrayDeserializer, ByteArraySerializer}
import org.apache.kafka.common.{TopicPartition, Uuid}

import java.net.ServerSocket
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, NoSuchFileException}
import java.time.Duration
import java.util.{Collection, Optional, Properties}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import java.util.concurrent.*
import java.util.regex.Pattern
import scala.jdk.CollectionConverters.*

final class KafkaClientEndToEndSuite extends FunSuite:
  test("Apache Kafka producer and consumer interoperate with Cascade") {
    val directory = Files.createTempDirectory("cascade-e2e")
    val broker = KafkaBroker(
      BrokerConfig(
        bindHost = "127.0.0.1",
        port = 0,
        advertisedHost = "127.0.0.1",
        dataDirectory = directory
      )
    )
    try
      broker.start()
      val admin = Admin.create(adminProperties(broker.bootstrapServers))
      try admin.createTopics(java.util.List.of(new NewTopic("interop", 1, 1.toShort))).all().get()
      finally admin.close(Duration.ofSeconds(5))

      val producer = KafkaProducer[Array[Byte], Array[Byte]](producerProperties(broker.bootstrapServers))
      try
        val metadata = producer.send(
          new ProducerRecord[Array[Byte], Array[Byte]](
            "interop",
            "language-neutral".getBytes(StandardCharsets.UTF_8)
          )
        ).get()
        assertEquals(metadata.offset(), 0L)
      finally producer.close(Duration.ofSeconds(5))

      val consumer = KafkaConsumer[Array[Byte], Array[Byte]](consumerProperties(broker.bootstrapServers))
      try
        val partition = new TopicPartition("interop", 0)
        consumer.assign(java.util.List.of(partition))
        consumer.seekToBeginning(java.util.List.of(partition))
        val deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos
        var value: Option[String] = None
        while value.isEmpty && System.nanoTime() < deadline do
          value = consumer.poll(Duration.ofMillis(250)).iterator().asScala
            .map(record => String(record.value(), StandardCharsets.UTF_8))
            .find(_ == "language-neutral")
        assertEquals(value, Some("language-neutral"))
      finally consumer.close()
    finally
      broker.close()
      deleteTree(directory)
  }

  test("Apache Kafka 4.3 Admin client lists describes and deletes consumer groups") {
    val directory = Files.createTempDirectory("cascade-group-admin-e2e")
    val broker = testBroker(directory)
    try
      broker.start()
      val groupId = "admin-managed-group"
      val topicPartition = TopicPartition("admin-managed-events", 0)
      val retainedPartition = TopicPartition("admin-managed-events", 1)
      val admin = Admin.create(adminProperties(broker.bootstrapServers))
      try
        admin.createTopics(java.util.List.of(NewTopic(topicPartition.topic(), 2, 1.toShort))).all().get()

        val listings = admin.listGroups().all().get(10, TimeUnit.SECONDS).asScala
        assert(!listings.exists(_.groupId() == groupId))

        val groupedConsumer = KafkaConsumer[Array[Byte], Array[Byte]](
          groupConsumerProperties(broker.bootstrapServers, groupId)
        )
        try
          groupedConsumer.assign(java.util.List.of(topicPartition))
          groupedConsumer.commitSync(Map(
            topicPartition -> OffsetAndMetadata(1L),
            retainedPartition -> OffsetAndMetadata(2L)
          ).asJava)
        finally groupedConsumer.close()

        admin.deleteConsumerGroupOffsets(groupId, java.util.Set.of(topicPartition)).all().get(10, TimeUnit.SECONDS)
        val offsets = admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata().get(10, TimeUnit.SECONDS)
        assertEquals(offsets.get(topicPartition), null)
        assertEquals(offsets.get(retainedPartition).offset(), 2L)

        val managedListings = admin.listGroups().all().get(10, TimeUnit.SECONDS).asScala
        assert(managedListings.exists(_.groupId() == groupId))

        val description = admin.describeConsumerGroups(java.util.List.of(groupId)).all().get(10, TimeUnit.SECONDS).get(groupId)
        assertEquals(description.groupId(), groupId)
        assertEquals(description.groupState().toString, "Empty")
        assertEquals(description.members().size(), 0)

        admin.deleteConsumerGroups(java.util.List.of(groupId)).all().get(10, TimeUnit.SECONDS)
        val afterDelete = admin.listGroups().all().get(10, TimeUnit.SECONDS).asScala
        assert(!afterDelete.exists(_.groupId() == groupId))
      finally admin.close(Duration.ofSeconds(5))
    finally
      broker.close()
      deleteTree(directory)
  }

  test("Apache Kafka Admin client cannot delete an active consumer group") {
    val directory = Files.createTempDirectory("cascade-active-group-admin-e2e")
    val broker = testBroker(directory)
    try
      broker.start()
      val groupId = "active-admin-group"
      val admin = Admin.create(adminProperties(broker.bootstrapServers))
      try
        admin.createTopics(java.util.List.of(NewTopic("active-admin-events", 1, 1.toShort))).all().get()
        val consumer = KafkaConsumer[Array[Byte], Array[Byte]](
          groupConsumerProperties(broker.bootstrapServers, groupId)
        )
        try
          consumer.subscribe(java.util.List.of("active-admin-events"))
          awaitAssignment(consumer)

          val failure = intercept[ExecutionException] {
            admin.deleteConsumerGroups(java.util.List.of(groupId)).all().get(10, TimeUnit.SECONDS)
          }
          assert(failure.getCause.isInstanceOf[GroupNotEmptyException])

          val description = admin.describeConsumerGroups(java.util.List.of(groupId)).all().get(10, TimeUnit.SECONDS).get(groupId)
          assertEquals(description.groupId(), groupId)
          assert(!description.members().isEmpty)
        finally consumer.close()
      finally admin.close(Duration.ofSeconds(5))
    finally
      broker.close()
      deleteTree(directory)
  }

  test("Admin-deleted groups and offsets stay absent after broker restart") {
    val directory = Files.createTempDirectory("cascade-group-delete-restart-e2e")
    val groupId = "deleted-before-restart"
    val partition = TopicPartition("deleted-group-events", 0)
    try
      val firstBroker = testBroker(directory)
      try
        firstBroker.start()
        val admin = Admin.create(adminProperties(firstBroker.bootstrapServers))
        try
          admin.createTopics(java.util.List.of(NewTopic(partition.topic(), 1, 1.toShort))).all().get()
          val consumer = KafkaConsumer[Array[Byte], Array[Byte]](
            groupConsumerProperties(firstBroker.bootstrapServers, groupId)
          )
          try
            consumer.assign(java.util.List.of(partition))
            consumer.commitSync(Map(partition -> OffsetAndMetadata(17L)).asJava)
          finally consumer.close()
          admin.deleteConsumerGroups(java.util.List.of(groupId)).all().get(10, TimeUnit.SECONDS)
        finally admin.close(Duration.ofSeconds(5))
      finally firstBroker.close()

      val secondBroker = testBroker(directory)
      try
        secondBroker.start()
        val admin = Admin.create(adminProperties(secondBroker.bootstrapServers))
        try
          val listings = admin.listGroups().all().get(10, TimeUnit.SECONDS).asScala
          assert(!listings.exists(_.groupId() == groupId))
        finally admin.close(Duration.ofSeconds(5))

        val verifier = KafkaConsumer[Array[Byte], Array[Byte]](
          groupConsumerProperties(secondBroker.bootstrapServers, groupId)
        )
        try assertEquals(verifier.committed(java.util.Set.of(partition)).get(partition), null)
        finally verifier.close()
      finally secondBroker.close()
    finally deleteTree(directory)
  }

  test("Apache Kafka 4.3 consumer protocol receives a server-side assignment") {
    val directory = Files.createTempDirectory("cascade-modern-consumer-e2e")
    val broker = testBroker(directory)
    try
      broker.start()
      val admin = Admin.create(adminProperties(broker.bootstrapServers))
      try admin.createTopics(java.util.List.of(NewTopic("modern-consumer-events", 2, 1.toShort))).all().get()
      finally admin.close(Duration.ofSeconds(5))
      val producer = KafkaProducer[Array[Byte], Array[Byte]](producerProperties(broker.bootstrapServers))
      try
        (0 until 12).foreach(index =>
          producer.send(ProducerRecord("modern-consumer-events", index % 2, null, s"modern-$index".getBytes(StandardCharsets.UTF_8))).get()
        )
      finally producer.close(Duration.ofSeconds(5))

      val settings = consumerProperties(broker.bootstrapServers)
      settings.put(ConsumerConfig.GROUP_ID_CONFIG, "modern-consumer-group")
      settings.put(ConsumerConfig.GROUP_PROTOCOL_CONFIG, "consumer")
      settings.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "100")
      val consumer = KafkaConsumer[Array[Byte], Array[Byte]](settings)
      try
        consumer.subscribe(java.util.List.of("modern-consumer-events"))
        assertEquals(pollValues(consumer, 12).toSet, (0 until 12).map(index => s"modern-$index").toSet)
        consumer.commitSync()
        val partitions = java.util.Set.of(
          TopicPartition("modern-consumer-events", 0),
          TopicPartition("modern-consumer-events", 1)
        )
        val committed = consumer.committed(partitions)
        assertEquals(committed.get(TopicPartition("modern-consumer-events", 0)).offset(), 6L)
        assertEquals(committed.get(TopicPartition("modern-consumer-events", 1)).offset(), 6L)
        val inspector = Admin.create(adminProperties(broker.bootstrapServers))
        try
          val description = inspector.describeConsumerGroups(java.util.List.of("modern-consumer-group"))
            .all().get(10, TimeUnit.SECONDS).get("modern-consumer-group")
          assertEquals(description.groupId(), "modern-consumer-group")
          assertEquals(description.members().size(), 1)
          assertEquals(description.members().iterator().next().consumerId(), consumer.groupMetadata().memberId())
        finally inspector.close(Duration.ofSeconds(5))
      finally consumer.close()
    finally
      broker.close()
      deleteTree(directory)
  }

  test("Apache Kafka 4.3 consumer protocol resolves regex subscriptions") {
    val directory = Files.createTempDirectory("cascade-modern-regex-consumer-e2e")
    val broker = testBroker(directory)
    try
      broker.start()
      val admin = Admin.create(adminProperties(broker.bootstrapServers))
      try
        admin.createTopics(java.util.List.of(
          NewTopic("regex-consumer-blue", 1, 1.toShort),
          NewTopic("unmatched-audit", 1, 1.toShort)
        )).all().get()
      finally admin.close(Duration.ofSeconds(5))

      val producer = KafkaProducer[Array[Byte], Array[Byte]](producerProperties(broker.bootstrapServers))
      try
        producer.send(ProducerRecord("regex-consumer-blue", "matched".getBytes(StandardCharsets.UTF_8))).get()
        producer.send(ProducerRecord("unmatched-audit", "excluded".getBytes(StandardCharsets.UTF_8))).get()
      finally producer.close(Duration.ofSeconds(5))

      val settings = consumerProperties(broker.bootstrapServers)
      settings.put(ConsumerConfig.GROUP_ID_CONFIG, "modern-regex-group")
      settings.put(ConsumerConfig.GROUP_PROTOCOL_CONFIG, "consumer")
      val consumer = KafkaConsumer[Array[Byte], Array[Byte]](settings)
      try
        consumer.subscribe(Pattern.compile("regex-consumer-.*"))
        assertEquals(pollValues(consumer, 1), Vector("matched"))
      finally consumer.close()
    finally
      broker.close()
      deleteTree(directory)
  }

  test("subscribed Kafka consumer commits offsets across broker restart") {
    val directory = Files.createTempDirectory("cascade-group-e2e")
    try
      val firstBroker = testBroker(directory)
      try
        firstBroker.start()
        val admin = Admin.create(adminProperties(firstBroker.bootstrapServers))
        try admin.createTopics(java.util.List.of(new NewTopic("group-events", 2, 1.toShort))).all().get()
        finally admin.close(Duration.ofSeconds(5))

        val producer = KafkaProducer[Array[Byte], Array[Byte]](producerProperties(firstBroker.bootstrapServers))
        try
          (0 until 20).foreach { index =>
            producer.send(
              ProducerRecord[Array[Byte], Array[Byte]](
                "group-events",
                index % 2,
                null,
                s"value-$index".getBytes(StandardCharsets.UTF_8)
              )
            ).get()
          }
        finally producer.close(Duration.ofSeconds(5))

        val consumer = KafkaConsumer[Array[Byte], Array[Byte]](groupConsumerProperties(firstBroker.bootstrapServers))
        try
          consumer.subscribe(java.util.List.of("group-events"))
          val values = pollValues(consumer, expected = 20)
          assertEquals(values.toSet, (0 until 20).map(index => s"value-$index").toSet)
          consumer.commitSync()
        finally consumer.close()
      finally firstBroker.close()

      val secondBroker = testBroker(directory)
      try
        secondBroker.start()
        val producer = KafkaProducer[Array[Byte], Array[Byte]](producerProperties(secondBroker.bootstrapServers))
        try
          producer.send(
            ProducerRecord[Array[Byte], Array[Byte]](
              "group-events",
              0,
              null,
              "after-restart".getBytes(StandardCharsets.UTF_8)
            )
          ).get()
        finally producer.close(Duration.ofSeconds(5))

        val consumer = KafkaConsumer[Array[Byte], Array[Byte]](groupConsumerProperties(secondBroker.bootstrapServers))
        try
          consumer.subscribe(java.util.List.of("group-events"))
          assertEquals(pollValues(consumer, expected = 1), Vector("after-restart"))
        finally consumer.close()
      finally secondBroker.close()
    finally deleteTree(directory)
  }

  test("two subscribed consumers rebalance partitions without duplicate delivery") {
    val directory = Files.createTempDirectory("cascade-rebalance-e2e")
    val broker = testBroker(directory)
    try
      broker.start()
      val admin = Admin.create(adminProperties(broker.bootstrapServers))
      try admin.createTopics(java.util.List.of(new NewTopic("rebalance-events", 4, 1.toShort))).all().get()
      finally admin.close(Duration.ofSeconds(5))

      val seen = ConcurrentHashMap.newKeySet[String]()
      val duplicates = AtomicInteger(0)
      val perConsumer = Array.fill(2)(AtomicInteger(0))
      val assigned = Array.fill(2)(AtomicBoolean(false))
      val bothAssigned = CountDownLatch(2)
      val executor = Executors.newFixedThreadPool(2)
      try
        val tasks = (0 until 2).map { worker =>
          executor.submit(new Callable[Unit]:
            override def call(): Unit =
              val consumer = KafkaConsumer[Array[Byte], Array[Byte]](
                groupConsumerProperties(broker.bootstrapServers, "rebalance-workers", maxPollRecords = 1)
              )
              try
                consumer.subscribe(
                  java.util.List.of("rebalance-events"),
                  new ConsumerRebalanceListener:
                    override def onPartitionsRevoked(partitions: Collection[TopicPartition]): Unit = ()

                    override def onPartitionsAssigned(partitions: Collection[TopicPartition]): Unit =
                      if !partitions.isEmpty && assigned(worker).compareAndSet(false, true) then bothAssigned.countDown()
                )
                val deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos
                while seen.size() < 400 && System.nanoTime() < deadline do
                  consumer.poll(Duration.ofMillis(100)).iterator().asScala.foreach { record =>
                    val value = String(record.value(), StandardCharsets.UTF_8)
                    if !seen.add(value) then duplicates.incrementAndGet(): Unit
                    perConsumer(worker).incrementAndGet(): Unit
                  }
              finally consumer.close()
          )
        }
        assert(bothAssigned.await(15, TimeUnit.SECONDS))
        val producer = KafkaProducer[Array[Byte], Array[Byte]](producerProperties(broker.bootstrapServers))
        try
          (0 until 400).foreach { index =>
            producer.send(
              ProducerRecord[Array[Byte], Array[Byte]](
                "rebalance-events",
                index % 4,
                null,
                s"rebalance-$index".getBytes(StandardCharsets.UTF_8)
              )
            ).get()
          }
        finally producer.close(Duration.ofSeconds(5))
        tasks.foreach(_.get(35, TimeUnit.SECONDS))
      finally
        executor.shutdownNow(): Unit
        executor.awaitTermination(5, TimeUnit.SECONDS): Unit

      assertEquals(seen.size(), 400)
      assertEquals(duplicates.get(), 0)
      assert(perConsumer.forall(_.get() > 0))
    finally
      broker.close()
      deleteTree(directory)
  }

  test("a duplicate static consumer identity fences its previous owner") {
    val directory = Files.createTempDirectory("cascade-static-member-e2e")
    val broker = testBroker(directory)
    try
      broker.start()
      val admin = Admin.create(adminProperties(broker.bootstrapServers))
      try admin.createTopics(java.util.List.of(new NewTopic("static-member-events", 1, 1.toShort))).all().get()
      finally admin.close(Duration.ofSeconds(5))

      val firstProperties = groupConsumerProperties(broker.bootstrapServers, "static-workers")
      firstProperties.put(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, "worker-a")
      firstProperties.put(ConsumerConfig.CLIENT_ID_CONFIG, "first-static-worker")
      val secondProperties = groupConsumerProperties(broker.bootstrapServers, "static-workers")
      secondProperties.put(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, "worker-a")
      secondProperties.put(ConsumerConfig.CLIENT_ID_CONFIG, "replacement-static-worker")

      val first = KafkaConsumer[Array[Byte], Array[Byte]](firstProperties)
      val second = KafkaConsumer[Array[Byte], Array[Byte]](secondProperties)
      try
        first.subscribe(java.util.List.of("static-member-events"))
        awaitAssignment(first)

        second.subscribe(java.util.List.of("static-member-events"))
        awaitAssignment(second)

        val deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos
        var fenced = false
        while !fenced && System.nanoTime() < deadline do
          try first.poll(Duration.ofMillis(250)): Unit
          catch case _: FencedInstanceIdException => fenced = true
        assert(fenced, "the previous static member was not fenced")
      finally
        try first.close()
        catch case _: FencedInstanceIdException => ()
        second.close()
    finally
      broker.close()
      deleteTree(directory)
  }

  test("three brokers replicate records and promote a surviving partition leader") {
    val ports = freePorts(3)
    val nodes = ports.zipWithIndex.map { case (port, index) => ClusterNode(index + 1, "127.0.0.1", port) }
    val directories = nodes.map(node => Files.createTempDirectory(s"cascade-cluster-${node.id}"))
    val brokers = nodes.zip(directories).map { case (node, directory) =>
      KafkaBroker(
        BrokerConfig(
          bindHost = "127.0.0.1",
          port = node.port,
          advertisedHost = node.host,
          advertisedPort = Some(node.port),
          dataDirectory = directory,
          flushPolicy = FlushPolicy.Sync,
          nodeId = node.id,
          clusterNodes = nodes,
          controllerId = 1,
          defaultReplicationFactor = 3,
          minInSyncReplicas = 2,
          peerTimeoutMillis = 1000
        )
      )
    }
    val bootstrapServers = nodes.map(node => s"${node.host}:${node.port}").mkString(",")
    try
      brokers.foreach(_.start())
      val admin = Admin.create(adminProperties(bootstrapServers))
      try admin.createTopics(java.util.List.of(new NewTopic("replicated-events", 2, 3.toShort))).all().get()
      finally admin.close(Duration.ofSeconds(5))

      val firstProducer = KafkaProducer[Array[Byte], Array[Byte]](producerProperties(bootstrapServers))
      try
        val followerPath = firstProducer.send(
          ProducerRecord[Array[Byte], Array[Byte]](
            "replicated-events",
            0,
            null,
            "before-follower-loss".getBytes(StandardCharsets.UTF_8)
          )
        ).get(15, TimeUnit.SECONDS)
        assertEquals(followerPath.offset(), 0L)
        val leaderPath = firstProducer.send(
          ProducerRecord[Array[Byte], Array[Byte]](
            "replicated-events",
            1,
            null,
            "before-failover".getBytes(StandardCharsets.UTF_8)
          )
        ).get(15, TimeUnit.SECONDS)
        assertEquals(leaderPath.offset(), 0L)

        brokers(1).close()
        val retried = firstProducer.send(
          ProducerRecord[Array[Byte], Array[Byte]](
            "replicated-events",
            0,
            null,
            "after-follower-loss".getBytes(StandardCharsets.UTF_8)
          )
        ).get(15, TimeUnit.SECONDS)
        assertEquals(retried.offset(), 1L)
        val promoted = firstProducer.send(
          ProducerRecord[Array[Byte], Array[Byte]](
            "replicated-events",
            1,
            null,
            "after-failover".getBytes(StandardCharsets.UTF_8)
          )
        ).get(15, TimeUnit.SECONDS)
        assertEquals(promoted.offset(), 1L)
      finally firstProducer.close(Duration.ofSeconds(5))

      val consumer = KafkaConsumer[Array[Byte], Array[Byte]](consumerProperties(bootstrapServers))
      try
        val followerPartition = TopicPartition("replicated-events", 0)
        consumer.assign(java.util.List.of(followerPartition))
        consumer.seekToBeginning(java.util.List.of(followerPartition))
        assertEquals(
          pollValues(consumer, expected = 2),
          Vector("before-follower-loss", "after-follower-loss")
        )
        val leaderPartition = TopicPartition("replicated-events", 1)
        consumer.assign(java.util.List.of(leaderPartition))
        consumer.seekToBeginning(java.util.List.of(leaderPartition))
        assertEquals(pollValues(consumer, expected = 2), Vector("before-failover", "after-failover"))
      finally consumer.close()
    finally
      brokers.foreach(_.close())
      directories.foreach(deleteTree)
  }

  test("a quorum elects a new controller, fences the old term, and keeps serving Kafka clients") {
    val ports = freePorts(3)
    val nodes = ports.zipWithIndex.map { case (port, index) => ClusterNode(index + 1, "127.0.0.1", port) }
    val directories = nodes.map(node => Files.createTempDirectory(s"cascade-controller-${node.id}"))
    val configs = nodes.zip(directories).map { case (node, directory) =>
      BrokerConfig(
        bindHost = "127.0.0.1",
        port = node.port,
        advertisedHost = node.host,
        advertisedPort = Some(node.port),
        dataDirectory = directory,
        flushPolicy = FlushPolicy.Sync,
        nodeId = node.id,
        clusterNodes = nodes,
        controllerId = 1,
        defaultReplicationFactor = 3,
        minInSyncReplicas = 2,
        peerTimeoutMillis = 800,
        controllerHeartbeatMillis = 100,
        controllerElectionTimeoutMillis = 600
      )
    }
    val brokers = configs.map(KafkaBroker(_))
    val bootstrapServers = nodes.map(node => s"${node.host}:${node.port}").mkString(",")
    var restartedBroker: Option[KafkaBroker] = None
    try
      brokers.foreach(_.start())
      val admin = Admin.create(adminProperties(bootstrapServers))
      try
        val firstController = awaitController(admin)
        val firstTerm = controllerTerm(nodes(firstController - 1))
        admin.createTopics(java.util.List.of(new NewTopic("controller-events", 3, 3.toShort)))
          .all().get(20, TimeUnit.SECONDS)
        val partition = firstController - 1
        awaitInSyncReplicas(admin, "controller-events", partition, Set(1, 2, 3))
        produceValue(bootstrapServers, "controller-events", partition, "before-controller-loss", expectedOffset = 0L)

        brokers(firstController - 1).close()
        val nextController = awaitController(admin, excludedId = Some(firstController))
        assertNotEquals(nextController, firstController)

        val peer = PeerClient()
        try
          val staleHeartbeat = peer.call(
            nodes(nextController - 1),
            InternalApi.ControllerHeartbeat,
            ByteWriter()
              .writeLong(firstTerm)
              .writeInt(firstController)
              .writeLong(firstTerm)
              .writeLong(0L)
              .result(),
            1000
          )
          assert(staleHeartbeat.readLong() > firstTerm)
          assertEquals(staleHeartbeat.readShort(), Errors.NotController)
          staleHeartbeat.readLong()
          staleHeartbeat.readLong()
          staleHeartbeat.ensureFullyRead()
        finally peer.close()

        admin.createTopics(java.util.List.of(new NewTopic("created-after-election", 1, 2.toShort)))
          .all().get(20, TimeUnit.SECONDS)
        val survivors = Set(1, 2, 3) - firstController
        awaitInSyncReplicas(admin, "controller-events", partition, survivors)
        produceValue(bootstrapServers, "controller-events", partition, "after-controller-loss", expectedOffset = 1L)

        val consumer = KafkaConsumer[Array[Byte], Array[Byte]](consumerProperties(bootstrapServers))
        try
          val topicPartition = TopicPartition("controller-events", partition)
          consumer.assign(java.util.List.of(topicPartition))
          consumer.seekToBeginning(java.util.List.of(topicPartition))
          assertEquals(
            pollValues(consumer, expected = 2),
            Vector("before-controller-loss", "after-controller-loss")
          )
        finally consumer.close()

        val replacement = KafkaBroker(configs(firstController - 1))
        restartedBroker = Some(replacement)
        replacement.start()
        awaitInSyncReplicas(admin, "controller-events", partition, Set(1, 2, 3))
        assertEquals(awaitController(admin), nextController)
      finally admin.close(Duration.ofSeconds(5))
    finally
      restartedBroker.foreach(_.close())
      brokers.foreach(_.close())
      directories.foreach(deleteTree)
  }

  test("per-topic lifecycle configuration is quorum committed and survives controller loss") {
    val ports = freePorts(3)
    val nodes = ports.zipWithIndex.map { case (port, index) => ClusterNode(index + 1, "127.0.0.1", port) }
    val directories = nodes.map(node => Files.createTempDirectory(s"cascade-policy-quorum-${node.id}"))
    val configs = nodes.zip(directories).map { case (node, directory) =>
      BrokerConfig(
        bindHost = "127.0.0.1", port = node.port, advertisedHost = node.host, advertisedPort = Some(node.port),
        dataDirectory = directory, flushPolicy = FlushPolicy.Sync, nodeId = node.id, clusterNodes = nodes,
        controllerId = 1, defaultReplicationFactor = 3, minInSyncReplicas = 2, peerTimeoutMillis = 800,
        controllerHeartbeatMillis = 100, controllerElectionTimeoutMillis = 600
      )
    }
    val brokers = configs.map(KafkaBroker(_))
    val bootstrapServers = nodes.map(node => s"${node.host}:${node.port}").mkString(",")
    try
      brokers.foreach(_.start())
      val admin = Admin.create(adminProperties(bootstrapServers))
      try
        admin.createTopics(java.util.List.of(NewTopic("policy-quorum", 1, 3.toShort))).all().get(20, TimeUnit.SECONDS)
        awaitInSyncReplicas(admin, "policy-quorum", 0, Set(1, 2, 3))
        val resource = ConfigResource(ConfigResource.Type.TOPIC, "policy-quorum")
        val changes = java.util.List.of(
          AlterConfigOp(ConfigEntry("cleanup.policy", "compact,delete"), AlterConfigOp.OpType.SET),
          AlterConfigOp(ConfigEntry("retention.ms", "7200000"), AlterConfigOp.OpType.SET),
          AlterConfigOp(ConfigEntry("retention.bytes", "2147483648"), AlterConfigOp.OpType.SET)
        )
        admin.incrementalAlterConfigs(Map(resource -> changes).asJava).all().get(20, TimeUnit.SECONDS)
        val expected = TopicLifecyclePolicy(CleanupPolicy.CompactDelete, 7_200_000L, 2_147_483_648L)
        val replicationDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10)
        var replicated = false
        while !replicated && System.nanoTime() < replicationDeadline do
          replicated = nodes.forall(node => clusterMetadata(node).byName.get("policy-quorum").flatMap(_.lifecyclePolicy).contains(expected))
          if !replicated then Thread.sleep(50L)
        assert(replicated, "topic lifecycle policy did not reach every quorum member")

        val firstController = awaitController(admin)
        brokers(firstController - 1).close()
        awaitController(admin, excludedId = Some(firstController))
        val restored = admin.describeConfigs(java.util.List.of(resource)).all().get(10, TimeUnit.SECONDS).get(resource)
        assertEquals(restored.get("cleanup.policy").value(), "compact,delete")
        assertEquals(restored.get("retention.ms").value(), "7200000")
        assertEquals(restored.get("retention.bytes").value(), "2147483648")
      finally admin.close(Duration.ofSeconds(5))
    finally
      brokers.foreach(_.close())
      directories.foreach(deleteTree)
  }

  test("a classic consumer group keeps its committed position through coordinator failover") {
    val ports = freePorts(3)
    val nodes = ports.zipWithIndex.map { case (port, index) => ClusterNode(index + 1, "127.0.0.1", port) }
    val directories = nodes.map(node => Files.createTempDirectory(s"cascade-group-failover-${node.id}"))
    val configs = nodes.zip(directories).map { case (node, directory) =>
      BrokerConfig(
        bindHost = "127.0.0.1",
        port = node.port,
        advertisedHost = node.host,
        advertisedPort = Some(node.port),
        dataDirectory = directory,
        flushPolicy = FlushPolicy.Sync,
        nodeId = node.id,
        clusterNodes = nodes,
        controllerId = 1,
        defaultReplicationFactor = 3,
        minInSyncReplicas = 2,
        peerTimeoutMillis = 800,
        controllerHeartbeatMillis = 100,
        controllerElectionTimeoutMillis = 600
      )
    }
    val brokers = configs.map(KafkaBroker(_))
    val bootstrapServers = nodes.map(node => s"${node.host}:${node.port}").mkString(",")
    try
      brokers.foreach(_.start())
      val admin = Admin.create(adminProperties(bootstrapServers))
      val consumer = KafkaConsumer[Array[Byte], Array[Byte]](
        groupConsumerProperties(bootstrapServers, "failover-workers")
      )
      try
        admin.createTopics(java.util.List.of(new NewTopic("group-failover-events", 1, 3.toShort)))
          .all().get(20, TimeUnit.SECONDS)
        awaitInSyncReplicas(admin, "group-failover-events", 0, Set(1, 2, 3))
        (0 until 10).foreach { index =>
          produceValue(bootstrapServers, "group-failover-events", 0, s"before-$index", expectedOffset = index.toLong)
        }

        consumer.subscribe(java.util.List.of("group-failover-events"))
        assertEquals(pollValues(consumer, expected = 10), (0 until 10).map(index => s"before-$index").toVector)
        consumer.commitSync()
        assert(admin.listGroups().all().get(10, TimeUnit.SECONDS).asScala.exists(_.groupId() == "failover-workers"))
        assertEquals(
          admin.describeConsumerGroups(java.util.List.of("failover-workers")).all().get(10, TimeUnit.SECONDS)
            .get("failover-workers").groupId(),
          "failover-workers"
        )

        val firstController = awaitController(admin)
        brokers(firstController - 1).close()
        val nextController = awaitController(admin, excludedId = Some(firstController))
        assertNotEquals(nextController, firstController)
        awaitInSyncReplicas(admin, "group-failover-events", 0, Set(1, 2, 3) - firstController)

        (0 until 5).foreach { index =>
          produceValue(
            bootstrapServers,
            "group-failover-events",
            0,
            s"after-$index",
            expectedOffset = 10L + index
          )
        }
        assertEquals(pollValues(consumer, expected = 5), (0 until 5).map(index => s"after-$index").toVector)
        consumer.commitSync()

        val verifier = KafkaConsumer[Array[Byte], Array[Byte]](
          groupConsumerProperties(bootstrapServers, "failover-workers")
        )
        try
          val partition = TopicPartition("group-failover-events", 0)
          assertEquals(Option(verifier.committed(java.util.Set.of(partition)).get(partition)).map(_.offset()), Some(15L))
        finally verifier.close()

        assertEquals(
          admin.describeConsumerGroups(java.util.List.of("failover-workers")).all().get(10, TimeUnit.SECONDS)
            .get("failover-workers").groupId(),
          "failover-workers"
        )
        consumer.close()
        admin.deleteConsumerGroups(java.util.List.of("failover-workers")).all().get(10, TimeUnit.SECONDS)
        val deleted = intercept[ExecutionException] {
          admin.describeConsumerGroups(java.util.List.of("failover-workers")).all().get(10, TimeUnit.SECONDS)
        }
        assert(deleted.getCause.isInstanceOf[GroupIdNotFoundException])
      finally
        consumer.close()
        admin.close(Duration.ofSeconds(5))
    finally
      brokers.foreach(_.close())
      directories.foreach(deleteTree)
  }

  test("an open Kafka transaction v2 commits with its offsets after coordinator failover") {
    val ports = freePorts(3)
    val nodes = ports.zipWithIndex.map { case (port, index) => ClusterNode(index + 1, "127.0.0.1", port) }
    val directories = nodes.map(node => Files.createTempDirectory(s"cascade-transaction-failover-${node.id}"))
    val configs = nodes.zip(directories).map { case (node, directory) =>
      BrokerConfig(
        bindHost = "127.0.0.1",
        port = node.port,
        advertisedHost = node.host,
        advertisedPort = Some(node.port),
        dataDirectory = directory,
        flushPolicy = FlushPolicy.Sync,
        nodeId = node.id,
        clusterNodes = nodes,
        controllerId = 1,
        defaultReplicationFactor = 3,
        minInSyncReplicas = 2,
        peerTimeoutMillis = 800,
        controllerHeartbeatMillis = 100,
        controllerElectionTimeoutMillis = 600
      )
    }
    val brokers = configs.map(KafkaBroker(_))
    val bootstrapServers = nodes.map(node => s"${node.host}:${node.port}").mkString(",")
    val topic = "transaction-failover-events"
    val groupId = "transaction-failover-workers"
    val partition = TopicPartition(topic, 0)
    try
      brokers.foreach(_.start())
      val admin = Admin.create(adminProperties(bootstrapServers))
      val producer = KafkaProducer[Array[Byte], Array[Byte]](
        transactionalProducerProperties(bootstrapServers, "failover-transactional-producer")
      )
      try
        admin.createTopics(java.util.List.of(new NewTopic(topic, 1, 3.toShort))).all().get(20, TimeUnit.SECONDS)
        awaitInSyncReplicas(admin, topic, 0, Set(1, 2, 3))
        producer.initTransactions()
        producer.beginTransaction()
        producer.send(ProducerRecord(topic, "spans-failover".getBytes(StandardCharsets.UTF_8))).get(15, TimeUnit.SECONDS)
        producer.sendOffsetsToTransaction(
          Map(partition -> OffsetAndMetadata(1L)).asJava,
          classicGroupMetadata(groupId)
        )

        val firstController = awaitController(admin)
        brokers(firstController - 1).close()
        val nextController = awaitController(admin, excludedId = Some(firstController))
        assertNotEquals(nextController, firstController)
        awaitInSyncReplicas(admin, topic, 0, Set(1, 2, 3) - firstController)
        producer.commitTransaction()

        val committedReader = KafkaConsumer[Array[Byte], Array[Byte]](
          consumerProperties(bootstrapServers, readCommitted = true)
        )
        try
          committedReader.assign(java.util.List.of(partition))
          committedReader.seekToBeginning(java.util.List.of(partition))
          assertEquals(pollValues(committedReader, expected = 1), Vector("spans-failover"))
        finally committedReader.close()

        val groupReader = KafkaConsumer[Array[Byte], Array[Byte]](
          groupConsumerProperties(bootstrapServers, groupId)
        )
        try
          assertEquals(Option(groupReader.committed(java.util.Set.of(partition)).get(partition)).map(_.offset()), Some(1L))
        finally groupReader.close()

        val successor = KafkaProducer[Array[Byte], Array[Byte]](
          transactionalProducerProperties(bootstrapServers, "failover-transactional-producer")
        )
        try
          successor.initTransactions()
          successor.beginTransaction()
          val appended = successor.send(ProducerRecord(topic, "after-failover".getBytes(StandardCharsets.UTF_8)))
            .get(15, TimeUnit.SECONDS)
          assertEquals(appended.offset(), 1L)
          successor.commitTransaction()
          successor.beginTransaction()
          val aborted = successor.send(ProducerRecord(topic, "aborted-after-failover".getBytes(StandardCharsets.UTF_8)))
            .get(15, TimeUnit.SECONDS)
          assertEquals(aborted.offset(), 2L)
          successor.abortTransaction()
        finally successor.close(Duration.ofSeconds(5))
      finally
        producer.close(Duration.ofSeconds(5))
        admin.close(Duration.ofSeconds(5))

      val verifier = KafkaConsumer[Array[Byte], Array[Byte]](consumerProperties(bootstrapServers, readCommitted = true))
      try
        verifier.assign(java.util.List.of(partition))
        verifier.seekToBeginning(java.util.List.of(partition))
        assertEquals(pollValues(verifier, expected = 2), Vector("spans-failover", "after-failover"))
      finally verifier.close()

      val uncommitted = KafkaConsumer[Array[Byte], Array[Byte]](consumerProperties(bootstrapServers, readCommitted = false))
      try
        uncommitted.assign(java.util.List.of(partition))
        uncommitted.seekToBeginning(java.util.List.of(partition))
        assertEquals(
          pollValues(uncommitted, expected = 3),
          Vector("spans-failover", "after-failover", "aborted-after-failover")
        )
      finally uncommitted.close()
    finally
      brokers.foreach(_.close())
      directories.foreach(deleteTree)
  }

  test("an isolated controller loses its quorum lease and fences replica writes") {
    val ports = freePorts(3)
    val nodes = ports.zipWithIndex.map { case (port, index) => ClusterNode(index + 1, "127.0.0.1", port) }
    val directories = nodes.map(node => Files.createTempDirectory(s"cascade-controller-lease-${node.id}"))
    val brokers = nodes.zip(directories).map { case (node, directory) =>
      KafkaBroker(
        BrokerConfig(
          bindHost = "127.0.0.1",
          port = node.port,
          advertisedHost = node.host,
          advertisedPort = Some(node.port),
          dataDirectory = directory,
          flushPolicy = FlushPolicy.Sync,
          nodeId = node.id,
          clusterNodes = nodes,
          controllerId = 1,
          defaultReplicationFactor = 3,
          minInSyncReplicas = 2,
          peerTimeoutMillis = 300,
          controllerHeartbeatMillis = 100,
          controllerElectionTimeoutMillis = 600
        )
      )
    }
    val bootstrapServers = nodes.map(node => s"${node.host}:${node.port}").mkString(",")
    try
      brokers.foreach(_.start())
      val admin = Admin.create(adminProperties(bootstrapServers))
      try
        val controllerId = awaitController(admin)
        admin.createTopics(java.util.List.of(new NewTopic("lease-events", 3, 3.toShort)))
          .all().get(20, TimeUnit.SECONDS)
        val partition = controllerId - 1
        awaitInSyncReplicas(admin, "lease-events", partition, Set(1, 2, 3))
        val metadata = clusterMetadata(nodes(controllerId - 1))
        val leaderEpoch = metadata.byName("lease-events").partitions(partition).leaderEpoch

        nodes.indices.filter(_ != controllerId - 1).foreach(index => brokers(index).close())
        val peer = PeerClient()
        try
          val deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos
          var error = Errors.None
          while error != Errors.BrokerNotAvailable && System.nanoTime() < deadline do
            val response = peer.call(
              nodes(controllerId - 1),
              InternalApi.ReplicaCommit,
              ByteWriter()
                .writeString("lease-events")
                .writeInt(partition)
                .writeInt(leaderEpoch)
                .writeLong(0L)
                .result(),
              1000
            )
            error = response.readShort()
            response.ensureFullyRead()
            if error != Errors.BrokerNotAvailable then Thread.sleep(100L)
          assertEquals(error, Errors.BrokerNotAvailable)
        finally peer.close()
      finally admin.close(Duration.ofSeconds(5))
    finally
      brokers.foreach(_.close())
      directories.foreach(deleteTree)
  }

  test("Kafka Admin adds a synchronized observer as a fourth voter and broker") {
    val ports = freePorts(4)
    val nodes = ports.zipWithIndex.map { case (port, index) => ClusterNode(index + 1, "127.0.0.1", port) }
    val initialVoters = nodes.take(3)
    val directories = nodes.map(node => Files.createTempDirectory(s"cascade-add-voter-${node.id}"))
    val configs = nodes.zip(directories).map { case (node, directory) =>
      BrokerConfig(
        bindHost = "127.0.0.1",
        port = node.port,
        advertisedHost = node.host,
        advertisedPort = Some(node.port),
        dataDirectory = directory,
        flushPolicy = FlushPolicy.Sync,
        nodeId = node.id,
        clusterNodes = initialVoters,
        controllerId = 1,
        defaultReplicationFactor = 3,
        minInSyncReplicas = 2,
        peerTimeoutMillis = 1000,
        controllerHeartbeatMillis = 100,
        controllerElectionTimeoutMillis = 700
      )
    }
    val brokers = configs.map(KafkaBroker(_))
    val bootstrapServers = initialVoters.map(node => s"${node.host}:${node.port}").mkString(",")
    try
      brokers.foreach(_.start())
      val admin = Admin.create(adminProperties(bootstrapServers))
      try
        awaitController(admin)
        val directoryId = Uuid.randomUuid()
        admin.addRaftVoter(
          4,
          directoryId,
          java.util.Set.of(RaftVoterEndpoint("CONTROLLER", nodes(3).host, nodes(3).port))
        ).all().get(20, TimeUnit.SECONDS)
        awaitQuorumVoters(admin, Set(1, 2, 3, 4))

        admin.createTopics(java.util.List.of(NewTopic("four-way-events", 1, 4.toShort)))
          .all().get(20, TimeUnit.SECONDS)
        awaitInSyncReplicas(admin, "four-way-events", 0, Set(1, 2, 3, 4))
        produceValue(bootstrapServers, "four-way-events", 0, "after-admission", expectedOffset = 0L)
      finally admin.close(Duration.ofSeconds(5))
    finally
      brokers.foreach(_.close())
      directories.foreach(deleteTree)
  }

  test("Kafka Admin drains and removes the active controller without losing availability") {
    val ports = freePorts(3)
    val nodes = ports.zipWithIndex.map { case (port, index) => ClusterNode(index + 1, "127.0.0.1", port) }
    val directories = nodes.map(node => Files.createTempDirectory(s"cascade-remove-voter-${node.id}"))
    val configs = nodes.zip(directories).map { case (node, directory) =>
      BrokerConfig(
        bindHost = "127.0.0.1",
        port = node.port,
        advertisedHost = node.host,
        advertisedPort = Some(node.port),
        dataDirectory = directory,
        flushPolicy = FlushPolicy.Sync,
        nodeId = node.id,
        clusterNodes = nodes,
        controllerId = 1,
        defaultReplicationFactor = 3,
        minInSyncReplicas = 2,
        peerTimeoutMillis = 1000,
        controllerHeartbeatMillis = 100,
        controllerElectionTimeoutMillis = 700
      )
    }
    val brokers = configs.map(KafkaBroker(_))
    val bootstrapServers = nodes.map(node => s"${node.host}:${node.port}").mkString(",")
    var restarted: Option[KafkaBroker] = None
    try
      brokers.foreach(_.start())
      val admin = Admin.create(adminProperties(bootstrapServers))
      try
        val removedController = awaitController(admin)
        val remaining = Set(1, 2, 3) - removedController
        val directoryId = VoterDirectoryId.bootstrap(removedController)
        val kafkaDirectoryId = Uuid(directoryId.mostSignificantBits, directoryId.leastSignificantBits)
        val topicPartition = TopicPartition("remove-voter-events", 0)
        admin.createTopics(java.util.List.of(NewTopic(topicPartition.topic(), 1, 3.toShort)))
          .all().get(20, TimeUnit.SECONDS)
        awaitInSyncReplicas(admin, topicPartition.topic(), 0, Set(1, 2, 3))
        produceValue(bootstrapServers, topicPartition.topic(), 0, "before-removal", expectedOffset = 0L)

        val stillAssigned = intercept[java.util.concurrent.ExecutionException] {
          admin.removeRaftVoter(removedController, kafkaDirectoryId).all().get(20, TimeUnit.SECONDS)
        }
        assert(stillAssigned.getCause.isInstanceOf[InvalidReplicaAssignmentException])

        admin.alterPartitionReassignments(
          Map(
            topicPartition -> Optional.of(
              NewPartitionReassignment(remaining.toVector.sorted.map(Integer.valueOf).asJava)
            )
          ).asJava
        ).all().get(20, TimeUnit.SECONDS)
        awaitNoReassignment(admin, topicPartition)
        awaitReplicaMembership(admin, topicPartition, remaining, remaining)

        admin.removeRaftVoter(removedController, kafkaDirectoryId).all().get(20, TimeUnit.SECONDS)
        awaitQuorumVoters(admin, remaining)
        val nextController = awaitController(admin, excludedId = Some(removedController))
        assert(remaining.contains(nextController))
        produceValue(bootstrapServers, topicPartition.topic(), 0, "after-removal", expectedOffset = 1L)

        brokers(removedController - 1).close()
        val replacement = KafkaBroker(configs(removedController - 1))
        restarted = Some(replacement)
        replacement.start()
        awaitQuorumVoters(admin, remaining)
        assertEquals(awaitController(admin), nextController)

        val consumer = KafkaConsumer[Array[Byte], Array[Byte]](consumerProperties(bootstrapServers))
        try
          consumer.assign(java.util.List.of(topicPartition))
          consumer.seekToBeginning(java.util.List.of(topicPartition))
          assertEquals(pollValues(consumer, expected = 2), Vector("before-removal", "after-removal"))
        finally consumer.close()
      finally admin.close(Duration.ofSeconds(5))
    finally
      restarted.foreach(_.close())
      brokers.foreach(_.close())
      directories.foreach(deleteTree)
  }

  test("a returning replica replaces a divergent tail before it rejoins the ISR") {
    val ports = freePorts(3)
    val nodes = ports.zipWithIndex.map { case (port, index) => ClusterNode(index + 1, "127.0.0.1", port) }
    val directories = nodes.map(node => Files.createTempDirectory(s"cascade-rejoin-${node.id}"))
    val configs = nodes.zip(directories).map { case (node, directory) =>
      BrokerConfig(
        bindHost = "127.0.0.1",
        port = node.port,
        advertisedHost = node.host,
        advertisedPort = Some(node.port),
        dataDirectory = directory,
        flushPolicy = FlushPolicy.Sync,
        nodeId = node.id,
        clusterNodes = nodes,
        controllerId = 1,
        defaultReplicationFactor = 3,
        minInSyncReplicas = 2,
        peerTimeoutMillis = 1000
      )
    }
    val brokers = configs.map(KafkaBroker(_))
    val bootstrapServers = nodes.map(node => s"${node.host}:${node.port}").mkString(",")
    var returnedBroker: Option[KafkaBroker] = None
    try
      try
        brokers.foreach(_.start())
        val admin = Admin.create(adminProperties(bootstrapServers))
        try
          val startupDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20L)
          while brokers.exists(broker => !broker.healthSnapshot.ready) && System.nanoTime() < startupDeadline do
            Thread.sleep(25L)
          assert(brokers.forall(_.healthSnapshot.ready), "all replica brokers must be ready before starting the recovery scenario")
          admin.createTopics(java.util.List.of(new NewTopic("recovering-events", 2, 3.toShort))).all().get(20L, TimeUnit.SECONDS)
          awaitInSyncReplicas(admin, "recovering-events", 1, Set(1, 2, 3))

          produceValue(bootstrapServers, "recovering-events", 1, "before-failure", expectedOffset = 0L)
          (1 to 32).foreach { offset =>
            produceValue(bootstrapServers, "recovering-events", 1, s"shared-$offset", expectedOffset = offset.toLong)
          }
          val sharedPrefixBytes = Files.size(
            directories(2).resolve("recovering-events").resolve("partition-1").resolve("00000000000000000000.log")
          )
          brokers(2).close()
          awaitInSyncReplicas(admin, "recovering-events", 1, Set(1, 2))
          produceValue(bootstrapServers, "recovering-events", 1, "while-away", expectedOffset = 33L)

          val divergent = PartitionLog(
            directories(2).resolve("recovering-events").resolve("partition-1"),
            flushPolicy = FlushPolicy.Sync
          )
          try
            assertEquals(divergent.logEndOffset, 33L)
            assertEquals(divergent.highWatermark, 33L)
            assertEquals(divergent.append(TestRecordBatch.single(totalBytes = 100)).baseOffset, 33L)
            assertEquals(divergent.logEndOffset, 34L)
          finally divergent.close()

          val replacement = KafkaBroker(configs(2))
          returnedBroker = Some(replacement)
          replacement.start()
          awaitInSyncReplicas(admin, "recovering-events", 1, Set(1, 2, 3))
          assertEquals(
            Files.size(
              directories(2).resolve("recovering-events").resolve("partition-1").resolve("00000000000000000000.log")
            ) > sharedPrefixBytes,
            true
          )
          produceValue(bootstrapServers, "recovering-events", 1, "after-recovery", expectedOffset = 34L)
        finally admin.close(Duration.ofSeconds(5))
      finally
        returnedBroker.foreach(_.close())
        brokers.foreach(_.close())

      val leader = PartitionLog(
        directories(1).resolve("recovering-events").resolve("partition-1"),
        flushPolicy = FlushPolicy.Sync
      )
      val recovered = PartitionLog(
        directories(2).resolve("recovering-events").resolve("partition-1"),
        flushPolicy = FlushPolicy.Sync
      )
      try
        assertEquals(leader.logEndOffset, 35L)
        assertEquals(recovered.logEndOffset, leader.logEndOffset)
        assert(
          recovered.fetch(0L, 1024 * 1024).records.sameElements(leader.fetch(0L, 1024 * 1024).records),
          "the recovered replica must exactly match the authoritative leader log"
        )
      finally
        recovered.close()
        leader.close()
    finally directories.foreach(deleteTree)
  }

  test("Kafka Admin lists and cancels a durable partition reassignment") {
    val ports = freePorts(3)
    val nodes = ports.zipWithIndex.map { case (port, index) => ClusterNode(index + 1, "127.0.0.1", port) }
    val directories = nodes.map(node => Files.createTempDirectory(s"cascade-reassignment-cancel-${node.id}"))
    val configs = nodes.zip(directories).map { case (node, directory) =>
      BrokerConfig(
        bindHost = "127.0.0.1",
        port = node.port,
        advertisedHost = node.host,
        advertisedPort = Some(node.port),
        dataDirectory = directory,
        flushPolicy = FlushPolicy.Sync,
        nodeId = node.id,
        clusterNodes = nodes,
        controllerId = 1,
        defaultReplicationFactor = 2,
        minInSyncReplicas = 2,
        peerTimeoutMillis = 500,
        controllerHeartbeatMillis = 100,
        controllerElectionTimeoutMillis = 600
      )
    }
    val brokers = configs.map(KafkaBroker(_))
    val bootstrapServers = nodes.map(node => s"${node.host}:${node.port}").mkString(",")
    try
      brokers.take(2).foreach(_.start())
      val admin = Admin.create(adminProperties(bootstrapServers))
      try
        awaitController(admin)
        admin.createTopics(java.util.List.of(new NewTopic("cancel-reassignment", 1, 2.toShort)))
          .all().get(20, TimeUnit.SECONDS)
        val topicPartition = TopicPartition("cancel-reassignment", 0)
        awaitReplicaMembership(admin, topicPartition, Set(1, 2), Set(1, 2))

        val invalid = intercept[java.util.concurrent.ExecutionException] {
          admin.alterPartitionReassignments(
            Map(
              topicPartition -> Optional.of(NewPartitionReassignment(java.util.List.of(Integer.valueOf(99))))
            ).asJava
          ).all().get(20, TimeUnit.SECONDS)
        }
        assert(invalid.getCause.isInstanceOf[InvalidReplicaAssignmentException])

        admin.alterPartitionReassignments(
          Map(
            topicPartition -> Optional.of(NewPartitionReassignment(java.util.List.of(Integer.valueOf(2), Integer.valueOf(3))))
          ).asJava
        ).all().get(20, TimeUnit.SECONDS)

        val ongoing = awaitReassignment(admin, topicPartition)
        assertEquals(ongoing.replicas().asScala.map(_.intValue()).toVector, Vector(2, 3, 1))
        assertEquals(ongoing.addingReplicas().asScala.map(_.intValue()).toVector, Vector(3))
        assertEquals(ongoing.removingReplicas().asScala.map(_.intValue()).toVector, Vector(1))

        admin.alterPartitionReassignments(
          Map(topicPartition -> Optional.empty[NewPartitionReassignment]()).asJava
        ).all().get(20, TimeUnit.SECONDS)
        awaitNoReassignment(admin, topicPartition)
        awaitReplicaMembership(admin, topicPartition, Set(1, 2), Set(1, 2))

        val missing = intercept[java.util.concurrent.ExecutionException] {
          admin.alterPartitionReassignments(
            Map(topicPartition -> Optional.empty[NewPartitionReassignment]()).asJava
          ).all().get(20, TimeUnit.SECONDS)
        }
        assert(missing.getCause.isInstanceOf[NoReassignmentInProgressException])

        brokers(2).start()
        awaitController(admin)
        awaitReplicaMembership(admin, topicPartition, Set(1, 2), Set(1, 2))
      finally admin.close(Duration.ofSeconds(5))
    finally
      brokers.foreach(_.close())
      directories.foreach(deleteTree)
  }

  test("one reassignment catches up multiple learners and transfers leadership") {
    val ports = freePorts(4)
    val nodes = ports.zipWithIndex.map { case (port, index) => ClusterNode(index + 1, "127.0.0.1", port) }
    val directories = nodes.map(node => Files.createTempDirectory(s"cascade-reassignment-learners-${node.id}"))
    val configs = nodes.zip(directories).map { case (node, directory) =>
      BrokerConfig(
        bindHost = "127.0.0.1",
        port = node.port,
        advertisedHost = node.host,
        advertisedPort = Some(node.port),
        dataDirectory = directory,
        flushPolicy = FlushPolicy.Sync,
        nodeId = node.id,
        clusterNodes = nodes,
        controllerId = 1,
        defaultReplicationFactor = 1,
        minInSyncReplicas = 1,
        peerTimeoutMillis = 800,
        controllerHeartbeatMillis = 100,
        controllerElectionTimeoutMillis = 800,
        replicaRecoveryChunkBytes = 4096
      )
    }
    val brokers = configs.map(KafkaBroker(_))
    val bootstrapServers = nodes.map(node => s"${node.host}:${node.port}").mkString(",")
    try
      brokers.foreach(_.start())
      val admin = Admin.create(adminProperties(bootstrapServers))
      try
        awaitController(admin)
        admin.createTopics(java.util.List.of(new NewTopic("multi-learner-events", 1, 1.toShort)))
          .all().get(20, TimeUnit.SECONDS)
        awaitInSyncReplicas(admin, "multi-learner-events", 0, Set(1))
        (0 until 32).foreach { index =>
          produceValue(bootstrapServers, "multi-learner-events", 0, s"learner-$index", expectedOffset = index.toLong)
        }

        val topicPartition = TopicPartition("multi-learner-events", 0)
        admin.alterPartitionReassignments(
          Map(
            topicPartition -> Optional.of(
              NewPartitionReassignment(
                java.util.List.of(Integer.valueOf(2), Integer.valueOf(3), Integer.valueOf(4))
              )
            )
          ).asJava
        ).all().get(20, TimeUnit.SECONDS)
        awaitNoReassignment(admin, topicPartition)
        awaitReplicaMembership(admin, topicPartition, Set(2, 3, 4), Set(2, 3, 4))

        val description = admin.describeTopics(java.util.List.of("multi-learner-events"))
          .allTopicNames().get(5, TimeUnit.SECONDS).get("multi-learner-events")
        assertEquals(description.partitions().get(0).leader().id(), 2)
        produceValue(bootstrapServers, "multi-learner-events", 0, "after-learners", expectedOffset = 32L)

        val consumer = KafkaConsumer[Array[Byte], Array[Byte]](consumerProperties(bootstrapServers))
        try
          consumer.assign(java.util.List.of(topicPartition))
          consumer.seekToBeginning(java.util.List.of(topicPartition))
          assertEquals(
            pollValues(consumer, expected = 33),
            (0 until 32).map(index => s"learner-$index").toVector :+ "after-learners"
          )
        finally consumer.close()
      finally admin.close(Duration.ofSeconds(5))
    finally
      brokers.foreach(_.close())
      directories.foreach(deleteTree)
  }

  test("reassignment survives controller loss and moves live data without loss") {
    val ports = freePorts(3)
    val nodes = ports.zipWithIndex.map { case (port, index) => ClusterNode(index + 1, "127.0.0.1", port) }
    val directories = nodes.map(node => Files.createTempDirectory(s"cascade-reassignment-failover-${node.id}"))
    val configs = nodes.zip(directories).map { case (node, directory) =>
      BrokerConfig(
        bindHost = "127.0.0.1",
        port = node.port,
        advertisedHost = node.host,
        advertisedPort = Some(node.port),
        dataDirectory = directory,
        flushPolicy = FlushPolicy.Sync,
        nodeId = node.id,
        clusterNodes = nodes,
        controllerId = 1,
        defaultReplicationFactor = 2,
        minInSyncReplicas = 2,
        peerTimeoutMillis = 500,
        controllerHeartbeatMillis = 100,
        controllerElectionTimeoutMillis = 600,
        replicaRecoveryChunkBytes = 4096
      )
    }
    val brokers = configs.map(KafkaBroker(_))
    val bootstrapServers = nodes.map(node => s"${node.host}:${node.port}").mkString(",")
    try
      brokers.take(2).foreach(_.start())
      val admin = Admin.create(adminProperties(bootstrapServers))
      try
        val firstController = awaitController(admin)
        assert(Set(1, 2).contains(firstController))
        admin.createTopics(java.util.List.of(new NewTopic("moving-events", 1, 2.toShort)))
          .all().get(20, TimeUnit.SECONDS)
        awaitInSyncReplicas(admin, "moving-events", 0, Set(1, 2))

        val producer = KafkaProducer[Array[Byte], Array[Byte]](producerProperties(bootstrapServers))
        try
          (0 until 64).foreach { index =>
            val metadata = producer.send(
              ProducerRecord[Array[Byte], Array[Byte]](
                "moving-events",
                0,
                null,
                s"before-move-$index".getBytes(StandardCharsets.UTF_8)
              )
            ).get(15, TimeUnit.SECONDS)
            assertEquals(metadata.offset(), index.toLong)
          }
        finally producer.close(Duration.ofSeconds(5))

        val topicPartition = TopicPartition("moving-events", 0)
        admin.alterPartitionReassignments(
          Map(
            topicPartition -> Optional.of(NewPartitionReassignment(java.util.List.of(Integer.valueOf(2), Integer.valueOf(3))))
          ).asJava
        ).all().get(20, TimeUnit.SECONDS)
        awaitReassignment(admin, topicPartition)

        brokers(firstController - 1).close()
        brokers(2).start()
        val nextController = awaitController(admin, excludedId = Some(firstController))
        assertNotEquals(nextController, firstController)
        awaitNoReassignment(admin, topicPartition)
        awaitReplicaMembership(admin, topicPartition, Set(2, 3), Set(2, 3))

        produceValue(bootstrapServers, "moving-events", 0, "after-move", expectedOffset = 64L)
        val consumer = KafkaConsumer[Array[Byte], Array[Byte]](consumerProperties(bootstrapServers))
        try
          consumer.assign(java.util.List.of(topicPartition))
          consumer.seekToBeginning(java.util.List.of(topicPartition))
          assertEquals(
            pollValues(consumer, expected = 65),
            (0 until 64).map(index => s"before-move-$index").toVector :+ "after-move"
          )
        finally consumer.close()
      finally admin.close(Duration.ofSeconds(5))
    finally
      brokers.foreach(_.close())
      directories.foreach(deleteTree)
  }

  test("Kafka transactions expose committed records, hide aborted records, and recover after restart") {
    val directory = Files.createTempDirectory("cascade-transactions-e2e")
    try
      val firstBroker = testBroker(directory)
      try
        firstBroker.start()
        val admin = Admin.create(adminProperties(firstBroker.bootstrapServers))
        try admin.createTopics(java.util.List.of(new NewTopic("transaction-events", 1, 1.toShort))).all().get()
        finally admin.close(Duration.ofSeconds(5))

        val producer = KafkaProducer[Array[Byte], Array[Byte]](
          transactionalProducerProperties(firstBroker.bootstrapServers, "recoverable-producer")
        )
        try
          producer.initTransactions()
          producer.beginTransaction()
          producer.send(ProducerRecord("transaction-events", "committed-before-restart".getBytes(StandardCharsets.UTF_8))).get()
          producer.commitTransaction()

          producer.beginTransaction()
          producer.send(ProducerRecord("transaction-events", "aborted-before-restart".getBytes(StandardCharsets.UTF_8))).get()
          producer.abortTransaction()
        finally producer.close(Duration.ofSeconds(5))
      finally firstBroker.close()

      val secondBroker = testBroker(directory)
      try
        secondBroker.start()
        val producer = KafkaProducer[Array[Byte], Array[Byte]](
          transactionalProducerProperties(secondBroker.bootstrapServers, "recoverable-producer")
        )
        try
          producer.initTransactions()
          producer.beginTransaction()
          producer.send(ProducerRecord("transaction-events", "committed-after-restart".getBytes(StandardCharsets.UTF_8))).get()
          producer.commitTransaction()
        finally producer.close(Duration.ofSeconds(5))

        val committedConsumer = KafkaConsumer[Array[Byte], Array[Byte]](
          consumerProperties(secondBroker.bootstrapServers, readCommitted = true)
        )
        try
          val partition = TopicPartition("transaction-events", 0)
          committedConsumer.assign(java.util.List.of(partition))
          committedConsumer.seekToBeginning(java.util.List.of(partition))
          assertEquals(
            pollValues(committedConsumer, expected = 2),
            Vector("committed-before-restart", "committed-after-restart")
          )
        finally committedConsumer.close()

        val uncommittedConsumer = KafkaConsumer[Array[Byte], Array[Byte]](
          consumerProperties(secondBroker.bootstrapServers, readCommitted = false)
        )
        try
          val partition = TopicPartition("transaction-events", 0)
          uncommittedConsumer.assign(java.util.List.of(partition))
          uncommittedConsumer.seekToBeginning(java.util.List.of(partition))
          assertEquals(
            pollValues(uncommittedConsumer, expected = 3),
            Vector("committed-before-restart", "aborted-before-restart", "committed-after-restart")
          )
        finally uncommittedConsumer.close()
      finally secondBroker.close()
    finally deleteTree(directory)
  }

  test("Kafka transaction visibility survives compaction and broker restart") {
    val directory = Files.createTempDirectory("cascade-transaction-compaction-e2e")
    val topic = "compacted-transaction-events"
    val committedValue = "committed-" + "c" * 1500
    val abortedValue = "aborted-" + "a" * 1500
    val obsoleteValue = "obsolete-" + "o" * 1500
    val latestValue = "latest-" + "l" * 1500

    def compactingBroker(): KafkaBroker = KafkaBroker(BrokerConfig(
      bindHost = "127.0.0.1",
      port = 0,
      advertisedHost = "127.0.0.1",
      dataDirectory = directory,
      segmentBytes = 1024L,
      flushPolicy = FlushPolicy.Sync,
      storageLifecycle = StorageLifecycleConfig(
        cleanupPolicy = CleanupPolicy.Compact,
        retentionMillis = -1L,
        lifecycleIntervalMillis = 20L
      )
    ))

    try
      val firstBroker = compactingBroker()
      try
        firstBroker.start()
        val admin = Admin.create(adminProperties(firstBroker.bootstrapServers))
        try admin.createTopics(java.util.List.of(new NewTopic(topic, 1, 1.toShort))).all().get()
        finally admin.close(Duration.ofSeconds(5))

        val transactional = KafkaProducer[Array[Byte], Array[Byte]](
          transactionalProducerProperties(firstBroker.bootstrapServers, "compacted-transactional-producer")
        )
        try
          transactional.initTransactions()
          transactional.beginTransaction()
          transactional.send(ProducerRecord(topic, "committed".getBytes, committedValue.getBytes(StandardCharsets.UTF_8))).get()
          transactional.commitTransaction()
          transactional.beginTransaction()
          transactional.send(ProducerRecord(topic, "aborted".getBytes, abortedValue.getBytes(StandardCharsets.UTF_8))).get()
          transactional.abortTransaction()
        finally transactional.close(Duration.ofSeconds(5))

        val ordinary = KafkaProducer[Array[Byte], Array[Byte]](producerProperties(firstBroker.bootstrapServers))
        try
          ordinary.send(ProducerRecord(topic, "ordinary".getBytes, obsoleteValue.getBytes(StandardCharsets.UTF_8))).get()
          ordinary.send(ProducerRecord(topic, "ordinary".getBytes, latestValue.getBytes(StandardCharsets.UTF_8))).get()
        finally ordinary.close(Duration.ofSeconds(5))

        val partitionDirectory = directory.resolve(topic).resolve("partition-0")
        val checkpoint = partitionDirectory.resolve("producer-state.checkpoint")

        def obsoleteBatchRemains: Boolean =
          val paths = Files.list(partitionDirectory)
          try paths.iterator().asScala
            .filter(path => path.getFileName.toString.endsWith(".log"))
            .exists { path =>
              try String(Files.readAllBytes(path), StandardCharsets.ISO_8859_1).contains(obsoleteValue)
              catch case _: NoSuchFileException => false
            }
          finally paths.close()

        val deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos
        while (!Files.exists(checkpoint) || obsoleteBatchRemains) && System.nanoTime() < deadline do Thread.sleep(10L)
        assert(Files.exists(checkpoint), "compaction lifecycle did not checkpoint producer state")
        assert(!obsoleteBatchRemains, "compaction lifecycle did not retire the obsolete keyed batch")
      finally firstBroker.close()

      val recoveredBroker = compactingBroker()
      try
        recoveredBroker.start()
        val partition = TopicPartition(topic, 0)
        val committedConsumer = KafkaConsumer[Array[Byte], Array[Byte]](
          consumerProperties(recoveredBroker.bootstrapServers, readCommitted = true)
        )
        try
          committedConsumer.assign(java.util.List.of(partition))
          committedConsumer.seekToBeginning(java.util.List.of(partition))
          assertEquals(pollValues(committedConsumer, expected = 2), Vector(committedValue, latestValue))
        finally committedConsumer.close()

        val uncommittedConsumer = KafkaConsumer[Array[Byte], Array[Byte]](
          consumerProperties(recoveredBroker.bootstrapServers, readCommitted = false)
        )
        try
          uncommittedConsumer.assign(java.util.List.of(partition))
          uncommittedConsumer.seekToBeginning(java.util.List.of(partition))
          assertEquals(pollValues(uncommittedConsumer, expected = 3), Vector(committedValue, abortedValue, latestValue))
        finally uncommittedConsumer.close()
      finally recoveredBroker.close()
    finally deleteTree(directory)
  }

  test("Kafka 4.3 transaction v2 resets producer sequences across repeated epoch bumps") {
    val directory = Files.createTempDirectory("cascade-transactions-v2-epochs-e2e")
    val broker = testBroker(directory)
    try
      broker.start()
      val topic = "transaction-v2-epochs"
      val admin = Admin.create(adminProperties(broker.bootstrapServers))
      try admin.createTopics(java.util.List.of(new NewTopic(topic, 1, 1.toShort))).all().get()
      finally admin.close(Duration.ofSeconds(5))

      val producer = KafkaProducer[Array[Byte], Array[Byte]](
        transactionalProducerProperties(broker.bootstrapServers, "transaction-v2-epoch-producer")
      )
      try
        producer.initTransactions()
        (0 until 20).foreach { index =>
          producer.beginTransaction()
          producer.send(ProducerRecord(topic, s"value-$index".getBytes(StandardCharsets.UTF_8))).get()
          if index % 2 == 0 then producer.commitTransaction() else producer.abortTransaction()
        }
      finally producer.close(Duration.ofSeconds(5))

      val partition = TopicPartition(topic, 0)
      val committed = KafkaConsumer[Array[Byte], Array[Byte]](
        consumerProperties(broker.bootstrapServers, readCommitted = true)
      )
      try
        committed.assign(java.util.List.of(partition))
        committed.seekToBeginning(java.util.List.of(partition))
        assertEquals(pollValues(committed, expected = 10), (0 until 20 by 2).map(index => s"value-$index").toVector)
      finally committed.close()

      val uncommitted = KafkaConsumer[Array[Byte], Array[Byte]](
        consumerProperties(broker.bootstrapServers, readCommitted = false)
      )
      try
        uncommitted.assign(java.util.List.of(partition))
        uncommitted.seekToBeginning(java.util.List.of(partition))
        assertEquals(pollValues(uncommitted, expected = 20), (0 until 20).map(index => s"value-$index").toVector)
      finally uncommitted.close()
    finally
      broker.close()
      deleteTree(directory)
  }

  test("Kafka transactions gate the last stable offset and atomically commit consumer offsets") {
    val directory = Files.createTempDirectory("cascade-exactly-once-e2e")
    val broker = testBroker(directory)
    try
      broker.start()
      val admin = Admin.create(adminProperties(broker.bootstrapServers))
      try admin.createTopics(java.util.List.of(new NewTopic("transaction-output", 1, 1.toShort))).all().get()
      finally admin.close(Duration.ofSeconds(5))

      val partition = TopicPartition("transaction-output", 0)
      val groupId = "exactly-once-workers"
      val producer = KafkaProducer[Array[Byte], Array[Byte]](
        transactionalProducerProperties(broker.bootstrapServers, "exactly-once-producer")
      )
      try
        producer.initTransactions()
        producer.beginTransaction()
        producer.send(ProducerRecord("transaction-output", "committed".getBytes(StandardCharsets.UTF_8))).get()
        producer.sendOffsetsToTransaction(
          Map(partition -> OffsetAndMetadata(1L)).asJava,
          classicGroupMetadata(groupId)
        )

        val openTransactionReader = KafkaConsumer[Array[Byte], Array[Byte]](
          consumerProperties(broker.bootstrapServers, readCommitted = true)
        )
        try
          openTransactionReader.assign(java.util.List.of(partition))
          openTransactionReader.seekToBeginning(java.util.List.of(partition))
          assertEquals(openTransactionReader.endOffsets(java.util.List.of(partition)).get(partition).longValue(), 0L)
          assert(openTransactionReader.poll(Duration.ofMillis(300)).isEmpty)
        finally openTransactionReader.close()

        producer.commitTransaction()

        val groupConsumer = KafkaConsumer[Array[Byte], Array[Byte]](
          groupConsumerProperties(broker.bootstrapServers, groupId)
        )
        try
          val committed = groupConsumer.committed(java.util.Set.of(partition)).get(partition)
          assertEquals(Option(committed).map(_.offset()), Some(1L))
        finally groupConsumer.close()

        producer.beginTransaction()
        producer.send(ProducerRecord("transaction-output", "aborted".getBytes(StandardCharsets.UTF_8))).get()
        producer.sendOffsetsToTransaction(
          Map(partition -> OffsetAndMetadata(2L)).asJava,
          classicGroupMetadata(groupId)
        )
        producer.abortTransaction()

        val unchangedGroupConsumer = KafkaConsumer[Array[Byte], Array[Byte]](
          groupConsumerProperties(broker.bootstrapServers, groupId)
        )
        try
          val committed = unchangedGroupConsumer.committed(java.util.Set.of(partition)).get(partition)
          assertEquals(Option(committed).map(_.offset()), Some(1L))
        finally unchangedGroupConsumer.close()
      finally producer.close(Duration.ofSeconds(5))

      val committedReader = KafkaConsumer[Array[Byte], Array[Byte]](
        consumerProperties(broker.bootstrapServers, readCommitted = true)
      )
      try
        committedReader.assign(java.util.List.of(partition))
        committedReader.seekToBeginning(java.util.List.of(partition))
        assertEquals(pollValues(committedReader, expected = 1), Vector("committed"))
      finally committedReader.close()

      val uncommittedReader = KafkaConsumer[Array[Byte], Array[Byte]](
        consumerProperties(broker.bootstrapServers)
      )
      try
        uncommittedReader.assign(java.util.List.of(partition))
        uncommittedReader.seekToBeginning(java.util.List.of(partition))
        assertEquals(pollValues(uncommittedReader, expected = 2), Vector("committed", "aborted"))
      finally uncommittedReader.close()
    finally
      broker.close()
      deleteTree(directory)
  }

  test("Kafka Admin describes live transactions and producer sequence state") {
    val directory = Files.createTempDirectory("cascade-delivery-admin-e2e")
    val broker = testBroker(directory)
    try
      broker.start()
      val topic = "delivery-admin-events"
      val transactionalId = "delivery-admin-producer"
      val partition = TopicPartition(topic, 0)
      val admin = Admin.create(adminProperties(broker.bootstrapServers))
      val producer = KafkaProducer[Array[Byte], Array[Byte]](
        transactionalProducerProperties(broker.bootstrapServers, transactionalId)
      )
      try
        admin.createTopics(java.util.List.of(new NewTopic(topic, 1, 1.toShort))).all().get()
        producer.initTransactions()
        producer.beginTransaction()
        producer.send(ProducerRecord(topic, "open".getBytes(StandardCharsets.UTF_8))).get()

        val transaction = admin.describeTransactions(java.util.List.of(transactionalId)).all().get().get(transactionalId)
        assertEquals(transaction.state(), TransactionState.ONGOING)
        assertEquals(transaction.topicPartitions().asScala.toSet, Set(partition))
        assertEquals(transaction.transactionTimeoutMs(), 30_000L)
        assert(transaction.transactionStartTimeMs().isPresent)

        val listed = admin.listTransactions().all().get().asScala.find(_.transactionalId() == transactionalId)
          .getOrElse(fail("active transaction was not listed"))
        assertEquals(listed.state(), TransactionState.ONGOING)
        assertEquals(listed.producerId(), transaction.producerId())

        val producers = admin.describeProducers(java.util.List.of(partition)).all().get().get(partition).activeProducers().asScala
        val state = producers.find(_.producerId() == transaction.producerId()).getOrElse(fail("producer state was not described"))
        assertEquals(state.producerEpoch(), transaction.producerEpoch())
        assertEquals(state.lastSequence(), 0)
        assertEquals(state.currentTransactionStartOffset().getAsLong, 0L)
        producer.abortTransaction()
      finally
        producer.close(Duration.ofSeconds(5))
        admin.close(Duration.ofSeconds(5))
    finally
      broker.close()
      deleteTree(directory)
  }

  private def transactionalProducerProperties(bootstrapServers: String, transactionalId: String): Properties =
    val properties = producerProperties(bootstrapServers)
    properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true")
    properties.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, transactionalId)
    properties.put(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, "30000")
    properties

  @annotation.nowarn("cat=deprecation")
  private def classicGroupMetadata(groupId: String): ConsumerGroupMetadata =
    ConsumerGroupMetadata(groupId, -1, "", java.util.Optional.empty[String]())

  private def adminProperties(bootstrapServers: String): Properties =
    val properties = Properties()
    properties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers)
    properties.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "10000")
    properties.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "5000")
    properties

  private def groupConsumerProperties(
                                       bootstrapServers: String,
                                       groupId: String = "cascade-workers",
                                       maxPollRecords: Int = 500
                                     ): Properties =
    val properties = consumerProperties(bootstrapServers)
    properties.put(ConsumerConfig.GROUP_ID_CONFIG, groupId)
    properties.put("group.protocol", "classic")
    properties.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, "10000")
    properties.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, "1000")
    properties.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, maxPollRecords.toString)
    properties

  private def consumerProperties(bootstrapServers: String, readCommitted: Boolean = false): Properties =
    val properties = Properties()
    properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers)
    properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, classOf[ByteArrayDeserializer].getName)
    properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, classOf[ByteArrayDeserializer].getName)
    properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false")
    properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
    properties.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "10000")
    properties.put(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, "5000")
    properties.put(
      ConsumerConfig.ISOLATION_LEVEL_CONFIG,
      if readCommitted then "read_committed" else "read_uncommitted"
    )
    properties

  private def pollValues(consumer: KafkaConsumer[Array[Byte], Array[Byte]], expected: Int): Vector[String] =
    val values = Vector.newBuilder[String]
    var count = 0
    val deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos
    while count < expected && System.nanoTime() < deadline do
      val records = consumer.poll(Duration.ofMillis(250))
      records.iterator().asScala.foreach { record =>
        values += String(record.value(), StandardCharsets.UTF_8)
        count += 1
      }
    val result = values.result()
    assertEquals(result.size, expected)
    result

  private def awaitAssignment(consumer: KafkaConsumer[Array[Byte], Array[Byte]]): Unit =
    val deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos
    while consumer.assignment().isEmpty && System.nanoTime() < deadline do
      consumer.poll(Duration.ofMillis(250)): Unit
    assert(!consumer.assignment().isEmpty, "the consumer did not receive an assignment")

  private def produceValue(
                            bootstrapServers: String,
                            topic: String,
                            partition: Int,
                            value: String,
                            expectedOffset: Long
                          ): Unit =
    val producer = KafkaProducer[Array[Byte], Array[Byte]](producerProperties(bootstrapServers))
    try
      val metadata = producer.send(
        ProducerRecord[Array[Byte], Array[Byte]](
          topic,
          partition,
          null,
          value.getBytes(StandardCharsets.UTF_8)
        )
      ).get(15, TimeUnit.SECONDS)
      assertEquals(metadata.offset(), expectedOffset)
    finally producer.close(Duration.ofSeconds(5))

  private def producerProperties(bootstrapServers: String): Properties =
    val properties = Properties()
    properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers)
    properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, classOf[ByteArraySerializer].getName)
    properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, classOf[ByteArraySerializer].getName)
    properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "false")
    properties.put(ProducerConfig.ACKS_CONFIG, "all")
    properties.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "10000")
    properties.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "5000")
    properties

  private def awaitInSyncReplicas(
                                   admin: Admin,
                                   topic: String,
                                   partition: Int,
                                   expected: Set[Int]
                                 ): Unit =
    val deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos
    var actual = Set.empty[Int]
    while actual != expected && System.nanoTime() < deadline do
      val description = admin.describeTopics(java.util.List.of(topic)).allTopicNames().get(5, TimeUnit.SECONDS).get(topic)
      actual = description.partitions().asScala
        .find(_.partition() == partition)
        .map(_.isr().asScala.map(_.id()).toSet)
        .getOrElse(Set.empty)
      if actual != expected then Thread.sleep(100L)
    assertEquals(actual, expected)

  private def awaitReplicaMembership(
                                      admin: Admin,
                                      topicPartition: TopicPartition,
                                      expectedReplicas: Set[Int],
                                      expectedInSync: Set[Int]
                                    ): Unit =
    val deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos
    var replicas = Set.empty[Int]
    var inSync = Set.empty[Int]
    while (replicas != expectedReplicas || inSync != expectedInSync) && System.nanoTime() < deadline do
      val description = admin.describeTopics(java.util.List.of(topicPartition.topic()))
        .allTopicNames().get(5, TimeUnit.SECONDS).get(topicPartition.topic())
      description.partitions().asScala.find(_.partition() == topicPartition.partition()).foreach { partition =>
        replicas = partition.replicas().asScala.map(_.id()).toSet
        inSync = partition.isr().asScala.map(_.id()).toSet
      }
      if replicas != expectedReplicas || inSync != expectedInSync then Thread.sleep(100L)
    assertEquals(replicas, expectedReplicas)
    assertEquals(inSync, expectedInSync)

  private def awaitReassignment(admin: Admin, topicPartition: TopicPartition) =
    val deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos
    var result: Option[org.apache.kafka.clients.admin.PartitionReassignment] = None
    while result.isEmpty && System.nanoTime() < deadline do
      result = Option(admin.listPartitionReassignments().reassignments().get(5, TimeUnit.SECONDS).get(topicPartition))
      if result.isEmpty then Thread.sleep(100L)
    result.getOrElse(fail(s"reassignment did not appear for $topicPartition"))

  private def awaitNoReassignment(admin: Admin, topicPartition: TopicPartition): Unit =
    val deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos
    var present = true
    while present && System.nanoTime() < deadline do
      present = admin.listPartitionReassignments().reassignments().get(5, TimeUnit.SECONDS).containsKey(topicPartition)
      if present then Thread.sleep(100L)
    assert(!present, s"reassignment remained visible for $topicPartition")

  private def awaitController(admin: Admin, excludedId: Option[Int] = None): Int =
    val deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos
    var controllerId = -1
    while (controllerId < 0 || excludedId.contains(controllerId)) && System.nanoTime() < deadline do
      try
        val candidate = admin.describeCluster().controller().get(5, TimeUnit.SECONDS)
        controllerId = Option(candidate).map(_.id()).getOrElse(-1)
      catch case _: Throwable => controllerId = -1
      if controllerId < 0 || excludedId.contains(controllerId) then Thread.sleep(100L)
    assert(controllerId >= 0 && !excludedId.contains(controllerId), s"controller election did not complete: $controllerId")
    controllerId

  private def awaitQuorumVoters(admin: Admin, expected: Set[Int]): Unit =
    val deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos
    var actual = Set.empty[Int]
    while actual != expected && System.nanoTime() < deadline do
      actual = admin.describeMetadataQuorum().quorumInfo().get(5, TimeUnit.SECONDS)
        .voters().asScala.map(_.replicaId()).toSet
      if actual != expected then Thread.sleep(100L)
    assertEquals(actual, expected)

  private def controllerTerm(node: ClusterNode): Long =
    val (term, _) = controllerSnapshot(node)
    term

  private def clusterMetadata(node: ClusterNode): cascade.cluster.ClusterMetadata =
    val (_, metadata) = controllerSnapshot(node)
    metadata

  private def controllerSnapshot(node: ClusterNode): (Long, cascade.cluster.ClusterMetadata) =
    val peer = PeerClient()
    try
      val snapshot = peer.call(node, InternalApi.MetadataSnapshot, Array.emptyByteArray, 1000)
      val term = snapshot.readLong()
      snapshot.readInt()
      val metadata = MetadataCodec.decode(snapshot.readByteArray())
      snapshot.ensureFullyRead()
      (term, metadata)
    finally peer.close()

  private def testBroker(directory: java.nio.file.Path): KafkaBroker =
    KafkaBroker(
      BrokerConfig(
        bindHost = "127.0.0.1",
        port = 0,
        advertisedHost = "127.0.0.1",
        dataDirectory = directory
      )
    )

  private def freePorts(count: Int): Vector[Int] =
    val sockets = Vector.fill(count)(ServerSocket(0))
    try sockets.map(_.getLocalPort)
    finally sockets.foreach(_.close())

  private def deleteTree(root: java.nio.file.Path): Unit =
    val paths = Files.walk(root)
    try paths.iterator().asScala.toVector.sortBy(_.getNameCount).reverse.foreach(Files.deleteIfExists)
    finally paths.close()
