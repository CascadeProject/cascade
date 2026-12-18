package cascade.cluster

import cascade.coordinator.{CoordinatorKey, CoordinatorProbe}
import cascade.fault.{FaultCluster, FaultSelector, NetworkImpairment}
import munit.FunSuite
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerRecord}
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.{StringDeserializer, StringSerializer}

import java.time.Duration
import java.util.Properties
import java.util.concurrent.TimeUnit
import scala.jdk.CollectionConverters.*
import scala.util.Using

final class TransactionVisibilityFailoverSuite extends FunSuite:
  override val munitTimeout = scala.concurrent.duration.Duration(90L, "seconds")

  test("read_committed catches up without another write when the partition leader missed EndTxn prepare") {
    Using.resource(FaultCluster(3, peerTimeoutMillis = 1500, heartbeatMillis = 250, electionTimeoutMillis = 5000)) { cluster =>
      cluster.startAll()
      CoordinatorProbe.activate(cluster.bootstrapServers)
      val metadata = CoordinatorProbe.snapshot(CoordinatorProbe.controller(cluster.nodes))._3
      assert(metadata.featureLevels.contains(ClusterFeature.IndependentCoordinator))
      val partition = TopicPartition("coordinator-qualification", 0)
      val leader = metadata.byName(partition.topic()).partitions.head.leaderId
      val (transactionId, owner) = Iterator.from(0).map { index =>
        val key = CoordinatorKey.transaction(s"visibility-$index")
        key.value -> CoordinatorRouting.owner(key.routingKey, cluster.nodes).get.id
      }.find(_._2 != leader).get

      val writer = Properties()
      writer.setProperty("bootstrap.servers", cluster.bootstrapServers)
      writer.setProperty("transactional.id", transactionId)
      writer.setProperty("transaction.timeout.ms", "30000")
      writer.setProperty("enable.metrics.push", "false")
      val reader = Properties()
      reader.setProperty("bootstrap.servers", cluster.bootstrapServers)
      reader.setProperty("isolation.level", "read_committed")
      reader.setProperty("enable.auto.commit", "false")
      reader.setProperty("enable.metrics.push", "false")
      Using.resources(
        KafkaProducer[String, String](writer, StringSerializer(), StringSerializer()),
        KafkaConsumer[String, String](reader, StringDeserializer(), StringDeserializer())
      ) { (producer, consumer) =>
        producer.initTransactions()
        consumer.assign(java.util.List.of(partition))
        consumer.seek(partition, 0L)

        def send(value: String): Long =
          val record = ProducerRecord[String, String](partition.topic(), partition.partition(), "key", value)
          producer.send(record).get(15L, TimeUnit.SECONDS).offset()

        producer.beginTransaction()
        assertEquals(send("aborted"), 0L)
        producer.abortTransaction()
        producer.beginTransaction()
        val expected = Vector.tabulate(4)(index => s"committed-$index").map(value => send(value) -> value)
        // Leave replication and all other quorum links intact. The leader has the
        // data and open ranges but no pending quorum record for this decision.
        val link = FaultSelector(owner, leader, Some(InternalApi.CoordinatorShardPrepare))
        cluster.faults.impair(NetworkImpairment(link, dropEvery = 1))
        try
          producer.commitTransaction()
          assert(cluster.faults.impairmentSnapshots.exists(_.droppedCalls > 0L), "EndTxn did not hit the injected fault")
        finally cluster.faults.heal()

        val deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos
        var observed = Vector.empty[(Long, String)]
        while observed.size < expected.size && System.nanoTime() < deadline do
          observed ++= consumer.poll(Duration.ofMillis(200)).iterator().asScala.map(record => record.offset() -> record.value())
        assertEquals(observed, expected)
        assertEquals(consumer.position(partition), 5L)
      }
    }
  }
