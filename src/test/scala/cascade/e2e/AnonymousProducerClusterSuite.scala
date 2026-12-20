package cascade.e2e

import cascade.TestRecordBatch
import cascade.cluster.ClusterNode
import cascade.coordinator.CoordinatorProbe
import cascade.fault.FaultCluster
import cascade.protocol.{ApiKey, ByteCursor, ByteWriter, Errors}
import munit.FunSuite
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerRecord}
import org.apache.kafka.common.serialization.ByteArraySerializer

import java.io.{DataInputStream, DataOutputStream}
import java.net.Socket
import java.util.Properties
import java.util.concurrent.TimeUnit

final class AnonymousProducerClusterSuite extends FunSuite:
  private def exchange(node: ClusterNode, request: Array[Byte]): ByteCursor =
    val socket = Socket(node.host, node.port)
    socket.setSoTimeout(5000)
    try
      val output = DataOutputStream(socket.getOutputStream)
      output.writeInt(request.length)
      output.write(request)
      output.flush()
      val input = DataInputStream(socket.getInputStream)
      ByteCursor(input.readNBytes(input.readInt()))
    finally socket.close()

  private def allocate(node: ClusterNode): (Short, Long) =
    val request = ByteWriter().writeShort(22).writeShort(1).writeInt(1).writeNullableString(Some("allocator-test"))
      .writeNullableString(None).writeInt(30000).result()
    val response = exchange(node, request)
    assertEquals(response.readInt(), 1)
    response.readInt()
    val result = response.readShort() -> response.readLong()
    response.readShort()
    response.ensureFullyRead()
    result

  private def produce(node: ClusterNode, records: Array[Byte]): (Short, Long) =
    val request = ByteWriter().writeShort(ApiKey.Produce).writeShort(3).writeInt(2)
      .writeNullableString(Some("fencing-test")).writeNullableString(None).writeShort(-1).writeInt(5000)
      .writeInt(1).writeString("coordinator-qualification").writeInt(1).writeInt(0)
      .writeNullableBytes(Some(records)).result()
    val response = exchange(node, request)
    assertEquals(response.readInt(), 2)
    assertEquals(response.readInt(), 1)
    assertEquals(response.readString(), "coordinator-qualification")
    assertEquals(response.readInt(), 1)
    assertEquals(response.readInt(), 0)
    val result = response.readShort() -> response.readLong()
    response.readLong()
    response.readInt()
    response.ensureFullyRead()
    result

  private def readErrors(node: ClusterNode): Vector[Short] =
    val topic = "coordinator-qualification"
    def request(api: Short, version: Short): ByteWriter =
      ByteWriter().writeShort(api).writeShort(version).writeInt(3).writeNullableString(Some("route-test"))
    val fetch = request(ApiKey.Fetch, 6).writeInt(-1).writeInt(100).writeInt(1).writeInt(1024).writeByte(0)
      .writeInt(1).writeString(topic).writeInt(1).writeInt(0).writeLong(0L).writeLong(0L).writeInt(1024)
    val offsets = request(ApiKey.ListOffsets, 2).writeInt(-1).writeByte(0)
      .writeInt(1).writeString(topic).writeInt(1).writeInt(0).writeLong(-1L)
    val describe = request(ApiKey.DescribeProducers, 0).writeEmptyTaggedFields()
      .writeUnsignedVarInt(2).writeCompactString(topic).writeUnsignedVarInt(2).writeInt(0)
      .writeEmptyTaggedFields().writeEmptyTaggedFields()
    Vector(fetch, offsets, describe).map { message =>
      val response = exchange(node, message.result())
      val flexible = message eq describe
      assertEquals(response.readInt(), 3)
      if flexible then response.skipTaggedFields()
      response.readInt() // throttle
      if flexible then
        assertEquals(response.readUnsignedVarInt(), 2)
        assertEquals(response.readCompactString(), topic)
        assertEquals(response.readUnsignedVarInt(), 2)
      else
        assertEquals(response.readInt(), 1)
        assertEquals(response.readString(), topic)
        assertEquals(response.readInt(), 1)
      assertEquals(response.readInt(), 0)
      response.readShort()
    }

  private def isolateLeader(cluster: FaultCluster, leader: ClusterNode): Unit =
    cluster.faults.partition(Set(leader.id), cluster.runningNodeIds - leader.id)
    val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10L)
    while !cluster.broker(leader.id).metricsSnapshot.brokerFenced && System.nanoTime() < deadline do Thread.sleep(25L)
    assert(cluster.broker(leader.id).metricsSnapshot.brokerFenced)

  test("a fenced leader redirects fresh writes and duplicate retries before sequence validation") {
    val cluster = FaultCluster(3)
    try
      cluster.startAll()
      CoordinatorProbe.activate(cluster.bootstrapServers)
      val metadata = CoordinatorProbe.snapshot(CoordinatorProbe.controller(cluster.nodes))._3
      val leader = cluster.nodes.find(_.id == metadata.byName("coordinator-qualification").partitions.head.leaderId).get
      val (error, id) = allocate(leader)
      assertEquals(error, Errors.None)
      val first = TestRecordBatch.producer(id, 0, 0)
      assertEquals(produce(leader, first), Errors.None -> 0L)
      assertEquals(produce(leader, first), Errors.None -> 0L)
      isolateLeader(cluster, leader)
      val writes = Vector(TestRecordBatch.single(), TestRecordBatch.producer(id, 0, 1), first,
        TestRecordBatch.producer(id, 0, 3))
      assertEquals(writes.map(produce(leader, _)), Vector.fill(writes.size)(Errors.NotLeaderOrFollower -> -1L))
      assertEquals(readErrors(leader), Vector.fill(3)(Errors.NotLeaderOrFollower))
    finally cluster.close()
  }

  test("each broker allocates unique anonymous IDs and quorum loss returns a safe retry error") {
    val cluster = FaultCluster(3)
    try
      cluster.startAll()
      CoordinatorProbe.activate(cluster.bootstrapServers)
      val ids = cluster.nodes.flatMap { node =>
        (1 to 3).map { _ =>
          val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10L)
          var result = allocate(node)
          while result._1 == Errors.CoordinatorLoadInProgress && System.nanoTime() < deadline do
            Thread.sleep(25L)
            result = allocate(node)
          assertEquals(result._1, Errors.None)
          result._2
        }
      }
      assertEquals(ids.distinct.size, 9)
      val controller = CoordinatorProbe.controller(cluster.nodes)
      cluster.faults.partition(Set(controller.id), cluster.nodes.map(_.id).toSet - controller.id)
      val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10L)
      while !cluster.broker(controller.id).metricsSnapshot.brokerFenced && System.nanoTime() < deadline do Thread.sleep(25L)
      assertEquals(allocate(controller), Errors.CoordinatorLoadInProgress -> -1L)
    finally cluster.close()
  }

  test("Kafka idempotent producers bootstrap from every broker") {
    val cluster = FaultCluster(3)
    try
      cluster.startAll()
      CoordinatorProbe.activate(cluster.bootstrapServers)
      cluster.nodes.zipWithIndex.foreach { case (node, index) =>
        val properties = Properties()
        properties.setProperty("bootstrap.servers", s"${node.host}:${node.port}")
        properties.setProperty("key.serializer", classOf[ByteArraySerializer].getName)
        properties.setProperty("value.serializer", classOf[ByteArraySerializer].getName)
        properties.setProperty("enable.idempotence", "true")
        properties.setProperty("acks", "all")
        properties.setProperty("request.timeout.ms", "5000")
        properties.setProperty("delivery.timeout.ms", "20000")
        val producer = KafkaProducer[Array[Byte], Array[Byte]](properties)
        try
          val result = producer.send(ProducerRecord("coordinator-qualification", 0, null, Array(index.toByte))).get(25L, TimeUnit.SECONDS)
          assertEquals(result.offset(), index.toLong)
        finally producer.close(java.time.Duration.ofSeconds(5L))
      }
    finally cluster.close()
  }
