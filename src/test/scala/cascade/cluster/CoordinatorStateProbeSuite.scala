package cascade.cluster

import cascade.coordinator.{CoordinatorProbe, CoordinatorShard}
import cascade.fault.FaultCluster
import cascade.protocol.{ByteCursor, ByteWriter, Errors, ProtocolException}
import munit.FunSuite

import scala.util.Using

final class CoordinatorStateProbeSuite extends FunSuite:
  private val peer = ClusterNode(2, "127.0.0.1", 9093)
  private val local = CoordinatorMetadata.Empty.copy(version = 10L, shardVersions = Vector.fill(CoordinatorShard.Count)(2L))
  private val newerShard = local.copy(version = 9L, shardVersions = local.shardVersions.updated(CoordinatorShard.Allocator, 3L))

  test("a current peer answers an empty v1 query with its term and shard vector and preserves v0") {
    Using.resource(FaultCluster(3, peerTimeoutMillis = 1500, electionTimeoutMillis = 5000)) { cluster =>
      cluster.startAll()
      CoordinatorProbe.activate(cluster.bootstrapServers)
      val node = CoordinatorProbe.controller(cluster.nodes)
      val term = CoordinatorProbe.snapshot(node)._1
      Using.resource(PeerClient()) { client =>
        val summary = client.coordinatorStateProbe(node, 3000)
        assertEquals(summary.readShort(), Errors.None)
        assertEquals(summary.readInt(), -1)
        assertEquals(summary.readLong(), term)
        val versions = Vector.fill(CoordinatorShard.Count)(summary.readLong())
        summary.ensureFullyRead()
        val full = client.call(node, InternalApi.CoordinatorStateQuery, Array.emptyByteArray, 3000)
        assertEquals(full.readShort(), Errors.None)
        val metadata = MetadataCodec.decode(full.readByteArray()).coordinator
        full.ensureFullyRead()
        assertEquals(versions, Vector.tabulate(CoordinatorShard.Count)(metadata.shardVersion))
        assertEquals(CoordinatorStateProbe.query(client, node, metadata, term, 3000), CoordinatorMetadata.Empty)
      }
    }
  }

  test("equal and older shard vectors count as responses without downloading an image") {
    for remote <- Vector(local, CoordinatorMetadata.Empty) do
      val client = ProbeTransport(CoordinatorStateProbe.encode(remote, Errors.None, 1, 6L))
      assertEquals(CoordinatorStateProbe.query(client, peer, local, 6L, 3000), CoordinatorMetadata.Empty)
      assertEquals(client.downloads, 0)
  }

  test("a future controller term cannot contribute to a quorum even without a newer shard") {
    for remote <- Vector(local, newerShard) do
      val client = ProbeTransport(CoordinatorStateProbe.encode(remote, Errors.None, 1, 7L))
      intercept[ProtocolException](CoordinatorStateProbe.query(client, peer, local, 6L, 3000))
      assertEquals(client.downloads, 0)
  }

  test("one higher shard requests the full image even with a lower overall image version") {
    val client = ProbeTransport(CoordinatorStateProbe.encode(newerShard, Errors.None, 1, 5L))
    assertEquals(CoordinatorStateProbe.query(client, peer, local, 6L, 3000), newerShard)
    assertEquals(client.downloads, 1)
  }

  test("old peers that ignore v1 supply their full image without a second round trip") {
    val client = ProbeTransport(CoordinatorStateProbe.encode(newerShard, Errors.None, 0, 6L))
    assertEquals(CoordinatorStateProbe.query(client, peer, local, 6L, 3000), newerShard)
    assertEquals(client.downloads, 0)
  }

  test("truncated, trailing, negative and unsupported probe responses never count toward a quorum") {
    val valid = CoordinatorStateProbe.encode(newerShard, Errors.None, 1, 6L)
    val invalid = ByteWriter().writeShort(Errors.None).writeInt(-1).writeLong(6L).writeLong(-1L).result() ++ valid.drop(22)
    for bytes <- Vector(valid.dropRight(1), valid :+ 0.toByte, invalid,
      CoordinatorStateProbe.encode(newerShard, Errors.None, 1, -1L),
      CoordinatorStateProbe.encode(newerShard, Errors.UnsupportedVersion, 1, 6L)) do
      val client = ProbeTransport(bytes)
      intercept[ProtocolException](CoordinatorStateProbe.query(client, peer, local, 6L, 3000))
      assertEquals(client.downloads, 0)
  }

  test("legacy responses and v1 follow-up downloads reject oversized frames before copying the image") {
    val oversized = ByteWriter().writeShort(Errors.None).writeInt(MetadataStore.MaximumImageBytes + 1).result()
    val summary = CoordinatorStateProbe.encode(newerShard, Errors.None, 1, 6L)
    for probe <- Vector(oversized, summary) do
      val client = ProbeTransport(probe, oversized)
      val error = intercept[ProtocolException](CoordinatorStateProbe.query(client, peer, local, 6L, 3000))
      assert(error.getMessage.contains("metadata journal frame"))
  }

  test("repair preflight includes both payloads and their exact envelope in the durable limit") {
    val payload = Vector[Byte](1, 2, 3)
    for base <- Vector(CoordinatorMetadata.Empty, newerShard) do
      val image = base.copy(groupState = payload, deliveryState = payload)
      val expected = MetadataCodec.encode(ClusterMetadata.Empty.copy(version = 1L, coordinator = image)).length
      assertEquals(MetadataStore.coordinatorImageBytes(image), expected.toLong)
    MetadataStore.validateImageLength(MetadataStore.MaximumImageBytes.toLong)
    intercept[ProtocolException](MetadataStore.validateImageLength(MetadataStore.MaximumImageBytes.toLong + 1L))
    intercept[ProtocolException](MetadataStore.validateImageLength(Int.MaxValue.toLong + 1L))
  }

  private final class ProbeTransport(
                                      probeResponse: Array[Byte],
                                      fullResponse: Array[Byte] = CoordinatorStateProbe.encode(newerShard, Errors.None, 0, 6L)
                                    ) extends PeerTransport:
    var downloads = 0

    override def coordinatorStateProbe(node: ClusterNode, timeoutMillis: Int): ByteCursor = ByteCursor(probeResponse)

    override def call(node: ClusterNode, apiKey: Short, payload: Array[Byte], timeoutMillis: Int): ByteCursor =
      assertEquals(apiKey, InternalApi.CoordinatorStateQuery)
      assertEquals(payload.length, 0)
      downloads += 1
      ByteCursor(fullResponse)

    override def close(): Unit = ()
