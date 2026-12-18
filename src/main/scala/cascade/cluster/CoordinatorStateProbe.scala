package cascade.cluster

import cascade.coordinator.CoordinatorShard
import cascade.protocol.{ByteCursor, ByteWriter, Errors, ProtocolException}

/** A negative length distinguishes the fixed v1 term and vector from the v0 length-prefixed image.
 * Both requests are empty: an older broker ignores the version and returns its normal image.
 */
private[cluster] object CoordinatorStateProbe:
  private val VersionsOnly = -1

  def encode(metadata: CoordinatorMetadata, error: Short, apiVersion: Short, currentTerm: Long): Array[Byte] =
    if apiVersion == 1 then
      val writer = ByteWriter(14 + CoordinatorShard.Count * 8).writeShort(error).writeInt(VersionsOnly).writeLong(currentTerm)
      (0 until CoordinatorShard.Count).foreach { shard =>
        writer.writeLong(metadata.shardVersion(shard)): Unit
      }
      writer.result()
    else
      ByteWriter().writeShort(error)
        .writeByteArray(MetadataCodec.encode(ClusterMetadata.Empty.copy(coordinator = metadata)))
        .result()

  def query(client: PeerTransport, peer: ClusterNode, local: CoordinatorMetadata, localTerm: Long, timeout: Int): CoordinatorMetadata =
    val response = client.coordinatorStateProbe(peer, timeout)
    checkStatus(response)
    val length = response.readInt()
    if length != VersionsOnly then readImage(response, length)
    else
      val remoteTerm = response.readLong()
      if remoteTerm < 0L || remoteTerm > localTerm then
        throw ProtocolException(s"invalid coordinator state probe term $remoteTerm for local term $localTerm")
      var behind = false
      var shard = 0
      while shard < CoordinatorShard.Count do
        val version = response.readLong()
        if version < 0 then throw ProtocolException("negative coordinator shard version")
        if version > local.shardVersion(shard) then behind = true
        shard += 1
      response.ensureFullyRead()
      // An empty image is the neutral contribution from a responding peer with no newer shards.
      if !behind then CoordinatorMetadata.Empty
      else
        val full = client.call(peer, InternalApi.CoordinatorStateQuery, Array.emptyByteArray, timeout)
        checkStatus(full)
        readImage(full, full.readInt())

  private def readImage(response: ByteCursor, length: Int): CoordinatorMetadata =
    MetadataStore.validateImageLength(length)
    val image = MetadataCodec.decode(response.readBytes(length)).coordinator
    response.ensureFullyRead()
    image

  private def checkStatus(response: ByteCursor): Unit =
    val error = response.readShort()
    if error != Errors.None then throw ProtocolException(s"coordinator state query failed: $error")
