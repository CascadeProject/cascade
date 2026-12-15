package cascade.cluster

import cascade.protocol.{ByteCursor, ByteWriter, ProtocolException}
import cascade.storage.AtomicFileLifecycle
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.StandardOpenOption
import java.nio.file.{Files, Path}
import java.util.zip.CRC32C
import scala.util.control.NonFatal

object MetadataStore:
  private[cascade] val MaximumImageBytes = 64 * 1024 * 1024

  private[cascade] def validateImageLength(length: Long): Unit =
    if length <= 0L || length > MaximumImageBytes then
      throw ProtocolException("metadata journal frame exceeds the supported size")

  /** Compute the exact coordinator-only frame payload without copying the two potentially large states. */
  private[cascade] def coordinatorImageBytes(image: CoordinatorMetadata): Long =
    val envelope = ClusterMetadata.Empty.copy(coordinator = image)
    val header = envelope.copy(coordinator = image.copy(groupState = Vector.empty, deliveryState = Vector.empty))
    // Clearing the states can reduce the minimum format, so preserve the original format explicitly.
    MetadataCodec.encode(header, MetadataCodec.minimumRequiredFormat(envelope)).length.toLong +
      image.groupState.length + image.deliveryState.length

/** Forced atomic journal of full checkpoints and exact-base coordinator deltas. */
final class MetadataStore(path: Path, compactionBytes: Long = Long.MaxValue) extends AutoCloseable:
  import MetadataStore.MaximumImageBytes

  require(compactionBytes >= 1024L, "metadata compaction threshold must be at least 1 KiB")
  Option(path.getParent).foreach(directory => Files.createDirectories(directory): Unit)
  Option(path.getParent).foreach(AtomicFileLifecycle.recoverReplacements)
  private var channel = openChannel()
  @volatile private var closed = false
  @volatile private var failure: Throwable = null
  private var appendPosition = 0L
  private var checkpointBytes = 0L
  private var checkpointObjectBytes = 0L
  private var shardObjects = Option.empty[ShardObjectStore]
  private def objects: ShardObjectStore = shardObjects match
    case Some(value) => value
    case None =>
      val value = ShardObjectStore(ShardObjectStore.pathFor(path))
      shardObjects = Some(value)
      value
  private var statistics = MetadataJournalSnapshot.Empty
  private var current =
    try recover()
    catch
      case error: Throwable =>
        channel.close()
        throw error

  def metadata: ClusterMetadata = synchronized(current)
  def isHealthy: Boolean = !closed && failure == null

  def commit(next: ClusterMetadata): Unit = synchronized {
    ensureOpen()
    try
      if next.version > current.version then
        val prepared = Option.when(ShardMetadataRecord.enabled(next))(ShardMetadataRecord.prepare(current, next, objects))
        val payload = prepared.map(_.bytes).getOrElse(
          MetadataDelta.between(current, next).map(MetadataDeltaCodec.encode).getOrElse(MetadataCodec.encode(next)))
        val frame = encodeFrame(payload)
        writeFully(ByteBuffer.wrap(frame), appendPosition)
        channel.force(false)
        appendPosition += frame.length
        statistics =
          if prepared.exists(_.isDelta) || MetadataDeltaCodec.isDelta(payload) then statistics.copy(deltaRecords = statistics.deltaRecords + 1L, deltaBytes = statistics.deltaBytes + frame.length)
          else statistics.copy(fullRecords = statistics.fullRecords + 1L, fullBytes = statistics.fullBytes + frame.length)
        current = next
        val objectReplayBytes = shardObjects.map(_.snapshot.liveBytes - checkpointObjectBytes).getOrElse(0L)
        if appendPosition - checkpointBytes + math.max(0L, objectReplayBytes) >= compactionBytes then compactCurrent()
    catch
      case NonFatal(error) =>
        // Publication may already be durable. Never let a retry reuse its position with different state.
        failure = error
        throw error
  }

  def journalSize: Long = synchronized(channel.size())

  def snapshot: MetadataJournalSnapshot = synchronized(statistics.copy(journalBytes = appendPosition))

  def objectSnapshot: ShardObjectSnapshot = synchronized(shardObjects.map(_.snapshot).getOrElse(ShardObjectSnapshot()))

  override def close(): Unit = synchronized {
    if !closed then
      closed = true
      AtomicFileLifecycle.forceAndClose(channel)
  }

  private def recover(): ClusterMetadata =
    val fileSize = channel.size()
    var position = 0L
    var latest = ClusterMetadata.Empty
    var scanning = true
    while position < fileSize && scanning do
      if fileSize - position < 4L then scanning = false
      else
        val lengthBytes = new Array[Byte](4)
        readFully(ByteBuffer.wrap(lengthBytes), position)
        val length = ByteCursor(lengthBytes).readInt()
        val frameSize = 4L + length.toLong + 4L
        if length <= 0 || length > MaximumImageBytes || position + frameSize > fileSize then scanning = false
        else
          val payload = new Array[Byte](length)
          readFully(ByteBuffer.wrap(payload), position + 4L)
          val checksumBytes = new Array[Byte](4)
          readFully(ByteBuffer.wrap(checksumBytes), position + 4L + length)
          val expected = ByteCursor(checksumBytes).readInt()
          val checksum = CRC32C()
          checksum.update(payload, 0, payload.length)
          if checksum.getValue.toInt != expected then scanning = false
          else
            val shardRecord = Option.when(ShardMetadataRecord.isRecord(payload))(ShardMetadataRecord.replay(payload, latest, objects))
            val decoded =
              if shardRecord.nonEmpty then shardRecord.get.metadata
              else if MetadataDeltaCodec.isDelta(payload) then
                MetadataDeltaCodec.decode(payload).applyTo(latest)
                  .fold(message => throw ProtocolException(s"invalid metadata delta at $position: $message"), identity)
              else MetadataCodec.decode(payload)
            if decoded.version <= latest.version then
              throw ProtocolException(s"non-monotonic metadata version ${decoded.version} at $position")
            latest = decoded
            if position == 0L then
              checkpointBytes = frameSize
              checkpointObjectBytes = shardRecord.map(_.references.iterator.map(_.length.toLong).sum).getOrElse(0L)
            position += frameSize
    if position < fileSize then
      channel.truncate(position)
      channel.force(true)
    appendPosition = position
    latest

  private def ensureOpen(): Unit =
    if closed then throw IllegalStateException("metadata store is closed")
    if failure != null then throw IllegalStateException("metadata store failed; restart and recover before writing", failure)

  private def writeFully(buffer: ByteBuffer, start: Long): Unit =
    var position = start
    while buffer.hasRemaining do
      val written = channel.write(buffer, position)
      if written <= 0 then throw ProtocolException("metadata journal made no append progress")
      position += written

  private def writeFully(target: FileChannel, buffer: ByteBuffer, start: Long): Unit =
    var position = start
    while buffer.hasRemaining do
      val written = target.write(buffer, position)
      if written <= 0 then throw ProtocolException("metadata compaction made no write progress")
      position += written

  private def readFully(buffer: ByteBuffer, start: Long): Unit =
    var position = start
    while buffer.hasRemaining do
      val read = channel.read(buffer, position)
      if read < 0 then throw ProtocolException("unexpected end of metadata journal")
      if read == 0 then throw ProtocolException("metadata journal made no read progress")
      position += read

  private def compactCurrent(): Unit =
    val prepared = Option.when(ShardMetadataRecord.enabled(current))(ShardMetadataRecord.checkpoint(current, objects))
    val frame = encodeFrame(prepared.map(_.bytes).getOrElse(MetadataCodec.encode(current)))
    val temporary = path.resolveSibling(path.getFileName.toString + ".cleaned")
    Files.deleteIfExists(temporary): Unit
    val output = FileChannel.open(temporary, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)
    try
      writeFully(output, ByteBuffer.wrap(frame), 0L)
      output.force(true)
    finally output.close()
    channel.force(false)
    channel.close()
    AtomicFileLifecycle.replace(temporary, path)
    channel = openChannel()
    val checkpointEntryForced = ShardObjectStore.forceDirectory(path.toAbsolutePath.getParent)
    appendPosition = frame.length
    checkpointBytes = frame.length
    statistics = statistics.copy(checkpointBytes = statistics.checkpointBytes + frame.length)
    // Without a durable rename, old journal frames might return after host power loss.
    // Retain their objects on filesystems where directory forcing is unavailable.
    if checkpointEntryForced then prepared.foreach(value => objects.retain(value.references))
    checkpointObjectBytes = shardObjects.map(_.snapshot.liveBytes).getOrElse(0L)

  private def encodeFrame(payload: Array[Byte]): Array[Byte] =
    MetadataStore.validateImageLength(payload.length)
    val checksum = CRC32C()
    checksum.update(payload, 0, payload.length)
    ByteWriter(payload.length + 8)
      .writeInt(payload.length)
      .writeBytes(payload)
      .writeInt(checksum.getValue.toInt)
      .result()

  private def openChannel(): FileChannel =
    FileChannel.open(path, StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE)
