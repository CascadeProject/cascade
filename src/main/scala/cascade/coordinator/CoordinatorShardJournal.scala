package cascade.coordinator

import cascade.protocol.ProtocolException
import cascade.storage.AtomicFileLifecycle

import java.io.IOException
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.{AccessDeniedException, Files, Path, StandardOpenOption}
import java.util.UUID
import java.util.zip.CRC32C
import scala.collection.mutable.ArrayBuffer

final case class CoordinatorShardJournalSnapshot(
                                                  records: Long = 0L,
                                                  bytes: Long = 0L,
                                                  forceNanos: Long = 0L,
                                                  truncatedBytes: Long = 0L,
                                                  compactions: Long = 0L,
                                                  checkpointBytes: Long = 0L,
                                                  reclaimedBytes: Long = 0L,
                                                  directoryForceSupported: Boolean = false
                                                )

/** Forced, checksummed transaction log for one virtual coordinator shard. */
final class CoordinatorShardJournal private(
                                             path: Path,
                                             val shard: Int,
                                             retainEntries: Boolean,
                                             onReplay: (Long, CoordinatorQuorumRecord) => Unit
                                           ) extends AutoCloseable:
  private val target = path.toAbsolutePath.normalize()

  require(CoordinatorShard.valid(shard), "invalid coordinator shard ID")
  private var channel =
    Option(target.getParent).foreach(Files.createDirectories(_))
    openChannel(target)
  private var recovered = Option.when(retainEntries)(ArrayBuffer.empty[CoordinatorQuorumRecord])
  private var statistics = CoordinatorShardJournalSnapshot()
  private var appendPosition =
    try recover(onReplay)
    catch
      case error: Throwable =>
        try channel.close()
        catch case failure: Throwable => error.addSuppressed(failure)
        throw error

  def this(path: Path, shard: Int) = this(path, shard, true, (_, _) => ())

  def entries: Vector[CoordinatorQuorumRecord] = synchronized(recovered.fold(Vector.empty[CoordinatorQuorumRecord])(_.toVector))

  def snapshot: CoordinatorShardJournalSnapshot = synchronized(statistics.copy(bytes = appendPosition))

  def append(record: CoordinatorQuorumRecord): Unit = synchronized {
    record.delta.foreach { delta =>
      if !delta.updates.exists(_.id == shard) then
        throw IllegalArgumentException(s"prepare does not update coordinator shard $shard")
    }
    val bytes = frame(record)
    channel.position(appendPosition)
    writeFully(channel, ByteBuffer.wrap(bytes))
    val started = System.nanoTime()
    channel.force(true)
    val forced = math.max(0L, System.nanoTime() - started)
    appendPosition = Math.addExact(appendPosition, bytes.length.toLong)
    recovered.foreach(_ += record)
    statistics = statistics.copy(records = statistics.records + 1L, forceNanos = statistics.forceNanos + forced)
  }

  private def writeFully(output: FileChannel, buffer: ByteBuffer): Unit =
    while buffer.hasRemaining do
      if output.write(buffer) <= 0 then throw ProtocolException("coordinator shard journal made no append progress")

  private def frame(record: CoordinatorQuorumRecord): Array[Byte] =
    val payload = CoordinatorQuorumRecordCodec.encode(record)
    val checksum = CRC32C()
    checksum.update(payload, 0, payload.length)
    ByteBuffer.allocate(payload.length + 8)
      .putInt(payload.length)
      .put(payload)
      .putInt(checksum.getValue.toInt)
      .array()

  /** Atomically replaces history with a checkpoint plus unresolved transaction records. */
  def replace(records: Vector[CoordinatorQuorumRecord]): Unit = synchronized {
    require(records.nonEmpty, "a compacted coordinator journal must retain a checkpoint")
    records.foreach(validate)
    val temporary = target.resolveSibling(s"${target.getFileName}.${UUID.randomUUID()}.checkpoint")
    val bytes = records.map(frame)
    val previousSize = appendPosition
    var published = false
    try
      val output = FileChannel.open(temporary, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)
      val started = System.nanoTime()
      try
        bytes.foreach(value => writeFully(output, ByteBuffer.wrap(value)))
        output.force(true)
      finally output.close()
      val forced = math.max(0L, System.nanoTime() - started)
      channel.force(false)
      channel.close()
      AtomicFileLifecycle.replace(temporary, target)
      channel = openChannel(target)
      val directoryForced = forceDirectory(target.getParent)
      appendPosition = bytes.map(_.length.toLong).sum
      recovered.foreach { buffer =>
        buffer.clear()
        buffer ++= records
      }
      statistics = statistics.copy(
        records = statistics.records + records.size,
        forceNanos = statistics.forceNanos + forced,
        compactions = statistics.compactions + 1L,
        checkpointBytes = statistics.checkpointBytes + appendPosition,
        reclaimedBytes = statistics.reclaimedBytes + math.max(0L, previousSize - appendPosition),
        directoryForceSupported = directoryForced
      )
      published = true
    finally
      if !channel.isOpen then channel = openChannel(target)
      if !published then Files.deleteIfExists(temporary): Unit
  }

  private def validate(record: CoordinatorQuorumRecord): Unit =
    record.delta.foreach { delta =>
      if !delta.updates.exists(_.id == shard) then
        throw IllegalArgumentException(s"prepare does not update coordinator shard $shard")
    }
    record.checkpoint.foreach { checkpoint =>
      if checkpoint.shard != shard then throw IllegalArgumentException(s"checkpoint belongs to shard ${checkpoint.shard}")
    }

  private def openChannel(path: Path): FileChannel =
    FileChannel.open(path, StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE)

  private def forceDirectory(path: Path): Boolean =
    try
      val directory = FileChannel.open(path, StandardOpenOption.READ)
      try directory.force(true)
      finally directory.close()
      true
    catch
      case _: AccessDeniedException if System.getProperty("os.name").startsWith("Windows") => false
      case _: UnsupportedOperationException => false
      case _: IOException => false

  override def close(): Unit = synchronized(channel.close())

  /** The store owns the live image after replay; never keep a second history of forced payloads. */
  private[coordinator] def releaseReplay(): Unit = synchronized {
    recovered = None
  }

  private def recover(consume: (Long, CoordinatorQuorumRecord) => Unit): Long =
    val size = channel.size()
    var position = 0L
    while position < size do
      readFrame(position, size) match
        case None => return truncateTail(position, size)
        case Some((record, next)) =>
          recovered.foreach(_ += record)
          consume(position, record)
          position = next
    position

  private def truncateTail(position: Long, size: Long): Long =
    channel.truncate(position)
    channel.force(true)
    statistics = statistics.copy(truncatedBytes = statistics.truncatedBytes + math.max(0L, size - position))
    position

  private def readFrame(position: Long, size: Long): Option[(CoordinatorQuorumRecord, Long)] =
    if position < 0 || size - position < 8L then return None
    channel.position(position)
    val word = ByteBuffer.allocate(4)
    if !readFully(word) then return None
    val length = word.flip().getInt()
    if length <= 0 || length > CoordinatorQuorumRecordCodec.MaximumBytes || size - position < length.toLong + 8L then
      return None
    val payload = ByteBuffer.allocate(length)
    if !readFully(payload) || !readFully(word.clear()) then return None
    val bytes = payload.array()
    val checksum = CRC32C()
    checksum.update(bytes, 0, bytes.length)
    if checksum.getValue.toInt != word.flip().getInt() then return None
    val record = CoordinatorQuorumRecordCodec.decode(bytes)
    if record.delta.exists(!_.updates.exists(_.id == shard)) then
      throw ProtocolException(s"coordinator shard $shard journal contains a foreign prepare")
    if record.checkpoint.exists(_.shard != shard) then
      throw ProtocolException(s"coordinator shard $shard journal contains a foreign checkpoint")
    Some(record -> (position + length + 8L))

  private def readFully(buffer: ByteBuffer): Boolean =
    while buffer.hasRemaining do
      val count = channel.read(buffer)
      if count < 0 then return false
      if count == 0 then throw ProtocolException("coordinator shard journal made no read progress")
    true

  /** Only the initial scan may repair a torn tail. An indexed reread must fail closed. */
  private[coordinator] def replayDelta(position: Long, id: CoordinatorTransactionId): CoordinatorDelta = synchronized {
    readFrame(position, appendPosition).map(_._1).filter(_.transactionId == id).flatMap(_.delta)
      .getOrElse(throw ProtocolException(s"invalid indexed coordinator delta at $position in shard $shard"))
  }

object CoordinatorShardJournal:
  def path(directory: Path, shard: Int): Path =
    require(CoordinatorShard.valid(shard), "invalid coordinator shard ID")
    directory.resolve(f"shard-$shard%03d.log")

  private[coordinator] def scan(path: Path, shard: Int)(
    consume: (Long, CoordinatorQuorumRecord) => Unit
  ): CoordinatorShardJournal = new CoordinatorShardJournal(path, shard, false, consume)
