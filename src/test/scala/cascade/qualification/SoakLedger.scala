package cascade.qualification

import java.io.{BufferedInputStream, BufferedOutputStream, DataInputStream, DataOutputStream}
import java.nio.ByteBuffer
import java.nio.file.{Files, Path, StandardOpenOption}
import java.util.zip.{CRC32C, CheckedInputStream, CheckedOutputStream}
import scala.util.control.NonFatal

/** Only actual producer acknowledgements are stored. Transaction markers and
  * aborted batches can leave gaps, so offsets cannot be derived from sequence.
  * The payload, however, is a deterministic function of tenant and sequence.
  */
private[qualification] object SoakLedger:
  def payload(tenant: Int, sequence: Long, bytes: Int): Array[Byte] =
    val value = new Array[Byte](bytes)
    ByteBuffer.wrap(value).putInt(tenant).putLong(sequence)
    var index = 12
    while index < value.length do
      value(index) = ((tenant * 31L + sequence * 17L + index) & 0xff).toByte
      index += 1
    value

  final case class Snapshot(path: Path, tenant: Int, bytes: Int, count: Long, checksum: Long):
    def replay(): Reader =
      if Files.size(path) != Math.multiplyExact(count, 8L) then
        throw IllegalStateException(s"tenant $tenant offset ledger length mismatch")
      val reader = new Reader(path, tenant, bytes)
      reader.expect(count, checksum)
      reader

  final class Reader(path: Path, tenant: Int, bytes: Int) extends AutoCloseable:
    private val checksum = new CRC32C()
    private val input = new DataInputStream(new BufferedInputStream(new CheckedInputStream(Files.newInputStream(path), checksum)))
    private var limit = 0L
    private var expectedChecksum = 0L
    private var cursor = 0L

    def verified: Long = cursor

    def expect(count: Long, crc: Long): Unit =
      limit = count
      expectedChecksum = crc

    def verify(offset: Long, value: Array[Byte]): Unit =
      if cursor >= limit then throw IllegalStateException(s"tenant $tenant unexpected extra record at offset $offset")
      val expected = input.readLong()
      if offset != expected || !java.util.Arrays.equals(value, payload(tenant, cursor, bytes)) then
        throw IllegalStateException(s"tenant $tenant mismatch at index $cursor: offset=$offset expected=$expected")
      cursor += 1L

    def finish(): Unit =
      if cursor != limit then throw IllegalStateException(s"tenant $tenant verified $cursor/$limit records")
      if checksum.getValue != expectedChecksum then throw IllegalStateException(s"tenant $tenant offset ledger checksum mismatch")

    override def close(): Unit = input.close()

private[qualification] final class SoakLedger(path: Path, tenant: Int, bytes: Int) extends AutoCloseable:
  private val checksum = new CRC32C()
  private val output = new DataOutputStream(new BufferedOutputStream(new CheckedOutputStream(
    Files.newOutputStream(path, StandardOpenOption.CREATE_NEW), checksum
  )))
  private val reader =
    try new SoakLedger.Reader(path, tenant, bytes)
    catch
      case NonFatal(error) =>
        output.close()
        throw error
  private var lastOffset = -1L
  private var acknowledged = 0L

  def count: Long = acknowledged
  def verified: Long = reader.verified

  def append(offset: Long): Unit =
    if offset <= lastOffset then throw IllegalStateException(s"tenant $tenant non-increasing acknowledgement $offset")
    output.writeLong(offset)
    lastOffset = offset
    acknowledged += 1L

  // Only committed transactions may advance the verifier's high watermark.
  def commit(): Unit =
    output.flush()
    reader.expect(acknowledged, checksum.getValue)

  def verify(offset: Long, value: Array[Byte]): Unit = reader.verify(offset, value)

  def snapshot: SoakLedger.Snapshot =
    reader.finish()
    if verified != count then throw IllegalStateException(s"tenant $tenant has uncommitted acknowledgements")
    SoakLedger.Snapshot(path, tenant, bytes, count, checksum.getValue)

  override def close(): Unit =
    try output.close()
    finally reader.close()
