package cascade.qualification

import java.io.IOException
import java.lang.management.ManagementFactory
import java.nio.file.*
import java.nio.file.attribute.BasicFileAttributes
import java.util.concurrent.TimeUnit

private[qualification] final class SoakResourceLimit(message: String) extends IllegalStateException(message)

final case class SoakResourceStats(
                                    heapLimitBytes: Long = 0L,
                                    peakHeapBytes: Long = 0L,
                                    peakDataBytes: Long = 0L,
                                    dataBudgetBytes: Long = 0L,
                                    minimumObservedFreeBytes: Long = 0L,
                                    minimumRequiredFreeBytes: Long = 0L
                                  )

/** A sampled ceiling on all three replicas, indexes, audit, and offset ledgers.
 * Broker append paths separately enforce the free-space floor between samples.
 */
private[qualification] final class SoakResources(config: SoakConfig, root: Path):
  private val heap = ManagementFactory.getMemoryMXBean
  private val reportDirectory = config.reportPath.map(_.toAbsolutePath.getParent)
  private var stats = SoakResourceStats(
    heapLimitBytes = Runtime.getRuntime.maxMemory(),
    dataBudgetBytes = config.maxDataBytes,
    minimumRequiredFreeBytes = config.minimumFreeBytes
  )
  private var lastScan = Option.empty[Long]
  private var estimatedBytes = 0L
  private var cycleStart = 0L
  private var highHeapSince = Option.empty[Long]

  def snapshot: SoakResourceStats = stats

  def beginCycle(): Unit =
    cycleStart = System.nanoTime()
    check()

  def check(force: Boolean = false): Unit =
    val now = System.nanoTime()
    if force || lastScan.forall(now - _ >= TimeUnit.SECONDS.toNanos(2)) then
      val used = heap.getHeapMemoryUsage.getUsed
      stats = stats.copy(peakHeapBytes = math.max(used, stats.peakHeapBytes))
      if used > stats.heapLimitBytes * 0.9 then
        if highHeapSince.isEmpty then highHeapSince = Some(now)
        if highHeapSince.exists(now - _ >= TimeUnit.SECONDS.toNanos(10)) then
          throw SoakResourceLimit(s"sustained heap pressure: $used of ${stats.heapLimitBytes} bytes")
      else highHeapSince = None

      val available = Files.getFileStore(root).getUsableSpace
      val free = reportDirectory.fold(available) { dir =>
        if lastScan.isEmpty then Files.createDirectories(dir): Unit
        math.min(available, Files.getFileStore(dir).getUsableSpace)
      }
      stats = stats.copy(minimumObservedFreeBytes =
        if lastScan.isEmpty then free else math.min(free, stats.minimumObservedFreeBytes))
      if free < config.minimumFreeBytes then
        throw SoakResourceLimit(s"insufficient free space: $free bytes, require ${config.minimumFreeBytes}")
      val bytes = dataBytes()
      estimatedBytes = bytes
      stats = stats.copy(peakDataBytes = math.max(stats.peakDataBytes, bytes))
      if bytes >= config.maxDataBytes then
        throw SoakResourceLimit(s"soak data budget reached: $bytes of ${config.maxDataBytes} bytes")
      lastScan = Some(now)

  private def dataBytes(): Long =
    var total = 0L
    Files.walkFileTree(root, new SimpleFileVisitor[Path]:
      override def visitFile(path: Path, attrs: BasicFileAttributes): FileVisitResult =
        if attrs.isRegularFile then total = Math.addExact(total, attrs.size())
        FileVisitResult.CONTINUE

      override def visitFileFailed(path: Path, error: IOException): FileVisitResult =
        // Atomic broker checkpoint replacements can disappear during a scan.
        if path != root && error.isInstanceOf[NoSuchFileException] then FileVisitResult.CONTINUE
        else throw error
    )
    total

  // Reserve at least the raw payload across RF=3 + one acknowledged offset.
  // A time-based rescan reconciles indexes, journals, audit and checkpoint churn.
  def admitTransaction(aborting: Boolean = false): Unit =
    check()
    val count = config.recordsPerCycle.toLong + (if aborting then 1L else 0L)
    val bytesPerRecord = config.payloadBytes.toLong * 3L + java.lang.Long.BYTES
    if count > (config.maxDataBytes - estimatedBytes) / bytesPerRecord then
      throw SoakResourceLimit(s"transaction would exceed soak data budget of ${config.maxDataBytes} bytes")
    estimatedBytes += count * bytesPerRecord

  def pace(): Unit =
    val delay = TimeUnit.MILLISECONDS.toNanos(config.minCycleMillis) - (System.nanoTime() - cycleStart)
    if delay > 0L then TimeUnit.NANOSECONDS.sleep(delay)
