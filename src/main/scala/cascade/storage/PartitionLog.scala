package cascade.storage

import cascade.protocol.{CorruptRecordException, ProtocolException}

import java.io.ByteArrayOutputStream
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.{Files, Path, StandardOpenOption}
import java.security.MessageDigest
import scala.collection.mutable.{ArrayBuffer, ArrayDeque, HashMap}
import scala.jdk.CollectionConverters.*

final case class AppendResult(baseOffset: Long, lastOffset: Long)

final case class FetchResult(highWatermark: Long, lastStableOffset: Long, logStartOffset: Long, records: Array[Byte])

final case class BatchFingerprint(
                                   baseOffset: Long,
                                   lastOffset: Long,
                                   size: Int,
                                   digestHigh: Long,
                                   digestLow: Long
                                 )

private final class BatchIndex(
                                val metadata: RecordBatchMetadata,
                                val position: Long,
                                val size: Int
                              ):
  var prefixDigest: Option[(Long, Long)] = None

  def baseOffset: Long = metadata.baseOffset

  def lastOffset: Long = metadata.lastOffset

private final case class FlushTarget(segment: LogSegment, bytes: Long, dirtySinceNanos: Long)

private final class LogSegment(val baseOffset: Long, val path: Path):
  val channel: FileChannel = FileChannel.open(
    path,
    StandardOpenOption.CREATE,
    StandardOpenOption.READ,
    StandardOpenOption.WRITE
  )
  val index: ArrayBuffer[BatchIndex] = ArrayBuffer.empty
  val timestampIndex: TimestampIndex = TimestampIndex()
  val transactionIndex: TransactionIndex = TransactionIndex()
  var unflushedBytes: Long = 0L
  var dirtySinceNanos: Long = 0L

  def size: Long = channel.size()

  def close(): Unit = channel.close()

/** Single-writer append log with immutable on-disk Kafka record batches and segment rollover. */
final case class FlushStatistics(forces: Long, bytes: Long, nanos: Long, pendingBytes: Long):
  def +(other: FlushStatistics): FlushStatistics =
    FlushStatistics(forces + other.forces, bytes + other.bytes, nanos + other.nanos, pendingBytes + other.pendingBytes)

object FlushStatistics:
  val Empty: FlushStatistics = FlushStatistics(0L, 0L, 0L, 0L)

final class PartitionLog(
                          directory: Path,
                          maxSegmentBytes: Long = 128L * 1024 * 1024,
                          flushPolicy: FlushPolicy = FlushPolicy.Periodic,
                          flushIntervalMillis: Long = 1000L,
                          maxUnflushedBytes: Long = 64L * 1024 * 1024,
                          requestFlush: () => Unit = () => (),
                          lifecycleConfig: StorageLifecycleConfig = StorageLifecycleConfig(),
                          usableSpace: Option[() => Long] = None
                        ) extends AutoCloseable:
  require(maxSegmentBytes >= 1024, "maxSegmentBytes must be at least 1 KiB")
  require(flushIntervalMillis > 0, "flush interval must be positive")
  require(maxUnflushedBytes > 0, "maximum unflushed bytes must be positive")
  Files.createDirectories(directory)

  private val flushIntervalNanos = Math.multiplyExact(flushIntervalMillis, 1_000_000L)
  private val producerHistoryLimit = 5
  private val highWatermarkCheckpoint = HighWatermarkCheckpoint(directory.resolve("high-watermark.checkpoint"))
  private val producerStateCheckpoint = ProducerStateCheckpoint(
    directory.resolve("producer-state.checkpoint"),
    producerHistoryLimit
  )
  private val cleanupCheckpoint = PartitionCleanupCheckpoint(directory.resolve("replicated-cleanup.checkpoint"))

  private val segments = ArrayBuffer.empty[LogSegment]
  private val recentProducerBatches = HashMap.empty[Long, ArrayDeque[RecordBatchMetadata]]
  private var checkpointedProducerBatches = producerStateCheckpoint.recovered
  private var cleanupState = cleanupCheckpoint.recovered
  loadSegments()
  rebuildProducerHistory()

  private var nextOffset: Long = segments.lastOption
    .flatMap(_.index.lastOption)
    .map(entry => Math.addExact(entry.lastOffset, 1L))
    .getOrElse(0L)
  private var committedOffset: Long = highWatermarkCheckpoint.offset match
    case Some(offset) => math.max(logStartOffset, math.min(offset, nextOffset))
    case None if highWatermarkCheckpoint.existed => logStartOffset
    case None => nextOffset // Upgrade compatibility for logs created before checkpoints existed.
  if highWatermarkCheckpoint.offset.forall(_ != committedOffset) then highWatermarkCheckpoint.persist(committedOffset)
  private var durableOffset: Long = nextOffset
  private var unflushedBytes = 0L
  private var inFlightFlushBytes = 0L
  private var flushInProgress = false
  private var rolloverFlushRequested = false
  private var forceCount = 0L
  private var forcedBytes = 0L
  private var forceNanos = 0L
  private var lifecycleRuns = 0L
  private var retiredSegments = 0L
  private var reclaimedBytes = 0L
  private var compactedBatches = 0L
  private var rejectedAppends = 0L
  private var currentLifecycleConfig = lifecycleConfig

  def logEndOffset: Long = synchronized(nextOffset)

  def append(recordSet: Array[Byte]): AppendResult = appendInternal(recordSet, commitImmediately = true)

  def appendReplica(recordSet: Array[Byte], expectedBaseOffset: Long): AppendResult = synchronized {
    if nextOffset != expectedBaseOffset then
      throw ProtocolException(s"replica offset mismatch: expected $expectedBaseOffset, log-end=$nextOffset")
    appendInternal(recordSet, commitImmediately = false)
  }

  private def appendInternal(recordSet: Array[Byte], commitImmediately: Boolean): AppendResult =
    var scheduleFlush = false
    val result = synchronized {
      ensureDiskCapacity(recordSet.length)
      val prepared = RecordBatch.prepare(recordSet, nextOffset)
      if prepared.isEmpty then throw ProtocolException("produce request contained an empty record set")
      val firstOffset = prepared.head.baseOffset
      prepared.foreach { batch =>
        val segment = writableSegment(batch.bytes.length, batch.baseOffset)
        val position = segment.channel.size()
        writeFully(segment.channel, ByteBuffer.wrap(batch.bytes), position)
        val metadata = RecordBatch.metadata(batch.bytes)
        segment.index += BatchIndex(metadata, position, batch.bytes.length)
        segment.timestampIndex.append(metadata)
        segment.transactionIndex.append(metadata)
        indexProducerBatch(metadata)
        markDirty(segment, batch.bytes.length)
        nextOffset = Math.addExact(batch.lastOffset, 1L)
      }
      flushPolicy match
        case FlushPolicy.Sync => flushDirtySegments()
        case FlushPolicy.Periodic =>
          scheduleFlush = rolloverFlushRequested || unflushedBytes >= maxUnflushedBytes
      if commitImmediately && committedOffset != nextOffset then
        committedOffset = nextOffset
        checkpointDurableWatermark()
      AppendResult(firstOffset, nextOffset - 1)
    }
    if scheduleFlush then requestFlush()
    result

  private def writableSegment(batchSize: Int, batchBaseOffset: Long): LogSegment =
    segments.lastOption match
      case Some(segment) if segment.size == 0 || segment.size + batchSize <= maxSegmentBytes => segment
      case _ =>
        rolloverFlushRequested = true
        val segment = openSegment(batchBaseOffset)
        segments += segment
        segment

  private def openSegment(baseOffset: Long): LogSegment =
    LogSegment(baseOffset, directory.resolve(f"$baseOffset%020d.log"))

  private def markDirty(segment: LogSegment, bytes: Int): Unit =
    if segment.unflushedBytes == 0L then segment.dirtySinceNanos = System.nanoTime()
    segment.unflushedBytes = Math.addExact(segment.unflushedBytes, bytes.toLong)
    unflushedBytes = Math.addExact(unflushedBytes, bytes.toLong)

  private def ensureDiskCapacity(incomingBytes: Int): Unit =
    if currentLifecycleConfig.minimumFreeBytes > 0L then
      val required = Math.addExact(currentLifecycleConfig.minimumFreeBytes, incomingBytes.toLong)
      val available = usableSpace.fold(Files.getFileStore(directory).getUsableSpace)(value => value())
      if available < required then
        rejectedAppends = Math.addExact(rejectedAppends, 1L)
        throw StoragePressureException(s"disk admission rejected $incomingBytes bytes; available=$available, required=$required")

  private def flushDirtySegments(): Unit =
    segments.foreach(flushSegment)
    durableOffset = nextOffset
    checkpointDurableWatermark()

  private def flushSegment(segment: LogSegment): Unit =
    if segment.unflushedBytes > 0L then
      val started = System.nanoTime()
      segment.channel.force(false)
      val elapsed = System.nanoTime() - started
      val bytes = segment.unflushedBytes
      segment.unflushedBytes = 0L
      segment.dirtySinceNanos = 0L
      unflushedBytes -= bytes
      forceCount += 1L
      forcedBytes += bytes
      forceNanos += elapsed

  private def checkpointDurableWatermark(): Unit =
    highWatermarkCheckpoint.persist(math.min(committedOffset, durableOffset))

  private def writeFully(channel: FileChannel, buffer: ByteBuffer, start: Long): Unit =
    var position = start
    while buffer.hasRemaining do
      val written = channel.write(buffer, position)
      if written <= 0 then throw ProtocolException("file channel made no append progress")
      position += written

  private def indexProducerBatch(metadata: RecordBatchMetadata): Unit =
    if metadata.producerId >= 0L then
      val history = recentProducerBatches.getOrElseUpdate(metadata.producerId, ArrayDeque.empty)
      history.find(_.baseOffset == metadata.baseOffset) match
        case Some(existing) if existing != metadata =>
          throw ProtocolException(s"producer-state checkpoint conflicts at offset ${metadata.baseOffset}")
        case Some(_) => ()
        case None =>
          val retained = (history.toVector :+ metadata).sortBy(_.baseOffset).takeRight(producerHistoryLimit)
          history.clear()
          history.appendAll(retained)

  /** Returns bounded immutable batch identities used to find a replica's common prefix. */
  def recoverySummary(startOffset: Long, endOffsetExclusive: Long, maxEntries: Int): Vector[BatchFingerprint] =
    synchronized {
      if maxEntries <= 0 then throw ProtocolException("recovery summary entry limit must be positive")
      if startOffset < logStartOffset || endOffsetExclusive < startOffset || endOffsetExclusive > nextOffset then
        throw ProtocolException(
          s"invalid recovery summary range [$startOffset,$endOffsetExclusive); " +
            s"log-start=$logStartOffset, log-end=$nextOffset"
        )
      val entries = segments.iterator.flatMap(_.index.iterator).filter { entry =>
        entry.baseOffset >= startOffset && entry.lastOffset < endOffsetExclusive
      }.take(maxEntries)
      entries.map(entry => batchFingerprint(entry)).toVector
    }

  def recoveryProbe(offsetInclusive: Long, endOffsetExclusive: Long): Option[BatchFingerprint] = synchronized {
    if offsetInclusive < logStartOffset || endOffsetExclusive < logStartOffset || endOffsetExclusive > nextOffset then
      throw ProtocolException(
        s"invalid recovery probe offset=$offsetInclusive, end=$endOffsetExclusive; " +
          s"log-start=$logStartOffset, log-end=$nextOffset"
      )
    segments.iterator
      .flatMap(_.index.iterator)
      .filter(entry => entry.baseOffset <= offsetInclusive && entry.lastOffset < endOffsetExclusive)
      .reduceOption((_, right) => right)
      .map(batchFingerprint)
  }

  private def batchFingerprint(entry: BatchIndex): BatchFingerprint =
    ensureFingerprint(entry)
    val (high, low) = entry.prefixDigest.getOrElse(throw ProtocolException("missing recovery fingerprint"))
    BatchFingerprint(entry.baseOffset, entry.lastOffset, entry.size, high, low)

  private def ensureFingerprint(target: BatchIndex): Unit =
    var previousHigh = 0L
    var previousLow = 0L
    val iterator = segments.iterator.flatMap { segment => segment.index.iterator.map(segment -> _) }
    var found = false
    while iterator.hasNext && !found do
      val (segment, entry) = iterator.next()
      entry.prefixDigest match
        case Some((high, low)) =>
          previousHigh = high
          previousLow = low
        case None =>
          val bytes = new Array[Byte](entry.size)
          readFully(segment.channel, ByteBuffer.wrap(bytes), entry.position)
          val digest = MessageDigest.getInstance("SHA-256")
          digest.update(ByteBuffer.allocate(16).putLong(previousHigh).putLong(previousLow).array())
          val values = ByteBuffer.wrap(digest.digest(bytes))
          previousHigh = values.getLong()
          previousLow = values.getLong()
          entry.prefixDigest = Some((previousHigh, previousLow))
      found = entry eq target
    if !found then throw ProtocolException(s"missing batch ${target.baseOffset} for recovery fingerprint")

  def recoveryFingerprint(baseOffset: Long): Option[BatchFingerprint] = synchronized {
    segments.iterator
      .flatMap(_.index.iterator)
      .find(_.baseOffset == baseOffset)
      .map(batchFingerprint)
  }

  /** Truncates only the divergent suffix while preserving the verified common prefix. */
  def truncateReplicaTo(offsetExclusive: Long): Unit = synchronized {
    val start = logStartOffset
    val boundary = offsetExclusive == start || offsetExclusive == nextOffset || segments.iterator
      .flatMap(_.index.iterator)
      .exists(entry => Math.addExact(entry.lastOffset, 1L) == offsetExclusive)
    if offsetExclusive < start || offsetExclusive > nextOffset || !boundary then
      throw ProtocolException(
        s"replica truncation offset $offsetExclusive is not a batch boundary in [$start,$nextOffset]"
      )
    if offsetExclusive == nextOffset then
      if committedOffset > offsetExclusive then
        committedOffset = offsetExclusive
        checkpointDurableWatermark()
    else if offsetExclusive == start then resetReplica(start)
    else
      awaitBackgroundFlush()
      flushDirtySegments()
      checkpointedProducerBatches = producerStateCheckpoint.persist(
        (checkpointedProducerBatches.iterator ++ segments.iterator.flatMap(_.index.iterator).map(_.metadata))
          .filter(_.lastOffset < offsetExclusive)
          .toVector
      )
      val cutIndex = segments.indexWhere(_.index.exists(_.baseOffset >= offsetExclusive))
      if cutIndex < 0 then throw ProtocolException(s"missing replica suffix at $offsetExclusive")
      val cutSegment = segments(cutIndex)
      val retained = cutSegment.index.takeWhile(_.lastOffset < offsetExclusive)
      val cutPosition = retained.lastOption.map(entry => entry.position + entry.size.toLong).getOrElse(0L)
      cutSegment.channel.truncate(cutPosition)
      cutSegment.channel.force(true)
      cutSegment.index.remove(retained.size, cutSegment.index.size - retained.size)
      rebuildAuxiliaryIndexes(cutSegment)
      segments.drop(cutIndex + 1).foreach { segment =>
        segment.close()
        Files.deleteIfExists(segment.path): Unit
      }
      segments.remove(cutIndex + 1, segments.size - cutIndex - 1)
      rebuildProducerHistory()
      nextOffset = offsetExclusive
      committedOffset = math.min(committedOffset, offsetExclusive)
      durableOffset = offsetExclusive
      unflushedBytes = 0L
      inFlightFlushBytes = 0L
      rolloverFlushRequested = false
      checkpointDurableWatermark()
  }

  /**
   * Drops a replica's local copy before an authoritative leader streams a new committed prefix.
   * This is only safe while the replica is outside the ISR and the partition is fenced by the
   * replication manager.
   */
  def resetReplica(startOffset: Long): Unit = synchronized {
    if startOffset < 0L then throw ProtocolException(s"negative replica start offset: $startOffset")
    awaitBackgroundFlush()
    checkpointedProducerBatches = producerStateCheckpoint.persist(Vector.empty)
    segments.foreach(_.close())
    segments.foreach(segment => Files.deleteIfExists(segment.path): Unit)
    segments.clear()
    recentProducerBatches.clear()
    nextOffset = startOffset
    committedOffset = startOffset
    durableOffset = startOffset
    unflushedBytes = 0L
    inFlightFlushBytes = 0L
    flushInProgress = false
    rolloverFlushRequested = false
    segments += openSegment(startOffset)
    highWatermarkCheckpoint.persist(startOffset)
    ()
  }

  private def rebuildAuxiliaryIndexes(segment: LogSegment): Unit =
    segment.timestampIndex.clear()
    segment.transactionIndex.clear()
    segment.index.foreach { entry =>
      segment.timestampIndex.append(entry.metadata)
      segment.transactionIndex.append(entry.metadata)
    }

  private def rebuildProducerHistory(): Unit =
    recentProducerBatches.clear()
    checkpointedProducerBatches.foreach(indexProducerBatch)
    segments.iterator.flatMap(_.index.iterator).foreach(entry => indexProducerBatch(entry.metadata))

  def commitThrough(offsetExclusive: Long): Unit = synchronized {
    if offsetExclusive < committedOffset || offsetExclusive > nextOffset then
      throw ProtocolException(
        s"invalid commit watermark $offsetExclusive; current=$committedOffset, log-end=$nextOffset"
      )
    if offsetExclusive != committedOffset then
      committedOffset = offsetExclusive
      checkpointDurableWatermark()
  }

  def fetch(offset: Long, maxBytes: Int): FetchResult =
    fetch(offset, maxBytes, highWatermark, _ => true)

  def highWatermark: Long = synchronized(committedOffset)

  def fetch(
             offset: Long,
             maxBytes: Int,
             lastStableOffset: Long,
             include: RecordBatchMetadata => Boolean
           ): FetchResult = synchronized {
    val visibleEnd = math.min(committedOffset, lastStableOffset)
    val output = ByteArrayOutputStream(math.min(math.max(maxBytes, 0), 1024 * 1024))
    var included = false
    var hasCapacity = true
    var segmentIndex = 0
    while segmentIndex < segments.length && hasCapacity do
      val segment = segments(segmentIndex)
      var entryIndex = 0
      while entryIndex < segment.index.length && hasCapacity do
        val entry = segment.index(entryIndex)
        if entry.lastOffset >= offset && entry.lastOffset < visibleEnd && include(entry.metadata) then
          val fits = output.size().toLong + entry.size.toLong <= maxBytes.toLong
          if included && !fits then hasCapacity = false
          else
            val batch = new Array[Byte](entry.size)
            readFully(segment.channel, ByteBuffer.wrap(batch), entry.position)
            output.write(batch)
            included = true
        entryIndex += 1
      segmentIndex += 1
    FetchResult(committedOffset, visibleEnd, logStartOffset, output.toByteArray)
  }

  def producerBatches(producerId: Long): Vector[RecordBatchMetadata] = synchronized {
    segments.iterator
      .flatMap(_.index.iterator)
      .map(_.metadata)
      .filter(_.producerId == producerId)
      .toVector
  }

  /** The bounded Kafka duplicate-detection window, kept off the append path's full segment index. */
  def recentBatches(producerId: Long): Vector[RecordBatchMetadata] = synchronized {
    recentProducerBatches.get(producerId).fold(Vector.empty)(_.toVector)
  }

  /** Latest retained sequence state for DescribeProducers, ordered independently of hash-map iteration. */
  def latestProducerBatches: Vector[RecordBatchMetadata] = synchronized {
    recentProducerBatches.valuesIterator.flatMap(_.lastOption).toVector.sortBy(_.producerId)
  }

  def offsetForTimestamp(timestamp: Long): Long = synchronized {
    if timestamp == -2L then logStartOffset
    else if timestamp == -1L then committedOffset
    else
      segments.iterator.flatMap(_.timestampIndex.offsetFor(timestamp)).nextOption().getOrElse(-1L)
  }

  def transactionBatches(firstOffset: Long, lastOffsetExclusive: Long): Vector[TransactionIndexEntry] = synchronized {
    segments.iterator.flatMap(_.transactionIndex.overlapping(firstOffset, lastOffsetExclusive)).toVector
  }

  override def close(): Unit = synchronized {
    awaitBackgroundFlush()
    flushDirtySegments()
    highWatermarkCheckpoint.persist(committedOffset)
    persistProducerHistory()
    segments.foreach(_.close())
    highWatermarkCheckpoint.close()
  }

  private def awaitBackgroundFlush(): Unit =
    while flushInProgress do wait()

  private def persistProducerHistory(): Unit =
    checkpointedProducerBatches = producerStateCheckpoint.persist(
      recentProducerBatches.valuesIterator.flatMap(_.iterator).toVector
    )

  private[storage] def updateLifecycleConfig(config: StorageLifecycleConfig): Unit = synchronized {
    currentLifecycleConfig = config
  }

  private[storage] def flushIfNeeded(nowNanos: Long = System.nanoTime()): Boolean = synchronized {
    val ageExceeded = segments.exists { segment =>
      segment.dirtySinceNanos != 0L && nowNanos - segment.dirtySinceNanos >= flushIntervalNanos
    }
    if flushPolicy == FlushPolicy.Periodic && !flushInProgress && unflushedBytes > 0L &&
      (rolloverFlushRequested || unflushedBytes >= maxUnflushedBytes || ageExceeded)
    then (beginBackgroundFlush(), nextOffset)
    else (Vector.empty, durableOffset)
  } match
    case (targets, durableThrough) if targets.nonEmpty =>
      forceInBackground(targets, durableThrough)
      true
    case _ => false

  private def beginBackgroundFlush(): Vector[FlushTarget] =
    flushInProgress = true
    rolloverFlushRequested = false
    val targets = segments.iterator
      .filter(_.unflushedBytes > 0L)
      .map(segment => FlushTarget(segment, segment.unflushedBytes, segment.dirtySinceNanos))
      .toVector
    targets.foreach { target =>
      target.segment.unflushedBytes = 0L
      target.segment.dirtySinceNanos = 0L
      unflushedBytes -= target.bytes
      inFlightFlushBytes += target.bytes
    }
    targets

  private def forceInBackground(targets: Vector[FlushTarget], durableThrough: Long): Unit =
    var index = 0
    try
      while index < targets.length do
        val target = targets(index)
        val started = System.nanoTime()
        target.segment.channel.force(false)
        val elapsed = System.nanoTime() - started
        synchronized {
          inFlightFlushBytes -= target.bytes
          forceCount += 1L
          forcedBytes += target.bytes
          forceNanos += elapsed
        }
        index += 1
      synchronized {
        durableOffset = math.max(durableOffset, durableThrough)
        checkpointDurableWatermark()
      }
    catch
      case error: Throwable =>
        synchronized {
          targets.drop(index).foreach { target =>
            inFlightFlushBytes -= target.bytes
            val segment = target.segment
            if segment.unflushedBytes == 0L then segment.dirtySinceNanos = target.dirtySinceNanos
            else segment.dirtySinceNanos = math.min(segment.dirtySinceNanos, target.dirtySinceNanos)
            segment.unflushedBytes += target.bytes
            unflushedBytes += target.bytes
          }
        }
        throw error
    finally
      val reschedule = synchronized {
        flushInProgress = false
        notifyAll()
        rolloverFlushRequested || unflushedBytes >= maxUnflushedBytes
      }
      if reschedule then requestFlush()

  private[storage] def flushStatistics: FlushStatistics = synchronized {
    FlushStatistics(forceCount, forcedBytes, forceNanos, unflushedBytes + inFlightFlushBytes)
  }

  private[storage] def flushForSnapshot(): Long = synchronized {
    awaitBackgroundFlush()
    flushDirtySegments()
    persistProducerHistory()
    committedOffset
  }

  private[cascade] def runLifecycle(
                                     nowMillis: Long = System.currentTimeMillis(),
                                     retentionFloor: Long = Long.MaxValue
                                   ): LifecycleStatistics = synchronized {
    val plan = planLifecycle(nowMillis, retentionFloor)
    applyLifecyclePlan(plan)
  }

  private[cascade] def planLifecycle(
                                      nowMillis: Long = System.currentTimeMillis(),
                                      retentionFloor: Long = Long.MaxValue
                                    ): PartitionCleanupPlan = synchronized {
    val lifecycleConfig = currentLifecycleConfig
    val cleanupBoundary = math.min(committedOffset, math.max(logStartOffset, retentionFloor))
    val closed = segments.dropRight(1).toVector
    val eligible = closed.takeWhile(_.index.lastOption.forall(_.lastOffset < cleanupBoundary))
    val timeExpired =
      if lifecycleConfig.cleanupPolicy.deleteEnabled && lifecycleConfig.retentionMillis > 0L then
        val cutoff = nowMillis - lifecycleConfig.retentionMillis
        eligible.takeWhile { segment =>
          val maximumTimestamp = segment.index.iterator.map(_.metadata.maxTimestamp).maxOption.getOrElse(0L)
          val ageTimestamp =
            if maximumTimestamp > 0L then maximumTimestamp
            else Files.getLastModifiedTime(segment.path).toMillis
          ageTimestamp < cutoff
        }
      else Vector.empty

    val sizeExpired =
      if lifecycleConfig.cleanupPolicy.deleteEnabled && lifecycleConfig.retentionBytes > 0L then
        var retainedBytes = segments.iterator.map(_.size).sum - timeExpired.iterator.map(_.size).sum
        val selected = ArrayBuffer.empty[LogSegment]
        eligible.drop(timeExpired.size).iterator.takeWhile { segment =>
          if retainedBytes > lifecycleConfig.retentionBytes then
            selected += segment
            retainedBytes -= segment.size
            true
          else false
        }.foreach(_ => ())
        selected.toVector
      else Vector.empty

    val expired = timeExpired ++ sizeExpired
    val deleteBefore = expired.lastOption
      .flatMap(_.index.lastOption)
      .map(entry => Math.addExact(entry.lastOffset, 1L))
      .getOrElse(logStartOffset)
    val compactBefore =
      if lifecycleConfig.cleanupPolicy.compactEnabled then
        closed.takeWhile(_.index.lastOption.forall(_.lastOffset < committedOffset)).lastOption
          .flatMap(_.index.lastOption)
          .map(entry => Math.addExact(entry.lastOffset, 1L))
          .getOrElse(logStartOffset)
      else logStartOffset
    PartitionCleanupPlan(deleteBefore, math.max(deleteBefore, compactBefore), nowMillis - lifecycleConfig.deleteRetentionMillis)
  }

  private[cascade] def nextCleanupGeneration(leaderEpoch: Int): Long = synchronized {
    cleanupState.nextGeneration(leaderEpoch)
  }

  private[cascade] def prepareCleanup(decision: PartitionCleanupDecision): Unit = synchronized {
    validateCleanupPlan(decision.plan)
    cleanupState = cleanupCheckpoint.persist(cleanupState.prepare(decision))
  }

  private[cascade] def commitCleanup(decision: PartitionCleanupDecision): Unit = synchronized {
    validateCleanupPlan(decision.plan)
    cleanupState = cleanupCheckpoint.persist(cleanupState.commit(decision))
  }

  private def validateCleanupPlan(plan: PartitionCleanupPlan): Unit =
    val start = logStartOffset
    if plan.deleteBeforeOffset > committedOffset || plan.compactBeforeOffset > committedOffset then
      throw ProtocolException(
        s"cleanup plan exceeds the committed log: delete=${plan.deleteBeforeOffset}, " +
          s"compact=${plan.compactBeforeOffset}, high-watermark=$committedOffset"
      )
    val closed = segments.dropRight(1)
    val boundaries = closed.iterator.flatMap(_.index.lastOption).map(entry => Math.addExact(entry.lastOffset, 1L)).toSet
    if plan.deleteBeforeOffset > start && !boundaries.contains(plan.deleteBeforeOffset) then
      throw ProtocolException(s"cleanup delete offset ${plan.deleteBeforeOffset} is not a closed-segment boundary")
    if plan.compactBeforeOffset > start && !boundaries.contains(plan.compactBeforeOffset) then
      throw ProtocolException(s"cleanup compaction offset ${plan.compactBeforeOffset} is not a closed-segment boundary")

  def logStartOffset: Long = synchronized {
    segments.iterator.flatMap(_.index.headOption).map(_.baseOffset).nextOption().getOrElse(nextOffset)
  }

  private[cascade] def applyCommittedCleanup(): LifecycleStatistics = synchronized {
    cleanupState.committed match
      case Some(decision) if !cleanupState.applied.contains(decision) =>
        validateCleanupPlan(decision.plan)
        val statistics = applyLifecyclePlan(decision.plan)
        cleanupState = cleanupCheckpoint.persist(cleanupState.markApplied(decision))
        statistics
      case _ => lifecycleStatistics
  }

  private[storage] def lifecycleStatistics: LifecycleStatistics = synchronized {
    LifecycleStatistics(lifecycleRuns, retiredSegments, reclaimedBytes, compactedBatches, rejectedAppends)
  }

  private def applyLifecyclePlan(plan: PartitionCleanupPlan): LifecycleStatistics =
    val lifecycleConfig = currentLifecycleConfig
    lifecycleRuns = Math.addExact(lifecycleRuns, 1L)
    if lifecycleConfig.cleanupPolicy.compactEnabled then
      compactClosedSegments(plan.compactBeforeOffset, plan.tombstoneCutoffMillis)
    if lifecycleConfig.cleanupPolicy.deleteEnabled && plan.deleteBeforeOffset > logStartOffset then
      awaitBackgroundFlush()
      flushDirtySegments()
      val expired = segments.dropRight(1).takeWhile { segment =>
        segment.index.lastOption.forall(_.lastOffset < plan.deleteBeforeOffset)
      }.toVector
      if expired.nonEmpty then persistProducerHistory()
      expired.foreach(retireSegment)
      if expired.nonEmpty then rebuildProducerHistory()
    lifecycleStatistics

  private def retireSegment(segment: LogSegment): Unit =
    val bytes = segment.size
    segment.close()
    val marked = AtomicFileLifecycle.markDeleted(segment.path)
    val index = segments.indexOf(segment)
    if index < 0 then throw IllegalStateException(s"failed to retire segment ${segment.path}")
    segments.remove(index): Unit
    AtomicFileLifecycle.purgeMarked(marked)
    retiredSegments = Math.addExact(retiredSegments, 1L)
    reclaimedBytes = Math.addExact(reclaimedBytes, bytes)

  private def compactClosedSegments(compactBeforeOffset: Long, tombstoneCutoffMillis: Long): Unit =
    awaitBackgroundFlush()
    flushDirtySegments()
    val candidates = segments.dropRight(1)
      .filter(_.index.lastOption.forall(entry => entry.lastOffset < compactBeforeOffset && entry.lastOffset < committedOffset))
      .toVector
    if candidates.nonEmpty then persistProducerHistory()
    val latestByKey = HashMap.empty[Vector[Byte], Long]
    segments.iterator.flatMap(_.index.iterator).foreach { entry =>
      if !entry.metadata.transactional && !entry.metadata.control then
        RecordBatch.indexedRecords(readBatch(entry)).foreach { records =>
          records.foreach(record => record.key.foreach(key => latestByKey.update(key, record.offset)))
        }
    }
    var changed = false
    candidates.foreach { segment =>
      val rewrites = segment.index.iterator.map { entry =>
        val original = readBatch(entry)
        entry -> RecordBatch.compact(original, latestByKey.toMap, tombstoneCutoffMillis)
      }.toMap
      val rewrittenCount = rewrites.count { case (entry, replacement) =>
        replacement.forall(bytes => !java.util.Arrays.equals(bytes, readBatch(entry)))
      }
      if rewrittenCount > 0 then
        rewriteCompactedSegment(segment, rewrites)
        compactedBatches = Math.addExact(compactedBatches, rewrittenCount.toLong)
        changed = true
    }
    if changed then rebuildProducerHistory()

  private def rewriteCompactedSegment(segment: LogSegment, rewrites: Map[BatchIndex, Option[Array[Byte]]]): Unit =
    val retained = segment.index.flatMap(entry => rewrites.getOrElse(entry, Some(readBatch(entry)))).toVector
    if retained.isEmpty then retireSegment(segment)
    else
      val temporary = segment.path.resolveSibling(segment.path.getFileName.toString + ".cleaned")
      Files.deleteIfExists(temporary): Unit
      val output = FileChannel.open(
        temporary,
        StandardOpenOption.CREATE_NEW,
        StandardOpenOption.READ,
        StandardOpenOption.WRITE
      )
      try
        var position = 0L
        retained.foreach { batch =>
          writeFully(output, ByteBuffer.wrap(batch), position)
          position += batch.length
        }
        output.force(true)
      finally output.close()
      val oldSize = segment.size
      val segmentIndex = segments.indexOf(segment)
      segment.close()
      AtomicFileLifecycle.replace(temporary, segment.path)
      val replacement = LogSegment(segment.baseOffset, segment.path)
      scan(replacement, repairCorruptTail = false)
      segments.update(segmentIndex, replacement)
      reclaimedBytes = Math.addExact(reclaimedBytes, oldSize - replacement.size)
      throttleCompaction(oldSize)

  private def throttleCompaction(processedBytes: Long): Unit =
    val limit = currentLifecycleConfig.compactionMaxBytesPerSecond
    if limit > 0L && processedBytes > 0L then
      val delayNanos = Math.multiplyExact(processedBytes, 1_000_000_000L) / limit
      if delayNanos > 0L then
        val millis = delayNanos / 1_000_000L
        val nanos = (delayNanos % 1_000_000L).toInt
        Thread.sleep(millis, nanos)

  private def readBatch(entry: BatchIndex): Array[Byte] =
    val owner = segments.iterator.find(_.index.contains(entry))
      .getOrElse(throw ProtocolException(s"missing segment for batch ${entry.baseOffset}"))
    val bytes = new Array[Byte](entry.size)
    readFully(owner.channel, ByteBuffer.wrap(bytes), entry.position)
    bytes

  private[cascade] def cleanupProgress: (Option[PartitionCleanupDecision], Option[PartitionCleanupDecision]) = synchronized {
    cleanupState.committed -> cleanupState.applied
  }

  private[cascade] def recordLifecycleCheck(): Unit = synchronized {
    lifecycleRuns = Math.addExact(lifecycleRuns, 1L)
  }

  private def loadSegments(): Unit =
    AtomicFileLifecycle.recoverReplacements(directory)
    AtomicFileLifecycle.recoverDeleted(directory)
    val paths = Files.list(directory)
    try
      val segmentPaths = paths.iterator().asScala
        .filter(path => path.getFileName.toString.matches("[0-9]{20}\\.log"))
        .toVector
        .sortBy(_.getFileName.toString)
      var index = 0
      var recoveredTail = false
      while index < segmentPaths.length && !recoveredTail do
        val path = segmentPaths(index)
        val base = path.getFileName.toString.stripSuffix(".log").toLong
        val segment = LogSegment(base, path)
        recoveredTail = scan(segment, repairCorruptTail = index == segmentPaths.length - 1)
        segments += segment
        if recoveredTail then segmentPaths.drop(index + 1).foreach(Files.delete)
        index += 1
    finally paths.close()
    if segments.isEmpty then segments += openSegment(0L)

  private def scan(segment: LogSegment, repairCorruptTail: Boolean): Boolean =
    var position = 0L
    val fileSize = segment.channel.size()
    var scanning = true
    while position < fileSize && scanning do
      if fileSize - position < 12 then
        scanning = false
      else
        val prefix = new Array[Byte](12)
        readFully(segment.channel, ByteBuffer.wrap(prefix), position)
        val totalSize = RecordBatch.totalSize(prefix)
        if totalSize < 61 then throw ProtocolException(s"corrupt record batch in ${segment.path} at $position")
        else if position + totalSize > fileSize then
          scanning = false
        else
          val batch = new Array[Byte](totalSize)
          readFully(segment.channel, ByteBuffer.wrap(batch), position)
          try
            val metadata = RecordBatch.metadata(batch)
            segment.index += BatchIndex(metadata, position, totalSize)
            segment.timestampIndex.append(metadata)
            segment.transactionIndex.append(metadata)
            indexProducerBatch(metadata)
            position += totalSize
          catch
            case _: CorruptRecordException if repairCorruptTail && position + totalSize == fileSize =>
              scanning = false
            case error: CorruptRecordException =>
              throw CorruptRecordException(s"corrupt persisted record batch in ${segment.path} at $position: ${error.getMessage}")
    if position < fileSize then
      segment.channel.truncate(position)
      segment.channel.force(true)
      true
    else false

  private def readFully(channel: FileChannel, buffer: ByteBuffer, start: Long): Unit =
    var position = start
    while buffer.hasRemaining do
      val read = channel.read(buffer, position)
      if read < 0 then throw ProtocolException("unexpected end of log segment")
      if read == 0 then throw ProtocolException("file channel made no read progress")
      position += read
