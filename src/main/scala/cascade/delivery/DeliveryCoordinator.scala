package cascade.delivery

import cascade.cluster.{ReplicatedAppendResult, ReplicatedAppender}
import cascade.concurrent.IoLock
import cascade.coordinator.{CoordinatorCheckpoint, CoordinatorReadMetrics}
import cascade.group.{CommittedOffset, GroupCoordinator, GroupOffsetKey, OffsetCommitValue}
import cascade.protocol.{CorruptRecordException, Errors, ProtocolException}
import cascade.storage.{RecordBatch, RecordBatchMetadata, TopicPartition, TopicRegistry}

import java.nio.file.Path
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.{ConcurrentHashMap, Executors, ScheduledExecutorService, TimeUnit}
import scala.collection.mutable

final case class InitProducerIdResult(errorCode: Short, producerId: Long, producerEpoch: Short)

final case class DeliveryAppendResult(errorCode: Short, baseOffset: Long)

final case class EndTransactionResult(errorCode: Short, producerId: Long = -1L, producerEpoch: Short = -1)

private final case class TransactionReservation(
                                                 transactionalId: String,
                                                 topicPartition: TopicPartition,
                                                 firstOffset: Long
                                               )

/** Durable producer fencing, idempotent sequence validation, and transaction visibility. */
final class DeliveryCoordinator(
                                 statePath: Path,
                                 registry: TopicRegistry,
                                 groups: GroupCoordinator,
                                 stateLock: IoLock = IoLock(),
                                 durableLocal: Boolean = true,
                                 scheduleExpiration: Boolean = true,
                                 journalCompactionBytes: Long = Long.MaxValue,
                                 readMetrics: CoordinatorReadMetrics = CoordinatorReadMetrics()
                               ) extends AutoCloseable:
  private val MaximumTransactionTimeoutMillis = 15 * 60 * 1000
  private val store = DeliveryStore(statePath, journalCompactionBytes)
  private val partitionLocks = ConcurrentHashMap[TopicPartition, IoLock]()
  private val inFlightTransactionalAppends = mutable.HashMap.empty[String, Int]
  private val closed = AtomicBoolean(false)
  private val expirationExecutor: Option[ScheduledExecutorService] = Option.when(scheduleExpiration) {
    Executors.newSingleThreadScheduledExecutor(Thread.ofPlatform().daemon().name("cascade-transaction-expirer").factory())
  }
  private var checkpoint: CoordinatorCheckpoint = CoordinatorCheckpoint.Local
  @volatile private var current = store.image
  @volatile private var acknowledgedImage = current
  @volatile private var acknowledged = DeliveryReadView.from(current)

  recoverActiveRanges()
  replayCommittedOffsets()
  expirationExecutor.foreach(_.scheduleWithFixedDelay(() => expireNow(), 1L, 1L, TimeUnit.SECONDS): Unit)

  def image: DeliveryImage = current

  def snapshotBytes: Array[Byte] = stateLock.exclusive(DeliveryCodec.encode(current))

  def installSnapshot(bytes: Vector[Byte]): Unit = stateLock.exclusive {
    val image = if bytes.isEmpty then DeliveryImage.Empty else DeliveryCodec.decode(bytes.toArray)
    installCommittedImage(image)
  }

  def attachCheckpoint(value: CoordinatorCheckpoint): Unit = stateLock.exclusive {
    checkpoint = value
  }

  def initProducerId(transactionalId: Option[String], timeoutMillis: Int): InitProducerIdResult =
    initProducerId(transactionalId, timeoutMillis, None)

  def initProducerId(
                      transactionalId: Option[String],
                      timeoutMillis: Int,
                      expectedProducer: Option[(Long, Short)]
                    ): InitProducerIdResult = stateLock.exclusive {
    transactionalId.foreach(awaitTransactionalAppends)
    expireTransactionsLocked(System.currentTimeMillis())
    if transactionalId.exists(_.isEmpty) then
      InitProducerIdResult(Errors.TransactionalIdAuthorizationFailed, -1L, -1)
    else if transactionalId.nonEmpty && (timeoutMillis <= 0 || timeoutMillis > MaximumTransactionTimeoutMillis) then
      InitProducerIdResult(Errors.InvalidTransactionTimeout, -1L, -1)
    else
      transactionalId.flatMap(current.producerByTransactionalId.get) match
        case Some(existing) =>
          expectedProducer match
            case Some((producerId, producerEpoch))
              if producerId == existing.producerId && producerEpoch.toInt + 1 == existing.producerEpoch.toInt =>
              return InitProducerIdResult(Errors.None, existing.producerId, existing.producerEpoch)
            case Some((producerId, producerEpoch))
              if producerEpoch >= Short.MaxValue - 1 && producerId < existing.producerId && existing.producerEpoch == 0 =>
              return InitProducerIdResult(Errors.None, existing.producerId, existing.producerEpoch)
            case Some((producerId, producerEpoch))
              if producerId != existing.producerId || producerEpoch != existing.producerEpoch =>
              return InitProducerIdResult(Errors.ProducerFenced, -1L, -1)
            case _ => ()
          val (producerId, epoch) =
            if existing.producerEpoch >= Short.MaxValue - 1 then (current.nextProducerId, 0.toShort)
            else (existing.producerId, (existing.producerEpoch + 1).toShort)
          val completed = current.activeByTransactionalId.get(existing.transactionalId.get).toVector.map { active =>
            CompletedTransaction(
              active.transactionalId,
              active.producerId,
              active.producerEpoch,
              committed = false,
              offsetsApplied = true,
              active.ranges,
              Vector.empty,
              active.protocolVersion,
              if active.protocolVersion == TransactionProtocol.Version2 then producerId else -1L,
              if active.protocolVersion == TransactionProtocol.Version2 then epoch else -1
            )
          }
          val replacement = ProducerRegistration(producerId, epoch, transactionalId, timeoutMillis)
          val committed = commit(
            current.copy(
              version = current.version + 1L,
              nextProducerId = if producerId == current.nextProducerId then current.nextProducerId + 1L else current.nextProducerId,
              producers = current.producers.filterNot(_.transactionalId == transactionalId) :+ replacement,
              activeTransactions = current.activeTransactions.filterNot(_.transactionalId == existing.transactionalId.get),
              completedTransactions = current.completedTransactions ++ completed
            )
          )
          if committed then InitProducerIdResult(Errors.None, producerId, epoch)
          else InitProducerIdResult(Errors.CoordinatorNotAvailable, -1L, -1)
        case None =>
          if expectedProducer.nonEmpty then return InitProducerIdResult(Errors.ProducerFenced, -1L, -1)
          val producerId = current.nextProducerId
          val producer = ProducerRegistration(producerId, 0, transactionalId, timeoutMillis)
          val committed = commit(
            current.copy(
              version = current.version + 1L,
              nextProducerId = producerId + 1L,
              producers = current.producers :+ producer
            )
          )
          if committed then InitProducerIdResult(Errors.None, producerId, 0)
          else InitProducerIdResult(Errors.CoordinatorNotAvailable, -1L, -1)
  }

  def addPartitions(
                     transactionalId: String,
                     producerId: Long,
                     producerEpoch: Short,
                     partitions: Vector[TopicPartition]
                   ): Short = stateLock.exclusive {
    awaitTransactionalAppends(transactionalId)
    expireTransactionsLocked(System.currentTimeMillis())
    validateProducer(transactionalId, producerId, producerEpoch) match
      case error if error != Errors.None => error
      case _ =>
        current.activeByTransactionalId.get(transactionalId) match
          case Some(active) if active.producerId != producerId || active.producerEpoch != producerEpoch =>
            Errors.ProducerFenced
          case Some(active) if active.protocolVersion != TransactionProtocol.Version1 => Errors.InvalidTxnState
          case existing =>
            val registration = current.producerById(producerId)
            val active = existing.getOrElse(
              ActiveTransaction(
                transactionalId,
                producerId,
                producerEpoch,
                registration.transactionTimeoutMillis,
                System.currentTimeMillis(),
                Vector.empty,
                Vector.empty,
                Vector.empty,
                Vector.empty
              )
            )
            val next = active.copy(partitions = (active.partitions ++ partitions).distinct)
            val committed = commit(
              current.copy(
                version = current.version + 1L,
                activeTransactions = current.activeTransactions.filterNot(_.transactionalId == transactionalId) :+ next
              )
            )
            if committed then Errors.None else Errors.CoordinatorNotAvailable
  }

  def verifyPartitions(
                        transactionalId: String,
                        producerId: Long,
                        producerEpoch: Short,
                        partitions: Vector[TopicPartition]
                      ): Vector[(TopicPartition, Short)] = stateLock.exclusive {
    awaitTransactionalAppends(transactionalId)
    expireTransactionsLocked(System.currentTimeMillis())
    activeFor(transactionalId, producerId, producerEpoch) match
      case Left(error) => partitions.map(_ -> error)
      case Right(active) =>
        val enrolled = active.partitions.toSet
        partitions.map { partition =>
          partition -> (if enrolled(partition) then Errors.None else Errors.TransactionAbortable)
        }
  }

  private def awaitTransactionalAppends(transactionalId: String): Unit =
    while inFlightTransactionalAppends.getOrElse(transactionalId, 0) > 0 do stateLock.awaitChange()

  private def activeFor(
                         transactionalId: String,
                         producerId: Long,
                         producerEpoch: Short
                       ): Either[Short, ActiveTransaction] =
    validateProducer(transactionalId, producerId, producerEpoch) match
      case error if error != Errors.None => Left(error)
      case _ => current.activeByTransactionalId.get(transactionalId).toRight(Errors.InvalidTxnState)

  private def validateProducer(transactionalId: String, producerId: Long, producerEpoch: Short): Short =
    current.producerById.get(producerId) match
      case None => Errors.UnknownProducerId
      case Some(producer) if producer.transactionalId != Some(transactionalId) => Errors.InvalidProducerIdMapping
      case Some(producer) if producer.producerEpoch != producerEpoch => Errors.ProducerFenced
      case Some(_) => Errors.None

  private def expireTransactionsLocked(nowMillis: Long): Unit =
    val expired = current.activeTransactions.filter { active =>
      inFlightTransactionalAppends.getOrElse(active.transactionalId, 0) == 0 &&
        nowMillis - active.startedAtMillis >= active.timeoutMillis.toLong
    }
    if expired.nonEmpty then
      val (producers, nextProducerId, completed) = expired.foldLeft(
        (current.producers, current.nextProducerId, Vector.empty[CompletedTransaction])
      ) { case ((registrations, availableProducerId, completions), active) =>
        if active.protocolVersion == TransactionProtocol.Version2 then
          val registration = registrations.find(_.producerId == active.producerId).get
          val (bumped, nextAvailable) = bumpProducerIdentity(registration, availableProducerId)
          val updated = registrations.filterNot(_.transactionalId == Some(active.transactionalId)) :+ bumped
          val completion = CompletedTransaction(
            active.transactionalId,
            active.producerId,
            active.producerEpoch,
            committed = false,
            offsetsApplied = true,
            active.ranges,
            Vector.empty,
            TransactionProtocol.Version2,
            bumped.producerId,
            bumped.producerEpoch
          )
          (updated, nextAvailable, completions :+ completion)
        else
          val completion = CompletedTransaction(
            active.transactionalId,
            active.producerId,
            active.producerEpoch,
            committed = false,
            offsetsApplied = true,
            active.ranges,
            Vector.empty
          )
          (registrations, availableProducerId, completions :+ completion)
      }
      val ids = expired.map(_.transactionalId).toSet
      commit(
        current.copy(
          version = current.version + 1L,
          nextProducerId = nextProducerId,
          producers = producers,
          activeTransactions = current.activeTransactions.filterNot(value => ids(value.transactionalId)),
          completedTransactions = current.completedTransactions ++ completed
        )
      ): Unit

  private def bumpProducerIdentity(registration: ProducerRegistration, availableProducerId: Long): (ProducerRegistration, Long) =
    if registration.producerEpoch >= Short.MaxValue - 1 then
      ProducerRegistration(
        availableProducerId,
        0,
        registration.transactionalId,
        registration.transactionTimeoutMillis
      ) -> Math.addExact(availableProducerId, 1L)
    else registration.copy(producerEpoch = (registration.producerEpoch + 1).toShort) -> availableProducerId

  private def commit(next: DeliveryImage, includeStagedGroupOffsets: Boolean = false): Boolean =
    store.commit(next, durableLocal)
    current = next
    val committed =
      if includeStagedGroupOffsets then checkpoint.commitCombined()
      else checkpoint.commit()
    if committed then
      acknowledgedImage = current
      acknowledged = DeliveryReadView.from(current)
    else installCommittedImage(acknowledgedImage)
    committed

  def addOffsets(transactionalId: String, producerId: Long, producerEpoch: Short, groupId: String): Short = stateLock.exclusive {
    awaitTransactionalAppends(transactionalId)
    expireTransactionsLocked(System.currentTimeMillis())
    activeFor(transactionalId, producerId, producerEpoch) match
      case Left(error) => error
      case Right(active) if groupId.isEmpty => Errors.InvalidGroupId
      case Right(active) if active.protocolVersion != TransactionProtocol.Version1 => Errors.InvalidTxnState
      case Right(active) =>
        val next = active.copy(groups = (active.groups :+ groupId).distinct)
        if replaceActive(next) then Errors.None else Errors.CoordinatorNotAvailable
  }

  def stageOffsets(
                    transactionalId: String,
                    producerId: Long,
                    producerEpoch: Short,
                    groupId: String,
                    offsets: Vector[PendingOffset],
                    protocolVersion: Short = TransactionProtocol.Version1
                  ): Short = stateLock.exclusive {
    awaitTransactionalAppends(transactionalId)
    expireTransactionsLocked(System.currentTimeMillis())
    if groupId.isEmpty then return Errors.InvalidGroupId
    validateProducer(transactionalId, producerId, producerEpoch) match
      case error if error != Errors.None => error
      case _ =>
        val existing = current.activeByTransactionalId.get(transactionalId)
        if existing.exists(active => active.producerId != producerId || active.producerEpoch != producerEpoch) then
          return Errors.ProducerFenced
        if existing.exists(_.protocolVersion != protocolVersion) then return Errors.InvalidTxnState
        if protocolVersion == TransactionProtocol.Version1 && existing.forall(!_.groups.contains(groupId)) then
          return Errors.InvalidTxnState
        if protocolVersion != TransactionProtocol.Version1 && protocolVersion != TransactionProtocol.Version2 then
          return Errors.UnsupportedVersion
        val registration = current.producerById(producerId)
        val active = existing.getOrElse(
          ActiveTransaction(
            transactionalId,
            producerId,
            producerEpoch,
            registration.transactionTimeoutMillis,
            System.currentTimeMillis(),
            Vector.empty,
            Vector.empty,
            Vector.empty,
            Vector.empty,
            protocolVersion
          )
        )
        val keys = offsets.map(value => (value.groupId, value.topic, value.partition)).toSet
        val next = active.copy(
          groups = if protocolVersion == TransactionProtocol.Version2 then (active.groups :+ groupId).distinct else active.groups,
          pendingOffsets = active.pendingOffsets.filterNot(value => keys((value.groupId, value.topic, value.partition))) ++ offsets
        )
        if replaceActive(next) then Errors.None else Errors.CoordinatorNotAvailable
  }

  def endTransaction(
                      transactionalId: String,
                      producerId: Long,
                      producerEpoch: Short,
                      committed: Boolean
                    ): Short = endTransaction(transactionalId, producerId, producerEpoch, committed, TransactionProtocol.Version1).errorCode

  def endTransaction(
                      transactionalId: String,
                      producerId: Long,
                      producerEpoch: Short,
                      committed: Boolean,
                      protocolVersion: Short
                    ): EndTransactionResult = stateLock.exclusive {
    awaitTransactionalAppends(transactionalId)
    expireTransactionsLocked(System.currentTimeMillis())
    if !TransactionProtocol.supported(protocolVersion) then
      return EndTransactionResult(Errors.UnsupportedVersion)
    val retried = current.completedTransactions.reverseIterator.find { transaction =>
      transaction.transactionalId == transactionalId &&
        transaction.producerId == producerId &&
        transaction.producerEpoch == producerEpoch &&
        transaction.protocolVersion == protocolVersion
    }
    retried match
      case Some(transaction) if transaction.committed == committed =>
        return EndTransactionResult(Errors.None, transaction.resultingProducerId, transaction.resultingProducerEpoch)
      case Some(_) => return EndTransactionResult(Errors.InvalidTxnState)
      case None => ()
    activeFor(transactionalId, producerId, producerEpoch) match
      case Left(error) => EndTransactionResult(error)
      case Right(active) if active.protocolVersion != protocolVersion => EndTransactionResult(Errors.InvalidTxnState)
      case Right(active) =>
        val useAtomicSnapshot = !durableLocal && committed && active.pendingOffsets.nonEmpty
        val registration = current.producerById(producerId)
        val (resultingRegistration, resultingNextProducerId) =
          if protocolVersion == TransactionProtocol.Version2 then bumpProducerIdentity(registration, current.nextProducerId)
          else registration -> current.nextProducerId
        val completed = CompletedTransaction(
          transactionalId,
          producerId,
          producerEpoch,
          committed,
          offsetsApplied = !committed || active.pendingOffsets.isEmpty || useAtomicSnapshot,
          active.ranges,
          if committed then active.pendingOffsets else Vector.empty,
          protocolVersion,
          if protocolVersion == TransactionProtocol.Version2 then resultingRegistration.producerId else -1L,
          if protocolVersion == TransactionProtocol.Version2 then resultingRegistration.producerEpoch else -1
        )
        val next = current.copy(
          version = current.version + 1L,
          nextProducerId = resultingNextProducerId,
          producers =
            if protocolVersion == TransactionProtocol.Version2 then
              current.producers.filterNot(_.transactionalId == Some(transactionalId)) :+ resultingRegistration
            else current.producers,
          activeTransactions = current.activeTransactions.filterNot(_.transactionalId == transactionalId),
          completedTransactions = current.completedTransactions :+ completed
        )
        val transitionCommitted =
          if useAtomicSnapshot then
            groups.commitReplicatedOffsets(offsetValues(active.pendingOffsets)) {
              commit(next, includeStagedGroupOffsets = true)
            }
          else commit(next)
        if !transitionCommitted then return EndTransactionResult(Errors.CoordinatorNotAvailable)
        if committed && completed.pendingOffsets.nonEmpty && !useAtomicSnapshot then
          applyOffsets(completed.pendingOffsets)
          if !markOffsetsApplied(completed) then return EndTransactionResult(Errors.CoordinatorNotAvailable)
        EndTransactionResult(Errors.None, completed.resultingProducerId, completed.resultingProducerEpoch)
  }

  def append(
              transactionalId: Option[String],
              topic: String,
              partition: Int,
              records: Array[Byte],
              acknowledgements: Short,
              timeoutMillis: Int,
              replication: ReplicatedAppender,
              transactionProtocolVersion: Short = TransactionProtocol.Version1
            ): DeliveryAppendResult =
    val topicPartition = TopicPartition(topic, partition)
    val lock = partitionLocks.computeIfAbsent(topicPartition, _ => IoLock())
    lock.exclusive {
      val log = registry.partition(topic, partition)
      if log.isEmpty then return DeliveryAppendResult(Errors.UnknownTopicOrPartition, -1L)
      val batches =
        try RecordBatch.prepare(records, 0L).map(batch => RecordBatch.metadata(batch.bytes))
        catch case _: CorruptRecordException => return DeliveryAppendResult(Errors.CorruptMessage, -1L)
      if batches.isEmpty then return DeliveryAppendResult(Errors.InvalidRequest, -1L)
      val producerId = batches.head.producerId
      if batches.exists(batch => batch.producerId != producerId || batch.producerEpoch != batches.head.producerEpoch) then
        return DeliveryAppendResult(Errors.InvalidRequest, -1L)

      if producerId < 0L then
        if transactionalId.nonEmpty || batches.exists(_.transactional) then
          DeliveryAppendResult(Errors.InvalidTxnState, -1L)
        else fromReplication(replication.append(topic, partition, records, acknowledgements, timeoutMillis))
      else
        // A duplicate may return its original offset without ever reaching replication.append.
        // Reject stale routing before consulting local producer history or reserving a transaction.
        val routingError = replication.produceError(topic, partition)
        if routingError != Errors.None then return DeliveryAppendResult(routingError, -1L)
        val span = batches.last.lastOffset - batches.head.baseOffset
        val validation = stateLock.exclusive {
          expireTransactionsLocked(System.currentTimeMillis())
          validateBatchSequence(
            transactionalId,
            topicPartition,
            batches,
            log.get.recentBatches(producerId),
            transactionProtocolVersion
          ).map { _ =>
            transactionalId.map { id =>
              val firstOffset = log.get.logEndOffset
              val reservation = reserveTransactionalAppend(id, topicPartition, firstOffset)
              inFlightTransactionalAppends.update(id, inFlightTransactionalAppends.getOrElse(id, 0) + 1)
              reservation
            }
          }
        }
        validation match
          case Left(result) if result.errorCode == Errors.None && transactionalId.nonEmpty =>
            val committed = stateLock.exclusive {
              recordTransactionalRange(
                transactionalId.get,
                topicPartition,
                result.baseOffset,
                Math.addExact(result.baseOffset, span)
              )
            }
            if committed then result else DeliveryAppendResult(Errors.CoordinatorNotAvailable, -1L)
          case Left(result) => result
          case Right(reservation) =>
            try
              val appended = replication.append(topic, partition, records, acknowledgements, timeoutMillis)
              var coordinatorCommitted = true
              reservation.foreach { reserved =>
                if appended.baseOffset >= 0L && appended.baseOffset != reserved.firstOffset then
                  throw ProtocolException(
                    s"transactional append offset changed after reservation: reserved=${reserved.firstOffset}, appended=${appended.baseOffset}"
                  )
                else if appended.baseOffset >= 0L then
                  coordinatorCommitted = stateLock.exclusive {
                    recordTransactionalRange(
                      reserved.transactionalId,
                      reserved.topicPartition,
                      appended.baseOffset,
                      Math.addExact(appended.baseOffset, span)
                    )
                  }
              }
              if coordinatorCommitted then fromReplication(appended)
              else DeliveryAppendResult(Errors.CoordinatorNotAvailable, -1L)
            finally reservation.foreach(value => finishTransactionalAppend(value.transactionalId))
    }

  /** Transaction administration reads one complete acknowledged image without taking the mutation monitor. */
  def describeTransaction(transactionalId: String): Option[TransactionDescription] =
    val image = acknowledgedImage
    image.producerByTransactionalId.get(transactionalId).map { producer =>
      image.activeByTransactionalId.get(transactionalId) match
        case Some(active) =>
          TransactionDescription(
            transactionalId,
            TransactionState.Ongoing,
            active.timeoutMillis,
            active.startedAtMillis,
            producer.producerId,
            producer.producerEpoch,
            active.partitions.distinct.sortBy(value => (value.topic, value.partition))
          )
        case None =>
          TransactionDescription(
            transactionalId,
            TransactionState.Empty,
            producer.transactionTimeoutMillis,
            -1L,
            producer.producerId,
            producer.producerEpoch,
            Vector.empty
          )
    }

  def listTransactions(nowMillis: Long = System.currentTimeMillis()): Vector[TransactionListing] =
    val image = acknowledgedImage
    image.producers.iterator
      .flatMap { producer =>
        producer.transactionalId.map { transactionalId =>
          image.activeByTransactionalId.get(transactionalId) match
            case Some(active) =>
              TransactionListing(
                transactionalId,
                producer.producerId,
                TransactionState.Ongoing,
                Some(math.max(0L, nowMillis - active.startedAtMillis))
              )
            case None => TransactionListing(transactionalId, producer.producerId, TransactionState.Empty, None)
        }
      }
      .toVector
      .sortBy(_.transactionalId)

  def describeProducers(topic: String, partition: Int): Option[Vector[ProducerStateDescription]] =
    val image = acknowledgedImage
    registry.partition(topic, partition).map { log =>
      val activeStarts = image.activeTransactions.iterator
        .flatMap { transaction =>
          transaction.ranges.iterator
            .filter(range => range.topic == topic && range.partition == partition)
            .map(range => (transaction.producerId, transaction.producerEpoch) -> range.firstOffset)
        }
        .toMap
      log.latestProducerBatches.map { batch =>
        ProducerStateDescription(
          batch.producerId,
          batch.producerEpoch,
          batch.lastSequence,
          batch.maxTimestamp,
          activeStarts.get((batch.producerId, batch.producerEpoch))
        )
      }
    }

  def visible(topic: String, partition: Int, batch: RecordBatchMetadata): Boolean =
    visible(acknowledged, topic, partition, batch)

  private[cascade] def visible(
                                view: DeliveryReadView,
                                topic: String,
                                partition: Int,
                                batch: RecordBatchMetadata
                              ): Boolean =
    readMetrics.recordTransactionVisibility()
    view.visible(TopicPartition(topic, partition), batch)

  def latestOffset(topic: String, partition: Int, highWatermark: Long, readCommitted: Boolean): Long =
    if readCommitted then lastStableOffset(topic, partition, highWatermark) else highWatermark

  def lastStableOffset(topic: String, partition: Int, highWatermark: Long): Long =
    lastStableOffset(acknowledged, topic, partition, highWatermark)

  private[cascade] def lastStableOffset(
                                         view: DeliveryReadView,
                                         topic: String,
                                         partition: Int,
                                         highWatermark: Long
                                       ): Long =
    readMetrics.recordStableOffset()
    view.lastStableOffset(TopicPartition(topic, partition), highWatermark)

  override def close(): Unit =
    if closed.compareAndSet(false, true) then
      expirationExecutor.foreach(_.close())
      store.close()

  def expireNow(): Unit = stateLock.exclusive {
    expireTransactionsLocked(System.currentTimeMillis())
  }

  /** The staged and last-acknowledged images for isolating one in-flight delivery mutation. */
  private[cascade] def stagedImages: (DeliveryImage, DeliveryImage) = current -> acknowledgedImage

  /** Resolve the newest distributed image only after this service's mutation lock is held. */
  private[cascade] def installLatestImage(resolve: () => DeliveryImage): Unit = stateLock.exclusive {
    installCommittedImage(resolve())
  }

  private[cascade] def installCommittedImage(image: DeliveryImage): Unit = stateLock.exclusive {
    store.install(image)
    current = image
    acknowledgedImage = image
    acknowledged = DeliveryReadView.from(image)
    stateLock.signalChange()
  }

  private[cascade] def retentionFloor(topic: String, partition: Int, highWatermark: Long): Long =
    acknowledgedReadView.retentionFloor(TopicPartition(topic, partition), highWatermark)

  private[cascade] def acknowledgedReadView: DeliveryReadView = acknowledged

  private def validateBatchSequence(
                                     transactionalId: Option[String],
                                     topicPartition: TopicPartition,
                                     batches: Vector[RecordBatchMetadata],
                                     existing: Vector[RecordBatchMetadata],
                                     transactionProtocolVersion: Short
                                   ): Either[DeliveryAppendResult, Unit] =
    val first = batches.head
    val registration = current.producerById.get(first.producerId)
    if registration.isEmpty then return Left(DeliveryAppendResult(Errors.UnknownProducerId, -1L))
    if registration.get.producerEpoch != first.producerEpoch then
      return Left(DeliveryAppendResult(Errors.InvalidProducerEpoch, -1L))
    if registration.get.transactionalId != transactionalId then
      return Left(DeliveryAppendResult(Errors.InvalidProducerIdMapping, -1L))
    if batches.exists(_.control) then return Left(DeliveryAppendResult(Errors.InvalidRequest, -1L))
    if batches.exists(batch => batch.baseSequence < 0 || batch.recordCount <= 0) then
      return Left(DeliveryAppendResult(Errors.OutOfOrderSequenceNumber, -1L))
    if !sequencesAreContiguous(batches) then
      return Left(DeliveryAppendResult(Errors.OutOfOrderSequenceNumber, -1L))

    val sameEpoch = existing.filter(_.producerEpoch == first.producerEpoch)
    duplicateBaseOffset(batches, sameEpoch) match
      case Some(baseOffset) => return Left(DeliveryAppendResult(Errors.None, baseOffset))
      case None => ()

    val expected = sameEpoch.lastOption.map(batch => nextSequence(batch.lastSequence)).getOrElse(0)
    if first.baseSequence != expected then
      return Left(DeliveryAppendResult(Errors.OutOfOrderSequenceNumber, -1L))

    transactionalId match
      case Some(id) =>
        if transactionProtocolVersion == TransactionProtocol.Version2 then
          ensureTransactionPartition(id, first.producerId, first.producerEpoch, topicPartition) match
            case error if error != Errors.None => return Left(DeliveryAppendResult(error, -1L))
            case _ => ()
        activeFor(id, first.producerId, first.producerEpoch) match
          case Left(error) => Left(DeliveryAppendResult(error, -1L))
          case Right(active) if active.protocolVersion != transactionProtocolVersion =>
            Left(DeliveryAppendResult(Errors.InvalidTxnState, -1L))
          case Right(active) if !active.partitions.contains(topicPartition) =>
            Left(DeliveryAppendResult(Errors.InvalidTxnState, -1L))
          case Right(_) if batches.exists(!_.transactional) =>
            Left(DeliveryAppendResult(Errors.InvalidTxnState, -1L))
          case Right(_) => Right(())
      case None if batches.exists(_.transactional) => Left(DeliveryAppendResult(Errors.InvalidTxnState, -1L))
      case None => Right(())

  private def ensureTransactionPartition(
                                          transactionalId: String,
                                          producerId: Long,
                                          producerEpoch: Short,
                                          topicPartition: TopicPartition
                                        ): Short =
    current.activeByTransactionalId.get(transactionalId) match
      case Some(active) if active.producerId != producerId || active.producerEpoch != producerEpoch => Errors.ProducerFenced
      case Some(active) if active.protocolVersion != TransactionProtocol.Version2 => Errors.InvalidTxnState
      case Some(active) if active.partitions.contains(topicPartition) => Errors.None
      case existing =>
        val registration = current.producerById(producerId)
        val active = existing.getOrElse(
          ActiveTransaction(
            transactionalId,
            producerId,
            producerEpoch,
            registration.transactionTimeoutMillis,
            System.currentTimeMillis(),
            Vector.empty,
            Vector.empty,
            Vector.empty,
            Vector.empty,
            TransactionProtocol.Version2
          )
        )
        val next = active.copy(partitions = (active.partitions :+ topicPartition).distinct)
        if replaceActive(next) then Errors.None else Errors.CoordinatorNotAvailable

  private def duplicateBaseOffset(
                                   batches: Vector[RecordBatchMetadata],
                                   existing: Vector[RecordBatchMetadata]
                                 ): Option[Long] =
    existing.indices.iterator.flatMap { start =>
      val candidate = existing.slice(start, start + batches.length)
      Option.when(
        candidate.length == batches.length && candidate.zip(batches).forall { case (stored, incoming) =>
          stored.baseSequence == incoming.baseSequence &&
            stored.lastSequence == incoming.lastSequence &&
            stored.recordCount == incoming.recordCount &&
            stored.transactional == incoming.transactional
        }
      )(candidate.head.baseOffset)
    }.nextOption()

  private def sequencesAreContiguous(batches: Vector[RecordBatchMetadata]): Boolean =
    batches.sliding(2).forall {
      case Vector(previous, next) => next.baseSequence == nextSequence(previous.lastSequence)
      case _ => true
    }

  private def nextSequence(sequence: Int): Int = if sequence == Int.MaxValue then 0 else sequence + 1

  private def reserveTransactionalAppend(
                                          transactionalId: String,
                                          topicPartition: TopicPartition,
                                          firstOffset: Long
                                        ): TransactionReservation =
    current.activeByTransactionalId(transactionalId)
    TransactionReservation(transactionalId, topicPartition, firstOffset)

  private def recordTransactionalRange(
                                        transactionalId: String,
                                        topicPartition: TopicPartition,
                                        firstOffset: Long,
                                        lastOffset: Long
                                      ): Boolean =
    current.activeByTransactionalId.get(transactionalId) match
      case None => false
      case Some(active) =>
        val previous = active.ranges.find(range =>
          range.topic == topicPartition.topic && range.partition == topicPartition.partition
        )
        val updated = previous.fold(TransactionRange(topicPartition.topic, topicPartition.partition, firstOffset, lastOffset)) {
          range => range.copy(firstOffset = math.min(range.firstOffset, firstOffset), lastOffset = math.max(range.lastOffset, lastOffset))
        }
        val next = active.copy(
          ranges = active.ranges.filterNot(range =>
            range.topic == topicPartition.topic && range.partition == topicPartition.partition
          ) :+ updated
        )
        if next == active then true
        else replaceActive(next)

  private def finishTransactionalAppend(transactionalId: String): Unit = stateLock.exclusive {
    val remaining = inFlightTransactionalAppends.getOrElse(transactionalId, 0) - 1
    if remaining <= 0 then inFlightTransactionalAppends.remove(transactionalId): Unit
    else inFlightTransactionalAppends.update(transactionalId, remaining)
    stateLock.signalChange()
  }

  private def replaceActive(active: ActiveTransaction): Boolean =
    commit(
      current.copy(
        version = current.version + 1L,
        activeTransactions = current.activeTransactions.filterNot(_.transactionalId == active.transactionalId) :+ active
      )
    )

  private def fromReplication(result: ReplicatedAppendResult): DeliveryAppendResult =
    DeliveryAppendResult(result.errorCode, result.baseOffset)

  private def replayCommittedOffsets(): Unit = stateLock.exclusive {
    val pending = current.completedTransactions.filter(transaction => transaction.committed && !transaction.offsetsApplied)
    if pending.nonEmpty then
      pending.foreach(transaction => applyOffsets(transaction.pendingOffsets))
      val pendingSet = pending.toSet
      commit(
        current.copy(
          version = current.version + 1L,
          completedTransactions = current.completedTransactions.map { transaction =>
            if pendingSet(transaction) then transaction.copy(offsetsApplied = true) else transaction
          }
        )
      ): Unit
  }

  private def applyOffsets(values: Vector[PendingOffset]): Unit =
    offsetValues(values).groupBy(_.key.groupId).foreach { case (groupId, offsets) =>
      groups.commitOffsets(
        groupId,
        -1,
        "",
        offsets
      ): Unit
    }

  private def offsetValues(values: Vector[PendingOffset]): Vector[OffsetCommitValue] =
    val now = System.currentTimeMillis()
    values.map { value =>
      OffsetCommitValue(
        GroupOffsetKey(value.groupId, value.topic, value.partition),
        CommittedOffset(value.offset, value.leaderEpoch, value.metadata, now)
      )
    }

  private def markOffsetsApplied(completed: CompletedTransaction): Boolean =
    commit(
      current.copy(
        version = current.version + 1L,
        completedTransactions = current.completedTransactions.map { transaction =>
          if transaction == completed then transaction.copy(offsetsApplied = true) else transaction
        }
      )
    )

  private def recoverActiveRanges(): Unit = stateLock.exclusive {
    val covered = current.completedTransactions.flatMap(_.ranges).toSet
    val recovered = current.activeTransactions.map { active =>
      val discovered = active.partitions.flatMap { topicPartition =>
        registry.partition(topicPartition.topic, topicPartition.partition).flatMap { log =>
          val batches = log.producerBatches(active.producerId).filter { batch =>
            batch.producerEpoch == active.producerEpoch && batch.transactional &&
              !covered.exists(range =>
                range.topic == topicPartition.topic && range.partition == topicPartition.partition &&
                  batch.baseOffset >= range.firstOffset && batch.lastOffset <= range.lastOffset
              )
          }
          if batches.isEmpty then None
          else Some(
            TransactionRange(
              topicPartition.topic,
              topicPartition.partition,
              batches.map(_.baseOffset).min,
              batches.map(_.lastOffset).max
            )
          )
        }
      }
      active.copy(ranges = mergeRanges(active.ranges ++ discovered))
    }
    if recovered != current.activeTransactions then
      commit(current.copy(version = current.version + 1L, activeTransactions = recovered)): Unit
  }

  private def mergeRanges(values: Vector[TransactionRange]): Vector[TransactionRange] =
    values.groupBy(value => (value.topic, value.partition)).toVector.sortBy(_._1).map { case ((topic, partition), ranges) =>
      TransactionRange(topic, partition, ranges.map(_.firstOffset).min, ranges.map(_.lastOffset).max)
    }
