package cascade.delivery

import cascade.protocol.{ByteCursor, ByteWriter}
import cascade.storage.TopicPartition

final case class ProducerRegistration(
                                       producerId: Long,
                                       producerEpoch: Short,
                                       transactionalId: Option[String],
                                       transactionTimeoutMillis: Int
                                     )

final case class TransactionRange(topic: String, partition: Int, firstOffset: Long, lastOffset: Long)

final case class PendingOffset(
                                groupId: String,
                                topic: String,
                                partition: Int,
                                offset: Long,
                                leaderEpoch: Int,
                                metadata: Option[String]
                              )

object TransactionProtocol:
  val Version1: Short = 1
  val Version2: Short = 2

  def supported(version: Short): Boolean = version == Version1 || version == Version2

final case class ActiveTransaction(
                                    transactionalId: String,
                                    producerId: Long,
                                    producerEpoch: Short,
                                    timeoutMillis: Int,
                                    startedAtMillis: Long,
                                    partitions: Vector[TopicPartition],
                                    ranges: Vector[TransactionRange],
                                    groups: Vector[String],
                                    pendingOffsets: Vector[PendingOffset],
                                    protocolVersion: Short = TransactionProtocol.Version1
                                  ):
  require(TransactionProtocol.supported(protocolVersion), s"unsupported transaction protocol version: $protocolVersion")

final case class CompletedTransaction(
                                       transactionalId: String,
                                       producerId: Long,
                                       producerEpoch: Short,
                                       committed: Boolean,
                                       offsetsApplied: Boolean,
                                       ranges: Vector[TransactionRange],
                                       pendingOffsets: Vector[PendingOffset],
                                       protocolVersion: Short = TransactionProtocol.Version1,
                                       resultingProducerId: Long = -1L,
                                       resultingProducerEpoch: Short = -1
                                     ):
  require(TransactionProtocol.supported(protocolVersion), s"unsupported transaction protocol version: $protocolVersion")
  require(
    protocolVersion != TransactionProtocol.Version2 || (resultingProducerId >= 0L && resultingProducerEpoch >= 0),
    "transaction protocol v2 completion requires the resulting producer identity"
  )

enum TransactionState(val wireName: String):
  case Empty extends TransactionState("Empty")
  case Ongoing extends TransactionState("Ongoing")

final case class TransactionDescription(
                                         transactionalId: String,
                                         state: TransactionState,
                                         transactionTimeoutMillis: Int,
                                         transactionStartTimeMillis: Long,
                                         producerId: Long,
                                         producerEpoch: Short,
                                         partitions: Vector[TopicPartition]
                                       )

final case class TransactionListing(
                                     transactionalId: String,
                                     producerId: Long,
                                     state: TransactionState,
                                     durationMillis: Option[Long]
                                   )

final case class ProducerStateDescription(
                                           producerId: Long,
                                           producerEpoch: Short,
                                           lastSequence: Int,
                                           lastTimestamp: Long,
                                           currentTransactionStartOffset: Option[Long]
                                         )

final case class DeliveryImage(
                                version: Long,
                                nextProducerId: Long,
                                producers: Vector[ProducerRegistration],
                                activeTransactions: Vector[ActiveTransaction],
                                completedTransactions: Vector[CompletedTransaction]
                              ):
  lazy val producerById: Map[Long, ProducerRegistration] = producers.map(value => value.producerId -> value).toMap
  lazy val producerByTransactionalId: Map[String, ProducerRegistration] =
    producers.flatMap(value => value.transactionalId.map(_ -> value)).toMap
  lazy val activeByTransactionalId: Map[String, ActiveTransaction] =
    activeTransactions.map(value => value.transactionalId -> value).toMap

object DeliveryImage:
  val Empty: DeliveryImage = DeliveryImage(0L, 1L, Vector.empty, Vector.empty, Vector.empty)

object DeliveryCodec:
  private val Magic = 0xca5cade2
  private val CurrentFormat: Short = 3

  def encode(image: DeliveryImage): Array[Byte] =
    val writer = ByteWriter()
    writer.writeInt(Magic).writeShort(CurrentFormat)
    writeBody(writer, image, legacy = false)
    writer.result()

  private def writeBody(writer: ByteWriter, image: DeliveryImage, legacy: Boolean): Unit =
    writer.writeLong(image.version).writeLong(image.nextProducerId)
    writer.writeArray(image.producers) { producer =>
      writer.writeLong(producer.producerId)
      writer.writeShort(producer.producerEpoch)
      writer.writeNullableString(producer.transactionalId)
      writer.writeInt(producer.transactionTimeoutMillis): Unit
    }
    writer.writeArray(image.activeTransactions)(writeActive(writer, _, legacy))
    writer.writeArray(image.completedTransactions)(writeCompleted(writer, _, legacy)): Unit

  private def writeActive(writer: ByteWriter, value: ActiveTransaction, legacy: Boolean): Unit =
    writer.writeString(value.transactionalId)
    writer.writeLong(value.producerId)
    writer.writeShort(value.producerEpoch)
    writer.writeInt(value.timeoutMillis)
    writer.writeLong(value.startedAtMillis)
    writer.writeArray(value.partitions)(writeTopicPartition(writer, _))
    writer.writeArray(value.ranges)(writeRange(writer, _))
    writer.writeArray(value.groups)(writer.writeString)
    writer.writeArray(value.pendingOffsets)(writeOffset(writer, _))
    if !legacy then writer.writeShort(value.protocolVersion): Unit

  private def writeTopicPartition(writer: ByteWriter, value: TopicPartition): Unit =
    writer.writeString(value.topic).writeInt(value.partition): Unit

  private def writeRange(writer: ByteWriter, value: TransactionRange): Unit =
    writer.writeString(value.topic).writeInt(value.partition).writeLong(value.firstOffset).writeLong(value.lastOffset): Unit

  private def writeOffset(writer: ByteWriter, value: PendingOffset): Unit =
    writer.writeString(value.groupId)
    writer.writeString(value.topic)
    writer.writeInt(value.partition)
    writer.writeLong(value.offset)
    writer.writeInt(value.leaderEpoch)
    writer.writeNullableString(value.metadata): Unit

  private def writeCompleted(writer: ByteWriter, value: CompletedTransaction, legacy: Boolean): Unit =
    writer.writeString(value.transactionalId)
    writer.writeLong(value.producerId)
    writer.writeShort(value.producerEpoch)
    writer.writeBoolean(value.committed)
    writer.writeBoolean(value.offsetsApplied)
    writer.writeArray(value.ranges)(writeRange(writer, _))
    writer.writeArray(value.pendingOffsets)(writeOffset(writer, _))
    if !legacy then
      writer.writeShort(value.protocolVersion)
      writer.writeLong(value.resultingProducerId)
      writer.writeShort(value.resultingProducerEpoch): Unit

  def decode(bytes: Array[Byte]): DeliveryImage =
    val probe = ByteCursor(bytes)
    val (cursor, format) =
      if probe.readInt() == Magic then (probe, probe.readShort())
      else (ByteCursor(bytes), 0.toShort)
    if format < 0 || format > CurrentFormat then throw cascade.protocol.ProtocolException(s"unsupported delivery format: $format")
    readBody(cursor, format)

  private def readBody(cursor: ByteCursor, format: Short): DeliveryImage =
    val version = cursor.readLong()
    val nextProducerId = cursor.readLong()
    val producers = cursor.readArray {
      ProducerRegistration(cursor.readLong(), cursor.readShort(), cursor.readNullableString(), cursor.readInt())
    }
    val active = cursor.readArray(readActive(cursor, format))
    val completed = cursor.readArray(readCompleted(cursor, format))
    cursor.ensureFullyRead()
    DeliveryImage(version, nextProducerId, producers, active, completed)

  private def readActive(cursor: ByteCursor, format: Short): ActiveTransaction =
    ActiveTransaction(
      cursor.readString(),
      cursor.readLong(),
      cursor.readShort(),
      cursor.readInt(),
      cursor.readLong(),
      cursor.readArray(readTopicPartition(cursor)),
      cursor.readArray(readRange(cursor)),
      cursor.readArray(cursor.readString()),
      cursor.readArray(readOffset(cursor)),
      if format >= 2 then cursor.readShort() else TransactionProtocol.Version1
    )

  private def readTopicPartition(cursor: ByteCursor): TopicPartition =
    TopicPartition(cursor.readString(), cursor.readInt())

  private def readRange(cursor: ByteCursor): TransactionRange =
    TransactionRange(cursor.readString(), cursor.readInt(), cursor.readLong(), cursor.readLong())

  private def readOffset(cursor: ByteCursor): PendingOffset =
    PendingOffset(
      cursor.readString(),
      cursor.readString(),
      cursor.readInt(),
      cursor.readLong(),
      cursor.readInt(),
      cursor.readNullableString()
    )

  private def readCompleted(cursor: ByteCursor, format: Short): CompletedTransaction =
    CompletedTransaction(
      cursor.readString(),
      cursor.readLong(),
      cursor.readShort(),
      cursor.readBoolean(),
      cursor.readBoolean(),
      cursor.readArray(readRange(cursor)),
      cursor.readArray(readOffset(cursor)),
      if format >= 3 then cursor.readShort() else TransactionProtocol.Version1,
      if format >= 3 then cursor.readLong() else -1L,
      if format >= 3 then cursor.readShort() else -1.toShort
    )

  /** Format 9–11 voters fingerprint the unversioned delivery image, including empty images. */
  private[cascade] def encodeLegacy(image: DeliveryImage): Array[Byte] =
    require(image.activeTransactions.forall(_.protocolVersion == TransactionProtocol.Version1) &&
      image.completedTransactions.forall(t => t.protocolVersion == TransactionProtocol.Version1 &&
        t.resultingProducerId == -1L && t.resultingProducerEpoch == -1), "legacy delivery image cannot represent transaction v2")
    val writer = ByteWriter()
    writeBody(writer, image, legacy = true)
    writer.result()
