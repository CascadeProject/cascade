package cascade.cluster

import cascade.broker.BrokerConfig
import cascade.concurrent.IoLock
import cascade.coordinator.*
import cascade.protocol.{ByteCursor, ByteWriter, Errors}
import cascade.security.*
import cascade.storage.{CleanupPolicy, CreateTopicResult, TopicLifecyclePolicy, TopicRegistry}

import java.util.concurrent.*
import java.util.concurrent.atomic.AtomicBoolean
import scala.collection.mutable

final case class ClusterCreateResult(errorCode: Short, message: Option[String])

final case class PartitionReassignmentRequest(topic: String, partition: Int, replicas: Option[Vector[Int]])

final case class PartitionReassignmentResult(topic: String, partition: Int, errorCode: Short, message: Option[String])

final case class AlterReassignmentsResult(
                                           errorCode: Short,
                                           message: Option[String],
                                           partitions: Vector[PartitionReassignmentResult]
                                         )

final case class OngoingPartitionReassignment(
                                               topic: String,
                                               partition: Int,
                                               replicas: Vector[Int],
                                               addingReplicas: Vector[Int],
                                               removingReplicas: Vector[Int]
                                             )

final case class ListReassignmentsResult(
                                          errorCode: Short,
                                          message: Option[String],
                                          partitions: Vector[OngoingPartitionReassignment]
                                        )

final case class MembershipChangeResult(errorCode: Short, message: Option[String])

private enum ControllerRole:
  case Follower, Candidate, Leader

private final case class MetadataPosition(term: Long, version: Long):
  def atLeast(other: MetadataPosition): Boolean =
    term > other.term || (term == other.term && version >= other.version)

private final case class HeartbeatResult(
                                          accepted: Boolean,
                                          responseTerm: Long,
                                          metadataPosition: MetadataPosition
                                        )

private final case class ReplicaRecoveryTarget(
                                                topic: String,
                                                partition: Int,
                                                leaderId: Int,
                                                leaderEpoch: Int,
                                                followerId: Int
                                              )

/** Durable metadata quorum with persisted controller election, broker fencing, and dynamic membership. */
final class ClusterManager(config: BrokerConfig, registry: TopicRegistry, localNode: ClusterNode, peerClient: PeerTransport)
  extends AutoCloseable:
  private lazy val coordinatorShardQuorum = coordinatorShardStore.map { store =>
    CoordinatorShardQuorum(
      config.nodeId,
      store,
      config.coordinatorQuorum,
      () => effectiveMembership,
      () => currentTerm,
      replicateCoordinatorQuorum,
      installIndependentCoordinator,
      queryCoordinatorDecisions,
      queryCoordinatorStates
    )
  }
  private val enabled = config.clusterNodes.nonEmpty
  private val bootstrapNodes = if enabled then config.clusterNodes.sortBy(_.id) else Vector(localNode)
  private val brokerMembership = BrokerMembership(bootstrapNodes, localNode)
  private val controllerElection = ControllerElection(
    config.nodeId,
    config.controllerId,
    config.controllerHeartbeatMillis,
    config.controllerElectionTimeoutMillis
  )
  private val closed = AtomicBoolean(false)
  private val controllerLock = IoLock()
  private val metadataMutationLock = IoLock()
  private val peerExecutor: ExecutorService = Executors.newVirtualThreadPerTaskExecutor()
  private val metadataStore =
    Option.when(enabled)(
      MetadataStore(
        config.dataDirectory.resolve(".cascade").resolve("cluster-metadata.log"),
        config.storageLifecycle.journalCompactionBytes
      )
    )
  private val controllerStore =
    Option.when(enabled)(ControllerStateStore(config.dataDirectory.resolve(".cascade").resolve("controller-state.log")))
  @volatile private var current = metadataStore.map(_.metadata).getOrElse(ClusterMetadata.Empty)
  private val metadataTransfers = MetadataTransferMetrics()
  private val quotaLedger = ClusterQuotaLedger(config.security.resources)
  private val coordinatorShardStore = Option.when(enabled)(CoordinatorShardStore(
    config.dataDirectory.resolve(".cascade").resolve("coordinator-quorum"),
    current.coordinator,
    config.coordinatorQuorum.journalCompactionBytes
  ))
  private val recoveredControllerState = controllerStore.map(_.state).getOrElse(ControllerState.Empty)
  if current.featureLevels.getOrElse(ClusterFeature.IndependentCoordinator, 0.toShort) >= 1 then
    coordinatorShardStore.foreach(store => current = current.copy(coordinator = store.metadata))
  private val initialControllerState =
    if current.controllerTerm > recoveredControllerState.term then
      val updated = ControllerState(current.controllerTerm, None)
      controllerStore.foreach(_.persist(updated))
      updated
    else recoveredControllerState
  private val missedHeartbeats = mutable.HashMap.empty[Int, Int]
  private val pendingRecoveryReleases = mutable.HashMap.empty[ReplicaRecoveryTarget, Boolean]
  private val peerCapabilities = mutable.HashMap.empty[Int, PeerCapabilities]
  private val recoveringNodes = ConcurrentHashMap.newKeySet[Int]()
  private val monitor: Option[ScheduledExecutorService] = Option.when(enabled) {
    Executors.newSingleThreadScheduledExecutor(Thread.ofPlatform().daemon().name("cascade-cluster-monitor").factory())
  }
  private var lastMetadataDelta: Option[MetadataDelta] = None
  @volatile private var currentTerm = initialControllerState.term
  @volatile private var votedFor = initialControllerState.votedFor
  @volatile private var role = if enabled then ControllerRole.Follower else ControllerRole.Leader
  @volatile private var electedControllerId = if enabled then -1 else config.nodeId
  @volatile private var controllerReady = !enabled
  @volatile private var lastControllerContactNanos = if enabled then 0L else System.nanoTime()
  @volatile private var lastQuorumContactNanos = if enabled then 0L else System.nanoTime()
  @volatile private var electionDeadlineNanos = Long.MaxValue
  @volatile private var nextHeartbeatNanos = 0L
  @volatile private var replicationManager: ReplicationManager | Null = null
  @volatile private var coordinatorInstaller: CoordinatorImageInstaller | Null = null
  @volatile private var installedCoordinatorVersion = -1L
  @volatile private var installedCoordinatorShardVersions = Vector.fill(CoordinatorShard.Count)(-1L)
  private val coordinatorPublisher = Option.when(enabled) {
    CoordinatorDeltaBatcher(config.coordinatorPublication, publishCoordinatorBatch)
  }

  def metadataJournalSnapshot: MetadataJournalSnapshot = metadataStore.map(_.snapshot).getOrElse(MetadataJournalSnapshot.Empty)

  def shardObjectSnapshot: ShardObjectSnapshot = metadataStore.map(_.objectSnapshot).getOrElse(ShardObjectSnapshot())

  def metadataTransferSnapshot: MetadataTransferSnapshot = metadataTransfers.snapshot

  def distributedQuotaSnapshot: DistributedQuotaSnapshot = quotaLedger.snapshot

  def coordinatorPublicationSnapshot: CoordinatorPublicationSnapshot =
    coordinatorPublisher.map(_.snapshot).getOrElse(CoordinatorPublicationSnapshot())

  def coordinatorQuorumSnapshot: CoordinatorQuorumSnapshot =
    coordinatorShardQuorum.map(_.snapshot).getOrElse(CoordinatorQuorumSnapshot())

  applyMetadata(current)
  controllerLock.exclusive(resetElectionDeadlineLocked(System.nanoTime(), initial = true))

  def attachReplicationManager(manager: ReplicationManager): Unit = controllerLock.exclusive {
    if replicationManager != null then throw IllegalStateException("replication manager is already attached")
    replicationManager = manager
  }

  def attachCoordinatorInstaller(installer: CoordinatorMetadata => Unit): Unit =
    val initial = controllerLock.exclusive {
      if coordinatorInstaller != null then throw IllegalStateException("coordinator installer is already attached")
      coordinatorInstaller = CoordinatorImageInstaller { metadata =>
        installer(metadata)
        coordinatorStateInstalled(metadata)
      }
      current.coordinator
    }
    installer(initial)
    coordinatorStateInstalled(initial)

  private[cascade] def coordinatorStateInstalled(metadata: CoordinatorMetadata): Unit = controllerLock.exclusive {
    coordinatorShardsInstalled(metadata, Vector.tabulate(CoordinatorShard.Count)(identity))
  }

  private[cascade] def coordinatorShardsInstalled(metadata: CoordinatorMetadata, shards: Iterable[Int]): Unit = controllerLock.exclusive {
    shards.foreach { shard =>
      if CoordinatorShard.valid(shard) then
        installedCoordinatorShardVersions = installedCoordinatorShardVersions.updated(
          shard,
          math.max(installedCoordinatorShardVersions(shard), metadata.shardVersion(shard))
        )
    }
    installedCoordinatorVersion = math.max(installedCoordinatorVersion, metadata.version)
  }

  def start(): Unit =
    if enabled && replicationManager == null then throw IllegalStateException("replication manager is not attached")
    if supportsFeature(ClusterFeature.IndependentCoordinator) then coordinatorShardQuorum.foreach(_ => ())
    monitor.foreach { executor =>
      val interval = math.max(50L, config.controllerHeartbeatMillis.toLong / 2L)
      executor.scheduleWithFixedDelay(
        () =>
          try monitorCluster()
          catch case error: Throwable => System.err.println(s"Cascade cluster monitor failed: ${error.getMessage}"),
        50L,
        interval,
        TimeUnit.MILLISECONDS
      ): Unit
    }

  def isEnabled: Boolean = enabled

  def clusterNodes: Vector[ClusterNode] =
    if enabled then brokerMembership.nodes(current) else Vector(localNode)

  /** Rendezvous hashing keeps unrelated coordinator keys distributed and minimizes movement as voters change. */
  def coordinatorNode(key: String): Option[ClusterNode] =
    coordinatorNode(CoordinatorKey.group(key))

  def reserveClusterQuota(
                           kind: QuotaKind,
                           principal: String,
                           bytes: Int,
                           rejectExcess: Boolean,
                           limit: QuotaLimit
                         ): Option[QuotaDecision] =
    if !enabled || !supportsFeature(ClusterFeature.DistributedQuotas, 2) then None
    else
      val term = currentTerm
      val request = ClusterQuotaReservation(kind, principal, bytes, rejectExcess, limit, term)
      val result = controllerNode match
        case Some(controller) if controller.id == config.nodeId => reserveQuotaOnController(request)
        case Some(controller) =>
          quotaLedger.recordForwarded()
          try
            val response = peerClient.call(
              controller,
              InternalApi.QuotaReserve,
              DistributedQuotaCodec.encodeReservation(request),
              config.peerTimeoutMillis
            )
            DistributedQuotaCodec.decodeResult(response)
          catch
            case error: Throwable =>
              quotaLedger.recordFailure()
              throw IllegalStateException("cluster quota coordinator is unavailable", error)
        case None =>
          quotaLedger.recordFailure()
          throw IllegalStateException("cluster quota controller election is in progress")
      if result.errorCode != Errors.None || result.controllerTerm != term then
        quotaLedger.recordFailure()
        throw IllegalStateException(
          s"cluster quota reservation failed with error ${result.errorCode} in term ${result.controllerTerm}; expected term $term"
        )
      Some(result.decision.getOrElse {
        quotaLedger.recordFailure()
        throw IllegalStateException("cluster quota coordinator returned no decision")
      })

  def controllerNode: Option[ClusterNode] = knownNode(electedControllerId)

  private def knownNode(nodeId: Int): Option[ClusterNode] =
    brokerMembership.knownNode(current, nodeId)

  private def reserveQuotaOnController(request: ClusterQuotaReservation): cascade.security.ClusterQuotaResult = controllerLock.exclusive {
    if !supportsFeature(ClusterFeature.DistributedQuotas, 2) then
      cascade.security.ClusterQuotaResult(Errors.UnsupportedVersion, None, currentTerm)
    else if !isActiveController || request.controllerTerm != currentTerm then
      cascade.security.ClusterQuotaResult(Errors.NotController, None, currentTerm)
    else
      quotaLedger.activateTerm(currentTerm): Unit
      quotaLedger.reserve(request)
  }

  def supportsFeature(name: String, minimumLevel: Short = 1): Boolean =
    !enabled || current.featureLevels.getOrElse(name, 0.toShort) >= minimumLevel

  def ownsCoordinator(key: String): Boolean =
    ownsCoordinator(CoordinatorKey.group(key))

  def ownsCoordinator(key: CoordinatorKey): Boolean =
    isAssignedCoordinator(key) && !isBrokerFenced &&
      installedCoordinatorVersion >= 0L &&
      (if supportsFeature(ClusterFeature.CoordinatorDeltas) then
        installedCoordinatorShardVersions(key.shard) >= current.coordinator.shardVersion(key.shard)
      else installedCoordinatorVersion >= current.coordinator.version)

  private[cascade] def isAssignedCoordinator(key: CoordinatorKey): Boolean = coordinatorNode(key).exists(_.id == config.nodeId)

  def coordinatorNode(key: CoordinatorKey): Option[ClusterNode] =
    val image = current
    CoordinatorRouter.owner(
      key,
      enabled,
      localNode,
      brokerMembership.knownNode(image, electedControllerId),
      brokerMembership.effective(image),
      image.unavailableBrokerIds,
      image.featureLevels
    )

  def isBrokerFenced: Boolean = enabled && controllerLock.exclusive(brokerFencedLocked)

  private def brokerFencedLocked: Boolean =
    if !journalsHealthy then true
    else
      val now = System.nanoTime()
      role match
        case ControllerRole.Leader =>
          !controllerReady || current.controllerTerm != currentTerm || leaseExpired(lastQuorumContactNanos, now)
        case _ =>
          !controllerReady || electedControllerId < 0 || current.controllerTerm != currentTerm ||
            leaseExpired(lastControllerContactNanos, now)

  /** Check lease and partition ownership in the same view. A stale client route must trigger
   * Kafka metadata refresh, not the non-retriable BROKER_NOT_AVAILABLE used by peer RPCs.
   */
  private[cluster] def clientLeader(topic: String, index: Int): Either[Short, PartitionMetadata] =
    controllerLock.exclusive {
      if brokerFencedLocked then Left(Errors.NotLeaderOrFollower)
      else partition(topic, index) match
        case None => Left(Errors.UnknownTopicOrPartition)
        case Some(metadata) if metadata.leaderId != config.nodeId => Left(Errors.NotLeaderOrFollower)
        case Some(metadata) => Right(metadata)
    }

  private[cascade] def clientLeaderError(topic: String, index: Int): Short =
    if !enabled then Errors.None else clientLeader(topic, index).fold(identity, _ => Errors.None)

  private def leaseExpired(contactNanos: Long, nowNanos: Long): Boolean =
    !controllerElection.hasLease(contactNanos, nowNanos)

  def controllerId: Int = electedControllerId

  def controllerTerm: Long = currentTerm

  def metadataVersion: Long = current.version

  /** Broker availability remains readable while controller election is in progress. */
  def unavailableBrokerIds: Set[Int] = controllerLock.exclusive(current.unavailableBrokerIds)

  def clusterSnapshotPosition: ClusterSnapshotPosition = controllerLock.exclusive {
    val image = current
    ClusterSnapshotPosition(
      electedControllerId,
      currentTerm,
      image.version,
      image.fingerprint.map(byte => f"${byte & 0xff}%02x").mkString,
      effectiveMembership,
      image.unavailableBrokerIds,
      image.topics
    )
  }

  def quorumMembership: QuorumMembership = effectiveMembership

  def coordinatorMetadata: CoordinatorMetadata =
    if supportsFeature(ClusterFeature.IndependentCoordinator) then coordinatorShardQuorum.map(_.metadata).getOrElse(current.coordinator)
    else current.coordinator

  def negotiatedCapabilities: Either[String, NegotiatedCapabilities] = controllerLock.exclusive {
    val committedVoterIds = effectiveMembership.voterIds
    NegotiatedCapabilities.across(
      effectiveMembership.voters.map(voter =>
        if voter.id == config.nodeId then PeerCapabilities.Current
        else capabilityForLocked(voter.id, committedVoterIds)
      )
    )
  }

  private def effectiveMembership: QuorumMembership =
    brokerMembership.effective(current)

  /**
   * A committed voter has already been admitted by a controller that negotiated the current image. Preserve that
   * compatibility proof across controller failover even when the voter is temporarily offline. Prospective voters do
   * not receive this floor: they must advertise compatible capabilities before they can join the quorum.
   */
  private def capabilityForLocked(nodeId: Int, committedVoterIds: Set[Int]): PeerCapabilities =
    peerCapabilities.getOrElse(
      nodeId,
      if committedVoterIds.contains(nodeId) then
        val requiredFormat = MetadataCodec.minimumRequiredFormat(current)
        PeerCapabilities(
          "committed-metadata",
          MetadataCodec.MinimumReadableFormat,
          math.max(PeerCapabilities.Legacy100.maxMetadataFormat.toInt, requiredFormat.toInt).toShort,
          current.featureLevels
        )
      else PeerCapabilities.Legacy100
    )

  /** Commits one complete coordinator image, forwarding to the active controller when necessary. */
  def commitCoordinatorState(
                              expectedVersion: Long,
                              groupState: Vector[Byte],
                              deliveryState: Vector[Byte]
                            ): Boolean =
    if !enabled then true
    else
      controllerNode match
        case Some(controller) if controller.id == config.nodeId =>
          metadataMutationLock.exclusive {
            commitCoordinatorOnController(expectedVersion, groupState, deliveryState) == Errors.None
          }
        case Some(controller) => forwardCoordinatorCommit(controller, expectedVersion, groupState, deliveryState)
        case None => false

  def commitCoordinatorDelta(delta: CoordinatorDelta): Boolean =
    if !supportsFeature(ClusterFeature.CoordinatorDeltas) then false
    else if supportsFeature(ClusterFeature.IndependentCoordinator) then coordinatorShardQuorum.exists(_.commit(delta))
    else controllerNode match
      case Some(controller) if controller.id == config.nodeId =>
        coordinatorPublisher.exists(_.submit(delta) == Errors.None)
      case Some(controller) =>
        try
          val response = peerClient.call(controller, InternalApi.CoordinatorDeltaCommit, CoordinatorDeltaCodec.encode(delta), config.peerTimeoutMillis)
          val accepted = response.readShort() == Errors.None
          response.ensureFullyRead()

          // The quorum replication usually installed this write before its coordinator reply arrived.
          // Refresh after rejection or when this owner missed replication; never infer success from local state alone.
          def includesAcknowledgedWrite: Boolean = controllerLock.exclusive {
            current.controllerTerm == delta.controllerTerm && CoordinatorShardState.includes(current.coordinator, delta)
          }

          val alreadyReplicated = accepted && includesAcknowledgedWrite
          val refreshed = alreadyReplicated || synchronizeFrom(controller)
          accepted && refreshed && includesAcknowledgedWrite
        catch case _: Throwable => false
      case None => false

  def topicNames: Vector[String] = if enabled then current.topics.map(_.name).sorted else registry.topicNames

  def partition(topic: String, partition: Int): Option[PartitionMetadata] =
    this.topic(topic).flatMap(_.partitions.lift(partition))

  def topic(name: String): Option[TopicMetadata] = if enabled then current.byName.get(name) else None

  def validateTopic(name: String, partitions: Int, replicationFactor: Int): ClusterCreateResult = controllerLock.exclusive {
    if !registry.validateTopicName(name) then ClusterCreateResult(Errors.InvalidTopic, Some("invalid topic name"))
    else if partitions <= 0 then ClusterCreateResult(Errors.InvalidPartitions, Some("partition count must be positive"))
    else if replicationFactor <= 0 || replicationFactor > clusterNodes.size then
      ClusterCreateResult(Errors.InvalidReplicationFactor, Some("replication factor exceeds the configured cluster"))
    else if (if enabled then current.byName.contains(name) else registry.partitions(name).nonEmpty) then
      ClusterCreateResult(Errors.TopicAlreadyExists, Some(s"Topic '$name' already exists"))
    else ClusterCreateResult(Errors.None, None)
  }

  def createTopic(name: String, partitions: Int, replicationFactor: Int): ClusterCreateResult =
    if !enabled then
      if replicationFactor != 1 then
        ClusterCreateResult(Errors.InvalidReplicationFactor, Some("single-node mode requires replication factor 1"))
      else localCreate(name, partitions)
    else
      controllerNode match
        case Some(controller) if controller.id == config.nodeId =>
          metadataMutationLock.exclusive(createOnController(name, partitions, replicationFactor))
        case Some(controller) => forwardCreateTopic(controller, name, partitions, replicationFactor)
        case None => ClusterCreateResult(Errors.CoordinatorNotAvailable, Some("controller election is in progress"))

  def alterPartitionReassignments(
                                   requests: Vector[PartitionReassignmentRequest]
                                 ): AlterReassignmentsResult = metadataMutationLock.exclusive {
    if !enabled then
      AlterReassignmentsResult(
        Errors.InvalidRequest,
        Some("partition reassignment requires cluster mode"),
        Vector.empty
      )
    else if !isActiveController then
      AlterReassignmentsResult(Errors.NotController, Some("request must be sent to the active controller"), Vector.empty)
    else alterReassignmentsOnController(requests)
  }

  private def alterReassignmentsOnController(
                                              requests: Vector[PartitionReassignmentRequest]
                                            ): AlterReassignmentsResult =
    val duplicateKeys = requests.groupBy(request => (request.topic, request.partition)).collect {
      case (key, duplicates) if duplicates.size > 1 => key
    }.toSet
    val replacements = mutable.HashMap.empty[(String, Int), PartitionMetadata]
    val results = requests.map { request =>
      val key = (request.topic, request.partition)
      if duplicateKeys.contains(key) then
        PartitionReassignmentResult(
          request.topic,
          request.partition,
          Errors.InvalidRequest,
          Some("partition appears more than once in the request")
        )
      else
        current.byName.get(request.topic).flatMap(_.partitions.lift(request.partition)) match
          case None =>
            PartitionReassignmentResult(
              request.topic,
              request.partition,
              Errors.UnknownTopicOrPartition,
              Some("topic or partition does not exist")
            )
          case Some(partition) =>
            reassignmentReplacement(partition, request.replicas) match
              case Left((error, message)) =>
                PartitionReassignmentResult(request.topic, request.partition, error, Some(message))
              case Right(replacement) =>
                if replacement != partition then replacements.update(key, replacement)
                PartitionReassignmentResult(request.topic, request.partition, Errors.None, None)
    }
    if replacements.isEmpty then AlterReassignmentsResult(Errors.None, None, results)
    else
      val topics = current.topics.map { topic =>
        topic.copy(partitions = topic.partitions.map { partition =>
          replacements.getOrElse((topic.name, partition.partition), partition)
        })
      }
      val committed = propose(current.copy(version = Math.addExact(current.version, 1L), topics = topics, controllerTerm = currentTerm))
      if committed then AlterReassignmentsResult(Errors.None, None, results)
      else
        AlterReassignmentsResult(
          Errors.RequestTimedOut,
          Some("metadata quorum did not commit the reassignment"),
          Vector.empty
        )

  private def reassignmentReplacement(
                                       partition: PartitionMetadata,
                                       requestedReplicas: Option[Vector[Int]]
                                     ): Either[(Short, String), PartitionMetadata] = requestedReplicas match
    case None =>
      if !partition.isReassigning then
        Left(Errors.NoReassignmentInProgress -> "partition has no reassignment to cancel")
      else
        val original = partition.originalReplicas
        val inSync = original.filter(partition.inSyncReplicas.contains)
        val leader = if original.contains(partition.leaderId) then partition.leaderId else inSync.headOption.getOrElse(-1)
        Right(
          partition.copy(
            leaderId = leader,
            leaderEpoch = Math.addExact(partition.leaderEpoch, 1),
            replicas = original,
            inSyncReplicas = inSync,
            addingReplicas = Vector.empty,
            removingReplicas = Vector.empty
          )
        )
    case Some(target) if target.isEmpty || target.distinct != target || !target.forall(activeNodeIds.contains) =>
      Left(
        Errors.InvalidReplicaAssignment ->
          "replica assignment must be non-empty, unique, and contain only configured broker IDs"
      )
    case Some(target) =>
      val original = if partition.isReassigning then partition.originalReplicas else partition.replicas
      val adding = target.filterNot(original.contains)
      val removing = original.filterNot(target.contains)
      val targetInSync = target.forall(partition.inSyncReplicas.contains)
      if target == partition.replicas && !partition.isReassigning then Right(partition)
      else if adding.isEmpty && targetInSync then
        val inSync = target.filter(partition.inSyncReplicas.contains)
        val leader = if target.contains(partition.leaderId) then partition.leaderId else inSync.head
        Right(
          partition.copy(
            leaderId = leader,
            leaderEpoch = Math.addExact(partition.leaderEpoch, 1),
            replicas = target,
            inSyncReplicas = inSync,
            addingReplicas = Vector.empty,
            removingReplicas = Vector.empty
          )
        )
      else
        val intermediate = (target ++ removing).distinct
        Right(
          partition.copy(
            leaderEpoch = Math.addExact(partition.leaderEpoch, 1),
            replicas = intermediate,
            inSyncReplicas = intermediate.filter(partition.inSyncReplicas.contains),
            addingReplicas = adding,
            removingReplicas = removing
          )
        )

  private def activeNodeIds: Set[Int] = brokerMembership.activeNodeIds(current)

  private def propose(next: ClusterMetadata): Boolean = scala.util.boundary {
    val coordinator =
      if next.coordinator.version >= current.coordinator.version then next.coordinator else current.coordinator
    val baseCandidate = next.copy(
      membership = next.membership.orElse(current.membership).orElse(Option.when(enabled)(brokerMembership.effective(current))),
      coordinator = coordinator
    )
    val leadership = controllerLock.exclusive {
      Option.when(
        role == ControllerRole.Leader && electedControllerId == config.nodeId && baseCandidate.controllerTerm == currentTerm &&
          baseCandidate.version == current.version + 1L
      )(currentTerm)
    }
    leadership.exists { term =>
      val committed = effectiveMembership
      val quorum =
        if committed.isJoint then committed
        else baseCandidate.membership.filter(_.isJoint).getOrElse(committed)
      refreshPeerCapabilities(quorum.voters.map(_.node).filterNot(_.id == config.nodeId))
      val negotiated = NegotiatedCapabilities.across(
        quorum.voters.map(voter =>
          if voter.id == config.nodeId then PeerCapabilities.Current
          else controllerLock.exclusive(capabilityForLocked(voter.id, committed.voterIds))
        )
      )
      val candidate = negotiated match
        case Right(value) =>
          val activeFeatures = (current.featureLevels.keySet ++ value.featureLevels.keySet).iterator.map { name =>
            name -> math.max(current.featureLevels.getOrElse(name, 0.toShort), value.featureLevels.getOrElse(name, 0.toShort)).toShort
          }.filter(_._2 > 0).toMap
          baseCandidate.copy(featureLevels = activeFeatures)
        case Left(_) => scala.util.boundary.break(false)
      val metadataFormat = negotiated match
        case Right(value) if value.metadataFormat >= MetadataCodec.minimumRequiredFormat(candidate) => value.metadataFormat
        case _ => scala.util.boundary.break(false)
      val preparePayload = ByteWriter()
        .writeLong(term)
        .writeInt(config.nodeId)
        .writeLong(candidate.version)
        .writeLong(candidate.controllerTerm)
        .result()
      val prepared = callPeers(quorum.voters.map(_.node).filterNot(_.id == config.nodeId), config.peerTimeoutMillis) { node =>
        val response = peerClient.call(node, InternalApi.MetadataPrepare, preparePayload, config.peerTimeoutMillis)
        val responseTerm = response.readLong()
        val accepted = response.readShort() == Errors.None
        response.ensureFullyRead()
        (responseTerm, accepted)
      }
      prepared.foreach { case (_, (responseTerm, _)) =>
        if responseTerm > term then controllerLock.exclusive(stepDownLocked(responseTerm, None))
      }
      val preparedPeers = prepared.collect {
        case (node, (responseTerm, true)) if responseTerm == term => node
      }
      val preparedNodeIds = preparedPeers.map(_.id).toSet ++ Option.when(quorum.contains(config.nodeId))(config.nodeId)
      if !quorum.hasQuorum(preparedNodeIds) || currentTerm != term || role != ControllerRole.Leader then false
      else
        lazy val commitPayload = ByteWriter()
          .writeLong(term)
          .writeInt(config.nodeId)
          .writeByteArray(MetadataCodec.encode(candidate, metadataFormat))
          .result()
        val deltaPayload = MetadataDelta.between(current, candidate).map { delta =>
          ByteWriter().writeLong(term).writeInt(config.nodeId).writeByteArray(MetadataDeltaCodec.encode(delta)).result()
        }
        val committed = callPeers(preparedPeers, config.peerTimeoutMillis) { node =>
          def send(api: Short, payload: Array[Byte]): (Long, Short) =
            if api == InternalApi.MetadataDeltaCommit then metadataTransfers.recordDelta(payload.length)
            else metadataTransfers.recordFull(payload.length)
            val response = peerClient.call(node, api, payload, config.peerTimeoutMillis)
            val result = response.readLong() -> response.readShort()
            response.ensureFullyRead()
            result

          val first = deltaPayload match
            case Some(payload) => send(InternalApi.MetadataDeltaCommit, payload)
            case None => send(InternalApi.MetadataCommit, commitPayload)
          // A lagging/restarted follower needs a complete base. Never bypass a newer controller term.
          val result =
            if deltaPayload.nonEmpty && first == (term -> Errors.InvalidRequest) then
              metadataTransfers.recordFallback()
              send(InternalApi.MetadataCommit, commitPayload)
            else first
          (result._1, result._2 == Errors.None)
        }
        committed.foreach { case (_, (responseTerm, _)) =>
          if responseTerm > term then controllerLock.exclusive(stepDownLocked(responseTerm, None))
        }
        val committedNodeIds = committed.collect {
          case (node, (responseTerm, true)) if responseTerm == term => node.id
        }.toSet ++ Option.when(quorum.contains(config.nodeId))(config.nodeId)
        val fullVoterBarrierSatisfied =
          !ClusterFeature.requiresFullVoterCommit(current.featureLevels, candidate.featureLevels) ||
            quorum.voterIds.subsetOf(committedNodeIds)
        if quorum.hasQuorum(committedNodeIds) && fullVoterBarrierSatisfied && controllerLock.exclusive {
          role == ControllerRole.Leader && currentTerm == term
        }
        then
          commitLocal(candidate)
          controllerLock.exclusive {
            lastQuorumContactNanos = System.nanoTime()
          }
          true
        else false
    }
  }

  private def refreshPeerCapabilities(nodes: Vector[ClusterNode]): Unit =
    nodes.foreach { node =>
      try
        val capabilities = peerClient.capabilities(node, config.peerTimeoutMillis)
        controllerLock.exclusive(peerCapabilities.update(node.id, capabilities))
      catch case _: Throwable => ()
    }

  private def commitLocal(metadata: ClusterMetadata): Unit = controllerLock.exclusive {
    metadataStore.foreach(_.commit(metadata))
    lastMetadataDelta = None
    current = metadata
    if metadata.featureLevels.getOrElse(ClusterFeature.IndependentCoordinator, 0.toShort) >= 1 then
      coordinatorShardQuorum.foreach(_.installBaseline(metadata.coordinator))
    applyMetadata(metadata)
    // The bounded installer never acquires the service lock on this publication thread.
    Option(coordinatorInstaller).foreach(_.offer(metadata.coordinator))
  }

  private def applyMetadata(metadata: ClusterMetadata): Unit =
    metadata.topics.foreach { topic =>
      registry.partitions(topic.name) match
        case Some(existing) if existing.size != topic.partitions.size =>
          throw IllegalStateException(
            s"local topic ${topic.name} has ${existing.size} partitions; metadata requires ${topic.partitions.size}"
          )
        case Some(_) => ()
        case None =>
          registry.createTopic(topic.name, topic.partitions.size) match
            case CreateTopicResult.Created | CreateTopicResult.AlreadyExists => ()
            case other => throw IllegalStateException(s"cannot materialize metadata for ${topic.name}: $other")
      topic.lifecyclePolicy.foreach { policy =>
        registry.configureLifecycle(topic.name, policy) match
          case Right(_) => ()
          case Left(message) => throw IllegalStateException(s"cannot apply lifecycle policy for ${topic.name}: $message")
      }
    }

  private def stepDownLocked(term: Long, leaderId: Option[Int]): Unit =
    if term > currentTerm then persistControllerStateLocked(ControllerState(term, None))
    role = ControllerRole.Follower
    electedControllerId = leaderId.filter(effectiveMembership.contains).getOrElse(-1)
    controllerReady = false
    lastControllerContactNanos = Option.when(electedControllerId >= 0)(System.nanoTime()).getOrElse(0L)
    resetElectionDeadlineLocked(System.nanoTime(), initial = false)

  private def persistControllerStateLocked(state: ControllerState): Unit =
    controllerStore.foreach(_.persist(state))
    currentTerm = state.term
    votedFor = state.votedFor

  private def resetElectionDeadlineLocked(now: Long, initial: Boolean): Unit =
    electionDeadlineNanos = controllerElection.deadlineNanos(now, initial, currentTerm, effectiveMembership)

  def listPartitionReassignments(
                                  requested: Option[Set[(String, Int)]]
                                ): ListReassignmentsResult = controllerLock.exclusive {
    if !enabled then ListReassignmentsResult(Errors.None, None, Vector.empty)
    else if !isActiveController then
      ListReassignmentsResult(Errors.NotController, Some("request must be sent to the active controller"), Vector.empty)
    else
      val partitions = current.topics.flatMap { topic =>
        topic.partitions.collect {
          case partition
            if partition.isReassigning && requested.forall(_.contains((topic.name, partition.partition))) =>
            OngoingPartitionReassignment(
              topic.name,
              partition.partition,
              partition.replicas,
              partition.addingReplicas,
              partition.removingReplicas
            )
        }
      }
      ListReassignmentsResult(Errors.None, None, partitions)
  }

  def isActiveController: Boolean =
    !enabled || controllerLock.exclusive {
      journalsHealthy && role == ControllerRole.Leader && electedControllerId == config.nodeId && controllerReady && hasQuorumLeaseLocked()
    }

  private def journalsHealthy: Boolean =
    metadataStore.forall(_.isHealthy) && coordinatorShardStore.forall(_.isHealthy)

  private def hasQuorumLeaseLocked(): Boolean = controllerElection.hasLease(lastQuorumContactNanos, System.nanoTime())

  def addVoter(voter: QuorumVoter): MembershipChangeResult =
    if !enabled then MembershipChangeResult(Errors.InvalidRequest, Some("voter changes require cluster mode"))
    else
      controllerNode match
        case Some(controller) if controller.id == config.nodeId =>
          metadataMutationLock.exclusive(addVoterOnController(voter))
        case Some(controller) => forwardAddVoter(controller, voter)
        case None => MembershipChangeResult(Errors.NotController, Some("controller election is in progress"))

  def removeVoter(nodeId: Int, directoryId: VoterDirectoryId): MembershipChangeResult =
    if !enabled then MembershipChangeResult(Errors.InvalidRequest, Some("voter changes require cluster mode"))
    else
      controllerNode match
        case Some(controller) if controller.id == config.nodeId =>
          metadataMutationLock.exclusive(removeVoterOnController(nodeId, directoryId))
        case Some(controller) => forwardRemoveVoter(controller, nodeId, directoryId)
        case None => MembershipChangeResult(Errors.NotController, Some("controller election is in progress"))

  def alterTopicLifecycle(topic: String, policy: TopicLifecyclePolicy): TopicConfigResult =
    if !enabled then
      registry.configureLifecycle(topic, policy) match
        case Right(_) => TopicConfigResult(Errors.None, None)
        case Left(message) => TopicConfigResult(Errors.UnknownTopicOrPartition, Some(message))
    else
      controllerNode match
        case Some(controller) if controller.id == config.nodeId =>
          metadataMutationLock.exclusive(alterTopicLifecycleOnController(topic, policy))
        case Some(controller) => forwardAlterTopicLifecycle(controller, topic, policy)
        case None => TopicConfigResult(Errors.NotController, Some("controller election is in progress"))

  def handleInternal(apiKey: Short, cursor: ByteCursor): Array[Byte] = handleInternal(apiKey, 0, cursor)

  def handleInternal(apiKey: Short, apiVersion: Short, cursor: ByteCursor): Array[Byte] = apiKey match
    case InternalApi.Ping =>
      cursor.ensureFullyRead()
      ByteWriter().writeShort(Errors.None).result()
    case InternalApi.PeerFeatures =>
      cursor.ensureFullyRead()
      val features = PeerCapabilities.Current
      val writer = ByteWriter().writeShort(Errors.None)
        .writeString(features.release)
        .writeShort(features.minMetadataFormat)
        .writeShort(features.maxMetadataFormat)
      writer.writeArray(features.featureLevels.toVector.sortBy(_._1)) { case (name, level) =>
        writer.writeString(name).writeShort(level): Unit
      }
      writer.result()
    case InternalApi.ControllerVote => controllerVote(cursor)
    case InternalApi.ControllerHeartbeat => controllerHeartbeat(cursor)
    case InternalApi.AddVoter =>
      val voter = readVoter(cursor)
      cursor.ensureFullyRead()
      val result = metadataMutationLock.exclusive(addVoterOnController(voter))
      ByteWriter().writeShort(result.errorCode).writeNullableString(result.message).result()
    case InternalApi.RemoveVoter =>
      val nodeId = cursor.readInt()
      val directoryId = VoterDirectoryId(cursor.readLong(), cursor.readLong())
      cursor.ensureFullyRead()
      val result = metadataMutationLock.exclusive(removeVoterOnController(nodeId, directoryId))
      ByteWriter().writeShort(result.errorCode).writeNullableString(result.message).result()
    case InternalApi.CoordinatorCommit =>
      val expectedVersion = cursor.readLong()
      val groupState = cursor.readByteArray().toVector
      val deliveryState = cursor.readByteArray().toVector
      cursor.ensureFullyRead()
      val error = metadataMutationLock.exclusive {
        commitCoordinatorOnController(expectedVersion, groupState, deliveryState)
      }
      ByteWriter().writeShort(error).result()
    case InternalApi.CoordinatorDeltaCommit =>
      val delta = CoordinatorDeltaCodec.decode(cursor)
      val error =
        if supportsFeature(ClusterFeature.IndependentCoordinator) then
          if isActiveController then Errors.CoordinatorLoadInProgress else Errors.NotController
        else coordinatorPublisher.map(_.submit(delta)).getOrElse(Errors.UnsupportedVersion)
      ByteWriter().writeShort(error).result()
    case api@(InternalApi.CoordinatorShardPrepare | InternalApi.CoordinatorShardDecide |
              InternalApi.CoordinatorShardFinalize | InternalApi.CoordinatorShardAbort |
              InternalApi.CoordinatorShardCommit | InternalApi.CoordinatorShardRecover) =>
      val request = CoordinatorQuorumRequestCodec.decode(cursor)
      val expectedPhase = api match
        case InternalApi.CoordinatorShardPrepare => CoordinatorQuorumPhase.Prepare
        case InternalApi.CoordinatorShardDecide => CoordinatorQuorumPhase.Decide
        case InternalApi.CoordinatorShardFinalize => CoordinatorQuorumPhase.Finalize
        case InternalApi.CoordinatorShardAbort => CoordinatorQuorumPhase.Abort
        case InternalApi.CoordinatorShardCommit => CoordinatorQuorumPhase.Commit
        case _ => CoordinatorQuorumPhase.Recover
      val error =
        if request.record.phase != expectedPhase then Errors.InvalidRequest
        else if !supportsFeature(ClusterFeature.IndependentCoordinator) then Errors.UnsupportedVersion
        else coordinatorShardQuorum.map(_.receive(request.record, request.controllerTerm)).getOrElse(Errors.CoordinatorNotAvailable)
      ByteWriter().writeShort(error).result()
    case InternalApi.CoordinatorDecisionQuery =>
      val query = CoordinatorDecisionQueryCodec.decode(cursor)
      val result =
        if !supportsFeature(ClusterFeature.IndependentCoordinator) then
          cascade.coordinator.CoordinatorDecisionQueryResult(Errors.UnsupportedVersion, CoordinatorTransactionStatus.Unknown, None)
        else coordinatorShardStore.map(_.transactionStatus(query.transactionId)).getOrElse(
          cascade.coordinator.CoordinatorDecisionQueryResult(Errors.CoordinatorNotAvailable, CoordinatorTransactionStatus.Unknown, None)
        )
      CoordinatorDecisionQueryCodec.encodeResult(result)
    case InternalApi.CoordinatorStateQuery =>
      cursor.ensureFullyRead()
      val error =
        if !supportsFeature(ClusterFeature.IndependentCoordinator) then Errors.UnsupportedVersion
        else if !journalsHealthy then Errors.CoordinatorNotAvailable
        else Errors.None
      val metadata = coordinatorShardStore.map(_.metadata).getOrElse(CoordinatorMetadata.Empty)
      CoordinatorStateProbe.encode(metadata, error, apiVersion, currentTerm)
    case InternalApi.QuotaReserve =>
      val request = DistributedQuotaCodec.decodeReservation(cursor)
      DistributedQuotaCodec.encodeResult(reserveQuotaOnController(request))
    case InternalApi.MetadataPrepare => metadataPrepare(cursor)
    case InternalApi.MetadataCommit => metadataCommit(cursor)
    case InternalApi.MetadataDeltaCommit => metadataDeltaCommit(cursor)
    case InternalApi.MetadataSnapshot => metadataSnapshot(cursor)
    case InternalApi.CreateTopic =>
      val name = cursor.readString()
      val partitions = cursor.readInt()
      val replicationFactor = cursor.readInt()
      cursor.ensureFullyRead()
      val result =
        if isActiveController then metadataMutationLock.exclusive(createOnController(name, partitions, replicationFactor))
        else ClusterCreateResult(Errors.NotController, Some("metadata mutation must be sent to the elected controller"))
      ByteWriter().writeShort(result.errorCode).writeNullableString(result.message).result()
    case InternalApi.AlterTopicConfig =>
      val topic = cursor.readString()
      val policy = TopicLifecyclePolicy(CleanupPolicy.parse(cursor.readString()), cursor.readLong(), cursor.readLong())
      cursor.ensureFullyRead()
      val result = metadataMutationLock.exclusive(alterTopicLifecycleOnController(topic, policy))
      ByteWriter().writeShort(result.errorCode).writeNullableString(result.message).result()
    case _ => throw IllegalArgumentException(s"unsupported metadata API: $apiKey")

  override def close(): Unit =
    if closed.compareAndSet(false, true) then
      monitor.foreach(_.close())
      coordinatorPublisher.foreach(_.close())
      coordinatorShardQuorum.foreach(_.close())
      peerExecutor.shutdownNow(): Unit
      Option(coordinatorInstaller).foreach(_.close())
      peerExecutor.awaitTermination(5L, TimeUnit.SECONDS): Unit
      controllerStore.foreach(_.close())
      metadataStore.foreach(_.close())

  private def addVoterOnController(voter: QuorumVoter): MembershipChangeResult =
    if !isActiveController then
      MembershipChangeResult(Errors.NotController, Some("request must be sent to the active controller"))
    else
      val membership = effectiveMembership
      if membership.isJoint then
        MembershipChangeResult(Errors.ReassignmentInProgress, Some("another voter change is in progress"))
      else if membership.contains(voter.id) then
        MembershipChangeResult(Errors.DuplicateVoter, Some(s"voter ${voter.id} is already in the quorum"))
      else if membership.voters.exists(existing => existing.node.host == voter.node.host && existing.node.port == voter.node.port) then
        MembershipChangeResult(Errors.InvalidRequest, Some("voter endpoint is already registered"))
      else if !synchronizeNode(voter.node) then
        MembershipChangeResult(Errors.RequestTimedOut, Some("new voter did not synchronize the committed metadata image"))
      else
        val target = (membership.currentVoters :+ voter).sortBy(_.id)
        val joint = membership.beginTransition(target)
        val entered = propose(
          current.copy(version = Math.addExact(current.version, 1L), controllerTerm = currentTerm, membership = Some(joint))
        )
        if !entered then MembershipChangeResult(Errors.RequestTimedOut, Some("metadata quorum did not commit joint membership"))
        else
          val stable = joint.stabilize
          val completed = propose(
            current.copy(version = Math.addExact(current.version, 1L), controllerTerm = currentTerm, membership = Some(stable))
          )
          if completed then MembershipChangeResult(Errors.None, None)
          else MembershipChangeResult(Errors.RequestTimedOut, Some("joint membership committed; stabilization will resume"))

  private def removeVoterOnController(nodeId: Int, directoryId: VoterDirectoryId): MembershipChangeResult =
    if !isActiveController then
      MembershipChangeResult(Errors.NotController, Some("request must be sent to the active controller"))
    else
      val membership = effectiveMembership
      if membership.isJoint then
        MembershipChangeResult(Errors.ReassignmentInProgress, Some("another voter change is in progress"))
      else
        membership.currentVoters.find(_.id == nodeId) match
          case None => MembershipChangeResult(Errors.VoterNotFound, Some(s"voter $nodeId is not in the quorum"))
          case Some(voter) if voter.directoryId != directoryId =>
            MembershipChangeResult(Errors.InvalidVoterKey, Some(s"directory ID does not match voter $nodeId"))
          case Some(_) if membership.currentVoters.size == 1 =>
            MembershipChangeResult(Errors.InvalidRequest, Some("the last voter cannot be removed"))
          case Some(_) if current.topics.exists(_.partitions.exists(_.replicas.contains(nodeId))) =>
            MembershipChangeResult(
              Errors.InvalidReplicaAssignment,
              Some(s"voter $nodeId still hosts partition replicas; reassign them before removal")
            )
          case Some(_) =>
            val target = membership.currentVoters.filterNot(_.id == nodeId)
            val joint = membership.beginTransition(target)
            val entered = propose(
              current.copy(version = Math.addExact(current.version, 1L), controllerTerm = currentTerm, membership = Some(joint))
            )
            if !entered then MembershipChangeResult(Errors.RequestTimedOut, Some("metadata quorum did not commit joint membership"))
            else
              val completed = propose(
                current.copy(version = Math.addExact(current.version, 1L), controllerTerm = currentTerm, membership = Some(joint.stabilize))
              )
              if completed then
                if nodeId == config.nodeId then controllerLock.exclusive(stepDownLocked(currentTerm, None))
                MembershipChangeResult(Errors.None, None)
              else MembershipChangeResult(Errors.RequestTimedOut, Some("joint membership committed; stabilization will resume"))

  private def forwardAddVoter(controller: ClusterNode, voter: QuorumVoter): MembershipChangeResult =
    forwardMembershipChange(
      controller,
      InternalApi.AddVoter,
      writeVoter(ByteWriter(), voter).result()
    )

  private def forwardRemoveVoter(
                                  controller: ClusterNode,
                                  nodeId: Int,
                                  directoryId: VoterDirectoryId
                                ): MembershipChangeResult =
    forwardMembershipChange(
      controller,
      InternalApi.RemoveVoter,
      ByteWriter()
        .writeInt(nodeId)
        .writeLong(directoryId.mostSignificantBits)
        .writeLong(directoryId.leastSignificantBits)
        .result()
    )

  private def forwardMembershipChange(
                                       controller: ClusterNode,
                                       apiKey: Short,
                                       payload: Array[Byte]
                                     ): MembershipChangeResult =
    try
      val response = peerClient.call(controller, apiKey, payload, config.peerTimeoutMillis)
      val result = MembershipChangeResult(response.readShort(), response.readNullableString())
      response.ensureFullyRead()
      result
    catch case error: Throwable => MembershipChangeResult(Errors.NotController, Some(error.getMessage))

  private def writeVoter(writer: ByteWriter, voter: QuorumVoter): ByteWriter =
    writer
      .writeInt(voter.id)
      .writeString(voter.node.host)
      .writeInt(voter.node.port)
      .writeLong(voter.directoryId.mostSignificantBits)
      .writeLong(voter.directoryId.leastSignificantBits)

  private def readVoter(cursor: ByteCursor): QuorumVoter =
    val node = ClusterNode(cursor.readInt(), cursor.readString(), cursor.readInt())
    QuorumVoter(node, VoterDirectoryId(cursor.readLong(), cursor.readLong()))

  private def monitorCluster(): Unit =
    if closed.get() then return
    val now = System.nanoTime()
    val currentRole = role
    if currentRole == ControllerRole.Leader then
      if now >= nextHeartbeatNanos then
        nextHeartbeatNanos = now + config.controllerHeartbeatMillis.toLong * 1_000_000L
        val healthy = sendHeartbeats()
        val membership = effectiveMembership
        val acknowledged = healthy ++ Option.when(membership.contains(config.nodeId))(config.nodeId)
        val quorumHealthy = membership.hasQuorum(acknowledged)
        if quorumHealthy then
          controllerLock.exclusive {
            lastQuorumContactNanos = System.nanoTime()
          }
          if isActiveController then maintainCluster(healthy)
        else if controllerLock.exclusive(leaseExpired(lastQuorumContactNanos, System.nanoTime())) then
          controllerLock.exclusive(stepDownLocked(currentTerm, None))
    else if now >= electionDeadlineNanos then
      if effectiveMembership.contains(config.nodeId) then startElection()
      else discoverQuorum()

  private def discoverQuorum(): Unit =
    val targets = (effectiveMembership.voters.map(_.node) ++ bootstrapNodes)
      .groupBy(_.id)
      .valuesIterator
      .map(_.last)
      .filterNot(_.id == config.nodeId)
      .toVector
      .sortBy(_.id)
    val discovered = targets.exists(synchronizeFrom)
    controllerLock.exclusive {
      if !discovered then
        electedControllerId = -1
        controllerReady = false
      resetElectionDeadlineLocked(System.nanoTime(), initial = false)
    }

  private def startElection(): Unit =
    val election = controllerLock.exclusive {
      if role == ControllerRole.Leader || System.nanoTime() < electionDeadlineNanos then None
      else if !effectiveMembership.contains(config.nodeId) then
        resetElectionDeadlineLocked(System.nanoTime(), initial = false)
        None
      else
        val term = Math.addExact(currentTerm, 1L)
        persistControllerStateLocked(ControllerState(term, Some(config.nodeId)))
        role = ControllerRole.Candidate
        electedControllerId = -1
        controllerReady = false
        lastControllerContactNanos = 0L
        resetElectionDeadlineLocked(System.nanoTime(), initial = false)
        Some((term, metadataPosition, effectiveMembership))
    }
    election.foreach { case (term, position, membership) =>
      val responses = callPeers(membership.voters.map(_.node).filterNot(_.id == config.nodeId), config.peerTimeoutMillis) { node =>
        val response = peerClient.call(
          node,
          InternalApi.ControllerVote,
          ByteWriter()
            .writeLong(term)
            .writeInt(config.nodeId)
            .writeLong(position.term)
            .writeLong(position.version)
            .result(),
          config.peerTimeoutMillis
        )
        val responseTerm = response.readLong()
        val granted = response.readBoolean()
        response.ensureFullyRead()
        (responseTerm, granted)
      }
      responses.foreach { case (_, (responseTerm, _)) =>
        if responseTerm > currentTerm then controllerLock.exclusive(stepDownLocked(responseTerm, None))
      }
      val votes = responses.collect {
        case (node, (responseTerm, true)) if responseTerm == term => node.id
      }.toSet + config.nodeId
      if membership.hasQuorum(votes) then becomeLeader(term)
    }

  private def becomeLeader(term: Long): Unit =
    val canLead = controllerLock.exclusive {
      if role != ControllerRole.Candidate || currentTerm != term then false
      else
        role = ControllerRole.Leader
        electedControllerId = config.nodeId
        controllerReady = false
        lastControllerContactNanos = System.nanoTime()
        lastQuorumContactNanos = System.nanoTime()
        nextHeartbeatNanos = 0L
        true
    }
    if canLead then
      val established =
        try metadataMutationLock.exclusive {
          val fencedTopics = current.topics.map { topic =>
            topic.copy(partitions = topic.partitions.map { partition =>
              partition.copy(leaderEpoch = Math.addExact(partition.leaderEpoch, 1))
            })
          }
          propose(current.copy(version = Math.addExact(current.version, 1L), topics = fencedTopics, controllerTerm = term))
        }
        catch
          case error: Throwable =>
            System.err.println(s"Cascade could not establish controller term $term: ${error.getMessage}")
            false
      controllerLock.exclusive {
        if role == ControllerRole.Leader && currentTerm == term then
          if established then
            quotaLedger.activateTerm(term): Unit
            controllerReady = true
          else stepDownLocked(term, None)
      }

  private def controllerVote(cursor: ByteCursor): Array[Byte] =
    val term = cursor.readLong()
    val candidateId = cursor.readInt()
    val candidatePosition = MetadataPosition(cursor.readLong(), cursor.readLong())
    cursor.ensureFullyRead()
    val granted = controllerLock.exclusive {
      val membership = effectiveMembership
      if !membership.contains(config.nodeId) || !membership.contains(candidateId) || term < currentTerm then false
      else
        if term > currentTerm then stepDownLocked(term, None)
        val canVote = votedFor.isEmpty || votedFor.contains(candidateId)
        val upToDate = candidatePosition.atLeast(metadataPosition)
        if canVote && upToDate then
          persistControllerStateLocked(ControllerState(currentTerm, Some(candidateId)))
          role = ControllerRole.Follower
          electedControllerId = -1
          controllerReady = false
          lastControllerContactNanos = 0L
          resetElectionDeadlineLocked(System.nanoTime(), initial = false)
          true
        else false
    }
    ByteWriter().writeLong(currentTerm).writeBoolean(granted).result()

  private def controllerHeartbeat(cursor: ByteCursor): Array[Byte] =
    val term = cursor.readLong()
    val leaderId = cursor.readInt()
    val leaderPosition = MetadataPosition(cursor.readLong(), cursor.readLong())
    cursor.ensureFullyRead()
    val accepted = controllerLock.exclusive {
      val accepted = acceptLeaderLocked(term, leaderId)
      if accepted then controllerReady = metadataPosition == leaderPosition
      accepted
    }
    ByteWriter()
      .writeLong(currentTerm)
      .writeShort(if accepted then Errors.None else Errors.NotController)
      .writeLong(current.controllerTerm)
      .writeLong(current.version)
      .result()

  private def metadataPrepare(cursor: ByteCursor): Array[Byte] =
    val term = cursor.readLong()
    val leaderId = cursor.readInt()
    val version = cursor.readLong()
    val metadataTerm = cursor.readLong()
    cursor.ensureFullyRead()
    val accepted = controllerLock.exclusive {
      acceptLeaderLocked(term, leaderId) && metadataTerm == term && version > current.version
    }
    ByteWriter()
      .writeLong(currentTerm)
      .writeShort(if accepted then Errors.None else Errors.InvalidRequest)
      .result()

  private def metadataCommit(cursor: ByteCursor): Array[Byte] =
    val term = cursor.readLong()
    val leaderId = cursor.readInt()
    val metadata = MetadataCodec.decode(cursor.readByteArray())
    cursor.ensureFullyRead()
    val accepted = controllerLock.exclusive {
      if !acceptLeaderLocked(term, leaderId) || metadata.controllerTerm != term then false
      else if metadata.version > current.version then
        commitLocal(metadata)
        controllerReady = true
        true
      else
        val matches = metadata == current
        controllerReady = matches
        matches
    }
    ByteWriter()
      .writeLong(currentTerm)
      .writeShort(if accepted then Errors.None else Errors.InvalidRequest)
      .result()

  private def metadataSnapshot(cursor: ByteCursor): Array[Byte] =
    cursor.ensureFullyRead()
    val response = ByteWriter()
      .writeLong(currentTerm)
      .writeInt(electedControllerId)
      .writeByteArray(MetadataCodec.encode(current))
      .result()
    metadataTransfers.recordFull(response.length)
    response

  private def metadataDeltaCommit(cursor: ByteCursor): Array[Byte] =
    val term = cursor.readLong()
    val leaderId = cursor.readInt()
    val delta = MetadataDeltaCodec.decode(cursor.readByteArray())
    cursor.ensureFullyRead()
    val accepted = controllerLock.exclusive {
      if !MetadataDelta.enabled(current) || term != delta.change.controllerTerm || !acceptLeaderLocked(term, leaderId) then false
      else if lastMetadataDelta.contains(delta) then
        controllerReady = true
        true
      else delta.applyTo(current) match
        case Left(_) => false
        case Right(metadata) =>
          commitLocal(metadata)
          lastMetadataDelta = Some(delta)
          controllerReady = true
          true
    }
    ByteWriter().writeLong(currentTerm).writeShort(if accepted then Errors.None else Errors.InvalidRequest).result()

  private def acceptLeaderLocked(term: Long, leaderId: Int): Boolean =
    if !effectiveMembership.contains(leaderId) || term < currentTerm then false
    else
      if term > currentTerm then stepDownLocked(term, Some(leaderId))
      role = ControllerRole.Follower
      electedControllerId = leaderId
      controllerReady = false
      lastControllerContactNanos = System.nanoTime()
      resetElectionDeadlineLocked(lastControllerContactNanos, initial = false)
      true

  private def sendHeartbeats(): Set[Int] =
    val term = currentTerm
    val leaderPosition = metadataPosition
    val responses = callPeers(effectiveMembership.voters.map(_.node).filterNot(_.id == config.nodeId), config.peerTimeoutMillis) { node =>
      val response = peerClient.call(
        node,
        InternalApi.ControllerHeartbeat,
        ByteWriter()
          .writeLong(term)
          .writeInt(config.nodeId)
          .writeLong(leaderPosition.term)
          .writeLong(leaderPosition.version)
          .result(),
        config.peerTimeoutMillis
      )
      val responseTerm = response.readLong()
      val accepted = response.readShort() == Errors.None
      val result = HeartbeatResult(
        accepted = accepted,
        responseTerm = responseTerm,
        metadataPosition = MetadataPosition(response.readLong(), response.readLong())
      )
      response.ensureFullyRead()
      result
    }
    val healthy = mutable.HashSet.empty[Int]
    // A higher term fences immediately, even while a local proposal is awaiting peers.
    responses.foreach { case (_, response) =>
      if response.responseTerm > term then
        controllerLock.exclusive(stepDownLocked(response.responseTerm, None))
    }
    // Followers force a proposal before the leader publishes it locally. Their heartbeat
    // position can legitimately be ahead during that interval; compare only after the
    // proposal settles. A genuinely ahead peer after a failed proposal still fences us.
    metadataMutationLock.exclusive {
      responses.foreach { case (node, response) =>
        if response.accepted && response.responseTerm == term && controllerLock.exclusive {
          role == ControllerRole.Leader && currentTerm == term
        }
        then
          val livePosition = metadataPosition
          if !livePosition.atLeast(response.metadataPosition) then controllerLock.exclusive(stepDownLocked(term, None))
          else if response.metadataPosition == livePosition then
            healthy += node.id
          else if synchronizeNode(node) then healthy += node.id
      }
    }
    healthy.toSet

  private def maintainCluster(healthy: Set[Int]): Unit =
    finalizeMembershipChange()
    retryPendingRecoveryReleases()
    clusterNodes.foreach { node =>
      val nodeHealthy = node.id == config.nodeId || healthy.contains(node.id)
      val misses = controllerLock.exclusive {
        val value = if nodeHealthy then 0 else missedHeartbeats.getOrElse(node.id, 0) + 1
        missedHeartbeats.update(node.id, value)
        value
      }
      if nodeHealthy && current.unavailableBrokerIds.contains(node.id) &&
        (node.id == config.nodeId || synchronizeNode(node))
      then markNodeAvailable(node.id)
      if nodeHealthy && nodeNeedsRecovery(node.id) && (node.id == config.nodeId || synchronizeNode(node)) then
        scheduleNodeRecovery(node.id)
      else if node.id != config.nodeId && misses >= 3 then removeFailedNode(node.id)
    }
    finalizeReassignments()

  private def finalizeMembershipChange(): Unit = metadataMutationLock.exclusive {
    if !isActiveController then return
    val membership = effectiveMembership
    if membership.isJoint then
      val removingLocalController = !membership.targetVoters.exists(_.id == config.nodeId)
      val stable = membership.stabilize
      val completed = propose(
        current.copy(version = Math.addExact(current.version, 1L), controllerTerm = currentTerm, membership = Some(stable))
      )
      if completed && removingLocalController then controllerLock.exclusive(stepDownLocked(currentTerm, None))
  }

  private def scheduleNodeRecovery(nodeId: Int): Unit =
    if recoveringNodes.add(nodeId) then
      try
        peerExecutor.submit(new Runnable:
          override def run(): Unit =
            try recoverNode(nodeId)
            catch case error: Throwable =>
              System.err.println(s"Cascade replica recovery worker failed for node $nodeId: ${error.getMessage}")
            finally recoveringNodes.remove(nodeId): Unit
        ): Unit
      catch
        case error: Throwable =>
          recoveringNodes.remove(nodeId): Unit
          throw error

  private def finalizeReassignments(): Unit = metadataMutationLock.exclusive {
    if !isActiveController then return
    val changedTopics = current.topics.map { topic =>
      topic.copy(partitions = topic.partitions.map { partition =>
        PartitionLeadership.finalizeReassignment(partition)
      })
    }
    if changedTopics != current.topics then
      val next = current.copy(version = Math.addExact(current.version, 1L), topics = changedTopics, controllerTerm = currentTerm)
      if !propose(next) then System.err.println("Cascade could not finalize ready partition reassignments")
  }

  private def createOnController(name: String, partitions: Int, replicationFactor: Int): ClusterCreateResult =
    if !isActiveController then
      ClusterCreateResult(Errors.CoordinatorLoadInProgress, Some("controller election or quorum recovery is in progress"))
    else validateTopic(name, partitions, replicationFactor) match
      case error if error.errorCode != Errors.None => error
      case _ =>
        val assignments = Vector.tabulate(partitions) { partition =>
          val brokers = clusterNodes
          val replicas = Vector.tabulate(replicationFactor)(offset => brokers((partition + offset) % brokers.size).id)
          PartitionMetadata(partition, replicas.head, 0, replicas, replicas)
        }
        val next = current.copy(
          version = Math.addExact(current.version, 1L),
          topics = (current.topics :+ TopicMetadata(
            name,
            assignments,
            Some(TopicLifecyclePolicy.from(config.storageLifecycle))
          )).sortBy(_.name),
          controllerTerm = currentTerm
        )
        if propose(next) then ClusterCreateResult(Errors.None, None)
        else ClusterCreateResult(Errors.CoordinatorNotAvailable, Some("metadata quorum is unavailable"))

  private def forwardCreateTopic(
                                  controller: ClusterNode,
                                  name: String,
                                  partitions: Int,
                                  replicationFactor: Int
                                ): ClusterCreateResult =
    try
      val response = peerClient.call(
        controller,
        InternalApi.CreateTopic,
        ByteWriter().writeString(name).writeInt(partitions).writeInt(replicationFactor).result(),
        config.peerTimeoutMillis
      )
      val result = ClusterCreateResult(response.readShort(), response.readNullableString())
      response.ensureFullyRead()
      if result.errorCode == Errors.None then synchronizeFrom(controller): Unit
      result
    catch case error: Throwable => ClusterCreateResult(Errors.CoordinatorNotAvailable, Some(error.getMessage))

  private def alterTopicLifecycleOnController(topic: String, policy: TopicLifecyclePolicy): TopicConfigResult =
    if !isActiveController then TopicConfigResult(Errors.NotController, Some("request must be sent to the active controller"))
    else current.byName.get(topic) match
      case None => TopicConfigResult(Errors.UnknownTopicOrPartition, Some("topic does not exist"))
      case Some(existing) if existing.lifecyclePolicy.contains(policy) => TopicConfigResult(Errors.None, None)
      case Some(_) =>
        val topics = current.topics.map(value => if value.name == topic then value.copy(lifecyclePolicy = Some(policy)) else value)
        val next = current.copy(version = Math.addExact(current.version, 1L), topics = topics, controllerTerm = currentTerm)
        if propose(next) then TopicConfigResult(Errors.None, None)
        else TopicConfigResult(Errors.RequestTimedOut, Some("metadata quorum did not commit topic configuration"))

  private def forwardAlterTopicLifecycle(
                                          controller: ClusterNode,
                                          topic: String,
                                          policy: TopicLifecyclePolicy
                                        ): TopicConfigResult =
    try
      val response = peerClient.call(
        controller,
        InternalApi.AlterTopicConfig,
        ByteWriter().writeString(topic).writeString(cleanupPolicyName(policy.cleanupPolicy))
          .writeLong(policy.retentionMillis).writeLong(policy.retentionBytes).result(),
        config.peerTimeoutMillis
      )
      val result = TopicConfigResult(response.readShort(), response.readNullableString())
      response.ensureFullyRead()
      if result.errorCode == Errors.None then synchronizeFrom(controller): Unit
      result
    catch case error: Throwable => TopicConfigResult(Errors.CoordinatorNotAvailable, Some(error.getMessage))

  private def localCreate(name: String, partitions: Int): ClusterCreateResult =
    registry.createTopic(name, partitions) match
      case CreateTopicResult.Created => ClusterCreateResult(Errors.None, None)
      case CreateTopicResult.AlreadyExists =>
        ClusterCreateResult(Errors.TopicAlreadyExists, Some(s"Topic '$name' already exists"))
      case CreateTopicResult.InvalidPartitions =>
        ClusterCreateResult(Errors.InvalidPartitions, Some("partition count must be positive"))
      case CreateTopicResult.InvalidName => ClusterCreateResult(Errors.InvalidTopic, Some("invalid topic name"))

  private def installIndependentCoordinator(metadata: CoordinatorMetadata): Unit = controllerLock.exclusive {
    CoordinatorShardState.mergeMonotonic(current.coordinator, metadata).foreach { merged =>
      current = current.copy(coordinator = merged)
      Option(coordinatorInstaller).foreach(_.offer(merged))
    }
  }

  private def replicateCoordinatorQuorum(
                                          targets: Vector[ClusterNode],
                                          record: CoordinatorQuorumRecord
                                        ): Map[Int, Short] =
    val api = record.phase match
      case CoordinatorQuorumPhase.Prepare => InternalApi.CoordinatorShardPrepare
      case CoordinatorQuorumPhase.Decide => InternalApi.CoordinatorShardDecide
      case CoordinatorQuorumPhase.Finalize => InternalApi.CoordinatorShardFinalize
      case CoordinatorQuorumPhase.Abort => InternalApi.CoordinatorShardAbort
      case CoordinatorQuorumPhase.Commit => InternalApi.CoordinatorShardCommit
      case CoordinatorQuorumPhase.Recover => InternalApi.CoordinatorShardRecover
      case CoordinatorQuorumPhase.Checkpoint => throw IllegalArgumentException("coordinator checkpoints are local records")
    val request = CoordinatorQuorumRequest(currentTerm, record)
    val payload = CoordinatorQuorumRequestCodec.encode(request)
    callPeers(targets, config.peerTimeoutMillis) { node =>
      val response = peerClient.call(node, api, payload, config.peerTimeoutMillis)
      val error = response.readShort()
      response.ensureFullyRead()
      error
    }.map((node, code) => node.id -> code).toMap

  private def callPeers[A](
                            targets: Vector[ClusterNode],
                            timeoutMillis: Int
                          )(operation: ClusterNode => A): Vector[(ClusterNode, A)] =
    val futures: Vector[(ClusterNode, Future[Option[A]])] = targets.map { node =>
      node -> peerExecutor.submit(new Callable[Option[A]]:
        override def call(): Option[A] =
          try Some(operation(node))
          catch case _: Throwable => None
      )
    }
    val deadline = System.nanoTime() + timeoutMillis.toLong * 1_000_000L
    futures.flatMap { case (node, future) =>
      val remaining = deadline - System.nanoTime()
      if remaining <= 0L then
        future.cancel(true): Unit
        None
      else
        try future.get(remaining, TimeUnit.NANOSECONDS).map(node -> _)
        catch
          case _: Throwable =>
            future.cancel(true): Unit
            None
    }

  private def queryCoordinatorDecisions(
                                         targets: Vector[ClusterNode],
                                         transactionId: cascade.coordinator.CoordinatorTransactionId
                                       ): Map[Int, cascade.coordinator.CoordinatorDecisionQueryResult] =
    val payload = CoordinatorDecisionQueryCodec.encode(cascade.coordinator.CoordinatorDecisionQuery(transactionId))
    callPeers(targets, config.peerTimeoutMillis) { node =>
      CoordinatorDecisionQueryCodec.decodeResult(
        peerClient.call(node, InternalApi.CoordinatorDecisionQuery, payload, config.peerTimeoutMillis)
      )
    }.map((node, result) => node.id -> result).toMap

  private def queryCoordinatorStates(targets: Vector[ClusterNode]): Map[Int, CoordinatorMetadata] =
    if !supportsFeature(ClusterFeature.IndependentCoordinator) then Map.empty
    else
      val term = currentTerm
      val local = coordinatorShardStore.map(_.metadata).getOrElse(CoordinatorMetadata.Empty)
      callPeers(targets, config.peerTimeoutMillis) { node =>
        CoordinatorStateProbe.query(peerClient, node, local, term, config.peerTimeoutMillis)
      }.map((node, metadata) => node.id -> metadata).toMap

  private def commitCoordinatorOnController(
                                             expectedVersion: Long,
                                             groupState: Vector[Byte],
                                             deliveryState: Vector[Byte]
                                           ): Short =
    if !isActiveController then Errors.NotController
    else if supportsFeature(ClusterFeature.CoordinatorDeltas) then Errors.CoordinatorLoadInProgress
    else if current.coordinator.version != expectedVersion then Errors.CoordinatorLoadInProgress
    else
      val nextCoordinator = CoordinatorMetadata(
        Math.addExact(expectedVersion, 1L),
        currentTerm,
        groupState,
        deliveryState
      )
      val next = current.copy(
        version = Math.addExact(current.version, 1L),
        controllerTerm = currentTerm,
        coordinator = nextCoordinator
      )
      if propose(next) then Errors.None else Errors.RequestTimedOut

  private def publishCoordinatorBatch(deltas: Vector[CoordinatorDelta]): Vector[Short] = metadataMutationLock.exclusive {
    if !isActiveController then Vector.fill(deltas.size)(Errors.NotController)
    else if !supportsFeature(ClusterFeature.CoordinatorDeltas) then Vector.fill(deltas.size)(Errors.UnsupportedVersion)
    else
      val merged = CoordinatorShardState.mergeBatch(current.coordinator, deltas, currentTerm)
      if !merged.accepted.contains(true) then Vector.fill(deltas.size)(Errors.CoordinatorLoadInProgress)
      else
        val next = current.copy(
          version = Math.addExact(current.version, 1L),
          controllerTerm = currentTerm,
          coordinator = MetadataDelta.forVoters(current, merged.metadata)
        )
        val committed = propose(next)
        merged.accepted.map { accepted =>
          if !accepted then Errors.CoordinatorLoadInProgress
          else if committed then Errors.None
          else Errors.RequestTimedOut
        }
  }

  private def forwardCoordinatorCommit(
                                        controller: ClusterNode,
                                        expectedVersion: Long,
                                        groupState: Vector[Byte],
                                        deliveryState: Vector[Byte]
                                      ): Boolean =
    try
      val response = peerClient.call(
        controller,
        InternalApi.CoordinatorCommit,
        ByteWriter()
          .writeLong(expectedVersion)
          .writeByteArray(groupState.toArray)
          .writeByteArray(deliveryState.toArray)
          .result(),
        config.peerTimeoutMillis
      )
      val accepted = response.readShort() == Errors.None
      response.ensureFullyRead()
      val synchronized = synchronizeFrom(controller)
      accepted && synchronized
    catch case _: Throwable => false

  private def cleanupPolicyName(policy: CleanupPolicy): String = policy match
    case CleanupPolicy.Delete => "delete"
    case CleanupPolicy.Compact => "compact"
    case CleanupPolicy.CompactDelete => "compact,delete"

  private def synchronizeFrom(controller: ClusterNode): Boolean =
    try
      val response = peerClient.call(controller, InternalApi.MetadataSnapshot, Array.emptyByteArray, config.peerTimeoutMillis)
      val responseTerm = response.readLong()
      val leaderId = response.readInt()
      val metadata = MetadataCodec.decode(response.readByteArray())
      response.ensureFullyRead()
      val accepted = controllerLock.exclusive {
        if responseTerm < currentTerm || metadata.controllerTerm > responseTerm then false
        else
          if responseTerm > currentTerm then stepDownLocked(responseTerm, Option.when(leaderId >= 0)(leaderId))
          if leaderId >= 0 then acceptLeaderLocked(responseTerm, leaderId): Unit
          if metadata.version > current.version then commitLocal(metadata)
          val matches = metadata == current
          controllerReady = matches
          matches
      }
      accepted
    catch case _: Throwable => false

  private def synchronizeNode(node: ClusterNode): Boolean =
    val leadership = controllerLock.exclusive {
      Option.when(role == ControllerRole.Leader && electedControllerId == config.nodeId && controllerReady) {
        (currentTerm, current)
      }
    }
    leadership.exists { case (term, metadata) =>
      try
        refreshPeerCapabilities(Vector(node))
        val capability = controllerLock.exclusive(capabilityForLocked(node.id, effectiveMembership.voterIds))
        val requiredFormat = MetadataCodec.minimumRequiredFormat(metadata)
        if capability.maxMetadataFormat < requiredFormat || capability.minMetadataFormat > MetadataCodec.CurrentFormat then
          false
        else
          val metadataFormat = math.min(MetadataCodec.CurrentFormat.toInt, capability.maxMetadataFormat.toInt).toShort
          val payload = ByteWriter().writeLong(term).writeInt(config.nodeId)
            .writeByteArray(MetadataCodec.encode(metadata, metadataFormat)).result()
          metadataTransfers.recordFull(payload.length)
          val response = peerClient.call(
            node,
            InternalApi.MetadataCommit,
            payload,
            config.peerTimeoutMillis
          )
          val responseTerm = response.readLong()
          val accepted = response.readShort() == Errors.None
          response.ensureFullyRead()
          if responseTerm > term then controllerLock.exclusive(stepDownLocked(responseTerm, None))
          accepted && responseTerm == term && controllerLock.exclusive {
            role == ControllerRole.Leader && currentTerm == term && current == metadata
          }
      catch case _: Throwable => false
    }

  private def removeFailedNode(nodeId: Int): Unit = metadataMutationLock.exclusive {
    if !isActiveController then return
    val changedTopics = current.topics.map { topic =>
      val changedPartitions = topic.partitions.map { partition =>
        PartitionLeadership.removeFailedReplica(partition, nodeId)
      }
      topic.copy(partitions = changedPartitions)
    }
    val unavailable =
      if supportsFeature(ClusterFeature.CoordinatorFailover) then current.unavailableBrokerIds + nodeId
      else current.unavailableBrokerIds
    if changedTopics != current.topics || unavailable != current.unavailableBrokerIds then
      val next = current.copy(
        version = Math.addExact(current.version, 1L),
        topics = changedTopics,
        controllerTerm = currentTerm,
        unavailableBrokerIds = unavailable
      )
      if !propose(next) then System.err.println(s"Cascade could not commit metadata failover for node $nodeId")
  }

  private def markNodeAvailable(nodeId: Int): Unit = metadataMutationLock.exclusive {
    if isActiveController && current.unavailableBrokerIds.contains(nodeId) then
      val next = current.copy(
        version = Math.addExact(current.version, 1L),
        controllerTerm = currentTerm,
        unavailableBrokerIds = current.unavailableBrokerIds - nodeId
      )
      if !propose(next) then System.err.println(s"Cascade could not restore coordinator eligibility for node $nodeId")
  }

  private def recoverNode(nodeId: Int): Unit =
    val targets = controllerLock.exclusive {
      current.topics.flatMap { topic =>
        topic.partitions.collect {
          case partition
            if partition.replicas.contains(nodeId) && !partition.inSyncReplicas.contains(nodeId) &&
              partition.leaderId >= 0 =>
            ReplicaRecoveryTarget(topic.name, partition.partition, partition.leaderId, partition.leaderEpoch, nodeId)
        }
      }
    }
    val results = targets.map(target => target -> requestReplicaRecovery(target))
    results.collect { case (target, error) if error != Errors.None => target }.foreach { target =>
      if !releaseReplicaRecovery(target, admitted = false) then
        controllerLock.exclusive(pendingRecoveryReleases.update(target, false))
    }
    val recovered = results.collect { case (target, Errors.None) => target }
    if recovered.nonEmpty then metadataMutationLock.exclusive {
      if !isActiveController then
        recovered.foreach(target => releaseReplicaRecovery(target, admitted = false): Unit)
      else
        val recoveredKeys = recovered.map(target => (target.topic, target.partition) -> target).toMap
        val changedTopics = current.topics.map { topic =>
          val changedPartitions = topic.partitions.map { partition =>
            recoveredKeys.get((topic.name, partition.partition)) match
              case Some(target)
                if partition.leaderId == target.leaderId && partition.leaderEpoch == target.leaderEpoch &&
                  partition.replicas.contains(nodeId) && !partition.inSyncReplicas.contains(nodeId) =>
                val admitted = partition.replicas.filter(id => partition.inSyncReplicas.contains(id) || id == nodeId)
                partition.copy(inSyncReplicas = admitted)
              case _ => partition
          }
          topic.copy(partitions = changedPartitions)
        }
        val committed =
          changedTopics != current.topics &&
            propose(current.copy(version = Math.addExact(current.version, 1L), topics = changedTopics, controllerTerm = currentTerm))
        recovered.foreach { target =>
          if releaseReplicaRecovery(target, admitted = committed) then
            controllerLock.exclusive(pendingRecoveryReleases.remove(target): Unit)
          else controllerLock.exclusive(pendingRecoveryReleases.update(target, committed))
        }
    }

  private def nodeNeedsRecovery(nodeId: Int): Boolean = controllerLock.exclusive {
    current.topics.exists(_.partitions.exists { partition =>
      partition.leaderId >= 0 && partition.replicas.contains(nodeId) && !partition.inSyncReplicas.contains(nodeId)
    })
  }

  private def retryPendingRecoveryReleases(): Unit =
    val pending = controllerLock.exclusive(pendingRecoveryReleases.toVector)
    pending.foreach { case (target, requestedAdmission) =>
      val stillAdmitted = controllerLock.exclusive {
        current.byName.get(target.topic).flatMap(_.partitions.lift(target.partition)).exists { partition =>
          partition.leaderId == target.leaderId && partition.leaderEpoch == target.leaderEpoch &&
            partition.inSyncReplicas.contains(target.followerId)
        }
      }
      if releaseReplicaRecovery(target, admitted = requestedAdmission && stillAdmitted) then
        controllerLock.exclusive(pendingRecoveryReleases.remove(target): Unit)
    }

  private def requestReplicaRecovery(target: ReplicaRecoveryTarget): Short =
    if target.leaderId == config.nodeId then
      Option(replicationManager) match
        case Some(manager) =>
          manager.recoverReplica(
            target.topic,
            target.partition,
            target.followerId,
            target.leaderEpoch,
            config.peerTimeoutMillis
          )
        case None => Errors.ReplicaNotAvailable
    else
      knownNode(target.leaderId) match
        case None => Errors.ReplicaNotAvailable
        case Some(leader) =>
          try
            val response = peerClient.call(
              leader,
              InternalApi.ReplicaCatchUp,
              ByteWriter()
                .writeString(target.topic)
                .writeInt(target.partition)
                .writeInt(target.followerId)
                .writeInt(target.leaderEpoch)
                .writeInt(config.peerTimeoutMillis)
                .result(),
              config.replicaRecoveryTimeoutMillis
            )
            val error = response.readShort()
            response.ensureFullyRead()
            error
          catch case _: Throwable => Errors.ReplicaNotAvailable

  private def releaseReplicaRecovery(target: ReplicaRecoveryTarget, admitted: Boolean): Boolean =
    if target.leaderId == config.nodeId then
      Option(replicationManager).exists(
        _.completeReplicaRecovery(
          target.topic,
          target.partition,
          target.followerId,
          target.leaderEpoch,
          admitted
        ) == Errors.None
      )
    else
      knownNode(target.leaderId).exists { leader =>
        if admitted then synchronizeNode(leader): Unit
        try
          val response = peerClient.call(
            leader,
            InternalApi.ReplicaRecoveryComplete,
            ByteWriter()
              .writeString(target.topic)
              .writeInt(target.partition)
              .writeInt(target.followerId)
              .writeInt(target.leaderEpoch)
              .writeBoolean(admitted)
              .result(),
            config.peerTimeoutMillis
          )
          val error = response.readShort()
          response.ensureFullyRead()
          error == Errors.None
        catch case _: Throwable => false
      }

  private def metadataPosition: MetadataPosition = MetadataPosition(current.controllerTerm, current.version)
