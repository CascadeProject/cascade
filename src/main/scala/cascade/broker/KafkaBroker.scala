package cascade.broker

import cascade.concurrent.IoLock

import cascade.cluster.{ClusterManager, ClusterNode, PeerClient, PeerTransport, ReplicationManager}
import cascade.coordinator.{CoordinatorReadMetrics, CoordinatorStateMachine}
import cascade.delivery.DeliveryCoordinator
import cascade.group.GroupCoordinator
import cascade.operations.{AuthenticationMetrics, BrokerHealth, BrokerMetricsSnapshot, CapacityLimits, CapacityMonitor, HealthPolicy, OperationsServer, PeerSecurityMetrics, StructuredLogger, TrafficMetrics, TrafficQuotaSnapshot}
import cascade.protocol.{ApiKey, ProtocolException, ProtocolThrottle}
import cascade.security.{ConnectionAdmission, ConnectionAdmissionSnapshot, ConnectionSession, QuotaDecision, QuotaKind, QuotaLimit, ReloadableTlsContext, RequestAdmission, RequestAdmissionSnapshot, RequestQuota, RequestQuotaSnapshot, TlsClientAuth}
import cascade.storage.{FlushStatistics, TopicRegistry}
import cascade.backup.{BackupCreator, BackupManifest, ClusterSnapshotCoordinator, ClusterSnapshotManifest, ClusterSnapshotParticipant, LocalSnapshotContent, Sha256, SnapshotRequestBarrier, SnapshotWatermark}
import java.io.{BufferedInputStream, BufferedOutputStream, DataInputStream, DataOutputStream, EOFException}
import java.net.{InetSocketAddress, ServerSocket, Socket, SocketException}
import java.nio.file.Files
import javax.net.ssl.{SSLPeerUnverifiedException, SSLSocket}
import java.util.concurrent.{ConcurrentHashMap, CountDownLatch, ExecutorService, Executors, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}
import java.nio.file.Path
import java.util.UUID

final class KafkaBroker(
    val config: BrokerConfig,
    peerTransportFactory: (ClusterNode, Option[ReloadableTlsContext]) => PeerTransport
) extends AutoCloseable:
  def this(config: BrokerConfig, peerTransportFactory: ClusterNode => PeerTransport) =
    this(config, (node, _) => peerTransportFactory(node))

  def this(config: BrokerConfig) =
    this(
      config,
      (_, tlsContext) => PeerClient(
        localNodeId = if config.security.peer.protocol.tls then config.nodeId else -1,
        security = config.security.peer,
        tls = Option.when(config.security.peer.protocol.tls)(config.security.tls),
        tlsContext = tlsContext
      )
    )

  config.security.validate(): Unit
  config.operations.validate(): Unit
  private val running = AtomicBoolean(false)
  private val closed = AtomicBoolean(false)
  private val eventLog = StructuredLogger.from(config.operations)
  private val operationalEventsEnabled = config.operations.enabled || config.operations.structuredLog.nonEmpty
  private val trafficMetrics = TrafficMetrics()
  private val peerSecurityMetrics = PeerSecurityMetrics()
  private val authenticationMetrics = AuthenticationMetrics()
  private val startedAtNanos = AtomicLong(0L)
  private val shutdownMarker = ShutdownMarker(config.dataDirectory)
  val recoveryMode: RecoveryMode = shutdownMarker.beginRecovery()
  private val tlsContext = Option.when(config.security.protocol.tls) {
    ReloadableTlsContext(
      config.security.tls,
      snapshot =>
        if operationalEventsEnabled then
          eventLog.info("tls_material_reloaded", brokerFields ++ Map("generation" -> snapshot.generation.toString)),
      error =>
        if operationalEventsEnabled then eventLog.error("tls_material_reload_failed", error, brokerFields)
    )
  }
  private val server = ServerSocket()
  private val connections: ExecutorService = Executors.newVirtualThreadPerTaskExecutor()
  private val openSockets = ConcurrentHashMap.newKeySet[Socket]()
  private val stopping = CountDownLatch(1)
  private val connectionAdmission = ConnectionAdmission(
    config.security.resources.maxConnections,
    config.security.resources.maxConnectionsPerIp
  )
  private val requestAdmission = RequestAdmission(config.security.resources.maxInFlightRequests)
  private val snapshotBarrier = SnapshotRequestBarrier()
  private val requestQuota = RequestQuota(
    config.security.resources.requestBytesPerSecond,
    config.security.resources.requestBurstBytes,
    config.security.resources.maxThrottleMillis,
    clusterShareCount = () => quotaShareCount,
    distributedReservation = (principal, bytes, rejectExcess) =>
      distributedQuotaReservation(QuotaKind.Request, principal, bytes, rejectExcess)
  )
  private val responseQuota = RequestQuota(
    config.security.resources.responseBytesPerSecond,
    config.security.resources.responseBurstBytes,
    config.security.resources.maxThrottleMillis,
    clusterShareCount = () => quotaShareCount,
    distributedReservation = (principal, bytes, rejectExcess) =>
      distributedQuotaReservation(QuotaKind.Response, principal, bytes, rejectExcess)
  )
  private val produceQuota = RequestQuota(
    config.security.resources.produceBytesPerSecond,
    config.security.resources.produceBurstBytes,
    config.security.resources.maxThrottleMillis,
    clusterShareCount = () => quotaShareCount,
    distributedReservation = (principal, bytes, rejectExcess) =>
      distributedQuotaReservation(QuotaKind.Produce, principal, bytes, rejectExcess)
  )
  private val fetchQuota = RequestQuota(
    config.security.resources.fetchBytesPerSecond,
    config.security.resources.fetchBurstBytes,
    config.security.resources.maxThrottleMillis,
    clusterShareCount = () => quotaShareCount,
    distributedReservation = (principal, bytes, rejectExcess) =>
      distributedQuotaReservation(QuotaKind.Fetch, principal, bytes, rejectExcess)
  )
  private val registry = TopicRegistry(
    config.dataDirectory,
    config.segmentBytes,
    config.flushPolicy,
    config.flushIntervalMillis,
    config.flushBytes,
    config.storageLifecycle,
    (event, error) => eventLog.error(event, error, brokerFields)
  )
  private val groupStateLock = IoLock()
  private val deliveryStateLock = IoLock()
  private val coordinatorReadMetrics = CoordinatorReadMetrics()
  private val clustered = config.clusterNodes.nonEmpty
  private val groupCoordinator = GroupCoordinator(
    config.dataDirectory.resolve(".cascade").resolve("consumer-offsets.log"),
    groupStateLock,
    durableLocal = !clustered,
    scheduleExpiration = !clustered,
    offsetRetentionMillis = config.storageLifecycle.offsetRetentionMillis,
    journalCompactionBytes = config.storageLifecycle.journalCompactionBytes,
    readMetrics = coordinatorReadMetrics
  )
  @volatile private var acceptThread: Thread | Null = null
  @volatile private var handler: RequestHandler | Null = null
  @volatile private var clusterManager: ClusterManager | Null = null
  @volatile private var replicationManager: ReplicationManager | Null = null
  @volatile private var deliveryCoordinator: DeliveryCoordinator | Null = null
  @volatile private var coordinatorStateMachine: CoordinatorStateMachine | Null = null
  @volatile private var peerClient: PeerTransport | Null = null
  @volatile private var snapshotPeerClient: PeerTransport | Null = null
  @volatile private var operationsServer: OperationsServer | Null = null
  @volatile private var capacityMonitor: CapacityMonitor | Null = null
  @volatile private var clusterSnapshotCoordinator: ClusterSnapshotCoordinator | Null = null

  def start(): Unit = synchronized {
    if closed.get() then throw IllegalStateException("broker is closed")
    if running.get() then throw IllegalStateException("broker is already running")
    startedAtNanos.set(System.nanoTime())
    if operationalEventsEnabled then
      eventLog.info("broker_starting", brokerFields ++ Map("recovery_mode" -> recoveryMode.toString.toLowerCase))
    server.setReuseAddress(true)
    server.bind(InetSocketAddress(config.bindHost, config.port))
    val localNode = ClusterNode(config.nodeId, config.advertisedHost, advertisedPort)
    val peers = peerTransportFactory(localNode, tlsContext)
    val snapshotPeers = peerTransportFactory(localNode, tlsContext)
    val cluster = ClusterManager(config, registry, localNode, peers)
    val replication = ReplicationManager(config, cluster, registry, peers)
    cluster.attachReplicationManager(replication)
    val delivery = DeliveryCoordinator(
      config.dataDirectory.resolve(".cascade").resolve("delivery-state.log"),
      registry,
      groupCoordinator,
      deliveryStateLock,
      durableLocal = !clustered,
      scheduleExpiration = !clustered,
      journalCompactionBytes = config.storageLifecycle.journalCompactionBytes,
      readMetrics = coordinatorReadMetrics
    )
    registry.installTransactionRetentionFloor((topic, partition, highWatermark) =>
      delivery.retentionFloor(topic, partition, highWatermark)
    )
    registry.installCleanupCoordinator(replication)
    val coordinatorState = Option.when(clustered)(CoordinatorStateMachine(cluster, groupCoordinator, delivery))
    peerClient = peers
    snapshotPeerClient = snapshotPeers
    clusterManager = cluster
    replicationManager = replication
    deliveryCoordinator = delivery
    coordinatorStateMachine = coordinatorState.orNull
    val snapshotParticipant = ClusterSnapshotParticipant(
      config.nodeId,
      () => cluster.clusterSnapshotPosition,
      snapshotBarrier,
      target => localSnapshotContent(target)
    )
    val snapshots = ClusterSnapshotCoordinator(
      config.nodeId,
      cluster,
      snapshotPeers,
      snapshotParticipant,
      config.replicaRecoveryTimeoutMillis
    )
    clusterSnapshotCoordinator = snapshots
    handler = RequestHandler(
      config,
      registry,
      groupCoordinator,
      cluster,
      replication,
      delivery,
      advertisedPort,
      snapshotParticipant,
      peerSecurityMetrics,
      authenticationMetrics
    )
    val operations = config.operations.port.map { _ =>
      OperationsServer(
        config.operations,
        () => metricsSnapshot,
        () => healthSnapshot,
        error => eventLog.error("operations_server_error", error, brokerFields)
      )
    }
    operationsServer = operations.orNull
    val capacity = Option.when(operationalEventsEnabled) {
      CapacityMonitor(
        config.operations.capacityAlerts,
        () => metricsSnapshot,
        CapacityLimits(config.security.resources.maxConnections, config.security.resources.maxInFlightRequests),
        alert => eventLog.warn("capacity_alert", brokerFields ++ alert.fields),
        code => eventLog.info("capacity_alert_resolved", brokerFields ++ Map("alert" -> code)),
        error => eventLog.error("capacity_monitor_error", error, brokerFields)
      )
    }
    capacityMonitor = capacity.orNull
    running.set(true)
    acceptThread = Thread.ofPlatform().name("cascade-acceptor").start(() => acceptLoop())
    cluster.start()
    operations.foreach(_.start())
    capacity.foreach(_.start())
    if operationalEventsEnabled then
      eventLog.info(
        "broker_started",
        brokerFields ++ Map(
          "kafka_port" -> boundPort.toString,
          "operations_port" -> operations.map(_.boundPort.toString).getOrElse("disabled"),
          "security_protocol" -> config.security.protocol.toString
        )
      )
  }

  def boundPort: Int = server.getLocalPort

  def advertisedPort: Int = config.advertisedPort.getOrElse(boundPort)

  def bootstrapServers: String = s"${config.advertisedHost}:$advertisedPort"

  def operationsPort: Option[Int] = Option(operationsServer).map(_.boundPort)

  def flushStatistics: FlushStatistics = registry.flushStatistics

  def lifecycleStatistics: cascade.storage.LifecycleStatistics = registry.lifecycleStatistics

  private[cascade] def partitionCleanupProgress(
      topic: String,
      partition: Int
  ): Option[(Option[cascade.storage.PartitionCleanupDecision], Option[cascade.storage.PartitionCleanupDecision])] =
    registry.partition(topic, partition).map(_.cleanupProgress)

  def connectionAdmissionSnapshot: ConnectionAdmissionSnapshot = connectionAdmission.snapshot

  private[cascade] def groupCoordinatorReady(groupId: String): Boolean =
    Option(clusterManager).exists(_.ownsCoordinator(groupId))

  def requestAdmissionSnapshot: RequestAdmissionSnapshot = requestAdmission.snapshot

  def requestQuotaSnapshot: RequestQuotaSnapshot = requestQuota.snapshot

  def responseQuotaSnapshot: RequestQuotaSnapshot = responseQuota.snapshot

  def produceQuotaSnapshot: RequestQuotaSnapshot = produceQuota.snapshot

  def fetchQuotaSnapshot: RequestQuotaSnapshot = fetchQuota.snapshot

  def distributedQuotaSnapshot: cascade.security.DistributedQuotaSnapshot =
    Option(clusterManager).map(_.distributedQuotaSnapshot).getOrElse(cascade.security.DistributedQuotaSnapshot())

  private[cascade] def reserveClusterQuota(
      kind: QuotaKind,
      principal: String,
      bytes: Int,
      rejectExcess: Boolean = true
  ): Option[QuotaDecision] = distributedQuotaReservation(kind, principal, bytes, rejectExcess)

  /** Creates a checksummed, restore-compatible snapshot while the broker remains online. */
  def createOnlineSnapshot(targetDirectory: Path): BackupManifest =
    if !running.get() then throw IllegalStateException("broker must be running for an online snapshot")
    val cluster = Option(clusterManager).getOrElse(throw IllegalStateException("cluster manager is not initialized"))
    if !cluster.supportsFeature(cascade.cluster.ClusterFeature.OnlineSnapshot) then
      throw IllegalStateException("online snapshots require every voter to advertise the feature")
    val snapshotId = UUID.randomUUID()
    val leaseMillis = math.max(60_000L, Math.multiplyExact(config.replicaRecoveryTimeoutMillis.toLong, 2L))
    snapshotBarrier.freeze(snapshotId, leaseMillis)
    val capture = snapshotBarrier.beginCapture(snapshotId)
    try localSnapshot(targetDirectory)._1
    finally
      capture.close()
      snapshotBarrier.release(snapshotId)

  /** Coordinates one fenced snapshot artifact per voter and atomically publishes the cluster manifest. */
  def createClusterSnapshot(targetDirectory: Path): ClusterSnapshotManifest =
    if !running.get() then throw IllegalStateException("broker must be running for a cluster snapshot")
    Option(clusterSnapshotCoordinator)
      .getOrElse(throw IllegalStateException("cluster snapshot coordinator is not initialized"))
      .create(targetDirectory)

  def metricsSnapshot: BrokerMetricsSnapshot =
    val cluster = Option(clusterManager)
    val topicNames = try cluster.map(_.topicNames).getOrElse(registry.topicNames) catch case _: Throwable => Vector.empty
    val localPartitions = try topicNames.flatMap(name => registry.partitions(name).toVector.flatten).size catch case _: Throwable => 0
    val connections = connectionAdmission.snapshot
    val requests = requestAdmission.snapshot
    val quota = requestQuota.snapshot
    val flush = registry.flushStatistics
    val lifecycle = registry.lifecycleStatistics
    val fileStore = Files.getFileStore(config.dataDirectory)
    val runtime = Runtime.getRuntime
    val start = startedAtNanos.get()
    BrokerMetricsSnapshot(
      nodeId = config.nodeId,
      uptimeMillis = if start == 0L then 0L else math.max(0L, (System.nanoTime() - start) / 1_000_000L),
      running = running.get(),
      clustered = clustered,
      controllerId = cluster.map(_.controllerId).getOrElse(config.nodeId),
      brokerFenced = cluster.exists(_.isBrokerFenced),
      topics = topicNames.size,
      partitions = localPartitions,
      activeConnections = connections.active,
      rejectedConnections = connections.rejected,
      activeRequests = requests.active,
      rejectedRequests = requests.rejected,
      quotaPrincipals = quota.principals,
      quotaThrottledRequests = quota.throttled,
      quotaRejectedRequests = quota.rejected,
      quotaThrottleMillis = quota.throttleMillis,
      traffic = trafficMetrics.snapshot,
      flushOperations = flush.forces,
      flushBytes = flush.bytes,
      flushNanos = flush.nanos,
      pendingFlushBytes = flush.pendingBytes,
      lifecycleRuns = lifecycle.runs,
      retiredSegments = lifecycle.retiredSegments,
      reclaimedBytes = lifecycle.reclaimedBytes,
      rejectedAppends = lifecycle.rejectedAppends,
      usableDiskBytes = fileStore.getUsableSpace,
      totalDiskBytes = fileStore.getTotalSpace,
      heapUsedBytes = runtime.totalMemory() - runtime.freeMemory(),
      heapMaxBytes = runtime.maxMemory(),
      peerSecurity = peerSecurityMetrics.snapshot,
      authentication = authenticationMetrics.snapshot,
      tlsReload = tlsContext.map(_.snapshot).getOrElse(cascade.security.TlsReloadSnapshot.Empty),
      trafficQuotas = TrafficQuotaSnapshot(requestQuota.snapshot, responseQuota.snapshot, produceQuota.snapshot, fetchQuota.snapshot),
      coordinator = Option(coordinatorStateMachine).map(_.metricsSnapshot).getOrElse(cascade.coordinator.CoordinatorMetricsSnapshot.Empty),
      coordinatorPublication = cluster.map(_.coordinatorPublicationSnapshot).getOrElse(cascade.coordinator.CoordinatorPublicationSnapshot()),
      metadataJournal = cluster.map(_.metadataJournalSnapshot).getOrElse(cascade.cluster.MetadataJournalSnapshot.Empty),
      shardObjects = cluster.map(_.shardObjectSnapshot).getOrElse(cascade.cluster.ShardObjectSnapshot()),
      offsetBatch = Option(handler).map(_.offsetBatchSnapshot).getOrElse(cascade.group.OffsetBatchSnapshot()),
      metadataTransfers = cluster.map(_.metadataTransferSnapshot).getOrElse(cascade.cluster.MetadataTransferSnapshot.Empty),
      coordinatorReads = coordinatorReadMetrics.snapshot,
      coordinatorQuorum = cluster.map(_.coordinatorQuorumSnapshot).getOrElse(cascade.coordinator.CoordinatorQuorumSnapshot()),
      distributedQuota = cluster.map(_.distributedQuotaSnapshot).getOrElse(cascade.security.DistributedQuotaSnapshot())
    )

  def healthSnapshot: BrokerHealth =
    BrokerHealth.evaluate(
      metricsSnapshot,
      HealthPolicy(
        config.operations.readinessMaxPendingFlushBytes,
        math.max(config.storageLifecycle.minimumFreeBytes, config.operations.capacityAlerts.minimumFreeBytes)
      ),
      eventLog.lastFailure,
      Option(handler).flatMap(_.peerIdentityReloadError),
      Option(handler).flatMap(_.credentialReloadError),
      tlsContext.flatMap(_.lastReloadError)
    )

  override def close(): Unit = synchronized {
    if closed.compareAndSet(false, true) then
      if operationalEventsEnabled then eventLog.info("broker_stopping", brokerFields)
      running.set(false)
      stopping.countDown()
      snapshotBarrier.stopAdmission()
      groupCoordinator.stopRebalances()
      Option(capacityMonitor).foreach(_.close())
      Option(operationsServer).foreach(_.close())
      server.close()
      // Interrupting a handler in FileChannel.write/force closes the shared audit
      // or journal channel. Wake socket readers directly and let admitted work drain.
      connections.shutdown()
      Option(acceptThread).foreach(_.join(5000))
      openSockets.forEach { socket =>
        try socket.close()
        catch case _: java.io.IOException => ()
      }
      connections.close()
      registry.stopLifecycle()
      Option(handler).foreach(_.close())
      Option(clusterSnapshotCoordinator).foreach(_.close())
      Option(coordinatorStateMachine).foreach(_.close())
      Option(replicationManager).foreach(_.close())
      Option(clusterManager).foreach(_.close())
      Option(snapshotPeerClient).foreach(_.close())
      Option(peerClient).foreach(_.close())
      tlsContext.foreach(_.close())
      Option(deliveryCoordinator).foreach(_.close())
      groupCoordinator.close()
      registry.close()
      shutdownMarker.markClean()
      if operationalEventsEnabled then eventLog.info("broker_stopped", brokerFields)
      eventLog.close()
  }

  private def acceptLoop(): Unit =
    while running.get() do
      try
        val socket = secureClientSocket(server.accept())
        val remoteAddress = socket.getInetAddress.getHostAddress
        connectionAdmission.tryAcquire(remoteAddress) match
          case None => socket.close()
          case Some(lease) =>
            try
              socket.setTcpNoDelay(true)
              socket.setKeepAlive(true)
              openSockets.add(socket): Unit
              val task = new Runnable:
                override def run(): Unit =
                  try serve(socket)
                  finally
                    openSockets.remove(socket): Unit
                    lease.close()
              connections.submit(task): Unit
            catch
              case error: Throwable =>
                openSockets.remove(socket): Unit
                lease.close()
                socket.close()
                throw error
      catch
        case _: SocketException if !running.get() => ()
        case error: Throwable =>
          eventLog.error("connection_accept_error", error, brokerFields)

  private def serve(socket: Socket): Unit =
    try
      val session = connectionSession(socket)
      Option(handler).foreach(_.auditTransport(session))
      val input = DataInputStream(BufferedInputStream(socket.getInputStream, 64 * 1024))
      val output = DataOutputStream(BufferedOutputStream(socket.getOutputStream, 64 * 1024))
      var connected = true
      while connected && running.get() do
        try
          val size = input.readInt()
          if size <= 0 || size > config.maxRequestBytes then
            throw ProtocolException(s"invalid request frame size: $size")
          val frame = new Array[Byte](size)
          input.readFully(frame)
          val apiKey = requestApiKey(frame)
          val clientTraffic = !cascade.cluster.InternalApi.contains(apiKey)
          connected = running.get() && (!clientTraffic || applyIngressQuota(requestQuota, session, size + Integer.BYTES)) &&
            (!clientTraffic || apiKey != ApiKey.Produce || applyIngressQuota(produceQuota, session, size + Integer.BYTES)) &&
            handleAdmitted(frame, apiKey, session, output, clientTraffic)
        catch
          case _: EOFException => connected = false
    catch
      case _: SocketException => ()
      case _: java.util.concurrent.CancellationException if !running.get() => ()
      case error: ProtocolException => eventLog.error("protocol_error", error, brokerFields)
      case error: Throwable => eventLog.error("connection_error", error, brokerFields)
    finally socket.close()

  private def handleAdmitted(
      frame: Array[Byte],
      apiKey: Short,
      session: ConnectionSession,
      output: DataOutputStream,
      enforceTrafficQuota: Boolean
  ): Boolean =
    val snapshotControl = apiKey == cascade.cluster.InternalApi.SnapshotPrepare ||
      apiKey == cascade.cluster.InternalApi.SnapshotCapture || apiKey == cascade.cluster.InternalApi.SnapshotRelease
    val barrierLease = Option.unless(snapshotControl)(snapshotBarrier.enter())
    try
      requestAdmission.tryAcquire() match
        case None => false
        case Some(lease) =>
          val started = System.nanoTime()
          trafficMetrics.recordRequest(frame.length + Integer.BYTES)
          try
            val currentHandler = handler
            if currentHandler == null then throw IllegalStateException("request handler is not initialized")
            currentHandler.handle(frame, session).foreach { response =>
              val ingressDelay = session.consumeThrottleMillis().toLong
              val responseDelay = if enforceTrafficQuota then egressDelay(responseQuota, session.principal, response.length) else 0L
              val fetchDelay =
                if enforceTrafficQuota && apiKey == ApiKey.Fetch then egressDelay(fetchQuota, session.principal, response.length)
                else 0L
              val egressThrottle = Math.addExact(responseDelay, fetchDelay)
              ProtocolThrottle.add(response, apiKey, Math.addExact(ingressDelay, egressThrottle))
              if egressThrottle == 0L || !stopping.await(egressThrottle, TimeUnit.MILLISECONDS) then
                output.write(response)
                output.flush()
                trafficMetrics.recordResponse(response.length)
            }
            !session.terminateRequested
          catch
            case error: Throwable =>
              trafficMetrics.recordFailure()
              throw error
          finally
            trafficMetrics.recordDuration(System.nanoTime() - started)
            lease.close()
    finally barrierLease.foreach(_.close())

  private def localSnapshot(targetDirectory: Path): (BackupManifest, Map[cascade.storage.TopicPartition, Long]) =
    var capturedWatermarks = Map.empty[cascade.storage.TopicPartition, Long]
    val manifest = registry.withSnapshotBarrier { watermarks =>
      capturedWatermarks = watermarks
      BackupCreator.createOnline(config.dataDirectory, targetDirectory)
    }
    manifest -> capturedWatermarks

  private def localSnapshotContent(targetDirectory: Path): LocalSnapshotContent =
    val (manifest, watermarks) = localSnapshot(targetDirectory)
    LocalSnapshotContent(
      Sha256.file(targetDirectory.resolve(BackupManifest.FileName)),
      manifest.entries.size,
      manifest.entries.map(_.length).sum,
      watermarks.toVector.map { case (partition, highWatermark) =>
        SnapshotWatermark(partition.topic, partition.partition, highWatermark)
      }.sortBy(value => value.topic -> value.partition)
    )

  private def applyIngressQuota(quota: RequestQuota, session: ConnectionSession, bytes: Int): Boolean =
    quota.evaluate(session.principal, bytes) match
      case QuotaDecision.Rejected(_) => false
      case QuotaDecision.Throttle(delayMillis) =>
        session.addThrottle(delayMillis)
        !stopping.await(delayMillis, TimeUnit.MILLISECONDS)
      case QuotaDecision.Allowed => true

  private def egressDelay(quota: RequestQuota, principal: String, bytes: Int): Long =
    quota.evaluate(principal, bytes, rejectExcess = false) match
      case QuotaDecision.Throttle(delayMillis) => delayMillis
      case QuotaDecision.Allowed               => 0L
      case QuotaDecision.Rejected(_)           => throw IllegalStateException("egress quota unexpectedly rejected traffic")

  private def quotaShareCount: Int =
    Option(clusterManager).map(_.clusterNodes.size).getOrElse(math.max(1, config.clusterNodes.size))

  private def distributedQuotaReservation(
      kind: QuotaKind,
      principal: String,
      bytes: Int,
      rejectExcess: Boolean
  ): Option[QuotaDecision] =
    Option(clusterManager).flatMap(
      _.reserveClusterQuota(kind, principal, bytes, rejectExcess, QuotaLimit.forKind(config.security.resources, kind))
    )

  private def requestApiKey(frame: Array[Byte]): Short =
    if frame.length < 2 then -1.toShort
    else (((frame(0) & 0xff) << 8) | (frame(1) & 0xff)).toShort

  private def connectionSession(socket: Socket): ConnectionSession =
    val transportPrincipal = socket match
      case tlsSocket: SSLSocket =>
        tlsSocket.startHandshake()
        try Some(tlsSocket.getSession.getPeerPrincipal.getName)
        catch case _: SSLPeerUnverifiedException => None
      case _ => None
    ConnectionSession(
      socket.getInetAddress.getHostAddress,
      secure = socket.isInstanceOf[SSLSocket],
      authenticationRequired = config.security.protocol.sasl,
      transportPrincipal = transportPrincipal
    )

  private def secureClientSocket(socket: Socket): Socket =
    tlsContext match
      case None => socket
      case Some(reloader) =>
        try
          val context = reloader.current.context
          val secure = context.getSocketFactory
            .createSocket(socket, socket.getInetAddress.getHostAddress, socket.getPort, true)
            .asInstanceOf[SSLSocket]
          secure.setUseClientMode(false)
          secure.setEnabledProtocols(config.security.tls.enabledProtocols.toArray)
          config.security.tls.clientAuth match
            case TlsClientAuth.None      => ()
            case TlsClientAuth.Requested => secure.setWantClientAuth(true)
            case TlsClientAuth.Required  => secure.setNeedClientAuth(true)
          secure
        catch
          case error: Throwable =>
            socket.close()
            throw error

  private def brokerFields: Map[String, String] = Map(
    "node_id" -> config.nodeId.toString,
    "data_directory" -> config.dataDirectory.toAbsolutePath.normalize().toString
  )
