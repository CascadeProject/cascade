package cascade.fault

import cascade.broker.{BrokerConfig, KafkaBroker}
import cascade.cluster.{ClusterFeature, ClusterNode, PeerCapabilities, PeerClient}
import cascade.storage.FlushPolicy

import java.net.ServerSocket
import java.nio.file.Files
import scala.collection.mutable
import scala.jdk.CollectionConverters.*

/** Three-or-more broker fixture with deterministic directional peer link control. */
final class FaultCluster(
                          size: Int,
                          initialVoters: Int = -1,
                          defaultReplicationFactor: Int = 3,
                          minInSyncReplicas: Int = 2,
                          recordCalls: Boolean = true,
                          peerTimeoutMillis: Int = 300,
                          heartbeatMillis: Int = 100,
                          electionTimeoutMillis: Int = 600,
                          journalCompactionBytes: Long = 128L * 1024 * 1024,
                          maxConnectionsPerIp: Int = 1000,
                          resources: cascade.security.ResourceLimits = cascade.security.ResourceLimits(),
                          offsetBatch: cascade.group.OffsetBatchConfig = cascade.group.OffsetBatchConfig(),
                          coordinatorPublication: cascade.coordinator.CoordinatorPublicationConfig = cascade.coordinator.CoordinatorPublicationConfig(),
                          advertisedCapabilities: Option[PeerCapabilities] = None,
                          segmentBytes: Long = 128L * 1024 * 1024,
                          storageLifecycle: cascade.storage.StorageLifecycleConfig = cascade.storage.StorageLifecycleConfig()
                        ) extends AutoCloseable:
  require(size >= 3, "fault cluster requires at least three brokers")
  private val voterCount = if initialVoters < 0 then size else initialVoters
  require(voterCount >= 3 && voterCount <= size, "initial voters must be between three and cluster size")
  private val ports = freePorts(size)
  val nodes: Vector[ClusterNode] = ports.zipWithIndex.map { case (port, index) =>
    ClusterNode(index + 1, "127.0.0.1", port)
  }
  val directories = nodes.map(node => Files.createTempDirectory(s"cascade-fault-${node.id}"))
  val voterNodes: Vector[ClusterNode] = nodes.take(voterCount)
  val faults = NetworkFaultController(if recordCalls then 10000 else 0)
  val configs: Vector[BrokerConfig] = nodes.zip(directories).map { case (node, directory) =>
    BrokerConfig(
      bindHost = node.host,
      port = node.port,
      advertisedHost = node.host,
      advertisedPort = Some(node.port),
      dataDirectory = directory,
      segmentBytes = segmentBytes,
      flushPolicy = FlushPolicy.Sync,
      nodeId = node.id,
      clusterNodes = voterNodes,
      controllerId = 1,
      defaultReplicationFactor = defaultReplicationFactor,
      minInSyncReplicas = minInSyncReplicas,
      peerTimeoutMillis = peerTimeoutMillis,
      controllerHeartbeatMillis = heartbeatMillis,
      controllerElectionTimeoutMillis = electionTimeoutMillis,
      offsetBatch = offsetBatch,
      coordinatorPublication = coordinatorPublication,
      security = cascade.security.BrokerSecurityConfig(resources = resources.copy(maxConnectionsPerIp = maxConnectionsPerIp)),
      storageLifecycle = storageLifecycle.copy(journalCompactionBytes = journalCompactionBytes)
    )
  }
  private val running = mutable.HashMap.empty[Int, KafkaBroker]

  def bootstrapServers: String = nodes.map(node => s"${node.host}:${node.port}").mkString(",")

  def startAll(): Unit = nodes.foreach(node => start(node.id))

  def start(nodeId: Int): KafkaBroker =
    require(!running.contains(nodeId), s"broker $nodeId is already running")
    val broker = KafkaBroker(
      configs(nodeId - 1),
      local => FaultInjectingPeerTransport(local.id, faults, PeerClient(), advertisedCapabilities)
    )
    broker.start()
    running.update(nodeId, broker)
    broker

  def stop(nodeId: Int): Unit =
    running.remove(nodeId).foreach(_.close())

  def broker(nodeId: Int): KafkaBroker = running(nodeId)

  def runningNodeIds: Set[Int] = running.keySet.toSet

  /** Wait for a committed membership view and the actual installed shard, not just election. */
  def awaitGroupOwner(group: String, eligible: Set[Int]): Int =
    val deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(20L)
    val key = cascade.coordinator.CoordinatorKey.group(group)
    val owner = cascade.cluster.CoordinatorRouting.owner(key.routingKey, nodes.filter(n => eligible(n.id))).get

    def converged: Boolean =
      eligible.forall { id =>
        val broker = running(id)
        broker.healthSnapshot.ready && broker.groupCoordinatorReady(group) == (id == owner.id) &&
          cascade.coordinator.CoordinatorProbe.snapshot(nodes.find(_.id == id).get)._3.unavailableBrokerIds ==
            nodes.map(_.id).toSet.diff(eligible)
      }

    var ready = false
    while !ready && System.nanoTime() < deadline do
      ready = try converged catch case _: java.io.IOException => false
      if !ready then Thread.sleep(25L)
    require(ready, s"group $group did not converge to owner ${owner.id} on voters $eligible")
    owner.id

  override def close(): Unit =
    running.values.toVector.foreach(_.close())
    running.clear()
    directories.foreach(deleteTree)

  private def deleteTree(root: java.nio.file.Path): Unit =
    if Files.exists(root) then
      val paths = Files.walk(root)
      try paths.iterator().asScala.toVector.sortBy(_.getNameCount).reverse.foreach(Files.deleteIfExists)
      finally paths.close()

  private def freePorts(count: Int): Vector[Int] =
    val sockets = Vector.fill(count)(ServerSocket(0))
    try sockets.map(_.getLocalPort)
    finally sockets.foreach(_.close())

object FaultCluster:
  /** Keeps legacy metadata-publication tests on the format-11 path they are designed to exercise. */
  val Format11Capabilities: PeerCapabilities = PeerCapabilities.Current.copy(
    maxMetadataFormat = 11,
    featureLevels = PeerCapabilities.Current.featureLevels - ClusterFeature.IndependentCoordinator
  )
