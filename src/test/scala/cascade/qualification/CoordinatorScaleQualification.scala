package cascade.qualification

import cascade.coordinator.{CoordinatorProbe, CoordinatorPublicationConfig}
import cascade.fault.FaultCluster
import cascade.group.OffsetBatchConfig
import org.apache.kafka.clients.consumer.{KafkaConsumer, OffsetAndMetadata}
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.ByteArrayDeserializer

import java.nio.file.{Files, Path}
import java.time.{Duration, Instant}
import java.util.Properties
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.{Callable, Executors, TimeUnit}
import scala.jdk.CollectionConverters.*

final case class CoordinatorScaleReport(
                                         groups: Int, concurrency: Int, rounds: Int, verified: Int, writes: Int,
                                         seconds: Double, p50Millis: Double, p95Millis: Double, p99Millis: Double,
                                         checkpointAttempts: Long, checkpointFailures: Long, deltaBytes: Long, fullImageBytes: Long,
                                         owners: Vector[Int], controllerFailover: Boolean, restartRecovery: Boolean,
                                         revision: String, startedAt: Instant,
                                         journalDeltaBytes: Long, journalFullBytes: Long, journalCheckpointBytes: Long,
                                         replicationDeltaBytes: Long, replicationFullBytes: Long, replicationFallbacks: Long,
                                         clientLifecycle: String = "churn", clientsCreated: Int = 0, warmupSeconds: Double = 0d,
                                         objectWrittenBytes: Long = 0L, objectsWritten: Long = 0L, objectsReused: Long = 0L,
                                         objectReclaimedBytes: Long = 0L, objectStoredBytes: Long = 0L,
                                         maxConnectionsPerIp: Int = 1000, rejectedConnections: Long = 0L,
                                         batchMaxRequests: Int = 64, batchLingerMillis: Long = 2L,
                                         batches: Long = 0L, batchedRequests: Long = 0L, batchFailed: Long = 0L,
                                         batchRejected: Long = 0L, batchPeakRequests: Int = 0, batchPeakBytes: Long = 0L,
                                         snapshotEncodedShards: Long = 0L, snapshotReusedShards: Long = 0L,
                                         snapshotEncodedBytes: Long = 0L, snapshotPreparationNanos: Long = 0L,
                                         publicationMaxRequests: Int = 64, publicationLingerMillis: Long = 2L,
                                         publicationBatches: Long = 0L, publicationBatchRequests: Long = 0L,
                                         publicationCommittedBatches: Long = 0L, publicationCommittedRequests: Long = 0L,
                                         publicationConflicts: Long = 0L, publicationFailed: Long = 0L, publicationRejected: Long = 0L,
                                         publicationPeakRequests: Int = 0, publicationPeakBytes: Long = 0L,
                                         offsetReadSnapshots: Long = 0L, offsetReadKeys: Long = 0L,
                                         stableOffsetSnapshots: Long = 0L, transactionVisibilitySnapshots: Long = 0L,
                                         quorumAttempts: Long = 0L, quorumCommitted: Long = 0L, quorumFailed: Long = 0L,
                                         quorumRejected: Long = 0L, quorumPeakInflight: Int = 0,
                                         quorumPrepareMessages: Long = 0L, quorumDecisionMessages: Long = 0L,
                                         quorumFinalizeMessages: Long = 0L, quorumAbortMessages: Long = 0L,
                                         quorumPhaseNanos: Long = 0L, quorumRecordBytes: Long = 0L,
                                         shardJournalRecords: Long = 0L, shardJournalBytes: Long = 0L,
                                         shardJournalForceNanos: Long = 0L, shardJournalTruncatedBytes: Long = 0L,
                                         coordinatorFormat: Int = 12
                                       ):
  def json: String = batchingJson.dropRight(1) +
    s""", "snapshot_encoded_shards":$snapshotEncodedShards,"snapshot_reused_shards":$snapshotReusedShards,"snapshot_encoded_bytes":$snapshotEncodedBytes,"snapshot_preparation_nanos":$snapshotPreparationNanos,"publication_max_requests":$publicationMaxRequests,"publication_linger_ms":$publicationLingerMillis,"publication_batches":$publicationBatches,"publication_batch_requests":$publicationBatchRequests,"publication_committed_batches":$publicationCommittedBatches,"publication_committed_requests":$publicationCommittedRequests,"publication_conflicts":$publicationConflicts,"publication_failed":$publicationFailed,"publication_rejected":$publicationRejected,"publication_peak_requests":$publicationPeakRequests,"publication_peak_bytes":$publicationPeakBytes,"offset_read_snapshots":$offsetReadSnapshots,"offset_read_keys":$offsetReadKeys,"stable_offset_snapshots":$stableOffsetSnapshots,"transaction_visibility_snapshots":$transactionVisibilitySnapshots,"quorum_attempts":$quorumAttempts,"quorum_committed":$quorumCommitted,"quorum_failed":$quorumFailed,"quorum_rejected":$quorumRejected,"quorum_peak_inflight":$quorumPeakInflight,"quorum_prepare_messages":$quorumPrepareMessages,"quorum_decision_messages":$quorumDecisionMessages,"quorum_finalize_messages":$quorumFinalizeMessages,"quorum_abort_messages":$quorumAbortMessages,"quorum_phase_nanos":$quorumPhaseNanos,"quorum_record_bytes":$quorumRecordBytes,"shard_journal_records":$shardJournalRecords,"shard_journal_bytes":$shardJournalBytes,"shard_journal_force_nanos":$shardJournalForceNanos,"shard_journal_truncated_bytes":$shardJournalTruncatedBytes}"""

  private def batchingJson: String = baseJson.dropRight(1) +
    f""", "client_lifecycle":"$clientLifecycle","clients_created":$clientsCreated,"warmup_writes":${if clientLifecycle == "persistent" then groups else 0},"warmup_seconds":$warmupSeconds%.3f,"object_written_bytes":$objectWrittenBytes,"objects_written":$objectsWritten,"objects_reused":$objectsReused,"object_reclaimed_bytes":$objectReclaimedBytes,"object_stored_bytes":$objectStoredBytes,"max_connections_per_ip":$maxConnectionsPerIp,"rejected_connections":$rejectedConnections,"batch_max_requests":$batchMaxRequests,"batch_linger_ms":$batchLingerMillis,"batches":$batches,"batched_requests":$batchedRequests,"batch_failed":$batchFailed,"batch_rejected":$batchRejected,"batch_peak_requests":$batchPeakRequests,"batch_peak_bytes":$batchPeakBytes}"""

  private def baseJson: String =
    f"""{"status":"passed","coordinator_format":$coordinatorFormat,"started_at":"$startedAt","revision":"$revision","release":"${cascade.BuildInfo.Version}","java_version":"${System.getProperty("java.version")}","available_processors":${Runtime.getRuntime.availableProcessors()},"groups":$groups,"concurrency":$concurrency,"rounds":$rounds,"verified":$verified,"writes":$writes,"write_seconds":$seconds%.3f,"writes_per_second":${writes / seconds}%.3f,"p50_ms":$p50Millis%.3f,"p95_ms":$p95Millis%.3f,"p99_ms":$p99Millis%.3f,"checkpoint_attempts":$checkpointAttempts,"checkpoint_failures":$checkpointFailures,"delta_bytes":$deltaBytes,"full_image_bytes":$fullImageBytes,"owner_ids":${owners.mkString("[", ",", "]")},"controller_failover":$controllerFailover,"restart_recovery":$restartRecovery,"journal_delta_bytes":$journalDeltaBytes,"journal_full_bytes":$journalFullBytes,"journal_checkpoint_bytes":$journalCheckpointBytes,"replication_delta_bytes":$replicationDeltaBytes,"replication_full_bytes":$replicationFullBytes,"replication_fallbacks":$replicationFallbacks}"""

object CoordinatorScaleQualification:
  def main(arguments: Array[String]): Unit =
    require(arguments.length % 2 == 0, "options require values")
    val pairs = arguments.grouped(2).map(a => a(0) -> a(1)).toVector
    require(pairs.map(_._1).distinct.size == pairs.size, "duplicate option")
    require(pairs.forall(p => Set("--groups", "--concurrency", "--rounds", "--report", "--client-lifecycle",
      "--batch-max-requests", "--batch-linger-ms", "--publication-max-requests", "--publication-linger-ms",
      "--coordinator-format")(p._1)), "unknown option")
    val options = pairs.toMap
    val path = Path.of(options.getOrElse("--report", "artifacts/coordinator-scale.json")).toAbsolutePath
    Files.createDirectories(path.getParent)
    try
      val lifecycle = options.getOrElse("--client-lifecycle", "churn")
      require(Set("churn", "persistent")(lifecycle), "client lifecycle must be churn or persistent")
      val result = run(options.getOrElse("--groups", "1000").toInt, options.getOrElse("--concurrency", "8").toInt,
        options.getOrElse("--rounds", "2").toInt, persistent = lifecycle == "persistent",
        batchConfig = OffsetBatchConfig(maxRequests = options.getOrElse("--batch-max-requests", "64").toInt,
          lingerMillis = options.getOrElse("--batch-linger-ms", "2").toLong),
        publicationConfig = CoordinatorPublicationConfig(
          maxRequests = options.getOrElse("--publication-max-requests", "64").toInt,
          lingerMillis = options.getOrElse("--publication-linger-ms", "2").toLong),
        coordinatorFormat = options.getOrElse("--coordinator-format", "12").toInt)
      Files.writeString(path, result.json + "\n")
      println(s"COORDINATOR_SCALE_RESULT ${result.json}")
    catch
      case error: Exception =>
        Files.writeString(path, s"""{"status":"failed","at":"${Instant.now()}"}""" + "\n")
        throw error

  def run(groupCount: Int, concurrency: Int, rounds: Int, persistent: Boolean = false,
          batchConfig: OffsetBatchConfig = OffsetBatchConfig(),
          publicationConfig: CoordinatorPublicationConfig = CoordinatorPublicationConfig(),
          coordinatorFormat: Int = 12): CoordinatorScaleReport =
    require(Set(11, 12)(coordinatorFormat), "coordinator format must be 11 or 12")
    require(groupCount >= 3 && groupCount <= 100000, "groups must be between 3 and 100000")
    require(concurrency > 0 && concurrency <= 64, "concurrency must be between 1 and 64")
    require(rounds > 0 && rounds <= 100, "rounds must be between 1 and 100")
    require(!persistent || groupCount <= 2000, "persistent mode is bounded to 2000 simultaneously resident clients")
    val startedAt = Instant.now()
    val revision = SoakEvidence.currentRevision()
    val perIpLimit = connectionLimit(groupCount, persistent)
    // This is a capacity run, not the accelerated fault-injection clock.
    val timing = cascade.broker.BrokerConfig()
    val cluster = FaultCluster(3, recordCalls = false, maxConnectionsPerIp = perIpLimit, offsetBatch = batchConfig,
      peerTimeoutMillis = timing.peerTimeoutMillis, heartbeatMillis = timing.controllerHeartbeatMillis,
      electionTimeoutMillis = timing.controllerElectionTimeoutMillis,
      coordinatorPublication = publicationConfig,
      advertisedCapabilities = Option.when(coordinatorFormat == 11)(FaultCluster.Format11Capabilities))
    val executor = Executors.newFixedThreadPool(concurrency)
    val partition = TopicPartition("coordinator-qualification", 0)
    val latencies = new java.util.concurrent.ConcurrentLinkedQueue[Long]()
    var writeNanos = 0L
    var warmupSeconds = 0d
    var phase = "startup"

    def enter(next: String): Unit =
      phase = next
      println(s"COORDINATOR_SCALE_PHASE $phase")

    val clientsCreated = AtomicInteger()
    val clients = new Array[KafkaConsumer[Array[Byte], Array[Byte]]](if persistent then groupCount else 0)

    def consumer(bootstrap: String, index: Int): KafkaConsumer[Array[Byte], Array[Byte]] =
      if persistent && clients(index) != null then return clients(index)
      val properties = Properties()
      properties.setProperty("bootstrap.servers", bootstrap)
      properties.setProperty("group.id", s"scale-group-$index")
      properties.setProperty("group.protocol", "classic")
      properties.setProperty("enable.auto.commit", "false")
      properties.setProperty("key.deserializer", classOf[ByteArrayDeserializer].getName)
      properties.setProperty("value.deserializer", classOf[ByteArrayDeserializer].getName)
      properties.setProperty("default.api.timeout.ms", "30000")
      properties.setProperty("request.timeout.ms", "5000")
      properties.setProperty("enable.metrics.push", "false")
      if persistent then properties.setProperty("connections.max.idle.ms", "3600000"): Unit
      val client = KafkaConsumer[Array[Byte], Array[Byte]](properties)
      clientsCreated.incrementAndGet(): Unit
      if persistent then clients(index) = client
      client

    def parallel(action: Int => Unit): Unit =
      val futures = (0 until groupCount).map { index =>
        executor.submit(new Callable[Unit]:
          override def call(): Unit = action(index)
        )
      }
      futures.foreach(_.get(120L, TimeUnit.SECONDS))

    def write(bootstrap: String, phase: Int, count: Int): Unit =
      val started = System.nanoTime()
      parallel { index =>
        val client = consumer(bootstrap, index)
        try
          client.assign(java.util.List.of(partition))
          (1 to count).foreach { round =>
            val begin = System.nanoTime()
            client.commitSync(Map(partition -> OffsetAndMetadata(index.toLong * 1000L + phase * 100L + round)).asJava)
            latencies.add(System.nanoTime() - begin): Unit
          }
        finally if !persistent then client.close()
      }
      writeNanos += System.nanoTime() - started

    def verify(bootstrap: String, phase: Int, round: Int): Unit = parallel { index =>
      val client = consumer(bootstrap, index)
      try
        val actual = Option(client.committed(java.util.Set.of(partition)).get(partition)).map(_.offset())
        require(actual.contains(index.toLong * 1000L + phase * 100L + round), s"wrong recovered offset for group $index: $actual")
      finally if !persistent then client.close()
    }

    try
      cluster.startAll()
      awaitReady(cluster, cluster.nodes.map(_.id).toSet, Duration.ofSeconds(30L))
      CoordinatorProbe.activate(cluster.bootstrapServers)
      val controller = CoordinatorProbe.controller(cluster.nodes)
      val activated = CoordinatorProbe.snapshot(controller)._3.featureLevels
      require(activated.contains(cascade.cluster.ClusterFeature.ShardObjectStorage) &&
        activated.contains(cascade.cluster.ClusterFeature.IndependentCoordinator) == (coordinatorFormat == 12),
        s"unexpected coordinator features for format $coordinatorFormat: $activated")
      if persistent then
        enter("warmup")
        write(cluster.bootstrapServers, 0, 1)
        warmupSeconds = writeNanos / 1e9
        writeNanos = 0L
        latencies.clear()
      enter("initial-writes")
      write(cluster.bootstrapServers, 0, rounds)
      enter("initial-verification")
      verify(cluster.bootstrapServers, 0, rounds)
      val initialMetrics = cluster.nodes.map(n => n.id -> cluster.broker(n.id).metricsSnapshot).toMap
      val owners = initialMetrics.collect { case (id, metrics) if metrics.coordinator.attempts > 0L => id }.toVector.sorted
      if groupCount >= 30 then require(owners.size == 3, s"not every broker served coordinator writes: $owners")
      enter("controller-stop")
      cluster.stop(controller.id)
      val survivors = cluster.nodes.filterNot(_.id == controller.id)
      CoordinatorProbe.controller(survivors, Set(controller.id))
      awaitReady(cluster, survivors.map(_.id).toSet, Duration.ofSeconds(30L))
      val bootstrap = survivors.map(n => s"${n.host}:${n.port}").mkString(",")
      enter("failover-verification")
      verify(bootstrap, 0, rounds)
      enter("failover-writes")
      write(bootstrap, 1, 1)
      enter("final-verification")
      verify(bootstrap, 1, 1)
      val metrics = cluster.nodes.map { node =>
        if node.id == controller.id then initialMetrics(node.id) else cluster.broker(node.id).metricsSnapshot
      }
      val coordinatorMetrics = metrics.map(_.coordinator)
      val batching = metrics.map(_.offsetBatch)
      val publications = metrics.map(_.coordinatorPublication)
      val quorums = metrics.map(_.coordinatorQuorum)
      val reads = metrics.map(_.coordinatorReads)
      require(batching.map(_.rejected).sum == 0L, "coordinator campaign exceeded offset batch admission")
      require(batching.forall(m => m.peakRequests <= batchConfig.maxPendingRequests && m.peakBytes <= batchConfig.maxPendingBytes),
        "offset batching exceeded its configured retained-work bounds")
      require(publications.map(_.rejected).sum == 0L, "coordinator campaign exceeded publication admission")
      require(publications.forall(m => m.peakRequests <= publicationConfig.maxPendingRequests &&
        m.peakBytes <= publicationConfig.maxPendingBytes), "controller publication exceeded its retained-work bounds")
      require(reads.map(_.offsetSnapshots).sum >= groupCount.toLong * 2L,
        "coordinator campaign did not exercise acknowledged offset views before and after failover")
      val admissionRejections = metrics.map(_.rejectedConnections).sum
      require(admissionRejections == 0L, s"coordinator capacity campaign hit connection admission: $admissionRejections")
      require(quorums.map(_.rejected).sum == 0L, "coordinator campaign exceeded shard quorum admission")
      require(quorums.map(_.store.pending).sum == 0, "coordinator campaign left prepared shard transactions")
      if coordinatorFormat == 12 then
        require(quorums.forall(_.failed == 0L), s"failed shard quorum proposals: ${quorums.map(_.failed).sum}")
        require(quorums.map(_.committed).sum > 0L, "independent shard quorum path was not exercised")
        require(quorums.map(_.store.finalized).sum >= quorums.map(_.committed).sum * 2L,
          "acknowledged shard transactions did not retain majority finalize evidence")
        require(quorums.map(_.store.journalBytes).sum > 0L, "independent shard journal path was not exercised")
        require(publications.forall(_.batches == 0L), "unexpected legacy publication on the independent path")
      else
        require(quorums.forall(_.attempts == 0L), "unexpected independent shard proposal on format 11")
        require(publications.map(_.committedRequests).sum > 0L, "controller publication path was not exercised")
        require(metrics.exists(_.metadataJournal.deltaBytes > 0L) && metrics.exists(_.metadataTransfers.deltaBytes > 0L),
          "format 11 did not exercise journal and replication deltas")
      // Restart every process from its existing disk, including the controller that missed the last phase.
      enter("full-restart")
      survivors.foreach(n => cluster.stop(n.id))
      cluster.startAll()
      CoordinatorProbe.controller(cluster.nodes)
      awaitReady(cluster, cluster.nodes.map(_.id).toSet, Duration.ofSeconds(30L))
      enter("restart-verification")
      verify(cluster.bootstrapServers, 1, 1)
      require(cluster.nodes.forall(n => cluster.broker(n.id).metricsSnapshot.rejectedConnections == 0L),
        "restart recovery hit connection admission")
      val sorted = latencies.asScala.toVector.sorted

      def percentile(p: Double): Double = sorted(math.min(sorted.size - 1, math.ceil(sorted.size * p).toInt - 1)) / 1000000d

      CoordinatorScaleReport(groupCount, concurrency, rounds, groupCount, groupCount * (rounds + 1), writeNanos / 1e9,
        percentile(0.50), percentile(0.95), percentile(0.99), coordinatorMetrics.map(_.attempts).sum, coordinatorMetrics.map(_.failures).sum,
        coordinatorMetrics.map(_.deltaBytes).sum, coordinatorMetrics.map(_.fullImageBytes).sum, owners, true, true, revision, startedAt,
        metrics.map(_.metadataJournal.deltaBytes).sum, metrics.map(_.metadataJournal.fullBytes).sum,
        metrics.map(_.metadataJournal.checkpointBytes).sum, metrics.map(_.metadataTransfers.deltaBytes).sum,
        metrics.map(_.metadataTransfers.fullBytes).sum, metrics.map(_.metadataTransfers.fallbacks).sum,
        if persistent then "persistent" else "churn", clientsCreated.get(), warmupSeconds,
        metrics.map(_.shardObjects.writtenBytes).sum, metrics.map(_.shardObjects.writtenObjects).sum,
        metrics.map(_.shardObjects.reusedObjects).sum, metrics.map(_.shardObjects.reclaimedBytes).sum,
        metrics.map(_.shardObjects.liveBytes).sum, perIpLimit, admissionRejections,
        batchConfig.maxRequests, batchConfig.lingerMillis, batching.map(_.batches).sum, batching.map(_.batchRequests).sum,
        batching.map(_.failed).sum, batching.map(_.rejected).sum, batching.map(_.peakRequests).max, batching.map(_.peakBytes).max,
        coordinatorMetrics.map(_.encodedShards).sum, coordinatorMetrics.map(_.reusedShards).sum,
        coordinatorMetrics.map(_.encodedBytes).sum, coordinatorMetrics.map(_.preparationNanos).sum,
        publicationConfig.maxRequests, publicationConfig.lingerMillis,
        publications.map(_.batches).sum, publications.map(_.batchRequests).sum,
        publications.map(_.committedBatches).sum, publications.map(_.committedRequests).sum,
        publications.map(_.conflictedRequests).sum, publications.map(_.failed).sum, publications.map(_.rejected).sum,
        publications.map(_.peakRequests).max, publications.map(_.peakBytes).max,
        reads.map(_.offsetSnapshots).sum, reads.map(_.offsetKeys).sum,
        reads.map(_.stableOffsetSnapshots).sum, reads.map(_.transactionVisibilitySnapshots).sum,
        quorums.map(_.attempts).sum, quorums.map(_.committed).sum, quorums.map(_.failed).sum,
        quorums.map(_.rejected).sum, quorums.map(_.peakInflight).max,
        quorums.map(_.prepareMessages).sum, quorums.map(_.decisionMessages).sum,
        quorums.map(_.finalizeMessages).sum, quorums.map(_.abortMessages).sum,
        quorums.map(_.phaseNanos).sum, quorums.map(_.recordBytes).sum,
        quorums.map(_.store.journalRecords).sum, quorums.map(_.store.journalBytes).sum,
        quorums.map(_.store.forceNanos).sum, quorums.map(_.store.truncatedBytes).sum, coordinatorFormat)
    catch
      case scala.util.control.NonFatal(error) =>
        System.err.println(s"COORDINATOR_SCALE_FAILURE phase=$phase")
        cluster.nodes.filter(n => cluster.runningNodeIds(n.id)).foreach { node =>
          try
            val (term, leader, metadata) = CoordinatorProbe.snapshot(node)
            val health = cluster.broker(node.id).metricsSnapshot
            System.err.println(s"COORDINATOR_SCALE_NODE id=${node.id} term=$term leader=$leader version=${metadata.version} unavailable=${metadata.unavailableBrokerIds.toVector.sorted.mkString(",")} fenced=${health.brokerFenced} active_connections=${health.activeConnections} rejected_connections=${health.rejectedConnections}")
          catch case scala.util.control.NonFatal(probeError) =>
            System.err.println(s"COORDINATOR_SCALE_NODE id=${node.id} snapshot_error=${probeError.getClass.getSimpleName}")
        }
        throw error
    finally
      executor.shutdownNow()
      executor.awaitTermination(10L, TimeUnit.SECONDS)
      try clients.iterator.filter(_ != null).foreach { client =>
        try client.close(org.apache.kafka.clients.consumer.CloseOptions.timeout(java.time.Duration.ofSeconds(2L)))
        catch case scala.util.control.NonFatal(error) => System.err.println(s"benchmark client cleanup failed: ${error.getMessage}")
      }
      finally cluster.close()

  // Every client can retain bootstrap, metadata, and coordinator connections to one address.
  private[cascade] def connectionLimit(groups: Int, persistent: Boolean): Int =
    if persistent then math.max(1000, Math.addExact(Math.multiplyExact(groups, 3), 32)) else 1000

  private def awaitReady(cluster: FaultCluster, nodeIds: Set[Int], timeout: Duration): Unit =
    val deadline = System.nanoTime() + timeout.toNanos
    var ready = false
    while !ready && System.nanoTime() < deadline do
      ready = nodeIds.forall { nodeId =>
        try
          val broker = cluster.broker(nodeId)
          broker.healthSnapshot.ready && !broker.metricsSnapshot.brokerFenced
        catch case scala.util.control.NonFatal(_) => false
      }
      if !ready then Thread.sleep(25L)
    require(ready, s"brokers ${nodeIds.toVector.sorted.mkString(",")} did not converge to ready before $timeout")
