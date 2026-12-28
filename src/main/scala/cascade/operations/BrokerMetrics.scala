package cascade.operations

import cascade.cluster.{MetadataJournalSnapshot, MetadataTransferSnapshot, ShardObjectSnapshot}
import cascade.coordinator.{CoordinatorMetricsSnapshot, CoordinatorPublicationSnapshot, CoordinatorQuorumSnapshot, CoordinatorReadSnapshot}
import cascade.security.{DistributedQuotaSnapshot, RequestQuotaSnapshot, TlsReloadSnapshot}

import java.util.concurrent.atomic.AtomicLong
import scala.jdk.CollectionConverters.*

final case class GcTotals(collections: Option[Long] = None, millis: Option[Long] = None)

object GcTotals:
  private lazy val collectors = java.lang.management.ManagementFactory.getGarbageCollectorMXBeans.asScala.toList

  def current: GcTotals = from(collectors.map(bean => (bean.getCollectionCount, bean.getCollectionTime)))

  private[operations] def from(samples: List[(Long, Long)]): GcTotals =
    def total(values: List[Long]): Option[Long] = values.filter(_ >= 0L).reduceOption(_ + _)
    GcTotals(total(samples.map(_._1)), total(samples.map(_._2)))

final case class TrafficSnapshot(
                                  requests: Long,
                                  requestBytes: Long,
                                  responses: Long,
                                  responseBytes: Long,
                                  failures: Long,
                                  requestNanos: Long
                                )

final class TrafficMetrics:
  private val requests = AtomicLong(0L)
  private val requestBytes = AtomicLong(0L)
  private val responses = AtomicLong(0L)
  private val responseBytes = AtomicLong(0L)
  private val failures = AtomicLong(0L)
  private val requestNanos = AtomicLong(0L)

  def recordRequest(bytes: Int): Unit =
    requests.incrementAndGet(): Unit
    requestBytes.addAndGet(bytes.toLong): Unit

  def recordResponse(bytes: Int): Unit =
    responses.incrementAndGet(): Unit
    responseBytes.addAndGet(bytes.toLong): Unit

  def recordFailure(): Unit = failures.incrementAndGet(): Unit

  def recordDuration(nanos: Long): Unit = requestNanos.addAndGet(math.max(0L, nanos)): Unit

  def snapshot: TrafficSnapshot =
    TrafficSnapshot(
      requests.get(),
      requestBytes.get(),
      responses.get(),
      responseBytes.get(),
      failures.get(),
      requestNanos.get()
    )

final case class TrafficQuotaSnapshot(
                                       request: RequestQuotaSnapshot,
                                       response: RequestQuotaSnapshot,
                                       produce: RequestQuotaSnapshot,
                                       fetch: RequestQuotaSnapshot
                                     )

object TrafficQuotaSnapshot:
  val Empty: TrafficQuotaSnapshot = TrafficQuotaSnapshot(
    RequestQuotaSnapshot.Empty,
    RequestQuotaSnapshot.Empty,
    RequestQuotaSnapshot.Empty,
    RequestQuotaSnapshot.Empty
  )

final case class BrokerMetricsSnapshot(
                                        nodeId: Int,
                                        uptimeMillis: Long,
                                        running: Boolean,
                                        clustered: Boolean,
                                        controllerId: Int,
                                        brokerFenced: Boolean,
                                        topics: Int,
                                        partitions: Int,
                                        activeConnections: Int,
                                        rejectedConnections: Long,
                                        activeRequests: Int,
                                        rejectedRequests: Long,
                                        quotaPrincipals: Int,
                                        quotaThrottledRequests: Long,
                                        quotaRejectedRequests: Long,
                                        quotaThrottleMillis: Long,
                                        traffic: TrafficSnapshot,
                                        flushOperations: Long,
                                        flushBytes: Long,
                                        flushNanos: Long,
                                        pendingFlushBytes: Long,
                                        lifecycleRuns: Long,
                                        retiredSegments: Long,
                                        reclaimedBytes: Long,
                                        rejectedAppends: Long,
                                        usableDiskBytes: Long,
                                        totalDiskBytes: Long,
                                        heapUsedBytes: Long,
                                        heapMaxBytes: Long,
                                        peerSecurity: PeerSecuritySnapshot = PeerSecuritySnapshot.Empty,
                                        authentication: AuthenticationSnapshot = AuthenticationSnapshot.Empty,
                                        tlsReload: TlsReloadSnapshot = TlsReloadSnapshot.Empty,
                                        trafficQuotas: TrafficQuotaSnapshot = TrafficQuotaSnapshot.Empty,
                                        coordinator: CoordinatorMetricsSnapshot = CoordinatorMetricsSnapshot.Empty,
                                        coordinatorPublication: CoordinatorPublicationSnapshot = CoordinatorPublicationSnapshot(),
                                        metadataJournal: MetadataJournalSnapshot = MetadataJournalSnapshot.Empty,
                                        metadataTransfers: MetadataTransferSnapshot = MetadataTransferSnapshot.Empty,
                                        shardObjects: ShardObjectSnapshot = ShardObjectSnapshot(),
                                        offsetBatch: cascade.group.OffsetBatchSnapshot = cascade.group.OffsetBatchSnapshot(),
                                        coordinatorReads: CoordinatorReadSnapshot = CoordinatorReadSnapshot(),
                                        coordinatorQuorum: CoordinatorQuorumSnapshot = CoordinatorQuorumSnapshot(),
                                        distributedQuota: DistributedQuotaSnapshot = DistributedQuotaSnapshot(),
                                        startDurationNanos: Long = 0L,
                                        gc: GcTotals = GcTotals()
                                      )

object PrometheusMetrics:
  val ContentType = "text/plain; version=0.0.4; charset=utf-8"

  def encode(snapshot: BrokerMetricsSnapshot): String =
    val labels = Map("node_id" -> snapshot.nodeId.toString)
    val builder = StringBuilder(4096)
    gauge(builder, "cascade_broker_up", "Whether the broker is running.", if snapshot.running then 1d else 0d, labels)
    gauge(builder, "cascade_broker_uptime_seconds", "Broker process uptime in seconds.", snapshot.uptimeMillis / 1000d, labels)
    gauge(builder, "cascade_broker_start_duration_seconds", "Time from start invocation through cluster startup.", snapshot.startDurationNanos / 1e9, labels)
    snapshot.gc.collections.foreach(n => counter(builder, "cascade_jvm_gc_collections_total", "Completed JVM collections.", n.toDouble, labels))
    snapshot.gc.millis.foreach(n => counter(builder, "cascade_jvm_gc_collection_seconds_total", "Approximate accumulated collection time across JVM collectors.", n / 1000d, labels))
    gauge(builder, "cascade_broker_clustered", "Whether cluster mode is enabled.", if snapshot.clustered then 1d else 0d, labels)
    gauge(builder, "cascade_broker_controller_id", "Current metadata controller node ID.", snapshot.controllerId.toDouble, labels)
    gauge(builder, "cascade_broker_fenced", "Whether this broker is fenced.", if snapshot.brokerFenced then 1d else 0d, labels)
    counter(builder, "cascade_coordinator_checkpoints_total", "Coordinator checkpoint attempts on this broker.", snapshot.coordinator.attempts.toDouble, labels)
    counter(builder, "cascade_coordinator_checkpoint_failures_total", "Rejected or failed coordinator checkpoints.", snapshot.coordinator.failures.toDouble, labels)
    counter(builder, "cascade_coordinator_delta_bytes_total", "Encoded proposed coordinator delta bytes.", snapshot.coordinator.deltaBytes.toDouble, labels)
    counter(builder, "cascade_coordinator_full_image_bytes_total", "Equivalent full coordinator state bytes before delta selection.", snapshot.coordinator.fullImageBytes.toDouble, labels)
    counter(builder, "cascade_coordinator_changed_shards_total", "Shard replacements proposed by coordinator checkpoints.", snapshot.coordinator.changedShards.toDouble, labels)
    counter(builder, "cascade_coordinator_checkpoint_seconds_total", "Cumulative coordinator checkpoint time.", snapshot.coordinator.nanos / 1_000_000_000d, labels)
    counter(builder, "cascade_coordinator_snapshot_encoded_shards_total", "Shard payloads encoded during local candidate preparation.", snapshot.coordinator.encodedShards.toDouble, labels)
    counter(builder, "cascade_coordinator_snapshot_reused_shards_total", "Shard payloads reused during local candidate preparation.", snapshot.coordinator.reusedShards.toDouble, labels)
    counter(builder, "cascade_coordinator_snapshot_encoded_bytes_total", "Bytes encoded during local candidate preparation; excludes merge and storage work.", snapshot.coordinator.encodedBytes.toDouble, labels)
    counter(builder, "cascade_coordinator_snapshot_preparation_seconds_total", "Time capturing and encoding local checkpoint candidates.", snapshot.coordinator.preparationNanos / 1_000_000_000d, labels)
    gauge(builder, "cascade_coordinator_publication_pending_requests", "Retained queued and in-flight controller publication requests.", snapshot.coordinatorPublication.pendingRequests.toDouble, labels)
    gauge(builder, "cascade_coordinator_publication_pending_bytes", "Estimated retained queued and in-flight controller publication bytes.", snapshot.coordinatorPublication.pendingBytes.toDouble, labels)
    gauge(builder, "cascade_coordinator_publication_peak_requests", "Peak retained controller publication requests since startup.", snapshot.coordinatorPublication.peakRequests.toDouble, labels)
    gauge(builder, "cascade_coordinator_publication_peak_bytes", "Peak retained controller publication bytes since startup.", snapshot.coordinatorPublication.peakBytes.toDouble, labels)
    counter(builder, "cascade_coordinator_publication_accepted_total", "Controller publication requests admitted to the bounded queue.", snapshot.coordinatorPublication.accepted.toDouble, labels)
    counter(builder, "cascade_coordinator_publication_rejected_total", "Controller publication requests rejected before queue admission.", snapshot.coordinatorPublication.rejected.toDouble, labels)
    counter(builder, "cascade_coordinator_publication_completed_total", "Admitted controller publication requests with a terminal result.", snapshot.coordinatorPublication.completed.toDouble, labels)
    counter(builder, "cascade_coordinator_publication_failed_total", "Admitted controller publication requests completed with an error.", snapshot.coordinatorPublication.failed.toDouble, labels)
    counter(builder, "cascade_coordinator_publication_batches_total", "Bounded controller publication batches dispatched.", snapshot.coordinatorPublication.batches.toDouble, labels)
    counter(builder, "cascade_coordinator_publication_batch_requests_total", "Requests dispatched in controller publication batches.", snapshot.coordinatorPublication.batchRequests.toDouble, labels)
    counter(builder, "cascade_coordinator_publication_committed_batches_total", "Controller batches that committed at least one shard proposal.", snapshot.coordinatorPublication.committedBatches.toDouble, labels)
    counter(builder, "cascade_coordinator_publication_committed_requests_total", "Shard proposals acknowledged by committed controller batches.", snapshot.coordinatorPublication.committedRequests.toDouble, labels)
    counter(builder, "cascade_coordinator_publication_conflicts_total", "Shard proposals rejected because their term, version, or payload conflicted.", snapshot.coordinatorPublication.conflictedRequests.toDouble, labels)
    counter(builder, "cascade_coordinator_publication_queue_seconds_total", "Cumulative wait before controller publication dispatch.", snapshot.coordinatorPublication.queueNanos / 1_000_000_000d, labels)
    gauge(builder, "cascade_coordinator_quorum_inflight", "Independent shard transactions currently in flight.", snapshot.coordinatorQuorum.inflight.toDouble, labels)
    gauge(builder, "cascade_coordinator_quorum_peak_inflight", "Peak concurrent independent shard transactions since startup.", snapshot.coordinatorQuorum.peakInflight.toDouble, labels)
    counter(builder, "cascade_coordinator_quorum_attempts_total", "Independent shard transaction attempts.", snapshot.coordinatorQuorum.attempts.toDouble, labels)
    counter(builder, "cascade_coordinator_quorum_committed_total", "Independent shard transactions finalized by a voter majority.", snapshot.coordinatorQuorum.committed.toDouble, labels)
    counter(builder, "cascade_coordinator_quorum_failed_total", "Independent shard transactions that did not finalize by a voter majority.", snapshot.coordinatorQuorum.failed.toDouble, labels)
    counter(builder, "cascade_coordinator_quorum_rejected_total", "Independent shard transactions rejected by bounded admission.", snapshot.coordinatorQuorum.rejected.toDouble, labels)
    counter(builder, "cascade_coordinator_quorum_prepare_messages_total", "Local and remote durable shard prepare operations.", snapshot.coordinatorQuorum.prepareMessages.toDouble, labels)
    counter(builder, "cascade_coordinator_quorum_decision_messages_total", "Local and remote durable shard decision operations.", snapshot.coordinatorQuorum.decisionMessages.toDouble, labels)
    counter(builder, "cascade_coordinator_quorum_finalize_messages_total", "Local and remote durable shard finalize operations.", snapshot.coordinatorQuorum.finalizeMessages.toDouble, labels)
    counter(builder, "cascade_coordinator_quorum_abort_messages_total", "Local and remote durable shard abort operations.", snapshot.coordinatorQuorum.abortMessages.toDouble, labels)
    counter(builder, "cascade_coordinator_quorum_certificate_messages_total", "Local and remote durable decision-certificate operations.", snapshot.coordinatorQuorum.certificateMessages.toDouble, labels)
    counter(builder, "cascade_coordinator_quorum_recovery_messages_total", "Local and remote certified transaction recovery operations.", snapshot.coordinatorQuorum.recoveryMessages.toDouble, labels)
    counter(builder, "cascade_coordinator_resolver_runs_total", "Background in-doubt transaction resolution passes.", snapshot.coordinatorQuorum.resolverRuns.toDouble, labels)
    counter(builder, "cascade_coordinator_transactions_recovered_total", "Certified transactions completed by a replacement coordinator.", snapshot.coordinatorQuorum.recoveredTransactions.toDouble, labels)
    counter(builder, "cascade_coordinator_recovery_aborts_total", "Uncertified stale transactions safely aborted after quorum query.", snapshot.coordinatorQuorum.recoveryAborts.toDouble, labels)
    counter(builder, "cascade_coordinator_transactions_unresolved_total", "Resolution attempts left pending because a quorum or shard lock was unavailable.", snapshot.coordinatorQuorum.unresolvedTransactions.toDouble, labels)
    counter(builder, "cascade_coordinator_quorum_phase_seconds_total", "Cumulative local and remote shard quorum phase time.", snapshot.coordinatorQuorum.phaseNanos / 1_000_000_000d, labels)
    counter(builder, "cascade_coordinator_quorum_record_bytes_total", "Encoded quorum record bytes attempted across participants.", snapshot.coordinatorQuorum.recordBytes.toDouble, labels)
    gauge(builder, "cascade_coordinator_shard_transactions_pending", "Locally prepared shard transactions awaiting a terminal marker.", snapshot.coordinatorQuorum.store.pending.toDouble, labels)
    counter(builder, "cascade_coordinator_shard_journal_records_total", "Forced records across local coordinator shard journals.", snapshot.coordinatorQuorum.store.journalRecords.toDouble, labels)
    gauge(builder, "cascade_coordinator_shard_journal_bytes", "Bytes retained across local coordinator shard journals.", snapshot.coordinatorQuorum.store.journalBytes.toDouble, labels)
    counter(builder, "cascade_coordinator_shard_journal_force_seconds_total", "Cumulative local coordinator shard journal force time.", snapshot.coordinatorQuorum.store.forceNanos / 1_000_000_000d, labels)
    counter(builder, "cascade_coordinator_shard_journal_truncated_bytes_total", "Incomplete coordinator shard journal tail bytes removed during recovery.", snapshot.coordinatorQuorum.store.truncatedBytes.toDouble, labels)
    counter(builder, "cascade_coordinator_shard_journal_compactions_total", "Atomic coordinator shard journal checkpoint replacements.", snapshot.coordinatorQuorum.store.compactions.toDouble, labels)
    counter(builder, "cascade_coordinator_shard_checkpoint_bytes_total", "Forced checkpoint bytes written by coordinator shard compaction.", snapshot.coordinatorQuorum.store.checkpointBytes.toDouble, labels)
    counter(builder, "cascade_coordinator_shard_journal_reclaimed_bytes_total", "Coordinator journal history bytes reclaimed after checkpoint publication.", snapshot.coordinatorQuorum.store.reclaimedBytes.toDouble, labels)
    gauge(builder, "cascade_coordinator_shard_directory_force_supported", "Whether a coordinator checkpoint directory rename can be forced on this filesystem.", if snapshot.coordinatorQuorum.store.directoryForceSupported then 1d else 0d, labels)
    counter(builder, "cascade_coordinator_offset_read_snapshots_total", "Offset reads served from one immutable acknowledged view.", snapshot.coordinatorReads.offsetSnapshots.toDouble, labels)
    counter(builder, "cascade_coordinator_offset_read_keys_total", "Acknowledged offset keys returned by immutable views.", snapshot.coordinatorReads.offsetKeys.toDouble, labels)
    counter(builder, "cascade_coordinator_stable_offset_snapshots_total", "Last-stable-offset decisions served from acknowledged transaction views.", snapshot.coordinatorReads.stableOffsetSnapshots.toDouble, labels)
    counter(builder, "cascade_coordinator_transaction_visibility_snapshots_total", "Transactional batch visibility decisions served from acknowledged views.", snapshot.coordinatorReads.transactionVisibilitySnapshots.toDouble, labels)
    counter(builder, "cascade_coordinator_group_list_snapshots_total", "Group listings served from immutable acknowledged views.", snapshot.coordinatorReads.groupListSnapshots.toDouble, labels)
    counter(builder, "cascade_coordinator_group_list_entries_total", "Group entries returned by acknowledged listings.", snapshot.coordinatorReads.groupListEntries.toDouble, labels)
    counter(builder, "cascade_coordinator_group_describe_snapshots_total", "Group descriptions served from immutable acknowledged views.", snapshot.coordinatorReads.groupDescribeSnapshots.toDouble, labels)
    counter(builder, "cascade_coordinator_group_describe_hits_total", "Acknowledged group descriptions that found a group.", snapshot.coordinatorReads.groupDescribeHits.toDouble, labels)
    counter(builder, "cascade_coordinator_group_delete_attempts_total", "Administrative group deletion attempts admitted to the coordinator.", snapshot.coordinatorReads.groupDeleteAttempts.toDouble, labels)
    counter(builder, "cascade_coordinator_group_delete_failures_total", "Administrative group deletions rejected or not acknowledged.", snapshot.coordinatorReads.groupDeleteFailures.toDouble, labels)
    gauge(builder, "cascade_offset_batch_pending_requests", "Retained queued and in-flight offset requests.", snapshot.offsetBatch.pendingRequests.toDouble, labels)
    gauge(builder, "cascade_offset_batch_pending_bytes", "Estimated retained queued and in-flight offset bytes.", snapshot.offsetBatch.pendingBytes.toDouble, labels)
    gauge(builder, "cascade_offset_batch_peak_requests", "Peak retained offset request count since startup.", snapshot.offsetBatch.peakRequests.toDouble, labels)
    gauge(builder, "cascade_offset_batch_peak_bytes", "Peak estimated retained offset bytes since startup.", snapshot.offsetBatch.peakBytes.toDouble, labels)
    counter(builder, "cascade_offset_batch_accepted_total", "Offset requests admitted to batching.", snapshot.offsetBatch.accepted.toDouble, labels)
    counter(builder, "cascade_offset_batch_rejected_total", "Offset requests refused before queue admission.", snapshot.offsetBatch.rejected.toDouble, labels)
    counter(builder, "cascade_offset_batch_completed_total", "Admitted offset requests with a terminal result.", snapshot.offsetBatch.completed.toDouble, labels)
    counter(builder, "cascade_offset_batch_failed_total", "Admitted offset requests completed with an error.", snapshot.offsetBatch.failed.toDouble, labels)
    counter(builder, "cascade_offset_batches_total", "Offset batches dispatched to the coordinator, including rejected batches.", snapshot.offsetBatch.batches.toDouble, labels)
    counter(builder, "cascade_offset_batch_requests_total", "Requests dispatched in offset batches.", snapshot.offsetBatch.batchRequests.toDouble, labels)
    counter(builder, "cascade_offset_batch_queue_seconds_total", "Cumulative wait before staging admission; excludes cancelled requests.", snapshot.offsetBatch.queueNanos / 1_000_000_000d, labels)
    counter(builder, "cascade_metadata_journal_delta_records_total", "Forced incremental metadata records.", snapshot.metadataJournal.deltaRecords.toDouble, labels)
    counter(builder, "cascade_metadata_journal_full_records_total", "Forced complete metadata records.", snapshot.metadataJournal.fullRecords.toDouble, labels)
    counter(builder, "cascade_metadata_journal_delta_bytes_total", "Forced delta bytes including journal framing.", snapshot.metadataJournal.deltaBytes.toDouble, labels)
    counter(builder, "cascade_metadata_journal_full_bytes_total", "Forced complete-image bytes including journal framing.", snapshot.metadataJournal.fullBytes.toDouble, labels)
    counter(builder, "cascade_metadata_checkpoint_bytes_total", "Forced compaction checkpoint bytes including framing.", snapshot.metadataJournal.checkpointBytes.toDouble, labels)
    gauge(builder, "cascade_metadata_journal_bytes", "Current metadata journal size.", snapshot.metadataJournal.journalBytes.toDouble, labels)
    counter(builder, "cascade_coordinator_object_bytes_written_total", "Newly forced shard and checkpoint object payload bytes; excludes journal markers.", snapshot.shardObjects.writtenBytes.toDouble, labels)
    counter(builder, "cascade_coordinator_objects_written_total", "New immutable coordinator objects.", snapshot.shardObjects.writtenObjects.toDouble, labels)
    counter(builder, "cascade_coordinator_objects_reused_total", "Validated immutable object reuse.", snapshot.shardObjects.reusedObjects.toDouble, labels)
    counter(builder, "cascade_coordinator_object_bytes_reclaimed_total", "Unreferenced object bytes removed after durable checkpoints.", snapshot.shardObjects.reclaimedBytes.toDouble, labels)
    counter(builder, "cascade_coordinator_objects_reclaimed_total", "Unreferenced objects removed after durable checkpoints.", snapshot.shardObjects.reclaimedObjects.toDouble, labels)
    gauge(builder, "cascade_coordinator_object_bytes", "Observed stored object payload bytes, including retained history and orphans.", snapshot.shardObjects.liveBytes.toDouble, labels)
    gauge(builder, "cascade_coordinator_directory_force_supported", "Whether directory forcing permits automatic object reclamation.", if snapshot.shardObjects.directoryForceSupported then 1d else 0d, labels)
    counter(builder, "cascade_metadata_replication_delta_bytes_total", "Attempted outbound delta RPC body bytes.", snapshot.metadataTransfers.deltaBytes.toDouble, labels)
    counter(builder, "cascade_metadata_replication_full_bytes_total", "Attempted outbound full commit and snapshot RPC body bytes.", snapshot.metadataTransfers.fullBytes.toDouble, labels)
    counter(builder, "cascade_metadata_replication_fallbacks_total", "Delta base rejections retried as complete snapshots.", snapshot.metadataTransfers.fallbacks.toDouble, labels)
    gauge(builder, "cascade_topics", "Topics visible to this broker.", snapshot.topics.toDouble, labels)
    gauge(builder, "cascade_partitions", "Local partitions opened by this broker.", snapshot.partitions.toDouble, labels)
    gauge(builder, "cascade_connections_active", "Currently active client connections.", snapshot.activeConnections.toDouble, labels)
    counter(builder, "cascade_connections_rejected_total", "Connections rejected by admission limits.", snapshot.rejectedConnections.toDouble, labels)
    gauge(builder, "cascade_requests_inflight", "Currently executing Kafka requests.", snapshot.activeRequests.toDouble, labels)
    counter(builder, "cascade_requests_rejected_total", "Requests rejected by in-flight admission.", snapshot.rejectedRequests.toDouble, labels)
    counter(builder, "cascade_requests_total", "Kafka requests handled by this broker.", snapshot.traffic.requests.toDouble, labels)
    counter(builder, "cascade_request_bytes_total", "Kafka request bytes received including frame prefixes.", snapshot.traffic.requestBytes.toDouble, labels)
    counter(builder, "cascade_responses_total", "Kafka responses emitted by this broker.", snapshot.traffic.responses.toDouble, labels)
    counter(builder, "cascade_response_bytes_total", "Kafka response bytes emitted including frame prefixes.", snapshot.traffic.responseBytes.toDouble, labels)
    counter(builder, "cascade_request_failures_total", "Kafka request handler failures.", snapshot.traffic.failures.toDouble, labels)
    counter(builder, "cascade_request_processing_seconds_total", "Cumulative Kafka request processing time.", snapshot.traffic.requestNanos / 1_000_000_000d, labels)
    counter(builder, "cascade_peer_authentications_total", "Internal peer requests accepted by identity policy.", snapshot.peerSecurity.authenticated.toDouble, labels)
    counter(builder, "cascade_peer_tls_authentications_total", "Internal peer requests accepted over mutually authenticated TLS.", snapshot.peerSecurity.tlsAuthenticated.toDouble, labels)
    counter(builder, "cascade_peer_authentication_rejections_total", "Internal peer requests rejected by peer authentication.", snapshot.peerSecurity.rejected.toDouble, labels)
    gauge(builder, "cascade_tls_enabled", "Whether the Kafka listener uses TLS.", if snapshot.tlsReload.enabled then 1d else 0d, labels)
    gauge(builder, "cascade_tls_material_generation", "Active TLS key and trust material generation.", snapshot.tlsReload.generation.toDouble, labels)
    counter(builder, "cascade_tls_material_reloads_total", "Successful atomic TLS material reloads.", snapshot.tlsReload.successfulReloads.toDouble, labels)
    counter(builder, "cascade_tls_material_reload_failures_total", "Rejected TLS material reloads.", snapshot.tlsReload.failedReloads.toDouble, labels)
    snapshot.authentication.mechanisms.foreach { mechanism =>
      val mechanismLabels = labels.updated("mechanism", mechanism.mechanism)
      counter(builder, "cascade_sasl_authentication_successes_total", "Successful SASL authentications.", mechanism.successes.toDouble, mechanismLabels)
      counter(builder, "cascade_sasl_authentication_failures_total", "Failed SASL authentications.", mechanism.failures.toDouble, mechanismLabels)
    }
    gauge(builder, "cascade_quota_principals", "Principals with active request quota buckets.", snapshot.quotaPrincipals.toDouble, labels)
    counter(builder, "cascade_quota_throttled_requests_total", "Requests delayed by principal quotas.", snapshot.quotaThrottledRequests.toDouble, labels)
    counter(builder, "cascade_quota_rejected_requests_total", "Requests shed because required quota delay was too large.", snapshot.quotaRejectedRequests.toDouble, labels)
    counter(builder, "cascade_quota_throttle_seconds_total", "Cumulative principal quota delay.", snapshot.quotaThrottleMillis / 1000d, labels)
    Vector(
      "request" -> snapshot.trafficQuotas.request,
      "response" -> snapshot.trafficQuotas.response,
      "produce" -> snapshot.trafficQuotas.produce,
      "fetch" -> snapshot.trafficQuotas.fetch
    ).foreach { case (quota, value) =>
      val quotaLabels = labels.updated("quota", quota)
      gauge(builder, "cascade_traffic_quota_principals", "Principals with active traffic quota buckets.", value.principals.toDouble, quotaLabels)
      counter(builder, "cascade_traffic_quota_throttled_total", "Traffic quota reservations delayed.", value.throttled.toDouble, quotaLabels)
      counter(builder, "cascade_traffic_quota_rejected_total", "Traffic quota reservations rejected.", value.rejected.toDouble, quotaLabels)
      counter(builder, "cascade_traffic_quota_throttle_seconds_total", "Cumulative traffic quota delay.", value.throttleMillis / 1000d, quotaLabels)
    }
    gauge(builder, "cascade_distributed_quota_controller_term", "Controller term owning the exact cluster quota ledger.", snapshot.distributedQuota.controllerTerm.toDouble, labels)
    gauge(builder, "cascade_distributed_quota_principals", "Distinct principals held by the active cluster quota ledger.", snapshot.distributedQuota.principals.toDouble, labels)
    counter(builder, "cascade_distributed_quota_reservations_total", "Exact cluster quota reservations evaluated by this broker.", snapshot.distributedQuota.reservations.toDouble, labels)
    counter(builder, "cascade_distributed_quota_allowed_total", "Cluster quota reservations admitted without delay.", snapshot.distributedQuota.allowed.toDouble, labels)
    counter(builder, "cascade_distributed_quota_throttled_total", "Cluster quota reservations assigned a delay.", snapshot.distributedQuota.throttled.toDouble, labels)
    counter(builder, "cascade_distributed_quota_rejected_total", "Cluster quota reservations rejected before client work.", snapshot.distributedQuota.rejected.toDouble, labels)
    counter(builder, "cascade_distributed_quota_configuration_mismatches_total", "Peer quota reservations rejected because broker limits differed.", snapshot.distributedQuota.configurationMismatches.toDouble, labels)
    counter(builder, "cascade_distributed_quota_epoch_resets_total", "Cold-started quota ledgers created for newer controller terms.", snapshot.distributedQuota.epochResets.toDouble, labels)
    counter(builder, "cascade_distributed_quota_forwarded_total", "Quota reservations forwarded to the active controller.", snapshot.distributedQuota.forwarded.toDouble, labels)
    counter(builder, "cascade_distributed_quota_failures_total", "Quota reservations failed closed because coordination was unavailable or invalid.", snapshot.distributedQuota.failures.toDouble, labels)
    counter(builder, "cascade_flush_operations_total", "Completed storage force operations.", snapshot.flushOperations.toDouble, labels)
    counter(builder, "cascade_flush_bytes_total", "Bytes covered by completed force operations.", snapshot.flushBytes.toDouble, labels)
    counter(builder, "cascade_flush_seconds_total", "Cumulative storage force duration.", snapshot.flushNanos / 1_000_000_000d, labels)
    gauge(builder, "cascade_flush_pending_bytes", "Bytes awaiting a storage force.", snapshot.pendingFlushBytes.toDouble, labels)
    counter(builder, "cascade_lifecycle_runs_total", "Storage lifecycle passes.", snapshot.lifecycleRuns.toDouble, labels)
    counter(builder, "cascade_lifecycle_retired_segments_total", "Segments retired by storage lifecycle.", snapshot.retiredSegments.toDouble, labels)
    counter(builder, "cascade_lifecycle_reclaimed_bytes_total", "Bytes reclaimed by storage lifecycle.", snapshot.reclaimedBytes.toDouble, labels)
    counter(builder, "cascade_storage_rejected_appends_total", "Appends rejected by disk-reserve admission.", snapshot.rejectedAppends.toDouble, labels)
    gauge(builder, "cascade_disk_usable_bytes", "Usable bytes on the broker data volume.", snapshot.usableDiskBytes.toDouble, labels)
    gauge(builder, "cascade_disk_total_bytes", "Total bytes on the broker data volume.", snapshot.totalDiskBytes.toDouble, labels)
    gauge(builder, "cascade_jvm_heap_used_bytes", "JVM heap bytes currently used.", snapshot.heapUsedBytes.toDouble, labels)
    gauge(builder, "cascade_jvm_heap_max_bytes", "Maximum JVM heap bytes.", snapshot.heapMaxBytes.toDouble, labels)
    builder.result()

  private def gauge(
                     builder: StringBuilder,
                     name: String,
                     help: String,
                     value: Double,
                     labels: Map[String, String]
                   ): Unit = metric(builder, name, help, "gauge", value, labels)

  private def counter(
                       builder: StringBuilder,
                       name: String,
                       help: String,
                       value: Double,
                       labels: Map[String, String]
                     ): Unit = metric(builder, name, help, "counter", value, labels)

  private def metric(
                      builder: StringBuilder,
                      name: String,
                      help: String,
                      metricType: String,
                      value: Double,
                      labels: Map[String, String]
                    ): Unit =
    builder.append("# HELP ").append(name).append(' ').append(escapeHelp(help)).append('\n')
    builder.append("# TYPE ").append(name).append(' ').append(metricType).append('\n')
    builder.append(name).append(encodeLabels(labels)).append(' ').append(format(value)).append('\n'): Unit

  private def encodeLabels(labels: Map[String, String]): String =
    labels.toVector.sortBy(_._1).map { case (key, value) => s"$key=\"${escapeLabel(value)}\"" }.mkString("{", ",", "}")

  private def escapeHelp(value: String): String = value.replace("\\", "\\\\").replace("\n", "\\n")

  private def escapeLabel(value: String): String = value.replace("\\", "\\\\").replace("\n", "\\n").replace("\"", "\\\"")

  private def format(value: Double): String =
    if value.isPosInfinity then "+Inf"
    else if value.isNegInfinity then "-Inf"
    else if value.isNaN then "NaN"
    else java.lang.Double.toString(value)
