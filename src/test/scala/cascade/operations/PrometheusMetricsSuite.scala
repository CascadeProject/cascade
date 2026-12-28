package cascade.operations

import cascade.security.{DistributedQuotaSnapshot, RequestQuotaSnapshot, TlsReloadSnapshot}
import munit.FunSuite

final class PrometheusMetricsSuite extends FunSuite:
  test("encodes deterministic Prometheus 0.0.4 counters and gauges") {
    val output = PrometheusMetrics.encode(snapshot)
    assert(output.endsWith("\n"))
    assert(output.contains("# TYPE cascade_broker_up gauge\ncascade_broker_up{node_id=\"7\"} 1.0\n"))
    assert(output.contains("# TYPE cascade_requests_total counter\ncascade_requests_total{node_id=\"7\"} 11.0\n"))
    assert(output.contains("cascade_request_processing_seconds_total{node_id=\"7\"} 1.5\n"))
    assert(output.contains("cascade_peer_tls_authentications_total{node_id=\"7\"} 29.0\n"))
    assert(output.contains("cascade_peer_authentication_rejections_total{node_id=\"7\"} 30.0\n"))
    assert(output.contains("cascade_tls_enabled{node_id=\"7\"} 1.0\n"))
    assert(output.contains("cascade_tls_material_generation{node_id=\"7\"} 4.0\n"))
    assert(output.contains("cascade_tls_material_reloads_total{node_id=\"7\"} 3.0\n"))
    assert(output.contains("cascade_tls_material_reload_failures_total{node_id=\"7\"} 2.0\n"))
    assert(output.contains("cascade_sasl_authentication_successes_total{mechanism=\"SCRAM-SHA-256\",node_id=\"7\"} 2.0\n"))
    assert(output.contains("cascade_sasl_authentication_successes_total{mechanism=\"OAUTHBEARER\",node_id=\"7\"} 8.0\n"))
    assert(output.contains("cascade_sasl_authentication_failures_total{mechanism=\"UNKNOWN\",node_id=\"7\"} 7.0\n"))
    assert(output.contains("cascade_traffic_quota_throttled_total{node_id=\"7\",quota=\"fetch\"} 19.0\n"))
    assert(output.contains("cascade_distributed_quota_controller_term{node_id=\"7\"} 12.0\n"))
    assert(output.contains("cascade_distributed_quota_reservations_total{node_id=\"7\"} 41.0\n"))
    assert(output.contains("cascade_distributed_quota_configuration_mismatches_total{node_id=\"7\"} 2.0\n"))
    assert(output.contains("cascade_distributed_quota_failures_total{node_id=\"7\"} 3.0\n"))
    assert(output.contains("cascade_coordinator_delta_bytes_total{node_id=\"7\"} 0.0\n"))
    assertEquals(output.linesIterator.count(_.startsWith("cascade_")), 165)
  }

  test("GC measurements use seconds and skip unknown JVM counters") {
    val gc = GcTotals.from(List((2L, 800L), (3L, 450L), (-1L, -1L)))
    val output = PrometheusMetrics.encode(snapshot.copy(gc = gc, startDurationNanos = 250000000L))
    assert(output.contains("cascade_jvm_gc_collections_total{node_id=\"7\"} 5.0\n"))
    assert(output.contains("cascade_jvm_gc_collection_seconds_total{node_id=\"7\"} 1.25\n"))
    assert(output.contains("cascade_broker_start_duration_seconds{node_id=\"7\"} 0.25\n"))
    assertEquals(GcTotals.from(List((-1L, -1L))), GcTotals())
    assert(!PrometheusMetrics.encode(snapshot).contains("cascade_jvm_gc_"))
  }

  test("metadata persistence and replication expose bounded node-only measurements") {
    val measured = snapshot.copy(
      metadataJournal = cascade.cluster.MetadataJournalSnapshot(2L, 3L, 40L, 50L, 60L, 70L),
      shardObjects = cascade.cluster.ShardObjectSnapshot(writtenBytes = 100L, liveBytes = 90L, directoryForceSupported = true),
      metadataTransfers = cascade.cluster.MetadataTransferSnapshot(80L, 90L, 1L))
    val output = PrometheusMetrics.encode(measured)
    assert(output.contains("cascade_metadata_journal_delta_bytes_total{node_id=\"7\"} 50.0\n"))
    assert(output.contains("cascade_metadata_checkpoint_bytes_total{node_id=\"7\"} 60.0\n"))
    assert(output.contains("cascade_metadata_replication_full_bytes_total{node_id=\"7\"} 90.0\n"))
    assert(output.contains("cascade_metadata_replication_fallbacks_total{node_id=\"7\"} 1.0\n"))
    assert(!output.contains("group_id="))
    assert(output.contains("cascade_coordinator_object_bytes_written_total{node_id=\"7\"} 100.0\n"))
    assert(output.contains("cascade_coordinator_object_bytes{node_id=\"7\"} 90.0\n"))
    assert(output.contains("cascade_coordinator_directory_force_supported{node_id=\"7\"} 1.0\n"))
  }

  test("offset batching metrics expose bounds and outcomes without tenant labels") {
    val output = PrometheusMetrics.encode(snapshot.copy(offsetBatch = cascade.group.OffsetBatchSnapshot(
      pendingRequests = 2, pendingBytes = 2048L, accepted = 10L, rejected = 3L, completed = 8L,
      failed = 1L, batches = 4L, batchRequests = 8L, queueNanos = 1500000000L)))
    assert(output.contains("cascade_offset_batch_pending_requests{node_id=\"7\"} 2.0\n"))
    assert(output.contains("cascade_offset_batch_rejected_total{node_id=\"7\"} 3.0\n"))
    assert(output.contains("cascade_offset_batch_queue_seconds_total{node_id=\"7\"} 1.5\n"))
    assert(!output.contains("group_id="))
    assert(!output.contains("principal="))
  }

  test("snapshot efficiency exports measured values with node-only labels and correct time units") {
    val output = PrometheusMetrics.encode(snapshot.copy(coordinator = cascade.coordinator.CoordinatorMetricsSnapshot.Empty.copy(
      encodedShards = 2L, reusedShards = 127L, encodedBytes = 1024L, preparationNanos = 1500000000L)))
    assert(output.contains("cascade_coordinator_snapshot_encoded_shards_total{node_id=\"7\"} 2.0\n"))
    assert(output.contains("cascade_coordinator_snapshot_reused_shards_total{node_id=\"7\"} 127.0\n"))
    assert(output.contains("cascade_coordinator_snapshot_encoded_bytes_total{node_id=\"7\"} 1024.0\n"))
    assert(output.contains("cascade_coordinator_snapshot_preparation_seconds_total{node_id=\"7\"} 1.5\n"))
    assert(!output.contains("group_id="))
    assert(!output.contains("transactional_id="))
  }

  test("controller publication metrics expose bounds and merge outcomes without shard labels") {
    val measured = cascade.coordinator.CoordinatorPublicationSnapshot(
      pendingRequests = 2, pendingBytes = 300L, peakRequests = 5, peakBytes = 900L,
      accepted = 12L, rejected = 1L, completed = 10L, failed = 2L,
      batches = 4L, batchRequests = 10L, committedBatches = 3L, committedRequests = 8L,
      conflictedRequests = 2L, queueNanos = 1_500_000_000L
    )
    val output = PrometheusMetrics.encode(snapshot.copy(coordinatorPublication = measured))
    assert(output.contains("cascade_coordinator_publication_pending_requests{node_id=\"7\"} 2.0\n"))
    assert(output.contains("cascade_coordinator_publication_committed_requests_total{node_id=\"7\"} 8.0\n"))
    assert(output.contains("cascade_coordinator_publication_conflicts_total{node_id=\"7\"} 2.0\n"))
    assert(output.contains("cascade_coordinator_publication_queue_seconds_total{node_id=\"7\"} 1.5\n"))
    assert(!output.contains("shard_id="))
    assert(!output.contains("group_id="))
  }

  test("independent coordinator metrics expose quorum and journal pressure without shard labels") {
    val store = cascade.coordinator.CoordinatorShardStoreSnapshot(
      finalized = 8L,
      pending = 2,
      journalRecords = 31L,
      journalBytes = 4096L,
      forceNanos = 1_500_000_000L,
      truncatedBytes = 7L,
      compactions = 2L,
      checkpointBytes = 1024L,
      reclaimedBytes = 8192L,
      directoryForceSupported = true
    )
    val measured = cascade.coordinator.CoordinatorQuorumSnapshot(
      inflight = 3,
      peakInflight = 9,
      attempts = 12L,
      committed = 8L,
      failed = 4L,
      prepareMessages = 30L,
      recoveredTransactions = 2L,
      phaseNanos = 2_000_000_000L,
      recordBytes = 8192L,
      store = store
    )
    val output = PrometheusMetrics.encode(snapshot.copy(coordinatorQuorum = measured))
    assert(output.contains("cascade_coordinator_quorum_inflight{node_id=\"7\"} 3.0\n"))
    assert(output.contains("cascade_coordinator_quorum_committed_total{node_id=\"7\"} 8.0\n"))
    assert(output.contains("cascade_coordinator_quorum_phase_seconds_total{node_id=\"7\"} 2.0\n"))
    assert(output.contains("cascade_coordinator_shard_journal_bytes{node_id=\"7\"} 4096.0\n"))
    assert(output.contains("cascade_coordinator_shard_journal_force_seconds_total{node_id=\"7\"} 1.5\n"))
    assert(output.contains("cascade_coordinator_transactions_recovered_total{node_id=\"7\"} 2.0\n"))
    assert(output.contains("cascade_coordinator_shard_journal_compactions_total{node_id=\"7\"} 2.0\n"))
    assert(output.contains("cascade_coordinator_shard_journal_reclaimed_bytes_total{node_id=\"7\"} 8192.0\n"))
    assert(output.contains("cascade_coordinator_shard_directory_force_supported{node_id=\"7\"} 1.0\n"))
    assert(!output.contains("shard_id="))
  }

  test("acknowledged coordinator read metrics remain node-scoped") {
    val measured = cascade.coordinator.CoordinatorReadSnapshot(
      offsetSnapshots = 10L,
      offsetKeys = 25L,
      stableOffsetSnapshots = 12L,
      transactionVisibilitySnapshots = 40L,
      groupListSnapshots = 5L,
      groupListEntries = 21L,
      groupDescribeSnapshots = 8L,
      groupDescribeHits = 7L,
      groupDeleteAttempts = 3L,
      groupDeleteFailures = 1L
    )
    val output = PrometheusMetrics.encode(snapshot.copy(coordinatorReads = measured))
    assert(output.contains("cascade_coordinator_offset_read_snapshots_total{node_id=\"7\"} 10.0\n"))
    assert(output.contains("cascade_coordinator_offset_read_keys_total{node_id=\"7\"} 25.0\n"))
    assert(output.contains("cascade_coordinator_stable_offset_snapshots_total{node_id=\"7\"} 12.0\n"))
    assert(output.contains("cascade_coordinator_transaction_visibility_snapshots_total{node_id=\"7\"} 40.0\n"))
    assert(output.contains("cascade_coordinator_group_list_snapshots_total{node_id=\"7\"} 5.0\n"))
    assert(output.contains("cascade_coordinator_group_list_entries_total{node_id=\"7\"} 21.0\n"))
    assert(output.contains("cascade_coordinator_group_describe_snapshots_total{node_id=\"7\"} 8.0\n"))
    assert(output.contains("cascade_coordinator_group_describe_hits_total{node_id=\"7\"} 7.0\n"))
    assert(output.contains("cascade_coordinator_group_delete_attempts_total{node_id=\"7\"} 3.0\n"))
    assert(output.contains("cascade_coordinator_group_delete_failures_total{node_id=\"7\"} 1.0\n"))
    assert(!output.contains("group_id="))
    assert(!output.contains("transactional_id="))
  }

  private lazy val snapshot = BrokerMetricsSnapshot(
    nodeId = 7,
    uptimeMillis = 2500L,
    running = true,
    clustered = true,
    controllerId = 3,
    brokerFenced = false,
    topics = 2,
    partitions = 4,
    activeConnections = 5,
    rejectedConnections = 1L,
    activeRequests = 2,
    rejectedRequests = 3L,
    quotaPrincipals = 2,
    quotaThrottledRequests = 4L,
    quotaRejectedRequests = 5L,
    quotaThrottleMillis = 600L,
    traffic = TrafficSnapshot(11L, 12L, 13L, 14L, 15L, 1_500_000_000L),
    flushOperations = 16L,
    flushBytes = 17L,
    flushNanos = 18L,
    pendingFlushBytes = 19L,
    lifecycleRuns = 20L,
    retiredSegments = 21L,
    reclaimedBytes = 22L,
    rejectedAppends = 23L,
    usableDiskBytes = 24L,
    totalDiskBytes = 25L,
    heapUsedBytes = 26L,
    heapMaxBytes = 27L,
    peerSecurity = PeerSecuritySnapshot(28L, 29L, 30L),
    authentication = AuthenticationSnapshot(
      Vector(
        MechanismAuthenticationSnapshot("PLAIN", 1L, 4L),
        MechanismAuthenticationSnapshot("SCRAM-SHA-256", 2L, 5L),
        MechanismAuthenticationSnapshot("SCRAM-SHA-512", 3L, 6L),
        MechanismAuthenticationSnapshot("OAUTHBEARER", 8L, 9L),
        MechanismAuthenticationSnapshot("UNKNOWN", 0L, 7L)
      )
    ),
    tlsReload = TlsReloadSnapshot(enabled = true, generation = 4L, successfulReloads = 3L, failedReloads = 2L),
    trafficQuotas = TrafficQuotaSnapshot(
      RequestQuotaSnapshot(4L, 5L, 600L, 2),
      RequestQuotaSnapshot(10L, 11L, 1200L, 3),
      RequestQuotaSnapshot(14L, 15L, 1600L, 4),
      RequestQuotaSnapshot(19L, 20L, 2100L, 5)
    ),
    distributedQuota = DistributedQuotaSnapshot(
      controllerTerm = 12L,
      principals = 7,
      reservations = 41L,
      allowed = 31L,
      throttled = 8L,
      rejected = 2L,
      configurationMismatches = 2L,
      epochResets = 4L,
      forwarded = 19L,
      failures = 3L
    )
  )
