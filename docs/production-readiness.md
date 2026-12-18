# Production-readiness checklist

I want Cascade to become a real Kafka replacement, but it isn't there yet. This is the checklist I'm using to keep that
goal honest and measurable.

## What is working now

- Kafka TCP framing with a canonical 40-API/version matrix shared by code and README, including flexible
  `DescribeCluster` v0-v2 with endpoint validation, broker fencing, and authorized-operation reporting. CI rejects drift
  between the implementation and reviewed matrix.
- Topic creation, metadata, produce, fetch, and offset lookup in single-node and dynamically reconfigurable cluster
  modes.
- Kafka magic-v2 batches stored without hot-path decoding or recompression, with exact envelope/CRC32C validation before
  append, metadata indexing, and recovery.
- Size-based segments, restart discovery, partial-tail recovery, and synchronous or batched periodic flushing.
- Classic consumer-group join, sync, heartbeat, leave, rebalance, and session expiry.
- Kafka-compatible `ListGroups` v0-v4, `DescribeGroups` v0-v4, and `DeleteGroups` v0-v1 over an immutable acknowledged
  group view, with state filters, owner routing, per-group ACLs, active-group protection, and atomic offset cleanup.
- A CRC32C-protected committed-offset journal that is forced to disk and recovered after restart.
- Idempotent producer IDs, epoch fencing, bounded duplicate detection, sequence validation and recovery, Kafka
  transaction protocols V1/V2, timeouts, transactional offsets, and `read_committed` isolation in single-node and
  clustered modes.
- Metadata images committed by stable or dual joint majorities, durable voter endpoints and directory IDs, controller
  terms and votes, quorum election, controller leases, broker fencing, round-robin replica assignment, leader epochs,
  ISR failure detection, and promotion of a surviving replica.
- Parallel synchronous leader-to-follower replication, `min.insync.replicas` checks, committed high watermarks, and
  leader-only fetch and offset lookup.
- Checksum-protected, double-buffered partition high-watermark checkpoints that recover conservatively after torn or
  corrupt writes.
- Incremental replica recovery that verifies a chained batch fingerprint, truncates only the divergent suffix, transfers
  bounded committed chunks while Produce continues through the existing ISR, briefly fences the final delta, and
  re-admits the replica after a quorum metadata commit.
- Durable online partition reassignment with learners outside the ISR, add-before-remove ordering, atomic target
  finalization, replacement plans, cancellation, and controller-failover resume.
- Kafka-compatible `AlterPartitionReassignments` v0 and `ListPartitionReassignments` v0 Admin APIs.
- Kafka-compatible `DescribeQuorum` v0-v2, `AddRaftVoter` v0-v1, and `RemoveRaftVoter` v0 Admin APIs.
- Observer synchronization, joint-consensus admission/removal, interrupted-transition resume, partition-drain
  validation, and active-controller handoff.
- Versioned coordinator state for classic-group membership and assignments, committed offsets, producer fencing, active
  transaction ranges, outcomes, and transactional offsets, using the metadata path through format 11 and per-shard
  quorum journals at format 12.
- Stale coordinator-image rejection, rollback on quorum loss, ready-owner group/offset expiry, controller-owned
  transaction expiry, and atomic transaction/outcome offset checkpoints.
- Deterministic directional peer partitions plus fixed latency, bandwidth-derived delay, exact nth-call loss, paired
  reordering, and protocol-triggered message drops without using timing as the correctness trigger.
- Clean/unclean startup markers plus real subprocess force-kill tests that bypass broker shutdown hooks.
- Exact data, transaction, producer-epoch, and committed-offset recovery after force kill, including conservative
  truncation of torn data, offset, and delivery journal tails.
- Stable-quorum majority service, minority coordinator fencing, durable joint-transition resume, controller loss during
  joint consensus, and dual-majority write rejection tests.
- Scheduled time/size retention that retires only closed committed segments and preserves log-end offset continuity
  across broker restart.
- Epoch-fenced replicated cleanup with deterministic delete/compaction plans, a durable full-ISR prepare barrier, CRC32C
  checkpoints, idempotent restart application, leader-failover supersession, and cleanup-state transfer before replica
  re-admission.
- Atomic `.deleted` and `.cleaned` rename protocols with startup completion for interrupted segment deletion,
  compaction, and coordinator-journal replacement.
- Record-level key compaction for uncompressed, Gzip, Snappy, LZ4, and Zstd non-transactional batches, with bounded
  record decoding, exact offset and producer-sequence preservation, self-validated CRC32C rewriting, tombstone grace,
  cleanup bandwidth throttling, and conservative retention of control and transactional batches.
- Rebuilt batch timestamp and transaction-range indexes, durable offset expiry, bounded offset/delivery/cluster-metadata
  journals, and quorum-committed per-topic cleanup and retention policy exposed through Kafka Admin.
- Pre-append free-space admission that leaves the log end unchanged and returns Kafka `KAFKA_STORAGE_ERROR` to clients.
- TLS 1.2/1.3 listeners with PKCS12/JKS keys, optional client-certificate verification, and Kafka-compatible
  authentication using PLAIN, SCRAM-SHA-256/512, or OAUTHBEARER; bearer tokens require `SASL_SSL`.
- Hostname-verified mutual TLS for controller, metadata, replication, and recovery RPCs, with a distinct certificate
  identity bound to every claimed node ID.
- Atomic, bounded key/trust-store fingerprinting and reload for client/peer TLS, with last-valid context retention,
  readiness/events/metrics, established-session continuity, and generation-aware peer reconnection.
- Atomic peer-identity policy reload that preserves the last valid snapshot, supports overlapping rotation identities,
  fails readiness on malformed replacements, and audits every accepted or denied internal request.
- Offline salted SCRAM verifiers, salted PBKDF2-SHA-256 PLAIN credentials, and signed OAuth/OIDC JWTs validated against
  bounded RSA, EC, or Ed25519 JWKS, exact issuer/audience/time/scope policy, operator-approved claim-to-role mapping,
  constant-time password verification, bounded exchanges, expiring connection principals, mechanism-aware audit/metrics,
  and atomic credential/key rotation that preserves the last valid snapshot and gates readiness on malformed
  replacements.
- Deny-by-default topic, group, transaction, and cluster ACLs with exact/prefix/wildcard matching, explicit-deny
  precedence, super users, and live atomic policy rotation.
- Forced JSONL authentication/authorization audit events with escaped fields, source address, TLS state, principal,
  decision, operation, and resource.
- Kafka-compatible ACL describe/create/delete administration with atomic durable policy publication.
- Global and per-IP connection caps, a bounded in-flight request semaphore, immediate overload shedding, and
  controller-fenced per-principal ingress, egress, Produce, and Fetch token buckets that reclaim idle capacity while
  enforcing the exact cluster rate and burst.
- A separate loopback-default operations listener with bearer authentication for remote binds, liveness/readiness/status
  JSON, and bounded-label Prometheus 0.0.4 metrics.
- Readiness gates for broker state, fencing, flush backlog, disk reserve, structured-log health, TLS material, peer
  identity policy, and credential policy.
- Size-rotated JSONL broker events plus deduplicated connection, request, flush-backlog, and disk-capacity
  alert/resolution events.
- Kafka-compatible `DescribeConfigs` v2 for non-sensitive, read-only broker and effective topic configuration, verified
  through Kafka Admin 4.3.1.
- Kafka-compatible `IncrementalAlterConfigs` v0 for validated, quorum-committed per-topic cleanup and retention
  overrides.
- Offline backup creation, a local broker write-barrier snapshot, and feature-gated coordinated all-voter snapshots with
  leased request barriers, controller/metadata/directory-ID fencing, exact ISR high-watermark convergence, per-node
  SHA-256 manifests, and atomic global-manifest publication. Verification and retention fail closed on tampering, extra
  files, traversal, symlinks, incomplete generations, or corrupt replacement generations.
- Peer capability exchange, a quorum-committed feature-level image, metadata-format negotiation through format 12, and a
  committed compatibility floor that survives controller loss while prospective voters still require a live
  compatibility check.
- Feature-gated immutable shard objects, atomic journal references, bounded/checksummed recovery, complete shard-aware
  backup/restore, conservative post-checkpoint reclamation, and metadata-service fencing after publication failures.
  Heartbeat reconciliation cannot mistake an in-flight follower-first commit for a stale controller.
- Rendezvous-hashed group and transaction coordinator ownership with quorum-committed broker eligibility, monotonic
  coordinator-image installation, and quorum-durable state.
- Feature-gated shard deltas with 64 group buckets, 64 transaction buckets, one monotonic producer allocator,
  independent conflict versions, atomic multi-shard validation, bounded coalescing installation, shard-aware readiness,
  and bounded-label checkpoint metrics.
- Feature-gated incremental metadata journal records and peer commits, exact-base rejection, snapshot fallback, bounded
  replay checkpoints, and measured disk/wire byte counters for formats 10–11.
- Bounded controller-local FIFO publication batching that validates shard deltas independently, combines compatible
  cross-owner work into one quorum proposal, preserves atomic multi-shard changes, bounds retained requests/bytes,
  drains safely, and exposes node-only metrics for formats 9–11.
- A format-12 coordinator quorum with typed routing, sorted shard locking, bounded admission, majority-forced
  prepare/vote/certificate/finalize records, cross-node certified recovery, stale-owner voter reconciliation, CRC32C
  per-shard journals, atomic checkpoint compaction, monotonic image installation, and node-only metrics. Steady-state
  coordinator writes bypass the metadata log.
- Bounded FIFO offset commit batching with count/estimated-byte admission, queue deadlines, ownership and static-member
  revalidation, atomic rollback/read isolation, snapshot-aware shutdown draining, node-only metrics, and single-decision
  OffsetFetch readiness. The format-12 32-worker campaign preserves exact offsets through failover and restart without
  quorum or batch failures.
- Immutable typed snapshot preparation, fixed-layout content-validated shard encoding caches, image-local decoded views,
  domain-isolated checkpoint deltas, cached/indexed committed-offset reads, session-preserving group reconciliation, and
  safe wakeup of blocked sync requests. Group and delivery mutations use separate monitors.
- Immutable acknowledged offset and delivery read views with per-group/per-producer indexes, atomic old-or-new
  publication, one-view-per-response consistency, blocked-finalization tests, node-only metrics, and exact 1,000-group
  failover/restart evidence. Read decisions no longer use the mutation monitor.
- Kafka `ConsumerGroupHeartbeat` v0-v1 with range/uniform cooperative assignment, explicit and regex subscriptions,
  member epochs, static membership, expiry, persisted current/target assignments, deterministic topic IDs, and Metadata
  v9-v12 interoperability with Kafka 4.3.1.
- Kafka `ConsumerGroupDescribe` v0-v1, `OffsetCommit` v5-v10, `OffsetFetch` v4-v10, `OffsetDelete` v0, `ListGroups`
  v0-v5, and `DeleteGroups` v0-v2 with acknowledged read isolation and real Kafka Admin/Consumer coverage.
- A fail-closed authenticated RF=3 soak runner with per-tenant identities and ACLs, distributed quotas,
  committed/aborted transactions, exact payload/offset ledgers, scheduled rebalances, controller churn, live TLS
  rotation, full-restart validation, atomic JSON evidence, and a clean-revision wrapper; plus a two-phase physical
  power-loss probe whose acknowledgements are forced to an independent witness device before power is cut externally.
- A Kafka-client disaster-recovery test that produces records, shuts down, backs up, restores into a new data directory,
  starts in clean-recovery mode, and consumes the exact values.
- An exact release-image recovery runner that persists a verified backup to an external S3-compatible object store,
  deletes both local source copies, restores to a new volume, checks every record and committed offset, and records
  observed RPO, protection lag, and RTO.
- A fail-closed three-Docker-engine runner for real host failure domains, one-node network isolation, simultaneous
  active-controller and broker loss, minority write rejection, cross-host rolling upgrade, full restart, and exact
  record/offset recovery.
- A three-broker Kafka-client security test that rotates old CA trust to overlap, replaces every peer leaf, removes the
  old CA, replicates over each TLS generation, stops the original broker/controller, resumes `acks=all` production on
  the majority, and consumes the exact committed sequence.
- A minimal Alpine/musl JDK 21 image design using UID/GID 65532, a module-limited runtime, an internal readiness probe,
  read-only-root operation, and persistent volumes. The current 1.3.1 Linux/amd64 image's qualification and publication
  status are recorded in the [release notes](releases/1.3.1.md). The earlier 39.2 MB measurement belongs to 1.2.0, not
  this release. Publication now requires a zero-finding security scan and reuses the tested image archive. ARM64
  publication is disabled until its runtime qualification is added.
- A hardened three-broker Kubernetes topology with StatefulSets, disruption protection, anti-affinity, default-deny
  networking, secret-backed monitoring, ServiceMonitor discovery, Prometheus rules, and a Grafana dashboard.
- Real Kafka 4.3.1 client tests for Admin, ACL administration, per-topic configuration, Producer, explicit Consumer,
  subscribed consumers, static-member fencing, rebalancing, committed-offset recovery, broker restart, three/four-node
  replication, partition-leader shutdown, controller/coordinator loss, stale-term rejection, post-election metadata
  changes, reassignment cancellation, reassignment through controller loss, voter admission, active-controller
  removal/restart, and an open transaction completed after failover.
- Real Kafka 4.3.1 `SASL_SSL` Admin/Producer/classic-group Consumer tests for SCRAM-SHA-256/512 and OAUTHBEARER that
  cross authentication, verifier/JWKS rotation, wrong-token denial, ACL, storage, offset commit, TLS trust, metrics,
  readiness, and audit paths.
- Exact-count load tests at one million and ten million records with latency, CPU, GC, heap, storage, and flush metrics.
- Deterministic malformed-frame fuzzing plus exact external client checks for five Java releases, two KafkaJS releases,
  three confluent-kafka Python releases, three franz-go releases, and three Confluent.Kafka .NET releases; the 1.0.0
  API-range contract cannot narrow silently.
- A fail-closed CI regression layer that enforces 84% statement and 69% branch coverage, exact-count performance
  floors/ceilings, release/API/client metadata consistency, and byte-identical dependency-complete runtime staging
  before an image build.

## What I still need before a production release

| Area               | What must pass before release                                                                                                                                 | Where Cascade is now                                                                                                                                                                                                                                                                                                                                                                                                                |
|--------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Availability       | At least three brokers, replicated partitions, ISR tracking, leader election, and verified recovery from broker, process, and disk loss                       | Graceful and forced-kill recovery, persisted high-watermarks, replica re-admission, stable/joint partition tests, and online reassignment pass; physical power and device-loss qualification remains                                                                                                                                                                                                                                |
| Metadata           | Durable quorum controller, fencing, leader epochs, reassignment, and cluster membership changes                                                               | Durable election, leases, fencing, metadata images, leader epochs, resumable reassignment, joint consensus, deterministic partition recovery, dual-majority safety, peer capability exchange, quorum-committed feature levels, and the pinned 1.0.0-to-1.1.0 rolling/rollback campaign pass; exhaustive external failure qualification remains                                                                                      |
| Delivery semantics | Idempotent producers, sequence validation, transactions, producer-state recovery, and `read_committed` isolation                                              | Transaction V2 feature negotiation, implicit enrollment, EndTxn epoch bumps/rollover/retry, timeouts, image upgrades, real Kafka 4.3.1 restart and coordinator failover, certified decision recovery, and exact 256-ID restart churn pass; broader client versions and dedicated RF=3 churn remain                                                                                                                                  |
| Storage lifecycle  | Time and size retention, log and offset compaction, timestamp and transaction indexes, disk-pressure handling, and safe deletion                              | Replicated full-ISR cleanup coordination, record-level compaction for every Kafka magic-v2 codec, tombstone grace, cleanup throttling, rebuilt indexes, bounded journals, atomic replacement recovery, and low-disk rejection pass; external physical disk-failure qualification remains                                                                                                                                            |
| Security           | TLS, SASL mechanisms, authorization and ACLs, audit events, and secret rotation                                                                               | Client TLS, hostname-verified peer mTLS, certificate-bound nodes, Kafka PLAIN/SCRAM/OAUTHBEARER, RSA/EC/Ed25519 JWKS, approved role mapping, Kafka ACL Admin APIs, forced JSONL audit, and live secret/policy rotation pass; opaque-token introspection, automatic discovery/revocation, and multi-tenant qualification remain                                                                                                      |
| Resource isolation | Client and user quotas, request and connection limits, bounded queues, overload shedding, and multi-tenant tests                                              | Connection caps, bounded requests, request-frame limits, Kafka throttle fields, immediate shedding, and controller-fenced cluster-wide principal quotas with dynamic unused-capacity reclamation pass; an archived multi-day authenticated soak remains                                                                                                                                                                             |
| Operations         | Metrics, health and readiness endpoints, structured logs, admin API coverage, backup and restore, container/orchestrator deployment, and capacity alerts      | Metrics/health/status, rotating events, capacity signals, topic configuration, offline backup, local snapshots, coordinated all-voter manifests, verified pruning, and exact external-object-store recovery pass; encrypted off-host collection, external TLS/mTLS transfer qualification, production scheduling, multi-terabyte timing, and recurring full-cluster restore drills remain                                           |
| Compatibility      | Supported-version contract, malformed-frame and fuzz tests, multiple client languages, and a rolling upgrade and downgrade matrix                             | Canonical exact API ranges, Metadata v4-v12 and DescribeCluster v0-v2 schema decoding, fuzzing, five client languages, the exact 1.16.0 five-release Java matrix, a reviewed 11-release non-Java CI matrix, and the immutable 1.15.0-to-1.16.0 campaign with live idempotent retries; every future published pair and the first archived expanded non-Java run still need release evidence                                          |
| Consumer groups    | New consumer protocol, static-member fencing, administrative group APIs, offset retention and compaction, and coordinator failover                            | Classic groups plus the complete Kafka 4.3.1 modern consumer surface pass byte-level, Kafka client, Admin, state-upgrade, restart, isolation, and coordinator tests; high-cardinality multi-day membership churn and dedicated-host capacity evidence remain                                                                                                                                                                        |
| Qualification      | Multi-day soak tests, crash, kill, and power-failure simulation, network partitions, disk-full and corruption tests, and repeatable dedicated-host benchmarks | Deterministic partitions/drops, force kills, torn-tail recovery, disk-full admission, the full authenticated soak fault schedule, an independent-witness physical probe, and a three-engine failure-domain runner exist; the current machine has only one unique engine, so the 72-hour run, real power/device cuts, real three-host campaign, arbitrary packet impairment, and dedicated-host RF=3 campaign have not been executed |

## When I will call it production ready

I keep the latest coordinator evidence in
the [2026-09-12 coordinator completion qualification](performance/2026-09-12-coordinator-completion.md).

I won't describe a release as a Kafka replacement until every blocking row above has an automated acceptance test and
passes on the deployment topology I document.

When I publish a performance result, I'll include the hardware, durability policy, workload, client configuration, and
exact delivery count. When I claim compatibility, I'll list the API keys and versions instead of just saying "Kafka
compatible."

The most recent complete Scala/Kafka-Java run passed **701/701** tests with no failures or errors in **247 seconds**
under coverage instrumentation. Statement coverage is **86.04%** and branch coverage is **71.74%**, above the
fail-closed 84%/69% floors. It adds exact disaster-recovery and multi-host ledger contracts to the authenticated RF=3
soak smoke, immutable adjacent-image checks, isolated hardened Docker topology, exact rolling traffic accounting, legacy
producer-checkpoint duplicate recovery, five Java client releases, coordinated snapshots, replicated cleanup, producer
state, transaction V2, magic-v2, all-codec compaction, quotas, consumers, storage, security, cluster, and fault gates.
The exact published 1.16.0 image passes the five Java releases and recovered 250/250 records plus committed offset 250
from external object storage with zero observed record loss. The real 1.15.0-to-1.16.0 campaign preserved
**1,200/1,200** records and committed offset 1,200 through rollback, 2,000 idempotent retries, leader replacement,
compatible downgrade, and full restart.
The [1.16.0 release notes](releases/1.16.0.md), [dated rolling report](performance/2026-10-24-adjacent-image-rolling.md),
and [recovery/failure-domain report](performance/2026-10-27-recovery-and-failure-domains.md) record the newest
release-image evidence. The separate 256-transaction campaign verified 256 committed, 512 uncommitted, and 256 recovered
committed values with zero mismatches.

The controller publication campaign commits 3,000 writes across 1,000 groups and recovers 1,000/1,000 exact offsets
after controller failover and full restart. It combines 1,675 requests into 1,156 batches with zero queue rejection. The
57.934 writes/s and 4,714.624 ms p99 are not production-capacity evidence or a matched comparison.
The [publication report](performance/2026-09-05-coordinator-publication.md) records the host, retries, metrics,
limitations, and full regression results.

The acknowledged-read campaign commits 3,000 writes and records 3,000 acknowledged offset snapshots while preserving
1,000/1,000 final offsets through controller failover and full restart. It has zero connection, offset-batch, or
publication admission rejections. Its 104.495 writes/s and 3,122.982 ms p99 use different publication settings from
earlier runs, so I do not claim a speedup.
The [read-isolation report](performance/2026-09-07-coordinator-read-isolation.md) records the exact result and remaining
boundary.

The latest format-12 32-worker campaign commits **3,000 writes across 1,000 resident groups** and preserves every final
offset through controller failover and full restart. It commits **668/668** shard-quorum transactions with zero quorum
failure, admission rejection, batch failure, checkpoint failure, or torn-tail truncation. It measures **283.180
writes/s** with **283.373 ms p99**. The source rolling campaign from pinned format 11 to format 12 passes all ten phases
and exact 40/40 recovery. These are not controlled production capacity measurements.
The [dated report](performance/2026-09-12-coordinator-completion.md) contains the workload and boundaries.

The latest default-path regression consumed exactly **1,000,000 / 1,000,000** records at **468,358 produced records/s**
and **463,448 consumed records/s**. This is single-node plaintext with periodic flushing, not RF=3 synchronous
durability or TLS capacity. The earlier ten-million result remains historical. All five external languages passed exact
25-record checks against the 1.8.0 candidate image, including Java restart recovery.
The [three-broker kill/failover result](performance/2026-09-19-failover-demo.md)
and [same-client Apache Kafka comparison](performance/2026-09-19-kafka-comparison.md) are release evidence, not a
replacement for the remaining soak and capacity gates. I will not call Cascade production ready until the multi-day and
physical-hardware campaigns, arbitrary-network impairment, restore drills, and dedicated-host RF=3 capacity have
archived evidence.
