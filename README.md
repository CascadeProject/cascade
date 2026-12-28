# ![Cascade](docs/assets/cascade-banner.png)

**Cascade is an open-source event streaming broker written in Scala 3.** It speaks the Kafka wire protocol, so you
can use existing Java, JavaScript, Python, Go and .NET clients without a Cascade SDK.

[Quick start](#quick-start) &nbsp; / &nbsp; [Documentation](https://cascadeproject.github.io/cascade/) &nbsp; / &nbsp; [Kafka compatibility](#kafka-compatibility) &nbsp; / &nbsp; [Docker Hub](https://hub.docker.com/r/miladsade96/cascade) &nbsp; / &nbsp; [Latest release](https://github.com/CascadeProject/cascade/releases/latest)

## Quick start

Run a local broker with the published Linux/amd64 image:

```bash
docker pull miladsade96/cascade:1.18.1
docker run --rm -p 127.0.0.1:9092:9092 miladsade96/cascade:1.18.1
```

In another terminal, point your Kafka client at `localhost:9092`. For example, use these producer settings:

```properties
bootstrap.servers=localhost:9092
acks=all
enable.idempotence=true
```

This example uses temporary storage. For persistent data, see the [container guide](docs/containers.md)
or [run the Compose examples](#run-from-source).

The current release is `1.18.1`. It fixes Kafka client retries during leader changes. A broker that loses its quorum
lease stops advertising stale leaders. See the [upgrade checks](docs/releases/1.18.1.md) or
[browse earlier releases](docs/releases/README.md).

## What this project demonstrates

I built the broker with Scala 3 and the JDK. Apache Kafka's Java client is a test-only dependency. I use it to
verify that clients can produce, consume, administer topics, coordinate groups and recover offsets over TCP.

| Capability            | Implemented evidence                                                                                    |
|-----------------------|---------------------------------------------------------------------------------------------------------|
| Kafka wire protocol   | Canonical 40-API/version contract, malformed-frame fuzzing, and five external client languages          |
| Persistent storage    | Segmented magic-v2 logs, indexes, checksums, crash-tail repair, retention, and compaction               |
| Delivery semantics    | Idempotent producers, sequence recovery, transactions, transactional offsets, and `read_committed`      |
| Distributed operation | ISR replication, committed high watermarks, leader failover, controller election, and reassignment      |
| Consumer coordination | Classic groups plus `ConsumerGroupHeartbeat` v0-v1 and cooperative server assignment                    |
| Security              | TLS 1.2/1.3, PLAIN, SCRAM, OAUTHBEARER, ACLs, auditing, peer mTLS, and secret rotation                  |
| Resource isolation    | Connection/request admission and exact cluster-wide per-principal quotas with idle-capacity reclamation |
| Operations            | Prometheus, health/readiness, structured events, backup/restore, Docker, and Kubernetes                 |

I test journal replay in a separate JVM with a **48 MiB heap**. In the [local recovery run](docs/authenticated-soak.md)
all 3,528 acknowledged records matched before and after restart. The heap limit applies to the replay probe, not the
whole broker. [Release CI](https://github.com/CascadeProject/cascade/actions/workflows/ci.yml?query=branch%3Av1.18.1)
checks unit, integration and end-to-end tests, the external client matrix, rolling upgrades, coordinator failover,
performance and coverage (84% statement and 69% branch minimums).

> [!IMPORTANT]
> Cascade is not yet a production replacement for Apache Kafka.
The [production-readiness checklist](docs/production-readiness.md) keeps the remaining multi-day, physical-device,
future cross-version-image, and dedicated-host gates explicit.

> [!WARNING]
> I have deprecated Docker tags `1.12.0`, `1.13.0`, `1.14.0`, and `1.15.0` because their musl `1.2.6-r2` package is
affected by `CVE-2026-107891`. I keep those immutable tags only for historical and upgrade testing. New deployments
should use the current release and verify its [image and scan evidence](docs/container-security.md).

## Architecture

```mermaid
flowchart TB
    Clients["Kafka clients<br/>Java · Go · Python · JavaScript · .NET"]
    Wire["Kafka wire protocol<br/>framing · schemas · ApiVersions"]
    Network["Virtual-thread broker<br/>TLS/SASL · admission · quotas · ACLs"]
    Registry["Typed API handler registry"]
    Data["Produce / Fetch"]
    Groups["Consumer groups / offsets"]
    Txns["Idempotence / transactions"]
    Admin["Metadata / Admin APIs"]
    Log["PartitionLog<br/>segments · indexes · recovery · compaction"]
    Cluster["Cluster management<br/>controller · membership · ISR · leadership"]
    Coord["Coordinator quorum<br/>group and transaction shards"]
    Clients --> Wire --> Network --> Registry
    Registry --> Data --> Log
    Registry --> Groups --> Coord
    Registry --> Txns --> Coord
    Registry --> Admin --> Cluster
    Log <--> Cluster
    Coord <--> Cluster
```

The [architecture guide](docs/architecture.md) contains a three-node replication/failover diagram, component boundaries,
and the request and acknowledgement paths.

## Run from source

From the repository root, build and run a single broker on `localhost:9092` with Docker Compose:

```bash
docker compose up --build
```

For a local three-broker RF=3 cluster:

```bash
CASCADE_CLUSTER_HOST=192.168.1.20 docker compose -f compose.cluster.yaml up --build
```

`CASCADE_CLUSTER_HOST` is the client-reachable address advertised in Kafka metadata. Peer replication uses Compose
service DNS, so client and internal endpoints do not need to be the same.

I use named volumes for broker data. I stop brokers gracefully before removing containers, and I do not treat a
container volume as a backup.

## Leader-failover demo

The demo runs three brokers, creates an RF=3 topic, starts one idempotent `acks=all` producer, discovers the real
leader, issues `docker kill` against that leader, continues with the same producer, and verifies every acknowledged
value. Run this from the repository root with Docker Compose and JDK 21 on `PATH`:

```powershell
./sbt.bat Test/compile
docker pull miladsade96/cascade:1.18.1
./scripts/run-failover-demo.ps1 -Image miladsade96/cascade:1.18.1 -Records 100000
```

It archives JSON beneath `artifacts/` and prints only measured values:

```text
Current leader: broker-1
Acknowledged before failure: 50000
Killed leader: broker-1
New leader: broker-2
Acknowledged after recovery: 100000
FAILOVER_RESULT {"old_leader":1,"new_leader":2,"produced":100000,"consumed":100000,"lost":0,"unexpected_duplicates":0,"failover_ms":9493,"elapsed_ms":10899}
```

This 2026-09-19 candidate run used one Docker Desktop host, so it proves the broker/container failure path rather than
machine or availability-zone failure. The [dated failover report](docs/performance/2026-09-19-failover-demo.md) records
the exact image, method, result, and boundary.

## Kafka compatibility

Cascade advertises only versions it implements and tests. It does not pretend to support the entire Kafka surface.

<!-- API_MATRIX_START -->

| API                         | Key | Versions | Coverage                                                               |
|-----------------------------|----:|---------:|------------------------------------------------------------------------|
| Produce                     |   0 |     3-12 | acks 0/1/all, flexible schemas, idempotence, transaction V2 enrollment |
| Fetch                       |   1 |        6 | High watermark, last stable offset, read_committed                     |
| ListOffsets                 |   2 |        2 | Earliest/latest offsets                                                |
| Metadata                    |   3 |     4-12 | Legacy and flexible broker/topic/partition discovery                   |
| OffsetCommit                |   8 |     5-10 | Classic and modern member fencing, flexible schemas                    |
| OffsetFetch                 |   9 |     4-10 | Requested/all and multi-group acknowledged reads                       |
| FindCoordinator             |  10 |        2 | Group and transaction routing                                          |
| JoinGroup                   |  11 |        5 | Classic group join                                                     |
| Heartbeat                   |  12 |        3 | Classic group liveness                                                 |
| LeaveGroup                  |  13 |        2 | Classic group departure                                                |
| SyncGroup                   |  14 |        3 | Classic group assignment                                               |
| DescribeGroups              |  15 |      0-4 | Acknowledged group administration                                      |
| ListGroups                  |  16 |      0-5 | Acknowledged group administration                                      |
| SaslHandshake               |  17 |        1 | PLAIN, SCRAM-256/512, OAUTHBEARER negotiation                          |
| ApiVersions                 |  18 |      0-4 | Legacy and flexible response schemas                                   |
| CreateTopics                |  19 |        2 | Quorum-committed topic creation                                        |
| InitProducerId              |  22 |      0-5 | Durable IDs, retries, and fencing                                      |
| AddPartitionsToTxn          |  24 |      0-5 | Enrollment and verify-only admission                                   |
| AddOffsetsToTxn             |  25 |      0-4 | Transactional group enrollment                                         |
| EndTxn                      |  26 |      0-5 | V2 epoch bumps and retry-stable outcomes                               |
| TxnOffsetCommit             |  28 |      0-5 | Transactional offsets and stale-member fencing                         |
| DescribeAcls                |  29 |        1 | Kafka ACL administration                                               |
| CreateAcls                  |  30 |        1 | Kafka ACL administration                                               |
| DeleteAcls                  |  31 |        1 | Kafka ACL administration                                               |
| DescribeConfigs             |  32 |        2 | Non-sensitive broker/topic configuration                               |
| SaslAuthenticate            |  36 |        1 | PLAIN, SCRAM-256/512, OAUTHBEARER exchange                             |
| DeleteGroups                |  42 |      0-2 | Empty-group and offset deletion                                        |
| IncrementalAlterConfigs     |  44 |        0 | Topic retention/cleanup changes                                        |
| AlterPartitionReassignments |  45 |        0 | Online replica movement                                                |
| ListPartitionReassignments  |  46 |        0 | Online replica movement inspection                                     |
| OffsetDelete                |  47 |        0 | Protected selected-offset deletion                                     |
| DescribeQuorum              |  55 |      0-2 | Controller epoch, voters, endpoints                                    |
| DescribeCluster             |  60 |      0-2 | Cluster identity, controller, brokers, fencing, authorized operations  |
| DescribeProducers           |  61 |        0 | Producer state inspection                                              |
| DescribeTransactions        |  65 |        0 | Transaction administration                                             |
| ListTransactions            |  66 |      0-2 | Transaction administration and filters                                 |
| ConsumerGroupHeartbeat      |  68 |      0-1 | Modern group protocol and assignment                                   |
| ConsumerGroupDescribe       |  69 |      0-1 | Modern group administration                                            |
| AddRaftVoter                |  80 |      0-1 | Durable joint-consensus admission                                      |
| RemoveRaftVoter             |  81 |        0 | Durable joint-consensus removal                                        |

<!-- API_MATRIX_END -->

### Client compatibility matrix

| Client                                              | Produce | Consume | Admin |  Groups/offsets   |          Transactions/security          |
|-----------------------------------------------------|:-------:|:-------:|:-----:|:-----------------:|:---------------------------------------:|
| Apache Kafka Java 3.9.1, 4.0.0, 4.1.1, 4.2.0, 4.3.1 |   ✅    |   ✅    |  ✅   |        ✅         | Newest client covers the complete suite |
| KafkaJS 2.2.3, 2.2.4                                |   ✅    |   ✅    |  ✅   |        ✅         |          Not in external smoke          |
| confluent-kafka Python 2.14.0, 2.15.0, 2.16.2       |   ✅    |   ✅    |  ✅   | Assigned consumer |          Not in external smoke          |
| franz-go 1.20.4, 1.21.7, 1.22.3                     |   ✅    |   ✅    |  ✅   |        ✅         |          Not in external smoke          |
| Confluent.Kafka .NET 2.14.2, 2.15.1, 2.16.0         |   ✅    |   ✅    |  ✅   |        ✅         |          Not in external smoke          |

The [external client matrix](compatibility/README.md) explains exactly what each check does. CI archives one fail-closed
11-row non-Java evidence file, while the container qualification runs the independent five-release Java matrix against
the built image. “Not in external smoke” means I have not marked that cell as supported evidence; it is not converted
into a checkmark based on assumption.

## Storage engine

- Kafka magic-v2 batches stay serialized and compressed on the normal data path, with exact envelope and CRC32C
  validation before metadata is trusted.
- Each partition assigns offsets under one serialization boundary and writes with positional file I/O.
- Segment, timestamp, transaction, high-watermark, and bounded producer duplicate state recover after restart.
- A CRC-invalid Produce gets `CORRUPT_MESSAGE`; recovery repairs only the final active tail and preserves interior
  corruption for investigation.
- Time/size retention retires only safe closed segments through atomic rename.
- In clustered mode the leader sends one epoch-fenced retention/compaction plan through a durable full-ISR prepare
  barrier before any replica applies it.
- [Safe magic-v2 compaction](docs/record-batch-integrity.md) rewrites keyed records from uncompressed, Gzip, Snappy,
  LZ4, and Zstd batches, preserves offsets and producer sequences, rebuilds and verifies CRC32C, honors tombstone grace,
  and leaves control/transactional batches opaque.
- `periodic` flushing batches force operations; `sync` forces every local append.

## Replication and leader election

- Replicas and ISR are stored in quorum metadata.
- `acks=all` requires `min.insync.replicas` and every current ISR append before the committed high watermark advances.
- Controller votes and terms are forced to a durable journal.
- A majority elects and fences controllers; isolated leaders lose their lease.
- Failed partition leaders are removed from ISR and a surviving ISR replica is promoted with a new leader epoch.
- Returning replicas repair divergent tails before rejoining ISR.
- Returning replicas receive the committed cleanup generation before ISR admission, so reclaimed prefixes do not
  silently reappear.
- Online reassignment uses adding/removing replicas and finalizes only after the target catches up.

## Consumer groups

I support classic Join/Sync/Heartbeat groups and Kafka's server-assigned consumer protocol. Modern membership persists
member epochs, target/current assignments, static identity, explicit or regex subscriptions, and committed offsets.
Coordinator ownership uses rendezvous hashing, while acknowledged immutable views keep reads off mutable coordinator
monitors.

See [consumer group administration](docs/group-administration.md) and
the [consumer-protocol qualification](docs/performance/2026-09-13-consumer-protocol.md).

## Transactions and delivery semantics

Producer IDs, epochs, duplicate windows, sequence state, active ranges, outcomes, transaction timeouts, and
transactional offsets are durable. A CRC32C-protected per-partition checkpoint keeps producer history valid after
compaction/retention, while acknowledged transaction floors stop retention from crossing unresolved ranges. Kafka
transaction protocol V2 is negotiated through finalized `transaction.version=2`: Produce v12 enrolls partitions,
TxnOffsetCommit v5 enrolls groups, and EndTxn v5 atomically returns the next producer identity. A successor coordinator
can resolve a certified in-doubt decision. Fetch computes last stable offsets and filters aborted/open data for
`read_committed` consumers.

See [delivery semantics](docs/delivery-semantics.md) and
its [qualification report](docs/performance/2026-09-14-delivery-semantics.md).

## Security and isolation

- TLS 1.2/1.3 and optional client certificates.
- Kafka PLAIN, SCRAM-SHA-256/512, and signed OAUTHBEARER JWTs.
- RSA, EC, and Ed25519 JWKS validation with issuer, audience, time, scope, and role mapping.
- Deny-by-default topic/group/transaction/cluster ACLs with Kafka Admin APIs.
- Forced JSONL audit events and atomic credential, JWKS, TLS, peer-identity, and ACL reload.
- Hostname-verified peer mTLS with claimed-node binding.
- Bounded connections, requests, frames, queues, and exact cluster-wide quotas.

## Benchmarks

My historical single-node heavy-load regression used Java 21, 1 KiB deterministic payloads, eight partitions, four
producers, four consumers, LZ4, `acks=all`, and periodic flushing.

| Workload                                         |           Produce |           Consume |          Verification |
|--------------------------------------------------|------------------:|------------------:|----------------------:|
| 10,000,000 records, latest historical regression | 368,387 records/s | 351,784 records/s | 10,000,000/10,000,000 |
| 10,000,000 records, sustained disk-bound run     | 182,285 records/s | 473,058 records/s | 10,000,000/10,000,000 |
| 1,000,000 records, calibration                   | 614,413 records/s | 556,232 records/s |   1,000,000/1,000,000 |

These runs share a development machine and some share the broker/client JVM. They are regression evidence, not an Apache
Kafka comparison or RF=3/TLS production sizing result.
The [heavy-load report](docs/performance/2026-08-05-heavy-load.md) records hardware, latency, CPU, GC, heap, storage,
flushing, and methodology.

For a same-client, same-container-limit, same-payload comparison against the official Apache Kafka image:

```powershell
./scripts/compare-kafka.ps1 -CascadeImage miladsade96/cascade:1.18.1 `
  -KafkaImage apache/kafka:4.3.1 -Records 250000
```

The harness uses the same Java client code, record count, warm-up, payload, partitions, replication factor, producers,
compression, `acks`, container CPU, and memory limit. I publish both results even when Kafka wins.

| 2026-09-19 RF=1 comparison |                       Cascade |            Apache Kafka 4.3.1 |
|----------------------------|------------------------------:|------------------------------:|
| Produce                    |             131,372 records/s |             102,082 records/s |
| Consume                    |              83,864 records/s |             104,080 records/s |
| End to end                 |              51,188 records/s |              51,536 records/s |
| Ack p99                    |                    949.107 ms |                    710.202 ms |
| Broker memory after run    |                     349.6 MiB |                     559.8 MiB |
| Persisted bytes            |                   284,094,464 |                   284,295,168 |
| Exactness                  | 250,000; 0 lost; 0 duplicates | 250,000; 0 lost; 0 duplicates |

Kafka was about 0.7% faster end to end and had lower acknowledgement latency; Cascade produced faster and used less
broker memory in this single run. The [dated comparison report](docs/performance/2026-09-19-kafka-comparison.md)
includes the full workload, host, startup, client heap, caveats, and reproducible command. This is development-host RF=1
evidence, not production sizing.

## Failure and recovery testing

The repository tests:

- leader, controller, coordinator, and process loss;
- deterministic directional network partitions and protocol-message drops;
- force-kill restart and torn data/journal tails;
- stale terms, stale metadata images, quorum loss, and joint-consensus failure;
- disk reserve rejection without offset movement;
- TLS trust/key and peer-identity rotation during replicated traffic;
- authenticated RF=3 multi-tenant soak smoke with transactions, quotas, rebalance, controller churn, TLS rotation, and
  exact restart verification;
- deletion of the local source and staging copies followed by exact restore from an external S3-compatible object store
  with measured RPO/RTO;
- transaction and committed-offset recovery after failover;
- exact record, offset, producer epoch, and transaction visibility.

The [qualification guide](docs/qualification.md) lists focused commands. The full suite is:

```bash
./sbt test
```

## Operations and deployment

- [Prometheus alerts and Grafana](docs/operations.md#kubernetes-monitoring-pack) with per-broker availability.
- [Offline AWS soak reports](docs/soak-report.md) for the frozen 1.18.1 cluster kit (HTML, PDF and JSON).
- Separate liveness, readiness, and authenticated status endpoints.
- Structured rotating events and capacity alert/resolution events.
- Checksummed backup verification and restore, plus local and coordinated all-voter online snapshot barriers with atomic
  cluster manifests and verified retention.
- Non-root, read-only, capability-dropped container with a module-limited Java 21 runtime.
- Three-broker Compose and Kubernetes StatefulSets, disruption budgets, anti-affinity, NetworkPolicies, and
  ServiceMonitor resources.

See [container operations](docs/containers.md), [operations](docs/operations.md),
and [backup/restore](docs/backup-restore.md).

## Design documents

I record the trade-offs behind each decision in the [architecture decision records](docs/adr/README.md):

1. [Kafka wire protocol](docs/adr/0001-kafka-wire-protocol.md)
2. [Segmented log storage](docs/adr/0002-segmented-log-storage.md)
3. [Replication model](docs/adr/0003-replication-model.md)
4. [Controller election](docs/adr/0004-controller-election.md)
5. [Idempotent producers](docs/adr/0005-idempotent-producers.md)
6. [Consumer-group coordination](docs/adr/0006-consumer-group-coordination.md)
7. [Transactions](docs/adr/0007-transactions.md)
8. [Virtual-thread networking](docs/adr/0008-virtual-thread-networking.md)
9. [Cluster-gated Kafka transaction protocol V2](docs/adr/0009-kafka-transaction-v2.md)

## Production readiness

What I will not claim yet:

- no completed 72-hour authenticated multi-tenant soak on release hardware;
- no physical host-power or storage-device-loss qualification;
- no dedicated-host RF=3/TLS capacity envelope;
- no completed recurring encrypted off-host and full-cluster restore campaign for coordinated snapshots at production
  scale; the single-broker external-object-store drill is complete;
- no completed three-independent-host failure-domain run; the runner correctly refuses this single Docker Engine;
- no full Kafka API or transaction-protocol-V2 parity;
- no exhaustive published-image rolling matrix across every adjacent release.

The [production-readiness document](docs/production-readiness.md) maps capabilities to evidence, missing gates, and
roadmap. I prefer a precise limitation over a misleading “Kafka replacement” label.

## Roadmap

1. Run and archive the implemented [72-hour authenticated multi-tenant soak](docs/authenticated-soak.md) and real
   power/device-loss campaign.
2. Publish dedicated-host RF=3/TLS capacity and failover envelopes.
3. Run recurring encrypted off-host snapshot collection, retention, and full-cluster restore drills at production data
   scale.
4. Repeat the immutable adjacent-image gate for every release and expand the version matrix for non-Java clients.
5. Pursue zero-copy Fetch, multi-device placement, and worker-pool changes only when profiles justify them.

## Build and contribute

To build and test without Docker, use JDK 21 and sbt:

```bash
./sbt test
./sbt stage
```

See [CONTRIBUTING.md](CONTRIBUTING.md). Cascade is licensed under [Apache License 2.0](LICENSE).

The [Cascade Project brand guide](https://github.com/CascadeProject/.github#visual-identity) includes the logo,
colors and editable artwork. The [repository preview](docs/assets/cascade-social.png) is available for sharing.
