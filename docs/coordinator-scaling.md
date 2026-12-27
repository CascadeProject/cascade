# Coordinator scaling

This guide covers the [format-9 scaling milestone](performance/2026-09-02-coordinator-scale.md). For current
write routing and recovery, see the [format-12 coordinator](coordinator-architecture.md).

I distribute coordinator requests using rendezvous ownership. This milestone separates conflict detection for unrelated
state: a request submits only changed virtual shards, and the controller validates every touched shard before publishing
one atomic quorum image.

## Safety contract

- I keep a fixed, versioned shard layout. Group membership and that group's offsets share a shard; transaction
  registrations, active ranges, and outcomes share a transaction shard. Producer-ID allocation has its own serialized
  shard.
- A multi-shard transaction validates every expected version before applying any change. A stale shard, old controller
  term, or failed quorum rejects the entire change.
- Feature negotiation gates the new commit RPC and metadata format. Mixed-version clusters continue using the existing
  whole-image path until every voter supports the new feature.
- Installing a remote image never moves the local state backward. Failed commits restore authoritative state, and
  changes based on an uninstalled image cannot overwrite acknowledged state.
- Offset and transaction reads capture immutable views built only from the installed acknowledged image. Staging can run
  concurrently with those reads without exposing a tentative value.

## Acceptance gates

I require deterministic layout/distribution tests; wire and metadata round trips; independent-shard progress; same-shard
conflict rejection; atomic transaction/offset conflicts; producer-ID allocation conflicts; stale-term rejection;
concurrent Kafka offset commits; nonblocking acknowledged reads during a paused owner-to-controller RPC;
owner/controller failover; exact offset recovery; and the complete regression suite. The scale runner records workload,
latency, throughput, revision, exact verification, and acknowledged read counts instead of treating one
development-machine result as production capacity.

## Remaining limits

This section describes the format-9 scaling step. The
later [independent coordinator architecture](coordinator-architecture.md) moves steady-state coordinator writes off the
metadata controller and gives touched shards forced quorum journals. Each broker still retains the complete coordinator
image. Local mutations serialize within each service, but group and delivery writes no longer share one lock.
I do not claim linear horizontal throughput scaling or dedicated-host production capacity.

## Implemented layout and rollout

Layout 1 has group shards `0..63`, transaction shards `64..127`, and producer-ID allocator shard `128`. I select a
bucket from SHA-256 over the UTF-8 key. Registrations with a transactional ID share that transaction's bucket; anonymous
registrations use a producer-ID-derived key. A hash collision intentionally serializes the affected keys. Rendezvous
request ownership remains independent of the virtual conflict layout.

`coordinator-deltas` level 1 activates only after all voters advertise it and a metadata mutation commits the feature
set. The committed metadata then requires format 9. Before activation, I retain the legacy complete-image commit RPC;
afterward, I reject that RPC so it cannot erase shard versions. Existing images seed every shard from their acknowledged
global version without changing records. I do not change the bucket count in place.

The controller checks the term and every touched shard version before merging an update. Group membership/offset
payloads and transaction/producer payloads are validated against their declared shard. The allocator is monotonic,
producer IDs must remain unique and within its allocated range, and all touched versions advance in the same quorum
image. Empty shard replacement implements deletion. The local checkpoint base is the installed image, not a newer
metadata image that the service has not loaded yet.

Image installation uses one virtual-thread worker with at most one pending image. Metadata publication never waits for
the service lock. Newer images supersede pending older ones, installation stays monotonic, and readiness compares the
relevant shard versions. This removes cross-key fencing caused solely by an unrelated image update; same-shard conflicts
and transient fencing can still require client retries.

## Reproduce the qualification

I use Java 21 and run:

```text
./sbt "Test / runMain cascade.qualification.CoordinatorScaleQualification --groups 1000 --concurrency 32 --rounds 2 --client-lifecycle persistent --batch-max-requests 64 --batch-linger-ms 2 --publication-max-requests 64 --publication-linger-ms 2 --report artifacts/coordinator-scale.json"
```

The runner starts three in-process brokers in separate temporary data directories, uses Kafka 4.3.1 classic consumers
with manual assignment and synchronous offset commits, and distributes work across bounded client workers. It writes
twice to each group, verifies every group's latest offset, stops the controller, verifies the majority's state, writes
once more, verifies again, then restarts all brokers from disk and verifies all offsets again. It checks that every
broker handled coordinator writes. The full unit/integration/end-to-end suite includes a smaller 60-group, six-worker
version.

The JSON identifies the source revision (including a dirty-tree marker), release, Java version, logical CPU count,
workload, exact verification, owner IDs, failover/restart status, checkpoint counters, proposed bytes, acknowledged read
counters, and commit latency percentiles. `write_seconds` includes client creation/closure in the write phases; it
excludes verification and restart time. Latencies cover `commitSync`, including retries. Delta bytes include failed
attempts; equivalent full-image bytes are not the total network or disk traffic. A failed campaign writes
`status: failed` and exits unsuccessfully. CI archives the report and checks exact counts, recovery, owner coverage,
read-view exercise, and delta-payload reduction.

This is an offset-cardinality and client-creation campaign, not a high-cardinality membership-rebalance or transaction
benchmark. The later format-12 milestone implements per-shard quorum publication, certified decision resolution,
compacted journals, and separate group/delivery monitors. Multi-day load and dedicated-host qualification remain
separate gates.

The [shard-object storage milestone](shard-storage.md) separates immutable shard payloads from the format-11 atomic
journal. It also adds `--client-lifecycle persistent`: one warmed client per group survives verification, failover, and
restart, with an explicit bounded connection budget. Default `churn` behavior remains available.
The [qualification report](performance/2026-09-02-shard-storage.md) records both modes and profiling. Format 12 later
replaces that quorum path, while per-service serialization remains a capacity limit.

The batching increment adds [bounded offset commit batching](offset-batching.md). Commands share one checkpoint but
retain per-request validation and bounded admission. I compare `--batch-max-requests 64 --batch-linger-ms 2` with
`--batch-max-requests 1 --batch-linger-ms 0` in the scale runner. Batch metrics include warmup and retries, just like
existing checkpoint counters; timed write latency excludes warmup and includes client retries. Pending-byte peaks are
estimated command retention, not total heap usage. Batching does not remove broker-local service locking; the later
format-12 architecture changes the replication path.

The [snapshot preparation increment](coordinator-snapshots.md) removes candidate full-image encode/decode and
post-install reserialization, reuses byte-exact unchanged shards, and caches decoded authoritative images. Preparation
counters now accompany scale JSON. Group sessions expire on their ready assigned broker, with recovery/handoff grace
rather than a fresh timeout on every metadata update. Current offset views also avoid repeated sorting and full-store
group lookups. These CPU and correctness improvements apply to both the historical shared-quorum path and format 12.

The [controller publication increment](coordinator-publication.md) added one bounded FIFO combiner at the active
controller for formats 9–11. Format 12 replaces that steady-state path with
the [independent coordinator quorum](coordinator-architecture.md). The historical publication metrics remain useful
during mixed-version operation but stay zero after independent activation.

The [acknowledged read-isolation increment](coordinator-read-isolation.md) adds indexed immutable offset and delivery
views and captures one view per Kafka response. The
latest [1,000-group report](performance/2026-09-07-coordinator-read-isolation.md) verified 3,000 acknowledged offset
snapshots through failover and restart. That campaign exercises offsets; stable-offset and transaction-visibility
counters are expected to remain zero there and are qualified in delivery and Kafka-client tests.
