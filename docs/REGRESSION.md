# Regression checks after formatting

I run `sbt test` on JDK 21 after a project-wide edit. Both application and test sources compile with
`-Ysafe-init` and `-Werror`. For the coverage gate, run `sbt clean coverage test coverageReport`. On Windows,
keep the coverage target on the same drive as the sources. A compiler check alone won't catch a journal opened
before its directory exists.

| Area | Downstream consumers | What to verify |
|---|---|---|
| Startup and storage | Partition logs, broker, Kafka clients | `BrokerProcessSuite`: startup, forced exit and unclean recovery. |
| Coordinator journals | Shard store, cluster manager, group offsets | `CoordinatorShardJournalSuite` and `CoordinatorReplaySuite`: first open, exact state and restart with a 48 MiB heap. |
| Authentication | Broker metrics, secured cluster | `AuthenticationMetricsSuite` and `AuthenticatedClusterSoakSuite`: initial counters, TLS rotation, failover and restart. |
| Revision capture | Soak, scale and snapshot reports | `AuthenticatedClusterSoakSuite`: large status output, warnings and failed Git commands. |
| Deployment | Kubernetes brokers | `DeploymentArtifactsSuite` and `kubectl kustomize deploy/kubernetes`: all three brokers drop all capabilities. |
| API table | README and CI | `node --test scripts/validate-api-matrix.test.mjs` and `node scripts/validate-api-matrix.mjs`: padding is fine; changed versions or broken rows are not. |

The Scala checks above are included in `sbt test`. After a change to any initializer, run the whole suite, including
downstream tests. After changes to the deployment or API table, also run the corresponding commands above.
To check the call sites when a dependency changes:

```bash
rg 'ProducerStateCheckpoint\(|CoordinatorShardJournal\.scan|new CoordinatorReplay|CoordinatorShardStore\(|AuthenticationSnapshot\.Empty|SoakEvidence\.currentRevision' src
rg 'validate-api-matrix|kubectl kustomize' .github/workflows/ci.yml
```
