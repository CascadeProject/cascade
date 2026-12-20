# Kafka client compatibility

I keep this matrix outside the Scala test process so it checks Cascade from the same boundary my users cross. Every
client creates or discovers a unique topic, produces 25 ordered records, consumes exactly those 25 records, and fails on
any mismatch. The group clients also exercise classic-group coordination and committed offsets.

| Language   | Client              |              Reviewed CI versions | Produce | Consume | Admin |  Groups/offsets   |          Transactions/security          |
|------------|---------------------|----------------------------------:|:-------:|:-------:|:-----:|:-----------------:|:---------------------------------------:|
| Java       | Apache Kafka client | 3.9.1, 4.0.0, 4.1.1, 4.2.0, 4.3.1 |   ✅    |   ✅    |  ✅   |        ✅         | Newest client covers the complete suite |
| JavaScript | KafkaJS             |                      2.2.3, 2.2.4 |   ✅    |   ✅    |  ✅   |        ✅         |              Not in smoke               |
| Python     | confluent-kafka     |            2.14.0, 2.15.0, 2.16.2 |   ✅    |   ✅    |  ✅   | Assigned consumer |              Not in smoke               |
| Go         | franz-go            |            1.20.4, 1.21.7, 1.22.3 |   ✅    |   ✅    |  ✅   |        ✅         |              Not in smoke               |
| .NET       | Confluent.Kafka     |            2.14.2, 2.15.1, 2.16.0 |   ✅    |   ✅    |  ✅   |        ✅         |              Not in smoke               |

I use “Not in smoke” instead of a checkmark when that external client has not exercised the capability. The versioned
Java smoke uses the official client artifact for each row and covers Admin topic creation, idempotent production,
subscribed group consumption, and exact committed-offset administration. The complete 4.3.1 Scala suite additionally
covers transactions, explicit consumers, failover, TLS/SASL/ACLs, and restart recovery. The other rows deliberately
describe their smaller independent boundary.

On Linux or in CI I run the complete external matrix with:

```bash
chmod +x sbt compatibility/run.sh
compatibility/run.sh
```

The runner expects Java 21, Node.js, Python, Go 1.26, .NET 8, and `curl`. It builds the runtime tree, starts a private
broker on ports 19092 and 19404, first checks the pinned default clients, then installs and runs all 11 exact non-Java
versions from the four reviewed `versions.txt` files. It rejects broker-side protocol errors, writes
`artifacts/non-java-client-versions.json` only after all 11 rows pass, and shuts the broker down. The container
qualification separately runs the five-release Java matrix against the built image, while the normal Scala suite covers
the full newest-Java-client and internal correctness surface.

I treat this as a tested client matrix, not a claim that Cascade implements every Kafka API or every client feature. The
exact broker API/version contract remains documented in the root README.

The KafkaJS smoke test defaults to a single replica. For the three-broker example with `min.insync.replicas=2`, I set
`CASCADE_REPLICATION_FACTOR=3`. A replication-factor-1 topic correctly rejects `acks=all` writes under that cluster
policy; I do not lower the broker's durability requirement to make the smoke test pass.

On Windows I can qualify the actual release image, including its declared non-root user, entry point, JVM settings,
readiness check, and persistent-data restart:

```powershell
./scripts/qualify-staged-clients.ps1 -Java <Java-21-executable> -BrokerImage miladsade96/cascade:1.18.1 -ExpectedVersion 1.18.1 -GoProxy direct
```

I run the independent Java-version matrix against the same immutable image with:

```powershell
./scripts/qualify-java-client-versions.ps1 -BrokerImage miladsade96/cascade:1.18.1 -ExpectedVersion 1.18.1
```

`compatibility/java/versions.txt` is the reviewed release matrix. The runner pulls its digest-pinned Maven image if
missing, validates every version string, requires at least two unique releases, and prefetches each dependency set with
bounded retries. The offline Maven clients share the broker's network namespace and use loopback without publishing a
host port. Each checks 25 exact records and committed offset 25. The runner rejects broker protocol errors and writes
image-ID-bound JSON evidence. Adding a row without running it does not count as support.

On 2026-10-27 all five rows passed against the exact published 1.16.0 image ID
`sha256:85c727ab007c3f5fbb10f0f616e27f76e5fbbea989ea90caeacc88942be30883`. Every client produced and consumed 25/25
exact records, and the Admin client read committed offset 25. All dependency prefetches succeeded on their first bounded
attempt; the actual compatibility runs then used the completed cache offline. A single newest-client pass does not
substitute for this matrix.

I run `Test/compile` and install the pinned KafkaJS dependencies first. Without `-BrokerImage`, the same script retains
its staged-JDK mode and also requires `stage`. Image mode inspects the tag once and runs that immutable image ID, so a
tag change cannot silently replace the tested artifact. Synthetic data stays in ignored artifacts; the script removes
only its uniquely named broker container. These are single-node checks, not multi-language cluster or physical-loss
qualification.

If dependency downloads fail in the broker's shared network namespace, I can first compile `compatibility/go` using
`golang:1.26` on Docker's default network, keeping `go.sum` and TLS verification enabled. I then pass that exact Linux
binary with `-GoExecutable <absolute-path>`. The client still runs in the broker's network namespace; only dependency
acquisition is moved out of it. I record the binary hash and build command with the release evidence rather than
treating a skipped Go test as a pass.
