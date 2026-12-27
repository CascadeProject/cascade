# Cascade release notes

For a new installation, start with the [quick start](../../README.md#quick-start). Before upgrading, check
the [rolling procedure](../rolling-upgrades.md) and the [image verification guide](../container-security.md).
These notes describe each release at the time of writing. A local candidate or a historical test result is
not proof that an image is published or safe to deploy today.

| Version | Main change |
|---|---|
| [1.18.1](1.18.1.md) | Kafka client retries when the old leader loses quorum |
| [1.18.0](1.18.0.md) | Coordinator restart memory and transaction recovery |
| [1.17.0](1.17.0.md) | Client compatibility and regression checks |
| [1.16.0](1.16.0.md) | Authenticated soak and external restore qualification |
| [1.15.0](1.15.0.md) | Adjacent-image upgrades and the Java client matrix |
| [1.14.0](1.14.0.md) | Coordinated cluster snapshots |
| [1.13.0](1.13.0.md) | Replicated retention and compaction |
| [1.12.0](1.12.0.md) | Producer and transaction state during compaction |
| [1.11.0](1.11.0.md) | Batch validation and CRC checks |
| [1.10.0](1.10.0.md) | Record-level compaction across compression codecs |
| [1.9.0](1.9.0.md) | Kafka transaction protocol V2 |
| [1.8.0](1.8.0.md) | Reproducible benchmarks and leader failover demo |
| [1.7.0](1.7.0.md) | Dynamic cluster quota allocation |
| [1.6.0](1.6.0.md) | Delivery semantics |
| [1.5.0](1.5.0.md) | Modern consumer groups |
| [1.4.0](1.4.0.md) | Independent coordinator recovery and compaction |
| [1.3.1](1.3.1.md) | Runtime image and scan policy |
| [1.3.0](1.3.0.md) | Shard storage, offset batching and snapshot preparation |

The [Docker Hub overview](../dockerhub.md#deprecated-vulnerable-tags) lists deprecated image tags.
The [original announcements](../launch-announcement.md) preserve the launch benchmarks and their limitations.
