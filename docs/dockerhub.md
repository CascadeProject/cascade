# Cascade

I build Cascade in pure Scala 3 as a Kafka-wire-compatible streaming broker. Existing Kafka clients connect without a
Cascade-specific SDK. Compatibility is an explicit API/version subset, not full Apache Kafka parity.

## Supported image

`miladsade96/cascade:1.18.0` targets **Linux/amd64**. It reduces coordinator journal replay memory and recovers
transaction outcomes missed during failover. The journal format is unchanged from 1.17.0. I use an explicit
version tag and verify the image index digest before deployment.

I use a minimal Alpine/musl filesystem without glibc or OpenSSL, a module-limited Java 21 runtime, UID/GID 65532, and a
built-in readiness probe. TLS is supplied by Java. The image has no shell. Data belongs in `/var/lib/cascade`; Kafka
listens on port 9092 and operations defaults to loopback port 9404.

```bash
docker pull miladsade96/cascade:1.18.0
docker volume create cascade-data
docker run -d --name cascade --read-only \
  --tmpfs /tmp:size=64m,mode=1777,nosuid,nodev,noexec \
  --cap-drop ALL --security-opt no-new-privileges:true \
  --memory 2g -p 9092:9092 \
  -v cascade-data:/var/lib/cascade \
  miladsade96/cascade:1.18.0
```

This example advertises `localhost` for local development. For remote clients I pass `--advertised-host` with a
reachable DNS name and configure TLS/SASL/ACLs before exposing the Kafka port. I do not expose the operations port
without authentication and a TLS/mTLS proxy. `docker stop --timeout 120 cascade` gives the broker time to flush;
removing a container does not replace a data backup.

## Deprecated vulnerable tags

I do not deploy `1.12.0`, `1.13.0`, `1.14.0`, or `1.15.0`. I retain these immutable tags only for historical and
rolling-upgrade reproduction. They contain Alpine musl `1.2.6-r2`, which Docker Scout reports as affected by
`CVE-2026-107891`. I will not overwrite immutable historical bytes; I upgrade deployments to `1.18.0` instead.

## Qualification and scope

The release workflow checks restart recovery, TLS/SASL, Kafka Java clients 3.9.1 through 4.3.1, an external
object-store restore and the 1.17.0-to-1.18.0 rolling transition. I require two zero-finding scans of the same
image index, one during verification and another immediately before pushing to Docker Hub.

Cascade is **not yet a production-grade Kafka replacement**. The actual 72-hour authenticated soak,
three-independent-host failure-domain run, dedicated-host capacity envelope, physical power/device loss, recurring
encrypted off-host full-cluster restore drills, and future adjacent published-image boundaries remain open. Exact
qualification and scan evidence are linked from the release notes. A clean scan is
point-in-time evidence, not a permanent security guarantee.

- [Source and API compatibility](https://github.com/CascadeProject/cascade)
- [Container guide](https://github.com/CascadeProject/cascade/blob/main/docs/containers.md)
- [Release notes](https://github.com/CascadeProject/cascade/blob/main/docs/releases/1.18.0.md)
- [Release security policy](https://github.com/CascadeProject/cascade/blob/main/docs/container-security.md)
- [Production-readiness checklist](https://github.com/CascadeProject/cascade/blob/main/docs/production-readiness.md)

Apache License 2.0. This file is the version-controlled Docker Hub description; publishing the image does not
automatically update the repository description on Docker Hub.
