# Container security release gate

I do not publish when vulnerability scanning fails. Unit tests, non-root execution, a small image, and an SBOM do not
replace a completed vulnerability assessment.

## Policy

The 1.18.0 image pins the six runtime APKs explicitly.
Only [musl](https://pkgs.alpinelinux.org/package/edge/main/x86_64/musl) uses the tagged Alpine edge repository
(`1.2.6-r7`). The remaining packages, including [tzdata](https://pkgs.alpinelinux.org/package/v3.24/main/x86_64/tzdata)
`2026f-r0`, come from the stable 3.24 repositories. An upstream package replacement must fail the build until I review
the new pin, rebuild without the runtime-stage cache and scan the resulting image. Earlier scan results do not carry
over.

`scripts/qualify-image-security.mjs` accepts a local image, its release version, and a new evidence directory. It
requires Node 22 or newer, Docker with the containerd image store, Docker Scout, and `tar`. Linux CI installs Scout
1.24.0 from its official release archive with a checked-in SHA-256 checksum. Scanner download, authentication, network,
or database errors block release, including on untrusted/fork CI runs where credentials may be unavailable.

The gate inspects the immutable image ID, exports it locally, verifies the SHA-256/size chain of its OCI metadata, and
reads the exact SPDX attestation attached to the Linux/amd64 runtime. It validates the runtime user/version, provenance
subject, and inventory entries for the application, Scala, JDK, musl, C++ support, base configuration and certificates.
OpenSSL, glibc, BusyBox and APK-tool packages are forbidden in the minimal runtime. It never extracts arbitrary archive
paths onto the filesystem.

Docker Scout scans this complete SPDX inventory with `--exit-code`, without severity, fixed-version, base-image,
suppression, or VEX exclusion filters. Every reported vulnerability blocks release, including low and unspecified
severity. Nonzero exits, missing or malformed SARIF, incomplete results, execution errors, and mismatched image
identities also block release. There is no exception list. I must fix a finding or explicitly change and review the
policy; I do not silently mark it harmless.

Scanning the image's existing attestation avoids downloading a second Java package-discovery database. It does not skip
Java: the inventory must contain the packaged OpenJDK and Scala dependencies. This approach still relies on BuildKit's
inventory completeness and the scanner's current advisory database. It does not perform source-code analysis or
establish exploitability.

```bash
node --test scripts/qualify-image-security.test.mjs
node scripts/qualify-image-security.mjs miladsade96/cascade:1.18.0 1.18.0 artifacts/security-unique-run
```

The evidence directory must not already exist. `result.json` is written only after a successful scan and records the
image/index digest, runtime manifest, release version, scanner version, scan time, and zero findings. The directory also
preserves the image archive, SPDX inventory, full SARIF report, and scanner log. A failed attempt cannot reuse a
previous passing report.

## Release workflow

I pin each GitHub Action to its full commit SHA and keep the release tag in a comment for review. Checkout does not
persist Git credentials. Before accepting a new build, I verify that its OCI source points to
`https://github.com/CascadeProject/cascade` and that its revision matches the workflow commit. An image rebuilt with
different labels needs its own qualification; an earlier report does not transfer to the new digest.

I use a dedicated read-only `DOCKER_SCOUT_TOKEN` for verification, never the publication token. In
`CascadeProject/cascade`, the login runs immediately before the scan on `main`, release tags and same-repository
pull requests targeting `main` from owners, members or collaborators. Forks and Dependabot do not get this login.
The scan itself is unconditional: missing credentials, scanner errors or any finding block qualification.
The separate publication job signs in with `DOCKERHUB_TOKEN` and rechecks the exact qualified image.

The GitHub container workflow runs the full Scala suite, gate regression tests, actual-image startup/restart checks,
packaged TLS/SASL/security suites, and a blocking vulnerability scan. It uploads the image archive only after these
checks pass. The publication job downloads that archive, scans it again, verifies its identity, and pushes only the
exact release-version tag. There is no second build, automatic `latest` update, or unqualified ARM64 publication.

Locally I additionally run the five-language matrix and three-broker replication/restart campaign. The Windows helpers
are `qualify-staged-clients.ps1 -BrokerImage ...` and `qualify-image-runtime.ps1 -BrokerImage ...`. The runtime helper
loads broker/Scala classes from `/opt/cascade/lib/*`, excludes host main classes, and mounts test classes/dependencies
for TLS and peer-security library tests. Kafka test clients run separately on a host JDK against the actual image entry
point, covering TLS 1.2/1.3, PLAIN and both SCRAM mechanisms, incorrect-password rejection, exact records, and restart
recovery. The image retains its non-root user and read-only root filesystem; external test listeners are loopback-only.
Disposable test containers and volumes are uniquely named and removed after each run.

I retain published digests and date each report. New advisories can affect an unchanged image later, so a clean release
scan is not a permanent guarantee. The 1.3.0 post-publication findings are the reason for this policy.

## 1.16.0 published release status

The first 1.16.0 candidate scan correctly blocked release on `CVE-2026-107891` in `musl` `1.2.6-r2`. The runtime now
pins Alpine's fixed `musl` `1.2.6-r6`; the rebuilt scratch image passed OCI identity, SBOM, provenance, minimal-package,
non-root, packaged TLS/peer, external secure-client, and Docker Scout checks. Scout 1.26.0 scanned all 15 inventoried
packages and reported zero findings with no exception list.

The exact published index is `sha256:85c727ab007c3f5fbb10f0f616e27f76e5fbbea989ea90caeacc88942be30883`; its runtime
manifest is `sha256:48bd895fdb578510f823bc93d26b89c084fe6c4970f110ebe69495d05726d76e`. Docker Hub reports no
vulnerabilities for this tag. The same image passes the five-language matrix, Kafka Java clients 3.9.1 through 4.3.1,
the adjacent 1.15.0-to-1.16.0 rolling campaign, and exact external-object-store recovery. A later advisory can block the
same immutable bytes again.

Docker tags 1.12.0 through 1.15.0 retain the older vulnerable musl `1.2.6-r2`. Because Docker Hub does not expose a
per-tag deprecation field and these tags are immutable, I preserve them for history and upgrade testing, mark them
unsupported in the version-controlled Docker Hub Overview, and direct deployments to the current release.

## 1.17.0: local candidate versus published image

I built `miladsade96/cascade:1.17.0` from revision `528709ee4a6b9dc8c2e7999e4501192dfeb836f5`. The local image ID is
`sha256:c9e2938e8bebd074bf4ca9ea1f048317d7804338134d590f612d578a9c1e260d`. Its non-root/runtime, packaged security,
five-language, five-Java-version, adjacent-image, restart, and object-store recovery gates passed.

The 2026-12-10 zero-finding attempt stopped before scanning because Docker Scout was not authenticated. The evidence
directory contains the exact OCI archive, its SPDX attestation, and the scanner log, but no SARIF or `result.json`; that
is a blocked gate, not a clean result. The separate [tag run](https://github.com/CascadeProject/cascade/actions/runs/49543710161)
published index `sha256:3372f9706259223295eb451cb88d7e20c1a54026d1620cde8892331c45f8b94a` on 2026-12-15
after a fresh scan of that index found zero vulnerabilities across 15 packages.

## 1.18.0 release checks

The [tag workflow](https://github.com/CascadeProject/cascade/actions/workflows/container.yml?query=branch%3Av1.18.0)
tests a rolling transition from the pinned 1.17.0 index before scanning. Publication also requires the push CI run for
the same ref and commit to succeed. A passing build on another ref cannot substitute for the tag. I compare the
`imageId` and `runtimeDigest` in the verification and publication reports with the registry. See the
[release notes](releases/1.18.0.md) for the readback command.

The [1.3.1 release](releases/1.3.1.md) passed this gate and an additional scan of its immutable Docker Hub reference on
2026-09-04: zero findings, with no exceptions. Its 32 gate regression tests include scanner failures, every severity,
incomplete reports/inventories and image-identity mismatches.

Sources: [Temurin Alpine/musl and jlink](https://hub.docker.com/_/eclipse-temurin), [Alpine releases](https://alpinelinux.org/releases/), [Docker Scout CLI](https://docs.docker.com/reference/cli/docker/scout/cves/), [containerd image store in GitHub Actions](https://docs.docker.com/build/ci/github-actions/multi-platform/).
