package cascade.deployment

import munit.FunSuite

import java.nio.file.{Files, Paths}

final class DeploymentArtifactsSuite extends FunSuite:
  private val releaseVersion = read("VERSION").trim
  private val deploymentVersion = read("deploy/VERSION").trim
  private val deployment = read("deploy/kubernetes/statefulsets.yaml")

  test("OCI metadata and project links point to the GitHub organization, not the image namespace") {
    val source = "https://github.com/CascadeProject/cascade"
    val dockerfile = read("Dockerfile")
    for label <- Seq("url", "source") do
      assert(dockerfile.contains(s"""org.opencontainers.image.$label="$source""""))
    for file <- Seq("docs/dockerhub.md", "docs/launch-announcement.md") do
      val document = read(file)
      assert(document.contains(source), file)
      assert(!document.contains("github.com/" + "miladsade96/cascade"), file)
  }

  test("CI actions use immutable revisions and do not persist checkout credentials") {
    for file <- Seq(".github/workflows/ci.yml", ".github/workflows/container.yml") do
      val workflow = read(file)
      val actions = workflow.linesIterator.map(_.trim.stripPrefix("- ")).filter(_.startsWith("uses: ")).toVector
      assert(actions.nonEmpty, file)
      actions.foreach(line => assert(line.matches("uses: [^@ ]+@[0-9a-f]{40}( +#.*)?"), line))
      val checkouts = actions.count(_.startsWith("uses: actions/checkout@"))
      assert(checkouts > 0, file)
      assertEquals(occurrences(workflow, "persist-credentials: false"), checkouts)
  }

  test("release metadata and Kubernetes broker identities stay aligned") {
    val build = read("build.sbt")
    val dockerfile = read("Dockerfile")
    val containerGuide = read("docs/containers.md")
    val nodeCompatibilityManifest = read("compatibility/node/package.json")
    val nodeCompatibilityLock = read("compatibility/node/package-lock.json")
    val readme = read("README.md")
    val releaseWorkflow = read(".github/workflows/container.yml")

    assert(releaseVersion.matches("[0-9]+\\.[0-9]+\\.[0-9]+(?:-[0-9A-Za-z.-]+)?"))
    assertEquals(cascade.BuildInfo.Version, releaseVersion)
    assert(deploymentVersion.matches("[0-9]+\\.[0-9]+\\.[0-9]+"))
    if !releaseVersion.endsWith("-SNAPSHOT") then assertEquals(deploymentVersion, releaseVersion)
    assert(build.contains("IO.read(file(\"VERSION\")).trim"))
    assert(dockerfile.contains("COPY sbt build.sbt VERSION ./"))
    assert(dockerfile.contains(s"ARG VERSION=$releaseVersion"))
    assert(dockerfile.contains("ARG JDK_IMAGE=eclipse-temurin:21-jdk-jammy@sha256:"))
    assert(dockerfile.contains("ARG RUNTIME_IMAGE=alpine:3.24@sha256:"))
    assert(dockerfile.contains("ARG RUNTIME_JDK_IMAGE=eclipse-temurin:21-jdk-alpine@sha256:"))
    assert(dockerfile.contains("FROM scratch AS runtime"))
    assert(dockerfile.contains("--root /runtime --initdb --no-cache --no-scripts"))
    assert(dockerfile.contains("--repository \"@edge https://dl-cdn.alpinelinux.org/alpine/edge/main\""))
    assert(dockerfile.contains("musl@edge=1.2.6-r7"))
    assertEquals(occurrences(dockerfile, "@edge"), 2)
    assert(dockerfile.contains("tzdata=2026f-r0"))
    assert(dockerfile.contains("libgcc=15.2.0-r5"))
    assert(!dockerfile.contains("musl=1.2.6-r2"))
    assert(read("compose.yaml").contains(s"VERSION: $${CASCADE_VERSION:-$releaseVersion}"))
    assert(read("compose.cluster.yaml").contains(s"VERSION: $${CASCADE_VERSION:-$releaseVersion}"))
    assertEquals(occurrences(deployment, s"image: miladsade96/cascade:$deploymentVersion"), 3)
    assert(containerGuide.contains(s"docker pull miladsade96/cascade:$deploymentVersion"))
    assert(containerGuide.contains(s"--build-arg VERSION=$deploymentVersion"))
    assert(nodeCompatibilityManifest.contains(s"\"version\": \"$releaseVersion\""))
    assertEquals(occurrences(nodeCompatibilityLock, s"\"version\": \"$releaseVersion\""), 2)
    if releaseVersion.endsWith("-SNAPSHOT") then
      assert(readme.contains(s"The development version is `$releaseVersion`"))
      assert(readme.contains(s"the last qualified local image is `$deploymentVersion`"))
    else assert(readme.contains(s"The current release is `$releaseVersion`"))
    assert(releaseWorkflow.contains("version: ${{ steps.release.outputs.version }}"))
    assert(releaseWorkflow.contains("RELEASE_VERSION: ${{ needs.verify.outputs.version }}"))

    assertEquals(occurrences(deployment, "kind: StatefulSet"), 3)
    (1 to 3).foreach { nodeId =>
      assert(deployment.contains(s"name: cascade-$nodeId"))
      assert(deployment.contains(s"secretName: cascade-node-$nodeId-tls"))
      assert(deployment.contains(s"cascade-$nodeId-0.cascade-peer.cascade.svc.cluster.local"))
    }
    assertEquals(occurrences(deployment, "persistentVolumeClaimRetentionPolicy:"), 3)
    assertEquals(occurrences(deployment, "storage: 100Gi"), 3)
    assertEquals(occurrences(deployment, "type: OnDelete"), 3)
  }

  test("Kubernetes brokers retain the restricted container security contract") {
    assertEquals(occurrences(deployment, "runAsNonRoot: true"), 3)
    assertEquals(occurrences(deployment, "runAsUser: 65532"), 3)
    assertEquals(occurrences(deployment, "readOnlyRootFilesystem: true"), 3)
    assertEquals(occurrences(deployment, "allowPrivilegeEscalation: false"), 3)
    assertEquals(occurrences(deployment, "automountServiceAccountToken: false"), 3)
    assertEquals(occurrences(deployment, "seccompProfile:"), 3)
    val brokers = deployment.split("(?m)^---\\s*$").filter(_.contains("kind: StatefulSet"))
    assertEquals(brokers.length, 3)
    brokers.foreach { broker =>
      val drops = broker.linesIterator.map(_.trim).filter(_.startsWith("drop:")).toList
      assertEquals(drops.size, 1)
      assert(drops.head.matches("""drop:\s*\[\s*ALL\s*\]"""), drops.head)
    }
  }

  test("only trusted builds use the scan token and verification never uses the publishing token") {
    val workflow = read(".github/workflows/container.yml")
    val verify = workflow.take(workflow.indexOf("  publish:"))
    val steps = verify.split("(?m)^      - name: ")
    val login = steps.find(_.contains("uses: docker/login-action@")).get
    assert(!workflow.contains("pull_request_target"))
    assert(login.contains("github.repository == 'CascadeProject/cascade'"))
    assert(login.contains("github.event_name == 'pull_request'"))
    assert(login.contains("github.event.pull_request.head.repo.full_name == github.repository"))
    assert(login.contains("github.base_ref == 'main'"))
    assert(login.contains("""contains(fromJSON('["OWNER","MEMBER","COLLABORATOR"]'), github.event.pull_request.author_association)"""))
    assert(login.contains("github.event.pull_request.user.login != 'dependabot[bot]'"))
    assert(login.contains("github.actor != 'dependabot[bot]'"))
    assert(login.contains("github.event_name != 'pull_request'"))
    assert(login.contains("password: ${{ secrets.DOCKER_SCOUT_TOKEN }}"))
    assert(!verify.contains("DOCKERHUB_TOKEN"))
    val scan = steps.find(_.contains("node scripts/qualify-image-security.mjs")).get
    assert(steps.indexOf(login) < steps.indexOf(scan))
    assert(!scan.contains("if:"))
  }

  test("container publication reuses an attested image and requires a blocking security gate") {
    val workflow = read(".github/workflows/container.yml")
    val gate = read("scripts/qualify-image-security.mjs")
    val verify = workflow.take(workflow.indexOf("  publish:"))
    assert(!verify.contains("continue-on-error"))
    val publish = workflow.substring(workflow.indexOf("  publish:"))
    assert(publish.contains("needs: verify"))
    val ciGate = publish.indexOf("actions/workflows/ci.yml/runs?event=push&head_sha=$GITHUB_SHA")
    assert(ciGate >= 0 && ciGate < publish.indexOf("secrets.DOCKERHUB_TOKEN"))
    assert(publish.contains(".head_branch == $ref and .head_sha == $sha"))
    assert(publish.contains("""if .status == "completed" then (.conclusion // "unknown") else "pending" end"""))
    assert(publish.contains("success)"))
    assert(publish.contains("exit 1 ;;"))
    val rolling = verify.indexOf("scripts/qualify-adjacent-images.ps1")
    assert(rolling >= 0 && rolling < verify.indexOf("scripts/qualify-image-security.mjs"))
    assert(verify.contains("miladsade96/cascade@sha256:"))
    assert(publish.contains("password: ${{ secrets.DOCKERHUB_TOKEN }}"))
    assert(publish.contains("github.event_name != 'pull_request'"))
    assert(publish.contains("docker load --input artifacts/qualified-container/image.tar"))
    assert(publish.indexOf("node scripts/qualify-image-security.mjs") < publish.indexOf("docker push"))
    assert(!publish.contains("docker build "))
    assert(!publish.contains("docker buildx build"))
    assert(!publish.contains("build-push-action"))
    assert(!publish.contains("continue-on-error"))
    assert(!publish.contains(":latest"))
    assert(workflow.contains("--platform linux/amd64 --load --sbom=true --provenance=mode=max"))
    assert(workflow.contains("qualify-image-runtime.ps1"))
    assert(gate.contains("'--exit-code'"))
    assert(!gate.contains("'--only-fixed'"))
    assert(!gate.contains("'--ignore-base'"))
    assert(gate.contains("run.results.length === 0 && run.tool.driver.rules.length === 0"))
  }

  test("Kubernetes brokers require encrypted authenticated traffic and bounded capacity") {
    assertEquals(occurrences(deployment, "- SASL_SSL"), 3)
    assertEquals(occurrences(deployment, "- SCRAM-SHA-512"), 3)
    assertEquals(occurrences(deployment, "- --peer-security-protocol"), 3)
    assertEquals(occurrences(deployment, "- --acl-file"), 3)
    assertEquals(occurrences(deployment, "- --no-auto-create"), 3)
    assertEquals(occurrences(deployment, "minimumFreeBytes"), 0)
    assertEquals(occurrences(deployment, "- --minimum-free-bytes"), 3)
    assertEquals(occurrences(deployment, "memory: 8Gi"), 3)
  }

  test("quorum disruption and network policies preserve the intended failure domains") {
    val disruption = read("deploy/kubernetes/disruption-budget.yaml")
    val network = read("deploy/kubernetes/network-policy.yaml")
    assert(disruption.contains("minAvailable: 2"))
    assert(network.contains("name: cascade-default-deny"))
    assert(network.contains("cascade.dev/client-access"))
    assert(network.contains("cascade.dev/monitoring-access"))
    assertEquals(occurrences(deployment, "requiredDuringSchedulingIgnoredDuringExecution:"), 3)
  }

  test("alerts and dashboard query metrics emitted by the broker") {
    val source = read("src/main/scala/cascade/operations/BrokerMetrics.scala")
    val emitted = "cascade_[a-z0-9_]+".r.findAllIn(source).toSet
    val rules = read("deploy/kubernetes/prometheus-rules.yaml")
    val dashboard = read("deploy/kubernetes/dashboards/cascade.json")
    val queried = "cascade_[a-z0-9_]+".r.findAllIn(rules + dashboard).toSet
    assert(queried.nonEmpty)
    assertEquals(queried.diff(emitted), Set.empty)
    assert(rules.contains("CascadeBrokerDown"))
    assert(rules.contains("CascadeStorageAdmissionRejected"))
    assert(dashboard.contains("Cascade production overview"))
  }

  test("dashboard exposes every acknowledged coordinator read decision") {
    val dashboard = read("deploy/kubernetes/dashboards/cascade.json")
    val metrics = Vector(
      "cascade_coordinator_offset_read_snapshots_total",
      "cascade_coordinator_offset_read_keys_total",
      "cascade_coordinator_stable_offset_snapshots_total",
      "cascade_coordinator_transaction_visibility_snapshots_total"
    )

    assert(dashboard.contains("Acknowledged coordinator reads"))
    metrics.foreach(metric => assertEquals(occurrences(dashboard, metric), 1))
  }

  test("dashboard exposes bounded consumer group administration rates") {
    val dashboard = read("deploy/kubernetes/dashboards/cascade.json")
    val metrics = Vector(
      "cascade_coordinator_group_list_snapshots_total",
      "cascade_coordinator_group_list_entries_total",
      "cascade_coordinator_group_describe_snapshots_total",
      "cascade_coordinator_group_describe_hits_total",
      "cascade_coordinator_group_delete_attempts_total",
      "cascade_coordinator_group_delete_failures_total"
    )

    assert(dashboard.contains("Consumer group administration"))
    metrics.foreach(metric => assertEquals(occurrences(dashboard, metric), 1))
  }

  test("authenticated soak wrapper fails closed and binds durable evidence to the source") {
    val runner = read("scripts/run-authenticated-soak.ps1")
    assert(runner.contains("--profile authenticated-cluster"))
    assert(runner.contains("git rev-parse HEAD"))
    assert(runner.contains("git status --porcelain"))
    assert(runner.contains("version \"21[\\.]"))
    assert(runner.contains("result.status -ne \"passed\""))
    assert(runner.contains("result.verified_records -ne [long]$result.records"))
    assert(runner.contains("result.quota_reservations -le 0"))
    assert(runner.contains("result.quota_rejected -ne 0"))
    assert(runner.contains("result.authentication_successes -le 0"))
    assert(runner.contains("result.authentication_failures -ne 0"))
    assert(runner.contains("result.authenticated_tenants -ne $Tenants"))
    assert(runner.contains("result.controller_failovers -le 0"))
    assert(runner.contains("result.tls_rotations -le 0"))
    assert(!runner.contains("continue-on-error"))
  }

  private def read(path: String): String = Files.readString(Paths.get(path))

  private def occurrences(source: String, value: String): Int =
    source.sliding(value.length).count(_ == value)
