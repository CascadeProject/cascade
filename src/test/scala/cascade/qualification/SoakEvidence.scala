package cascade.qualification

import java.io.OutputStream
import java.nio.charset.StandardCharsets
import java.nio.file.{AtomicMoveNotSupportedException, Files, Path, StandardCopyOption}
import java.time.Instant
import java.util.Locale
import java.util.concurrent.{FutureTask, TimeUnit}

enum SoakProfile(val cliName: String):
  case Local extends SoakProfile("local")
  case AuthenticatedCluster extends SoakProfile("authenticated-cluster")

object SoakProfile:
  def parse(value: String): SoakProfile =
    SoakProfile.values.find(_.cliName == value.trim.toLowerCase).getOrElse {
      throw IllegalArgumentException(s"unsupported soak profile: $value")
    }

final case class SoakCounters(
                               records: Long = 0L,
                               verifiedRecords: Long = 0L,
                               recoveredRecords: Long = 0L,
                               abortedRecords: Long = 0L,
                               cycles: Long = 0L,
                               mismatches: Long = 0L,
                               brokerRestarts: Long = 0L,
                               controllerFailovers: Long = 0L,
                               rebalances: Long = 0L,
                               tlsRotations: Long = 0L,
                               quotaReservations: Long = 0L,
                               quotaThrottled: Long = 0L,
                               quotaRejected: Long = 0L,
                               authenticationSuccesses: Long = 0L,
                               authenticationFailures: Long = 0L,
                               authenticatedTenants: Int = 0,
                               peakHeapBytes: Long = 0L,
                               restartVerified: Boolean = false
                             )

final case class SoakReport(
                             profile: SoakProfile,
                             startedAt: Instant,
                             completedAt: Instant,
                             configuredDurationSeconds: Long,
                             elapsedSeconds: Double,
                             tenants: Int,
                             revision: String,
                             counters: SoakCounters,
                             failure: Option[String] = None,
                             resources: SoakResourceStats = SoakResourceStats()
                           ):
  def records: Long = counters.records

  def cycles: Long = counters.cycles

  def mismatches: Long = counters.mismatches

  def json: String =
    val fields = Vector(
      "status" -> quote(if passed then "passed" else "failed"),
      "profile" -> quote(profile.cliName),
      "started_at" -> quote(startedAt.toString),
      "completed_at" -> quote(completedAt.toString),
      "configured_duration_seconds" -> configuredDurationSeconds.toString,
      "elapsed_seconds" -> String.format(Locale.ROOT, "%.3f", Double.box(elapsedSeconds)),
      "tenants" -> tenants.toString,
      "revision" -> quote(revision),
      "records" -> counters.records.toString,
      "verified_records" -> counters.verifiedRecords.toString,
      "recovered_records" -> counters.recoveredRecords.toString,
      "aborted_records" -> counters.abortedRecords.toString,
      "cycles" -> counters.cycles.toString,
      "mismatches" -> counters.mismatches.toString,
      "broker_restarts" -> counters.brokerRestarts.toString,
      "controller_failovers" -> counters.controllerFailovers.toString,
      "rebalances" -> counters.rebalances.toString,
      "tls_rotations" -> counters.tlsRotations.toString,
      "quota_reservations" -> counters.quotaReservations.toString,
      "quota_throttled" -> counters.quotaThrottled.toString,
      "quota_rejected" -> counters.quotaRejected.toString,
      "authentication_successes" -> counters.authenticationSuccesses.toString,
      "authentication_failures" -> counters.authenticationFailures.toString,
      "authenticated_tenants" -> counters.authenticatedTenants.toString,
      "peak_heap_bytes" -> peakHeapBytes.toString,
      "heap_limit_bytes" -> resources.heapLimitBytes.toString,
      "peak_data_bytes" -> resources.peakDataBytes.toString,
      "data_budget_bytes" -> resources.dataBudgetBytes.toString,
      "minimum_observed_free_bytes" -> resources.minimumObservedFreeBytes.toString,
      "minimum_required_free_bytes" -> resources.minimumRequiredFreeBytes.toString,
      "restart_verified" -> counters.restartVerified.toString,
      "failure" -> failure.map(quote).getOrElse("null")
    )
    fields.map { case (name, value) => s"${quote(name)}:$value" }.mkString("{", ",", "}")

  def peakHeapBytes: Long = math.max(counters.peakHeapBytes, resources.peakHeapBytes)

  def passed: Boolean =
    failure.isEmpty && counters.records > 0L && counters.verifiedRecords == counters.records && counters.mismatches == 0L

  private def quote(value: String): String =
    val escaped = StringBuilder(value.length + 16)
    value.foreach {
      case '"' => escaped.append("\\\"")
      case '\\' => escaped.append("\\\\")
      case '\b' => escaped.append("\\b")
      case '\f' => escaped.append("\\f")
      case '\n' => escaped.append("\\n")
      case '\r' => escaped.append("\\r")
      case '\t' => escaped.append("\\t")
      case character if character.isControl => escaped.append(f"\\u${character.toInt}%04x")
      case character => escaped.append(character)
    }
    s"\"$escaped\""

object SoakEvidence:
  // A large working tree can fill the OS pipe before Git exits. Read concurrently,
  // keeping only the SHA or the first byte indicating a dirty checkout.
  private[qualification] def outputPrefix(command: ProcessBuilder, limit: Int): String =
    // A warning-only status (e.g. an unreadable directory) is not evidence of a clean tree.
    val process = command.redirectErrorStream(true).start()
    val reader = new FutureTask[String](() =>
      scala.util.Using.resource(process.getInputStream) { input =>
        val prefix = input.readNBytes(limit)
        input.transferTo(OutputStream.nullOutputStream()): Unit
        String(prefix, StandardCharsets.UTF_8)
      }
    )
    try
      Thread.startVirtualThread(reader)
      if !process.waitFor(5L, TimeUnit.SECONDS) then
        throw IllegalStateException("git revision lookup timed out")
      if process.exitValue() != 0 then throw IllegalStateException("git revision lookup failed")
      reader.get(1L, TimeUnit.SECONDS)
    finally
      if process.isAlive then process.destroyForcibly(): Unit

  def currentRevision(): String =
    val revision = outputPrefix(ProcessBuilder("git", "rev-parse", "HEAD"), 64).trim
    require(revision.matches("[0-9a-f]{40}"), "invalid Git revision")
    val dirty = outputPrefix(ProcessBuilder("git", "--no-optional-locks", "status", "--porcelain"), 1).nonEmpty
    revision + (if dirty then "+working-tree" else "")

  def writeAtomically(path: Path, report: SoakReport): Unit =
    val absolute = path.toAbsolutePath.normalize()
    Option(absolute.getParent).foreach(Files.createDirectories(_))
    val parent = Option(absolute.getParent).getOrElse(Path.of(".").toAbsolutePath.normalize())
    val staged = Files.createTempFile(parent, s".${absolute.getFileName.toString}.", ".tmp")
    try
      Files.writeString(staged, report.json + System.lineSeparator(), StandardCharsets.UTF_8): Unit
      try Files.move(staged, absolute, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING): Unit
      catch
        case _: AtomicMoveNotSupportedException =>
          Files.move(staged, absolute, StandardCopyOption.REPLACE_EXISTING): Unit
    finally Files.deleteIfExists(staged): Unit
