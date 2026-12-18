package cascade.qualification

import cascade.security.SecurityTestSupport

import java.nio.file.Files

final class SoakResourcesSuite extends munit.FunSuite:
  private def inTemp(test: java.nio.file.Path => Unit): Unit =
    val root = Files.createTempDirectory("cascade-resource-test")
    try test(root)
    finally SecurityTestSupport.deleteTree(root)

  test("resource options accept long bytes and reject unsafe limits") {
    val flags = Array("--minimum-free-bytes", "10737418240",
      "--max-data-bytes", "536870912", "--min-cycle-millis", "1500")
    intercept[IllegalArgumentException](SoakConfig.parse(flags))
    val config = SoakConfig.parse(flags ++ Array("--profile", "authenticated-cluster"))
    assertEquals(config.minimumFreeBytes, 10737418240L)
    assertEquals(config.maxDataBytes, 536870912L)
    assertEquals(config.minCycleMillis, 1500L)
    intercept[IllegalArgumentException](config.copy(minimumFreeBytes = -1L))
    intercept[IllegalArgumentException](config.copy(maxDataBytes = 0L))
    intercept[IllegalArgumentException](config.copy(minCycleMillis = 60001L))
  }

  test("low usable space stops the campaign before cluster startup and records a failure") {
    inTemp { root =>
      val report = AuthenticatedClusterSoak.run(SoakConfig(
        profile = SoakProfile.AuthenticatedCluster, durationSeconds = 1L, tenants = 2,
        minimumFreeBytes = Long.MaxValue, dataDirectory = Some(root), reportPath = Some(root.resolve("result.json"))
      ))
      assert(!report.passed)
      assert(report.failure.exists(_.contains("free space")))
      assertEquals(report.records, 0L)
      assertEquals(report.mismatches, 0L)
      assert(!Files.exists(root.resolve("data-1")))
      assert(Files.readString(root.resolve("result.json")).contains("\"status\":\"failed\""))
    }
  }

  test("a data directory with existing files is rejected without touching them") {
    inTemp { root =>
      val previous = Files.writeString(root.resolve("soak-acls.conf"), "existing data")
      intercept[IllegalArgumentException] {
        AuthenticatedClusterSoak.run(SoakConfig(profile = SoakProfile.AuthenticatedCluster,
          dataDirectory = Some(root), durationSeconds = 1, minimumFreeBytes = Long.MaxValue))
      }
      assertEquals(Files.readString(previous), "existing data")
    }
  }

  test("after growth a transaction cannot start if even its raw replicas would exceed the budget") {
    inTemp { root =>
      val guard = SoakResources(SoakConfig(maxDataBytes = 1024, minimumFreeBytes = 1,
        recordsPerCycle = 4, payloadBytes = 64), root)
      guard.check()
      guard.admitTransaction()
      Files.write(root.resolve("data"), new Array[Byte](300))
      guard.check(force = true)
      intercept[SoakResourceLimit](guard.admitTransaction())
      Files.write(root.resolve("data"), new Array[Byte](1024))
      intercept[SoakResourceLimit](guard.check(force = true))
      assertEquals(guard.snapshot.peakDataBytes, 1024L)
    }
  }

  test("budget includes nested files, audit and ledger and never removes history") {
    inTemp { root =>
      val broker = Files.createDirectory(root.resolve("data-1"))
      Files.write(broker.resolve("log"), new Array[Byte](90))
      Files.write(root.resolve("audit.jsonl"), new Array[Byte](8))
      Files.write(root.resolve("offsets"), new Array[Byte](3))
      val guard = SoakResources(SoakConfig(maxDataBytes = 100, minimumFreeBytes = 1), root)
      val error = intercept[IllegalStateException](guard.check())
      assert(error.getMessage.contains("data budget"))
      assertEquals(guard.snapshot.peakDataBytes, 101L)
      assertEquals(Files.size(broker.resolve("log")), 90L)
    }
  }
