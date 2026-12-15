package cascade.qualification

import java.nio.file.{Files, Path, StandardOpenOption}
import scala.util.Using

final class SoakLedgerSuite extends munit.FunSuite:
  private def withLedger(test: (Path, SoakLedger) => Unit): Unit =
    val directory = Files.createTempDirectory("cascade-ledger-test")
    val file = directory.resolve("acks.bin")
    try Using.resource(new SoakLedger(file, 3, 64))(test(file, _))
    finally
      Files.deleteIfExists(file): Unit
      Files.deleteIfExists(directory): Unit

  test("multiple commits preserve acknowledged offsets, not a synthetic contiguous range") {
    withLedger { (file, ledger) =>
      val offsets = Vector(0L, 1L, 7L, Int.MaxValue.toLong + 90L)
      offsets.grouped(2).zipWithIndex.foreach { case (group, batch) =>
        group.foreach(ledger.append)
        ledger.commit()
        group.zipWithIndex.foreach { case (offset, index) =>
          ledger.verify(offset, SoakLedger.payload(3, batch * 2L + index, 64))
        }
      }
      val snapshot = ledger.snapshot
      assertEquals(Files.size(file), offsets.length * 8L)
      Using.resource(snapshot.replay()) { reader =>
        offsets.zipWithIndex.foreach { case (offset, i) =>
          reader.verify(offset, SoakLedger.payload(3, i.toLong, 64))
        }
        reader.finish()
        intercept[IllegalStateException](reader.verify(999L, Array.empty[Byte])): Unit
      }
    }
  }

  test("a ledger never stores payloads; repeated reads span multiple I/O buffers") {
    withLedger { (file, ledger) =>
      val count = 5000
      (0 until count).foreach(i => ledger.append(2L * i))
      ledger.commit()
      (0 until count).foreach(i => ledger.verify(2L * i, SoakLedger.payload(3, i.toLong, 64)))
      assertEquals(ledger.snapshot.count, count.toLong)
      assertEquals(Files.size(file), count * 8L)
    }
  }

  test("duplicate acknowledgements, wrong values, wrong offsets and missing records fail closed") {
    withLedger { (_, ledger) =>
      ledger.append(5L)
      intercept[IllegalStateException](ledger.append(5L))
      ledger.commit()
      intercept[IllegalStateException](ledger.snapshot)
      ledger.verify(5L, SoakLedger.payload(3, 0L, 64))
      val snapshot = ledger.snapshot
      Using.resource(snapshot.replay()) { reader =>
        intercept[IllegalStateException](reader.verify(6L, SoakLedger.payload(3, 0L, 64)))
      }
      Using.resource(snapshot.replay()) { reader =>
        intercept[IllegalStateException](reader.verify(5L, SoakLedger.payload(3, -1L, 64)))
      }
      Using.resource(snapshot.replay()) { reader =>
        intercept[IllegalStateException](reader.finish()): Unit
      }
    }
  }

  test("extra and truncated bytes in the offset file are rejected before replay") {
    withLedger { (file, ledger) =>
      ledger.append(20L)
      ledger.commit()
      ledger.verify(20L, SoakLedger.payload(3, 0L, 64))
      val snapshot = ledger.snapshot
      ledger.close()
      Files.write(file, Array(0.toByte), StandardOpenOption.APPEND): Unit
      intercept[IllegalStateException](snapshot.replay()): Unit
      Files.write(file, Array(0.toByte), StandardOpenOption.TRUNCATE_EXISTING): Unit
      intercept[IllegalStateException](snapshot.replay()): Unit
    }
  }

  test("same-length corruption cannot change acknowledged offsets even if a replay matches the tampered file") {
    withLedger { (file, ledger) =>
      val payload = SoakLedger.payload(3, 0L, 64)
      ledger.append(20L)
      ledger.commit()
      ledger.verify(20L, payload)
      val snapshot = ledger.snapshot
      ledger.close()
      Files.write(file, new Array[Byte](8), StandardOpenOption.TRUNCATE_EXISTING): Unit
      Using.resource(snapshot.replay()) { reader =>
        reader.verify(0L, payload)
        assert(intercept[IllegalStateException](reader.finish()).getMessage.contains("checksum"))
      }
    }
  }
