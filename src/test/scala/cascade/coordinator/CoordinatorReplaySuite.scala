package cascade.coordinator

import cascade.cluster.{ClusterNode, CoordinatorMetadata, QuorumMembership}
import cascade.delivery.*
import cascade.group.*
import cascade.protocol.{ByteWriter, Errors, ProtocolException}
import munit.FunSuite

import java.nio.file.{Files, Path, StandardOpenOption}
import java.util.concurrent.TimeUnit
import scala.jdk.CollectionConverters.*
import scala.util.Using

final class CoordinatorReplaySuite extends FunSuite:
  private val empty = CoordinatorMetadata.Empty
  private val id = CoordinatorTransactionId(31L, 41L)
  private val allocator = CoordinatorShard.Allocator
  private val membership = QuorumMembership.bootstrap(Vector(
    ClusterNode(1, "one", 1), ClusterNode(2, "two", 2), ClusterNode(3, "three", 3)
  ))
  private val proof = CoordinatorDecisionCertificate.from(membership, Set(1, 2))

  private def allocation(version: Long, next: Long): CoordinatorShardUpdate =
    CoordinatorShardUpdate(allocator, version, ByteWriter().writeLong(next).result().toVector)

  private def offset(group: String, version: Long, value: Long): CoordinatorShardUpdate =
    val shard = CoordinatorShard.group(group)
    val entry = OffsetCommitValue(GroupOffsetKey(group, "events", 0), CommittedOffset(value, -1, None, 1L))
    CoordinatorShardUpdate(shard, version, GroupShardCodec.split(GroupImage.Empty.copy(offsets = Vector(entry)))(shard))

  private def inDirectory(f: Path => Unit): Unit =
    val root = Files.createTempDirectory("cascade-replay")
    try f(root)
    finally Using.resource(Files.walk(root))(_.iterator().asScala.toVector.reverse).foreach(Files.delete)

  test("indexed scan repairs a torn tail, never retains frames and rechecks the checksum on reread") {
    inDirectory { root =>
      val file = CoordinatorShardJournal.path(root, allocator)
      val delta = CoordinatorDelta(1L, Vector(allocation(0L, 2L)))
      Using.resource(CoordinatorShardJournal(file, allocator)) { journal =>
        journal.append(CoordinatorQuorumRecord.prepare(id, delta))
        journal.append(CoordinatorQuorumRecord.marker(id, CoordinatorQuorumPhase.Decide))
      }
      val validSize = Files.size(file)
      Files.write(file, Array[Byte](1, 2, 3), StandardOpenOption.APPEND)
      var positions = Vector.empty[Long]
      Using.resource(CoordinatorShardJournal.scan(file, allocator) { (position, _) =>
        positions :+= position
      }) { journal =>
        assertEquals(positions.size, 2)
        assertEquals(journal.entries, Vector.empty)
        assertEquals(journal.snapshot.truncatedBytes, 3L)
        assertEquals(Files.size(file), validSize)
        assertEquals(journal.replayDelta(positions.head, id), delta)
        intercept[ProtocolException](journal.replayDelta(positions.last, id))
        intercept[ProtocolException](journal.replayDelta(positions.head, id.copy(low = 3L)))
        val corrupt = Files.readAllBytes(file)
        corrupt(6) = (corrupt(6) ^ 1).toByte
        Files.write(file, corrupt)
        intercept[ProtocolException](journal.replayDelta(positions.head, id))
        assertEquals(Files.size(file), validSize)
      }
    }
  }

  test("conflicting duplicate deltas and proofs fail before publishing even an aborted transaction") {
    for changedProof <- Vector(false, true) do inDirectory { root =>
      val delta = CoordinatorDelta(2L, Vector(allocation(0L, 2L)))
      val other = if changedProof then delta else CoordinatorDelta(2L, Vector(allocation(0L, 3L)))
      val otherProof = if changedProof then CoordinatorDecisionCertificate.from(membership, Set(1, 3)) else proof
      val file = CoordinatorShardJournal.path(root, allocator)
      Using.resource(CoordinatorShardJournal(file, allocator)) { journal =>
        journal.append(CoordinatorQuorumRecord.recover(id, delta, proof))
        journal.append(CoordinatorQuorumRecord.recover(id, other, otherProof))
        journal.append(CoordinatorQuorumRecord.marker(id, CoordinatorQuorumPhase.Abort))
      }
      val before = Files.size(file)
      val failure = intercept[IllegalStateException](CoordinatorShardStore(root, empty))
      assert(failure.getMessage.contains(if changedProof then "certificate changed" else "payload changed"))
      assertEquals(Files.size(file), before)
    }
  }

  test("a foreign checkpoint fails closed and releases the channel on constructor failure") {
    inDirectory { root =>
      val file = CoordinatorShardJournal.path(root, 1)
      Using.resource(CoordinatorShardJournal(file, 2)) { journal =>
        journal.replace(Vector(CoordinatorQuorumRecord.checkpoint(
          CoordinatorShardCheckpoint(2, 1L, 1L, 1L, empty.shardPayloads(2)))))
      }
      intercept[ProtocolException](CoordinatorShardStore(root, empty))
      assert(Files.size(file) > 0L)
      Files.delete(file)
    }
  }

  test("a later journal's checkpoint supplies the allocator before any finalized producer is replayed") {
    inDirectory { root =>
      val key = "checkpointed"
      val shard = CoordinatorShard.transaction(key)
      val registration = ProducerRegistration(9L, 3, Some(key), 30000)
      val payloads = DeliveryShardCodec.split(DeliveryImage.Empty.copy(producers = Vector(registration)))
      val delta = CoordinatorDelta(5L, Vector(CoordinatorShardUpdate(shard, 0L, payloads(shard - CoordinatorShard.Buckets))))
      val checkpoint = CoordinatorShardCheckpoint(allocator, 2L, 8L, 4L, allocation(1L, 10L).payload)
      Using.resource(CoordinatorShardJournal(CoordinatorShardJournal.path(root, shard), shard)) { journal =>
        journal.append(CoordinatorQuorumRecord.recover(id, delta, proof))
        journal.append(CoordinatorQuorumRecord.marker(id, CoordinatorQuorumPhase.Finalize))
      }
      Using.resource(CoordinatorShardJournal(CoordinatorShardJournal.path(root, allocator), allocator)) { journal =>
        journal.replace(Vector(CoordinatorQuorumRecord.checkpoint(checkpoint)))
      }
      val base = CoordinatorShardState.installCheckpoint(empty, checkpoint).toOption.get
      val expected = CoordinatorShardState.merge(base, delta, 5L).toOption.get
      Using.resource(CoordinatorShardStore(root, empty)) { store =>
        assertEquals(store.metadata, expected)
        assertEquals(store.snapshot.pending, 0)
      }
    }
  }

  test("restart refuses an orphan marker, a missing predecessor or a conflicting equal-version payload") {
    val existing = CoordinatorShardState.merge(empty, CoordinatorDelta(1L, Vector(allocation(0L, 2L))), 1L).toOption.get
    for version <- Vector(None, Some(2L), Some(0L)) do inDirectory { root =>
      val file = CoordinatorShardJournal.path(root, allocator)
      Using.resource(CoordinatorShardJournal(file, allocator)) { journal =>
        version.foreach { v =>
          journal.append(CoordinatorQuorumRecord.recover(id, CoordinatorDelta(3L, Vector(allocation(v, 3L))), proof))
        }
        journal.append(CoordinatorQuorumRecord.marker(id, CoordinatorQuorumPhase.Finalize))
      }
      val bytes = Files.readAllBytes(file)
      intercept[IllegalStateException](CoordinatorShardStore(root, existing))
      assert(Files.readAllBytes(file).sameElements(bytes))
    }
  }

  test("replay matches the live image including disjoint offsets, producer epochs and allocator progress") {
    val replay = new CoordinatorReplay(empty)
    var expected = empty
    val key = "producer-A"
    val shard = CoordinatorShard.transaction(key)
    for i <- 1 to 25 do
      val producer = ProducerRegistration(1L, i.toShort, Some(key), 30000)
      val value = DeliveryShardCodec.split(DeliveryImage.Empty.copy(producers = Vector(producer)))(shard - CoordinatorShard.Buckets)
      val group = "orders-" + (i % 4)
      val delta = CoordinatorDelta(i.toLong, Vector(
        offset(group, expected.shardVersion(CoordinatorShard.group(group)), i.toLong),
        CoordinatorShardUpdate(shard, expected.shardVersion(shard), value),
        allocation(expected.shardVersion(allocator), i.toLong + 2L)
      ))
      expected = CoordinatorShardState.merge(expected, delta, i.toLong).toOption.get
      assert(replay.tryApply(delta))
      assert(replay.includes(delta))
      assertEquals(replay.result, expected)
      assert(!replay.tryApply(delta))
  }

  test("a failed update never advances any shard and cannot hide an invalid intermediate state") {
    val replay = new CoordinatorReplay(empty)
    val good = offset("replay", 0L, 12L)
    val bad = good.copy(id = (good.id + 1) % CoordinatorShard.Buckets)
    assert(!replay.tryApply(CoordinatorDelta(1L, Vector(allocation(0L, 20L), bad))))
    assertEquals(replay.result, empty)
    val first = CoordinatorDelta(2L, Vector(good, allocation(0L, 10L)))
    assert(replay.tryApply(first))
    val snapshot = replay.result
    assert(!replay.tryApply(CoordinatorDelta(3L, Vector(allocation(1L, 1L)))))
    assert(!replay.tryApply(CoordinatorDelta(3L, Vector(allocation(1L, 12L).copy(payload = Vector.empty)))))
    assert(!replay.includes(first.copy(updates = Vector(good.copy(payload = Vector.empty)))))
    assertEquals(replay.result, snapshot)
  }

  test("recovery preserves transaction v2 completion order, aborts and resulting producer epochs") {
    val key = "txn-v2"
    val shard = CoordinatorShard.transaction(key)
    val replay = new CoordinatorReplay(empty)
    var expected = empty
    var history = Vector.empty[CompletedTransaction]
    for epoch <- 0 until 6 do
      val next = (epoch + 1).toShort
      val committed = epoch % 2 == 0
      history :+= CompletedTransaction(key, 1L, epoch.toShort, committed, committed,
        Vector.empty, Vector.empty, TransactionProtocol.Version2, 1L, next)
      val producer = ProducerRegistration(1L, next, Some(key), 30000)
      val payloads = DeliveryShardCodec.split(DeliveryImage.Empty.copy(
        producers = Vector(producer), completedTransactions = history
      ))
      val change = CoordinatorShardUpdate(shard, epoch.toLong, payloads(shard - CoordinatorShard.Buckets))
      val delta = CoordinatorDelta(9L, if epoch == 0 then Vector(change, allocation(0L, 2L)) else Vector(change))
      expected = CoordinatorShardState.merge(expected, delta, 9L).toOption.get
      assert(replay.tryApply(delta))
      assert(replay.includes(delta))
      assertEquals(replay.result, expected)
    assertEquals(replay.result.deliveryImage.completedTransactions, history)
  }

  test("replay retries a producer whose allocation is in a later journal and rejects duplicate ids") {
    inDirectory { root =>
      val key = "allocated"
      val shard = CoordinatorShard.transaction(key)

      def producerUpdate(transaction: String): CoordinatorShardUpdate =
        val target = CoordinatorShard.transaction(transaction)
        val producer = ProducerRegistration(10L, 1, Some(transaction), 30000)
        val payload = DeliveryShardCodec.split(DeliveryImage.Empty.copy(producers = Vector(producer)))
        CoordinatorShardUpdate(target, 0L, payload(target - CoordinatorShard.Buckets))

      val register = CoordinatorDelta(9L, Vector(producerUpdate(key)))
      val allocate = CoordinatorDelta(8L, Vector(allocation(0L, 11L)))
      Using.resource(CoordinatorShardStore(root, empty)) { store =>
        Vector(allocate, register).zipWithIndex.foreach { (delta, i) =>
          val tx = id.copy(low = i.toLong)
          assertEquals(store.recoverCertified(tx, delta, proof), Errors.None)
          assert(store.finalizeTransaction(tx).isRight)
        }
      }
      Using.resource(CoordinatorShardStore(root, empty)) { store =>
        assertEquals(store.metadata.version, 2L)
        assertEquals(store.metadata.ownerTerm, 9L)
        assertEquals(store.metadata.deliveryImage.producers.map(_.producerId), Vector(10L))
        val replay = new CoordinatorReplay(store.metadata)
        val second = Iterator.from(1).map(i => s"second-$i").find(k => CoordinatorShard.transaction(k) != shard).get
        assert(!replay.tryApply(CoordinatorDelta(10L, Vector(producerUpdate(second)))))
        assertEquals(replay.result, store.metadata)
      }
    }
  }

  test("partial finalize preserves the certified transaction for an idempotent retry") {
    inDirectory { root =>
      val change = offset("pending", 0L, 42L)
      val delta = CoordinatorDelta(7L, Vector(change, allocation(0L, 12L)))
      for shard <- Vector(change.id, allocator) do
        Using.resource(CoordinatorShardJournal(CoordinatorShardJournal.path(root, shard), shard)) { journal =>
          journal.append(CoordinatorQuorumRecord.prepare(id, delta))
          journal.append(CoordinatorQuorumRecord.recover(id, delta, proof))
          if shard == change.id then journal.append(CoordinatorQuorumRecord.marker(id, CoordinatorQuorumPhase.Finalize))
        }
      val expected = CoordinatorShardState.merge(empty, delta, 7L).toOption.get
      Using.resource(CoordinatorShardStore(root, empty)) { store =>
        assertEquals(store.metadata, empty)
        assertEquals(store.recoveryCandidates.map(_.delta), Vector(delta))
        assertEquals(store.transactionStatus(id).status, CoordinatorTransactionStatus.Committed)
        assertEquals(store.finalizeTransaction(id), Right(expected))
        assertEquals(store.finalizeTransaction(id), Right(expected))
      }
      Using.resource(CoordinatorShardStore(root, empty)) { store =>
        assertEquals(store.metadata, expected)
        assertEquals(store.snapshot.pending, 0)
      }
    }
  }

  test("restart does not retain an entire history of large finalized shard payloads") {
    inDirectory { root =>
      val executable = Path.of(System.getProperty("java.home"), "bin",
        if System.getProperty("os.name").startsWith("Windows") then "java.exe" else "java")
      val probe = ProcessBuilder(executable.toString, "-Xms16m", "-Xmx48m", "-XX:ActiveProcessorCount=2",
        "-cp", System.getProperty("java.class.path"), "cascade.coordinator.CoordinatorReplayProbe", root.toString)
        .inheritIO().start()
      try
        assert(probe.waitFor(45L, TimeUnit.SECONDS), "small-heap recovery stalled")
        assertEquals(probe.exitValue(), 0)
      finally
        if probe.isAlive then
          probe.destroyForcibly()
          probe.waitFor(): Unit
    }
  }

/** Each record alone fits easily, but the aggregate history is larger than the child heap. */
object CoordinatorReplayProbe:
  def main(args: Array[String]): Unit =
    val root = Path.of(args.head)
    val group = "history"
    val shard = CoordinatorShard.group(group)
    val file = CoordinatorShardJournal.path(root, shard)
    val text = "x" * 24576
    val count = 160
    val width = 14
    Using.resource(CoordinatorShardJournal(file, shard)) { journal =>
      journal.releaseReplay()
      (0 until count).foreach { i =>
        val entries = Vector.tabulate(width) { partition =>
          OffsetCommitValue(GroupOffsetKey(group, "events", partition), CommittedOffset(i.toLong, -1, Some(text), 1L))
        }
        val payload = GroupShardCodec.split(GroupImage.Empty.copy(offsets = entries))(shard)
        val delta = CoordinatorDelta(5L, Vector(CoordinatorShardUpdate(shard, i.toLong, payload)))
        val id = CoordinatorTransactionId(10L, i.toLong)
        journal.append(CoordinatorQuorumRecord.prepare(id, delta))
        journal.append(CoordinatorQuorumRecord.marker(id, CoordinatorQuorumPhase.Finalize))
      }
    }
    require(Files.size(file) > 48L * 1024 * 1024)
    Using.resource(CoordinatorShardStore(root, CoordinatorMetadata.Empty)) { store =>
      val recovered = store.metadata
      require(recovered.version == count && recovered.shardVersion(shard) == count)
      require(recovered.groupImage.offsets.size == width)
      require(recovered.groupImage.offsets.forall(e => e.value.offset == count - 1 && e.value.metadata.contains(text)))
      require(store.snapshot.pending == 0)
    }
