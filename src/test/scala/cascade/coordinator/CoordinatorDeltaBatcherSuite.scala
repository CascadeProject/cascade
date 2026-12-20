package cascade.coordinator

import cascade.protocol.Errors
import munit.FunSuite

import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}

final class CoordinatorDeltaBatcherSuite extends FunSuite:
  test("coalesces concurrent compatible proposals and accounts retained work") {
    val dispatched = new java.util.concurrent.ConcurrentLinkedQueue[Int]()
    val publishing = CountDownLatch(1)
    val release = CountDownLatch(1)
    val batcher = CoordinatorDeltaBatcher(
      CoordinatorPublicationConfig(maxRequests = 8, lingerMillis = 0L, queueTimeoutMillis = 10000L),
      deltas =>
        if publishing.getCount > 0 then
          publishing.countDown()
          release.await()
        else dispatched.add(deltas.size): Unit
        Vector.fill(deltas.size)(Errors.None)
    )
    val executor = Executors.newFixedThreadPool(9)
    try
      // Hold the worker in a separate publication until all eight proposals
      // are queued. Their coalescing must not depend on host scheduling latency.
      val first = executor.submit[Short](() => batcher.submit(delta(8)))
      assert(publishing.await(3L, TimeUnit.SECONDS))
      val results = (0 until 8).map { index =>
        executor.submit[Short](() => batcher.submit(delta(index)))
      }
      val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L)
      while batcher.snapshot.pendingRequests < 9 && System.nanoTime() < deadline do Thread.sleep(1L)
      assertEquals(batcher.snapshot.pendingRequests, 9)
      release.countDown()
      assertEquals(first.get(3L, TimeUnit.SECONDS), Errors.None)
      assertEquals(results.map(_.get(3L, TimeUnit.SECONDS)).toVector, Vector.fill(8)(Errors.None))
      val snapshot = batcher.snapshot
      assertEquals(dispatched.size(), 1)
      assertEquals(dispatched.peek(), 8)
      assertEquals(snapshot.pendingRequests, 0)
      assertEquals(snapshot.pendingBytes, 0L)
      assertEquals(snapshot.accepted, 9L)
      assertEquals(snapshot.completed, 9L)
      assertEquals(snapshot.committedBatches, 2L)
      assertEquals(snapshot.committedRequests, 9L)
      assert(snapshot.queueNanos > 0L)
    finally
      release.countDown()
      batcher.close()
      executor.shutdownNow(): Unit
  }

  test("a failed batch returns capacity before its caller can resubmit") {
    val calls = new java.util.concurrent.atomic.AtomicInteger()
    val batcher = CoordinatorDeltaBatcher(
      CoordinatorPublicationConfig(maxRequests = 1, maxPendingRequests = 1, lingerMillis = 0L),
      _ => if calls.getAndIncrement() == 0 then throw new java.io.IOException("publication failed")
      else Vector(Errors.None)
    )
    try
      assertEquals(batcher.submit(delta(1)), Errors.CoordinatorNotAvailable)
      assertEquals(batcher.submit(delta(2)), Errors.None)
      assertEquals(batcher.snapshot.failed, 1L)
      assertEquals(batcher.snapshot.rejected, 0L)
      assertEquals(batcher.snapshot.pendingBytes, 0L)
    finally batcher.close()
  }

  test("rejects oversized and over-capacity proposals before publication") {
    val entered = CountDownLatch(1)
    val release = CountDownLatch(1)
    val batcher = CoordinatorDeltaBatcher(
      CoordinatorPublicationConfig(maxRequests = 1, maxBytes = 1024L, maxPendingRequests = 1,
        maxPendingBytes = 1024L, lingerMillis = 0L, queueTimeoutMillis = 2000L),
      deltas =>
        entered.countDown()
        // The test thread owns the release, including on assertion failure.
        // Do not call munit or race the queue deadline on the publisher thread.
        release.await()
        Vector.fill(deltas.size)(Errors.None)
    )
    val executor = Executors.newFixedThreadPool(2)
    try
      assertEquals(batcher.submit(delta(0, 2000)), Errors.InvalidRequest)
      val admitted = executor.submit[Short](() => batcher.submit(delta(1)))
      assert(entered.await(1L, TimeUnit.SECONDS))
      val excess = executor.submit[Short](() => batcher.submit(delta(2)))
      assertEquals(excess.get(1L, TimeUnit.SECONDS), Errors.RequestTimedOut)
      release.countDown()
      assertEquals(admitted.get(2L, TimeUnit.SECONDS), Errors.None)
      val snapshot = batcher.snapshot
      assertEquals(snapshot.accepted, 1L)
      assertEquals(snapshot.rejected, 2L)
      assertEquals(snapshot.peakRequests, 1)
      assert(snapshot.peakBytes <= 1024L)
    finally
      release.countDown()
      batcher.close()
      executor.shutdownNow(): Unit
  }

  test("expires queued work without abandoning an active publication") {
    val entered = CountDownLatch(1)
    val release = CountDownLatch(1)
    val calls = new java.util.concurrent.atomic.AtomicInteger()
    val batcher = CoordinatorDeltaBatcher(
      CoordinatorPublicationConfig(maxRequests = 1, maxPendingRequests = 2, lingerMillis = 0L, queueTimeoutMillis = 80L),
      deltas =>
        calls.incrementAndGet(): Unit
        entered.countDown()
        release.await()
        Vector.fill(deltas.size)(Errors.None)
    )
    val executor = Executors.newFixedThreadPool(2)
    try
      val active = executor.submit[Short](() => batcher.submit(delta(0)))
      assert(entered.await(1L, TimeUnit.SECONDS))
      val queued = executor.submit[Short](() => batcher.submit(delta(1)))
      assertEquals(queued.get(1L, TimeUnit.SECONDS), Errors.RequestTimedOut)
      release.countDown()
      assertEquals(active.get(2L, TimeUnit.SECONDS), Errors.None)
      assertEquals(calls.get(), 1)
      val snapshot = batcher.snapshot
      assertEquals(snapshot.accepted, 2L)
      assertEquals(snapshot.failed, 1L)
      assertEquals(snapshot.completed, 2L)
    finally
      release.countDown()
      batcher.close()
      executor.shutdownNow(): Unit
  }

  test("close drains queued callers and waits for an active quorum publication") {
    val entered = CountDownLatch(1)
    val release = CountDownLatch(1)
    val batcher = CoordinatorDeltaBatcher(
      CoordinatorPublicationConfig(maxRequests = 1, maxPendingRequests = 2, lingerMillis = 0L, queueTimeoutMillis = 2000L),
      deltas =>
        entered.countDown()
        release.await()
        Vector.fill(deltas.size)(Errors.None)
    )
    val executor = Executors.newFixedThreadPool(3)
    try
      val active = executor.submit[Short](() => batcher.submit(delta(0)))
      assert(entered.await(1L, TimeUnit.SECONDS))
      val queued = executor.submit[Short](() => batcher.submit(delta(1)))
      while batcher.snapshot.accepted < 2L do Thread.onSpinWait()
      val closing = executor.submit[Unit](() => batcher.close())
      assertEquals(queued.get(1L, TimeUnit.SECONDS), Errors.CoordinatorNotAvailable)
      assert(!closing.isDone)
      release.countDown()
      assertEquals(active.get(10L, TimeUnit.SECONDS), Errors.None)
      closing.get(10L, TimeUnit.SECONDS)
      assertEquals(batcher.submit(delta(2)), Errors.CoordinatorNotAvailable)
    finally
      release.countDown()
      batcher.close()
      executor.shutdownNow(): Unit
  }

  private def delta(shard: Int, bytes: Int = 1): CoordinatorDelta =
    CoordinatorDelta(1L, Vector(CoordinatorShardUpdate(shard, 0L, Vector.fill(bytes)(shard.toByte))))
