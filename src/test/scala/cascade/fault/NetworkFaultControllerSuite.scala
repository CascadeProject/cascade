package cascade.fault

import cascade.cluster.{ClusterNode, PeerTransport}
import cascade.protocol.ByteCursor
import munit.FunSuite

import java.net.SocketTimeoutException
import java.util.concurrent.{ConcurrentLinkedQueue, CountDownLatch, Executors, TimeUnit}
import scala.jdk.CollectionConverters.*

final class NetworkFaultControllerSuite extends FunSuite:
  test("reply observation preserves response bytes and healing removes the observer") {
    val faults = NetworkFaultController()
    val call = PeerCall(1, 2, -101, Vector.empty)
    var observed = 0
    faults.observeReplies { (actual, bytes) =>
      assertEquals(actual, call)
      assertEquals(bytes.toVector, Vector[Byte](1, 2))
      observed += 1
    }
    assertEquals(faults.afterCall(call, ByteCursor(Array[Byte](1, 2))).readBytes(2).toVector, Vector[Byte](1, 2))
    faults.heal()
    assertEquals(faults.afterCall(call, ByteCursor(Array[Byte](3))).readByte(), 3.toByte)
    assertEquals(observed, 1)
  }

  test("directional and API-specific faults only reject matching calls") {
    val faults = NetworkFaultController()
    val metadata = FaultSelector(1, 2, Some((-101).toShort))
    faults.block(metadata)

    intercept[SocketTimeoutException](faults.beforeCall(PeerCall(1, 2, -101, Vector.empty)))
    faults.beforeCall(PeerCall(1, 2, -106, Vector.empty))
    faults.beforeCall(PeerCall(2, 1, -101, Vector.empty))
    assertEquals(faults.calls.size, 3)

    faults.unblock(metadata)
    faults.beforeCall(PeerCall(1, 2, -101, Vector.empty))
  }

  test("a partition is bidirectional and healing restores every link") {
    val faults = NetworkFaultController()
    faults.partition(Set(1, 2), Set(3, 4))

    intercept[SocketTimeoutException](faults.beforeCall(PeerCall(1, 3, -106, Vector.empty)))
    intercept[SocketTimeoutException](faults.beforeCall(PeerCall(4, 2, -106, Vector.empty)))
    faults.beforeCall(PeerCall(1, 2, -106, Vector.empty))

    faults.heal()
    faults.beforeCall(PeerCall(1, 3, -106, Vector.empty))
    faults.beforeCall(PeerCall(4, 2, -106, Vector.empty))
  }

  test("the injecting transport drops before delegation and delegates after healing") {
    val faults = NetworkFaultController()
    val target = ClusterNode(2, "127.0.0.1", 9093)
    var calls = 0
    var closed = false
    val delegate = new PeerTransport:
      override def call(node: ClusterNode, apiKey: Short, payload: Array[Byte], timeoutMillis: Int): ByteCursor =
        calls += 1
        ByteCursor(Array.emptyByteArray)

      override def close(): Unit = closed = true
    val transport = FaultInjectingPeerTransport(1, faults, delegate)

    faults.block(FaultSelector(1, 2))
    intercept[SocketTimeoutException](transport.call(target, -106, Array[Byte](1), 100))
    assertEquals(calls, 0)

    faults.heal()
    transport.call(target, -106, Array[Byte](2), 100)
    assertEquals(calls, 1)
    assertEquals(faults.calls.map(_.payload), Vector(Vector[Byte](1), Vector[Byte](2)))
    transport.close()
    assert(closed)
  }

  test("an armed fault starts dropping only after a deterministic trigger count") {
    val faults = NetworkFaultController()
    val armed = ArmedFault(
      triggerMatches = 2,
      trigger = call => call.apiKey == -102,
      drop = call => call.apiKey == -101
    )
    faults.arm(armed)

    faults.beforeCall(PeerCall(1, 2, -102, Vector.empty))
    faults.beforeCall(PeerCall(1, 3, -101, Vector.empty))
    assert(!armed.isArmed)
    faults.beforeCall(PeerCall(1, 3, -102, Vector.empty))
    assert(armed.isArmed)
    intercept[SocketTimeoutException](faults.beforeCall(PeerCall(1, 2, -101, Vector.empty)))
    faults.beforeCall(PeerCall(1, 2, -106, Vector.empty))

    faults.heal()
    faults.beforeCall(PeerCall(1, 2, -101, Vector.empty))
  }

  test("a peer pause waits outside controller synchronization and resumes selectively") {
    val faults = NetworkFaultController()
    val selector = FaultSelector(1, 2, Some((-101).toShort))
    val entered = CountDownLatch(1)
    val release = CountDownLatch(1)
    val executor = Executors.newSingleThreadExecutor()
    faults.pause(PeerPause(selector, entered, release, 5000L))
    try
      val paused = executor.submit[Unit](() => faults.beforeCall(PeerCall(1, 2, -101, Vector.empty)))
      assert(entered.await(5L, TimeUnit.SECONDS))

      faults.beforeCall(PeerCall(1, 3, -101, Vector.empty))
      faults.resume(selector)
      paused.get(5L, TimeUnit.SECONDS)
    finally
      faults.heal()
      executor.shutdownNow(): Unit
      executor.awaitTermination(5L, TimeUnit.SECONDS): Unit
  }

  test("a peer pause fails closed when its release deadline expires") {
    val faults = NetworkFaultController()
    val entered = CountDownLatch(1)
    val release = CountDownLatch(1)
    faults.pause(PeerPause(FaultSelector(1, 2), entered, release, 10L))

    intercept[SocketTimeoutException](faults.beforeCall(PeerCall(1, 2, -101, Vector.empty)))
    assertEquals(entered.getCount, 0L)
    faults.heal()
  }

  test("deterministic latency bandwidth and nth-call loss expose exact metrics") {
    val faults = NetworkFaultController()
    faults.impair(NetworkImpairment(
      FaultSelector(1, 2, Some((-101).toShort)),
      latencyMillis = 10L,
      bandwidthBytesPerSecond = 10000L,
      dropEvery = 3
    ))
    val call = PeerCall(1, 2, -101, Vector.fill(100)(1.toByte))

    val started = System.nanoTime()
    faults.beforeCall(call)
    val elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started)
    assert(elapsedMillis >= 15L, s"expected injected delay, observed ${elapsedMillis}ms")
    faults.beforeCall(call)
    intercept[SocketTimeoutException](faults.beforeCall(call))

    assertEquals(
      faults.impairmentSnapshots,
      Vector(NetworkImpairmentSnapshot(3L, 1L, 2L, 0L, 0))
    )
    faults.heal()
  }

  test("paired calls are reordered by releasing the first only after the second response") {
    val faults = NetworkFaultController()
    faults.impair(NetworkImpairment(FaultSelector(1, 2), reorderPairs = true, reorderTimeoutMillis = 5000L))
    val order = ConcurrentLinkedQueue[Int]()
    val delegate = new PeerTransport:
      override def call(node: ClusterNode, apiKey: Short, payload: Array[Byte], timeoutMillis: Int): ByteCursor =
        order.add(payload.head.toInt)
        ByteCursor(Array(payload.head))

      override def close(): Unit = ()
    val transport = FaultInjectingPeerTransport(1, faults, delegate)
    val target = ClusterNode(2, "127.0.0.1", 9093)
    val executor = Executors.newFixedThreadPool(2)
    try
      val first = executor.submit[Unit](() => {
        transport.call(target, -101, Array[Byte](1), 5000);
        ()
      })
      val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L)
      while faults.impairmentSnapshots.headOption.forall(_.pendingReorders == 0) && System.nanoTime() < deadline do
        Thread.sleep(1L)
      assertEquals(faults.impairmentSnapshots.head.pendingReorders, 1)
      val second = executor.submit[Unit](() => {
        transport.call(target, -101, Array[Byte](2), 5000);
        ()
      })
      second.get(5L, TimeUnit.SECONDS)
      first.get(5L, TimeUnit.SECONDS)
      assertEquals(order.iterator().asScala.toVector, Vector(2, 1))
      assertEquals(faults.impairmentSnapshots.head.reorderedPairs, 1L)
    finally
      faults.heal()
      executor.shutdownNow(): Unit
      executor.awaitTermination(5L, TimeUnit.SECONDS): Unit
  }

  test("healing releases a call waiting for a reorder partner") {
    val faults = NetworkFaultController()
    faults.impair(NetworkImpairment(FaultSelector(1, 2), reorderPairs = true, reorderTimeoutMillis = 5000L))
    val executor = Executors.newSingleThreadExecutor()
    try
      val waiting = executor.submit[Unit](() => faults.beforeCall(PeerCall(1, 2, -101, Vector.empty)))
      val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L)
      while faults.impairmentSnapshots.headOption.forall(_.pendingReorders == 0) && System.nanoTime() < deadline do
        Thread.sleep(1L)
      faults.heal()
      waiting.get(5L, TimeUnit.SECONDS)
      assertEquals(faults.impairmentSnapshots, Vector.empty)
    finally
      faults.heal()
      executor.shutdownNow(): Unit
      executor.awaitTermination(5L, TimeUnit.SECONDS): Unit
  }
