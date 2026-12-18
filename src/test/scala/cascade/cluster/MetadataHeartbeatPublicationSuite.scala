package cascade.cluster

import cascade.coordinator.CoordinatorProbe
import cascade.fault.{FaultCluster, FaultSelector, PeerPause}
import cascade.protocol.{ByteCursor, Errors}
import munit.FunSuite

import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}

final class MetadataHeartbeatPublicationSuite extends FunSuite:
  test("heartbeat reconciliation waits for a follower-first metadata publication to settle") {
    val cluster = FaultCluster(3, peerTimeoutMillis = 3000, heartbeatMillis = 100, electionTimeoutMillis = 10000,
      advertisedCapabilities = Some(FaultCluster.Format11Capabilities))
    val publisher = Executors.newSingleThreadExecutor()
    val persisted = CountDownLatch(2)
    val release = CountDownLatch(1)
    val heartbeatStarted = CountDownLatch(1)
    val sendHeartbeat = CountDownLatch(1)
    val aheadHeartbeat = CountDownLatch(1)
    try
      cluster.startAll()
      CoordinatorProbe.activate(cluster.bootstrapServers)
      val controller = CoordinatorProbe.controller(cluster.nodes)
      val (term, _, base) = CoordinatorProbe.snapshot(controller)
      val (delta, expected) = MetadataDeltaFixture.update(base, "publication-race", 42L)
      // Start a fresh heartbeat round first. Otherwise a pre-publication round
      // can already be waiting for the mutation lock with two stale responses,
      // and the ahead heartbeat only arrives after the proposal has timed out.
      val follower = cluster.nodes.find(_.id != controller.id).get
      cluster.faults.pause(PeerPause(
        FaultSelector(controller.id, follower.id, Some(InternalApi.ControllerHeartbeat)),
        heartbeatStarted, sendHeartbeat, 10000L
      ))
      assert(heartbeatStarted.await(5L, TimeUnit.SECONDS), "one heartbeat RPC must be in flight")
      cluster.faults.observeReplies { (call, bytes) =>
        if call.sourceId == controller.id && call.apiKey == InternalApi.MetadataDeltaCommit then
          persisted.countDown()
          if !release.await(10L, TimeUnit.SECONDS) then throw IllegalStateException("publication barrier timed out")
        else if call.sourceId == controller.id && call.apiKey == InternalApi.ControllerHeartbeat && persisted.getCount == 0L then
          val response = ByteCursor(bytes)
          val responseTerm = response.readLong()
          val error = response.readShort()
          val metadataTerm = response.readLong()
          val version = response.readLong()
          if error == Errors.None && responseTerm == term && metadataTerm == term && version == expected.version then
            aheadHeartbeat.countDown()
      }
      val result = publisher.submit(new java.util.concurrent.Callable[Short]:
        override def call(): Short = CoordinatorProbe.commit(controller, delta.change)
      )
      assert(persisted.await(5L, TimeUnit.SECONDS), "followers must persist before releasing their acknowledgements")
      sendHeartbeat.countDown()
      assert(aheadHeartbeat.await(5L, TimeUnit.SECONDS), "a heartbeat must observe the unpublished follower position")
      // ReentrantLock parks the monitor thread. Check the actual owner as well as the
      // waiter's stack so an unrelated heartbeat wait cannot satisfy the barrier.
      val threads = java.lang.management.ManagementFactory.getThreadMXBean

      def reconciliationBlocked: Boolean = threads.dumpAllThreads(false, true).exists { thread =>
        thread.getThreadName == "cascade-cluster-monitor" && thread.getThreadState == Thread.State.WAITING &&
          thread.getLockOwnerName == "cascade-coordinator-publisher" &&
          thread.getStackTrace.exists(_.getMethodName == "sendHeartbeats")
      }

      val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L)
      var blocked = reconciliationBlocked
      while !blocked && !result.isDone && System.nanoTime() < deadline do
        Thread.sleep(5L)
        blocked = reconciliationBlocked
      assert(blocked, "the heartbeat must reconcile only after the proposal releases the mutation lock")
      assertEquals(CoordinatorProbe.snapshot(controller)._2, controller.id)
      release.countDown()
      assertEquals(result.get(10L, TimeUnit.SECONDS), Errors.None)
      val (committedTerm, committedController, committed) = CoordinatorProbe.snapshot(controller)
      assertEquals(committedTerm, term)
      assertEquals(committedController, controller.id)
      assertEquals(committed.coordinator, expected.coordinator)
    finally
      sendHeartbeat.countDown()
      release.countDown()
      cluster.faults.heal()
      publisher.shutdownNow(): Unit
      publisher.awaitTermination(5L, TimeUnit.SECONDS): Unit
      cluster.close()
  }
