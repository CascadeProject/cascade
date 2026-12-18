package cascade.fault

import cascade.protocol.ByteCursor

import java.net.SocketTimeoutException
import java.util.concurrent.{CountDownLatch, TimeUnit}

final case class PeerCall(sourceId: Int, targetId: Int, apiKey: Short, payload: Vector[Byte])

final case class FaultSelector(sourceId: Int, targetId: Int, apiKey: Option[Short] = None):
  def matches(call: PeerCall): Boolean =
    sourceId == call.sourceId && targetId == call.targetId && apiKey.forall(_ == call.apiKey)

final class ArmedFault(
                        triggerMatches: Int,
                        trigger: PeerCall => Boolean,
                        drop: PeerCall => Boolean
                      ):
  require(triggerMatches > 0, "trigger match count must be positive")
  private var matches = 0
  private var armed = false

  def isArmed: Boolean = armed

  private[fault] def evaluate(call: PeerCall): Boolean =
    if armed then drop(call)
    else
      if trigger(call) then
        matches += 1
        armed = matches >= triggerMatches
      false

final case class PeerPause(
                            selector: FaultSelector,
                            entered: CountDownLatch,
                            release: CountDownLatch,
                            timeoutMillis: Long
                          ):
  require(timeoutMillis > 0L, "pause timeout must be positive")

final case class NetworkImpairment(
                                    selector: FaultSelector,
                                    latencyMillis: Long = 0L,
                                    bandwidthBytesPerSecond: Long = 0L,
                                    dropEvery: Int = 0,
                                    reorderPairs: Boolean = false,
                                    reorderTimeoutMillis: Long = 5000L
                                  ):
  require(latencyMillis >= 0L, "impairment latency cannot be negative")
  require(bandwidthBytesPerSecond >= 0L, "impairment bandwidth cannot be negative")
  require(dropEvery >= 0, "drop interval cannot be negative")
  require(reorderTimeoutMillis > 0L, "reorder timeout must be positive")
  require(
    latencyMillis > 0L || bandwidthBytesPerSecond > 0L || dropEvery > 0 || reorderPairs,
    "an impairment must configure at least one effect"
  )

final case class NetworkImpairmentSnapshot(
                                            matchedCalls: Long,
                                            droppedCalls: Long,
                                            delayedCalls: Long,
                                            reorderedPairs: Long,
                                            pendingReorders: Int
                                          )

private final case class ImpairmentEffect(
                                           drop: Boolean,
                                           delayMillis: Long,
                                           waitForCompletion: Option[(CountDownLatch, Long)],
                                           releaseAfterCall: Option[CountDownLatch]
                                         )

private final class ActiveNetworkImpairment(val config: NetworkImpairment):
  private var matched = 0L
  private var dropped = 0L
  private var delayed = 0L
  private var reordered = 0L
  private var pending: Option[CountDownLatch] = None

  def effect(call: PeerCall): Option[ImpairmentEffect] =
    if !config.selector.matches(call) then None
    else
      matched = Math.addExact(matched, 1L)
      val shouldDrop = config.dropEvery > 0 && matched % config.dropEvery == 0L
      if shouldDrop then dropped = Math.addExact(dropped, 1L)
      val transferMillis =
        if config.bandwidthBytesPerSecond == 0L || call.payload.isEmpty then 0L
        else Math.max(1L, Math.ceil(call.payload.size.toDouble * 1000d / config.bandwidthBytesPerSecond).toLong)
      val delayMillis = Math.addExact(config.latencyMillis, transferMillis)
      if delayMillis > 0L && !shouldDrop then delayed = Math.addExact(delayed, 1L)
      val (waitForCompletion, releaseAfterCall) =
        if !config.reorderPairs || shouldDrop then None -> None
        else pending match
          case None =>
            val latch = CountDownLatch(1)
            pending = Some(latch)
            Some(latch -> config.reorderTimeoutMillis) -> None
          case Some(latch) =>
            pending = None
            reordered = Math.addExact(reordered, 1L)
            None -> Some(latch)
      Some(ImpairmentEffect(shouldDrop, delayMillis, waitForCompletion, releaseAfterCall))

  def heal(): Unit =
    pending.foreach(_.countDown())
    pending = None

  def snapshot: NetworkImpairmentSnapshot =
    NetworkImpairmentSnapshot(matched, dropped, delayed, reordered, pending.size)

/** Thread-safe deterministic link control used by the cluster fault-qualification suites. */
final class NetworkFaultController(maxRecordedCalls: Int = 10000):
  require(maxRecordedCalls >= 0, "recorded call limit must be non-negative")
  private val releasesAfterCall = ThreadLocal.withInitial[Vector[CountDownLatch]](() => Vector.empty)
  private var blocked = Set.empty[FaultSelector]
  private var observed = Vector.empty[PeerCall]
  private var armedFaults = Vector.empty[ArmedFault]
  private var pauses = Vector.empty[PeerPause]
  private var impairments = Vector.empty[ActiveNetworkImpairment]
  @volatile private var replyObserver: Option[(PeerCall, Array[Byte]) => Unit] = None

  /** Observe or pause a completed RPC after its connection lock has been released. */
  def observeReplies(observer: (PeerCall, Array[Byte]) => Unit): Unit =
    replyObserver = Some(observer)

  def block(selector: FaultSelector): Unit = synchronized {
    blocked += selector
  }

  def unblock(selector: FaultSelector): Unit = synchronized {
    blocked -= selector
  }

  def partition(first: Set[Int], second: Set[Int]): Unit = synchronized {
    for
      source <- first
      target <- second
    do
      blocked += FaultSelector(source, target)
      blocked += FaultSelector(target, source)
  }

  def arm(fault: ArmedFault): Unit = synchronized {
    armedFaults :+= fault
  }

  def pause(value: PeerPause): Unit = synchronized {
    pauses :+= value
  }

  def impair(value: NetworkImpairment): Unit = synchronized {
    impairments :+= new ActiveNetworkImpairment(value)
  }

  def impairmentSnapshots: Vector[NetworkImpairmentSnapshot] = synchronized {
    impairments.map(_.snapshot)
  }

  def resume(selector: FaultSelector): Unit = synchronized {
    pauses.filter(_.selector == selector).foreach(_.release.countDown())
    pauses = pauses.filterNot(_.selector == selector)
  }

  def heal(): Unit = synchronized {
    blocked = Set.empty
    armedFaults = Vector.empty
    pauses.foreach(_.release.countDown())
    pauses = Vector.empty
    impairments.foreach(_.heal())
    impairments = Vector.empty
    replyObserver = None
  }

  def calls: Vector[PeerCall] = synchronized(observed)

  private[fault] def afterCall(call: PeerCall, response: ByteCursor): ByteCursor =
    val releases = releasesAfterCall.get()
    releasesAfterCall.remove()
    releases.foreach(_.countDown())
    replyObserver match
      case None => response
      case Some(observer) =>
        val bytes = response.readBytes(response.remaining)
        observer(call, bytes)
        ByteCursor(bytes)

  private[fault] def beforeCall(call: PeerCall): Unit =
    val (pause, effects) = synchronized {
      if maxRecordedCalls > 0 then observed = (observed :+ call).takeRight(maxRecordedCalls)
      if blocked.exists(_.matches(call)) || armedFaults.exists(_.evaluate(call)) then
        throw SocketTimeoutException(
          s"injected peer partition ${call.sourceId}->${call.targetId} api=${call.apiKey}"
        )
      val effects = impairments.flatMap(_.effect(call))
      if effects.exists(_.drop) then
        throw SocketTimeoutException(
          s"injected peer loss ${call.sourceId}->${call.targetId} api=${call.apiKey}"
        )
      pauses.find(_.selector.matches(call)) -> effects
    }
    pause.foreach { value =>
      value.entered.countDown()
      if !value.release.await(value.timeoutMillis, TimeUnit.MILLISECONDS) then
        throw SocketTimeoutException(
          s"injected peer pause timed out ${call.sourceId}->${call.targetId} api=${call.apiKey}"
        )
    }
    val releases = effects.flatMap(_.releaseAfterCall)
    if releases.nonEmpty then releasesAfterCall.set(releases)
    effects.flatMap(_.waitForCompletion).foreach { (latch, timeoutMillis) =>
      if !latch.await(timeoutMillis, TimeUnit.MILLISECONDS) then
        throw SocketTimeoutException(
          s"injected peer reorder timed out ${call.sourceId}->${call.targetId} api=${call.apiKey}"
        )
    }
    val delayMillis = effects.map(_.delayMillis).maxOption.getOrElse(0L)
    if delayMillis > 0L then Thread.sleep(delayMillis)
