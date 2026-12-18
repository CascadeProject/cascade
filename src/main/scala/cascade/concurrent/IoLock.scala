package cascade.concurrent

import java.util.concurrent.TimeUnit
import java.util.concurrent.locks.ReentrantLock

/** Serialize operations that can park for network I/O without pinning a Java 21 carrier. */
private[cascade] final class IoLock:
  private val lock = ReentrantLock()
  private val changed = lock.newCondition()

  inline def exclusive[A](inline operation: A): A =
    lock.lock()
    try operation
    finally lock.unlock()

  def awaitChange(): Unit = changed.await()

  def awaitChange(millis: Long): Unit = changed.await(millis, TimeUnit.MILLISECONDS): Unit

  def signalChange(): Unit = changed.signalAll()
