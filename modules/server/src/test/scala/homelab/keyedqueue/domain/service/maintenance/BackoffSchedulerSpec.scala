package homelab.keyedqueue.domain.service.maintenance


import homelab.common.error.ApplicationError
import homelab.common.monitor.Monitor
import homelab.keyedqueue.domain.service.persistence.QueueStore
import homelab.keyedqueue.domain.service.usecase.queue.InMemoryQueueStore
import zio.*
import zio.test.*

import java.time.Instant


/**
 * The backoff scheduler over an in-memory store whose answers a test queues up, and a real timer on the `TestClock`:
 * when it releases, and what it asks the timer for afterwards. Its shape is the message scheduler's.
 */
object BackoffSchedulerSpec extends ZIOSpecDefault:
  import Support.*

  def spec = suite("BackoffScheduler")(
    test("it releases once as soon as it starts, on the timer's boot tick") {
      for
        store <- InMemoryQueueStore.make
        _     <- releasing(store)
        _     <- releasedTimes(store, 1)
      yield assertCompletes
    },
    test("it asks the timer for a tick when the store says the next backoff ends") {
      for
        store <- InMemoryQueueStore.make
        _     <- store.releasesWith(Right(QueueStore.Released(0, full = false, nextDueAt = Some(Instant.EPOCH.plusSeconds(10)))))
        _     <- releasing(store)
        _     <- releasedTimes(store, 1)
        _     <- TestClock.adjust(9.seconds)
        early <- store.released
        _     <- TestClock.adjust(1.second)
        _     <- releasedTimes(store, 2)
      yield assertTrue(early == 1)
    },
    test("a full call is repeated at once, without waiting for a tick") {
      for
        store <- InMemoryQueueStore.make
        _     <- store.releasesWith(Right(QueueStore.Released(100, full = true, nextDueAt = None)))
        _     <- store.releasesWith(Right(QueueStore.Released(1, full = false, nextDueAt = None)))
        _     <- releasing(store)
        _     <- releasedTimes(store, 2)
      yield assertCompletes
    },
    test("a failed call is logged, and the backstop's tick tries again") {
      for
        store <- InMemoryQueueStore.make
        _     <- store.releasesWith(Left(Unreachable))
        _     <- releasing(store)
        _     <- releasedTimes(store, 1)
        _     <- TestClock.adjust(backstop)
        _     <- releasedTimes(store, 2)
      yield assertCompletes
    },
  ) @@ TestAspect.timeout(30.seconds)

  private object Support {

    /** The timer's backstop in these tests, long enough that only a test that waits for it sees it fire. */
    val backstop: Duration = 1.minute

    /** A store failure, as an adapter would report one. */
    case object Unreachable extends ApplicationError.AdapterError:
      override def message: String = "unreachable"

    /**
     * Start a timer and a backoff scheduler over the store.
     *
     * @param store the store the scheduler releases in
     * @return noop once both are forked
     */
    def releasing(store: InMemoryQueueStore): UIO[Unit] =
      for
        timer    <- Timer.make(Timer.Config(Duration.Zero, Duration.Zero, backstop))
        scheduler = BackoffScheduler(Monitor.Noop, store, timer, BackoffScheduler.Config(limit = 100))
        _        <- timer.run.fork
        _        <- scheduler.run.fork
      yield ()

    /**
     * Wait until the store has been asked to release at least `count` times, or fail.
     *
     * @param store the store
     * @param count how many releases to wait for
     * @return noop once that many were asked for; fails, naming the shortfall, when they were not within the
     *         patience
     */
    def releasedTimes(store: InMemoryQueueStore, count: Int): IO[String, Unit] =
      for
        reached  <- Live.live(releasedAtLeast(store, count).timeout(MaintenanceSpecSupport.patience))
        released <- store.released
        _        <- ZIO.fail(s"expected $count releases, saw $released").unless(reached.isDefined)
      yield ()

    /**
     * Look at the count, and look again after a yield while it is short.
     *
     * Unbounded on its own: [[releasedTimes]] bounds it with the patience.
     *
     * @param store the store
     * @param count how many releases to wait for
     * @return noop once that many were asked for
     */
    def releasedAtLeast(store: InMemoryQueueStore, count: Int): UIO[Unit] =
      for
        released <- store.released
        _        <- (ZIO.yieldNow *> releasedAtLeast(store, count)).unless(released >= count)
      yield ()
  }
