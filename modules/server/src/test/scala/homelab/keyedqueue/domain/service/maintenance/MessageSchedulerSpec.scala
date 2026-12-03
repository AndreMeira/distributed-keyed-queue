package homelab.keyedqueue.domain.service.maintenance


import homelab.common.error.ApplicationError
import homelab.common.monitor.Monitor
import homelab.keyedqueue.domain.service.persistence.QueueStore
import homelab.keyedqueue.domain.service.usecase.queue.InMemoryQueueStore
import zio.*
import zio.test.*

import java.time.Instant


/**
 * The message scheduler over an in-memory store whose answers a test queues up, and a real timer on the
 * `TestClock`: when it moves, and what it asks the timer for afterwards.
 */
object MessageSchedulerSpec extends ZIOSpecDefault:
  import Support.*

  def spec = suite("MessageScheduler")(
    test("it moves once as soon as it starts, on the timer's boot tick") {
      for
        store <- started
        _     <- movedTimes(store, 1)
      yield assertCompletes
    },
    test("it asks the timer for a tick when the store says the next message falls due") {
      for
        store <- InMemoryQueueStore.make
        _     <- store.movesWith(Right(QueueStore.Moved(0, 0, full = false, nextDueAt = Some(Instant.EPOCH.plusSeconds(10)))))
        _     <- moving(store)
        _     <- movedTimes(store, 1)
        _     <- TestClock.adjust(9.seconds)
        early <- store.moved
        _     <- TestClock.adjust(1.second)
        _     <- movedTimes(store, 2)
      yield assertTrue(early == 1)
    },
    test("a full call is repeated at once, without waiting for a tick") {
      for
        store <- InMemoryQueueStore.make
        _     <- store.movesWith(Right(QueueStore.Moved(100, 0, full = true, nextDueAt = None)))
        _     <- store.movesWith(Right(QueueStore.Moved(1, 0, full = false, nextDueAt = None)))
        _     <- moving(store)
        _     <- movedTimes(store, 2)
      yield assertCompletes
    },
    test("a failed call is logged, and the backstop's tick tries again") {
      for
        store <- InMemoryQueueStore.make
        _     <- store.movesWith(Left(Unreachable))
        _     <- moving(store)
        _     <- movedTimes(store, 1)
        _     <- TestClock.adjust(backstop)
        _     <- movedTimes(store, 2)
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
     * A scheduler and its timer running over a fresh store with nothing queued up.
     *
     * @return the store
     */
    def started: UIO[InMemoryQueueStore] =
      InMemoryQueueStore.make.tap(moving)

    /**
     * Start a timer and a scheduler over the store.
     *
     * @param store the store the scheduler moves in
     * @return noop once both are forked
     */
    def moving(store: InMemoryQueueStore): UIO[Unit] =
      for
        timer    <- Timer.make(Timer.Config(Duration.Zero, Duration.Zero, backstop))
        scheduler = MessageScheduler(Monitor.Noop, store, timer, MessageScheduler.Config(limit = 100))
        _        <- timer.run.fork
        _        <- scheduler.run.fork
      yield ()

    /**
     * Wait until the store has been asked to move at least `count` times, or fail.
     *
     * @param store the store
     * @param count how many moves to wait for
     * @return noop once that many were asked for; fails, naming the shortfall, when they were not within the
     *         patience
     */
    def movedTimes(store: InMemoryQueueStore, count: Int): IO[String, Unit] =
      for
        reached <- Live.live(movedAtLeast(store, count).timeout(MaintenanceSpecSupport.patience))
        moved   <- store.moved
        _       <- ZIO.fail(s"expected $count moves, saw $moved").unless(reached.isDefined)
      yield ()

    /**
     * Look at the count, and look again after a yield while it is short.
     *
     * Unbounded on its own: [[movedTimes]] bounds it with the patience.
     *
     * @param store the store
     * @param count how many moves to wait for
     * @return noop once that many were asked for
     */
    def movedAtLeast(store: InMemoryQueueStore, count: Int): UIO[Unit] =
      for
        moved <- store.moved
        _     <- (ZIO.yieldNow *> movedAtLeast(store, count)).unless(moved >= count)
      yield ()
  }
