package homelab.keyedqueue.domain.service.maintenance


import homelab.common.monitor.Monitor
import homelab.keyedqueue.domain.service.persistence.QueueStore
import zio.*


/**
 * The loop that appends scheduled messages to their key's line once they fall due.
 *
 * Woken by the [[Timer]]: on every tick it asks the store to move what is due, then asks the timer for a tick
 * at the next due time the store reports. Runs on every instance without coordination, as the watchdog does: a
 * move is idempotent, so one instance moves an entry and the others find it gone, and no instance's death stops
 * scheduled messages from arriving (the others' backstops move them, late).
 *
 * Every move is measured as `MessageScheduler.move`, its repeats included: how many run and how long each takes. A
 * failed call is recorded by the store's own trace. What a move moved is not recorded
 * (`docs/research/tick-driven-mover.md`, "Metrics").
 *
 * See `docs/research/tick-driven-mover.md`.
 *
 * @param monitor what each move is counted and timed against
 * @param store where scheduled messages wait
 * @param timer what wakes it, and what it asks for the next wake-up
 * @param config how much one call may move
 */
final class MessageScheduler(monitor: Monitor, store: QueueStore, timer: Timer, config: MessageScheduler.Config):

  /**
   * Move due messages on every tick, for ever.
   *
   * @return never completes
   */
  def run: UIO[Nothing] = (timer.await *> move).forever

  /**
   * Move what is due: one call to the store, repeated at once while a call comes back full, then a request for a
   * tick at the next due time.
   *
   * @return noop; a failed call ends the move, the loop continues, and the next backstop retries
   */
  private def move: UIO[Unit] =
    monitor.measure("MessageScheduler.move"):
      store.moveDue(config.limit)
        .repeatWhile(continueMoving)
        .flatMap(scheduleNext)
        .ignore

  /**
   * Whether to move again at once.
   *
   * A full call means more may be due right now, as a full sweep does for the watchdog. `moved + discarded > 0` keeps
   * a non-positive limit from turning an empty call into an immediate one, for ever.
   *
   * @param result what the store moved
   * @return true when the call came back full and moved or discarded something, so another call follows at once
   */
  private def continueMoving(result: QueueStore.Moved): Boolean =
    result.full && result.moved + result.discarded > 0

  /**
   * Ask the timer for a tick when the next scheduled message falls due.
   *
   * @param result what the store reported, including when the next entry is due
   * @return noop; nothing is asked when nothing is scheduled, and the backstop fires regardless
   */
  private def scheduleNext(result: QueueStore.Moved): UIO[Unit] =
    result.nextDueAt match
      case Some(at) => timer.triggerAt(at)
      case None     => ZIO.unit


object MessageScheduler:

  /**
   * The slice of configuration the scheduler needs.
   *
   * @param limit the most entries one call moves per part of the store
   */
  final case class Config(limit: Int)
