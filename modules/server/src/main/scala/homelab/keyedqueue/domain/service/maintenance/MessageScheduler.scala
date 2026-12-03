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
 * Every call to the store is measured as `MessageScheduler.move`: how many passes run, how long each takes, and
 * how many fail. What a pass moved is not recorded: `Monitor` counts and times operations and nothing finer, on
 * purpose (`docs/research/tick-driven-mover.md`, "Metrics").
 *
 * See `docs/research/tick-driven-mover.md`.
 *
 * @param monitor what each call to the store is counted and timed against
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
  def run: UIO[Nothing] =
    pass.forever

  /**
   * Wait for a tick, then move.
   *
   * @return noop, once the move and the request for the next tick are made
   */
  private def pass: UIO[Unit] =
    timer.await *> move

  /**
   * One call to the store, and what follows from its answer.
   *
   * @return noop; a failure is recorded by the measurement and the loop continues, because a store that is
   *         briefly unavailable is not a reason to stop delivering for ever (the next backstop retries)
   */
  private def move: UIO[Unit] =
    monitor
      .measure("MessageScheduler.move"):
        store.moveDue(config.limit)
      .flatMap(moved)
      .ignore

  /**
   * Either move again at once or ask the timer for the next due time.
   *
   * A full call means more may be due right now, so it is repeated without waiting for a tick, as the watchdog
   * repeats a full sweep; going through the timer would cost a floor. `handled > 0` keeps a
   * non-positive limit from turning an empty call into an immediate one, for ever.
   *
   * @param result what the store moved
   * @return noop
   */
  private def moved(result: QueueStore.Moved): UIO[Unit] =
    val handled = result.moved + result.discarded
    if result.full && handled > 0 then move else next(result)

  /**
   * Ask the timer for a tick when the next scheduled message falls due.
   *
   * @param result what the store reported, including when the next entry is due
   * @return noop; nothing is asked when nothing is scheduled, and the backstop fires regardless
   */
  private def next(result: QueueStore.Moved): UIO[Unit] =
    result.nextDueIn match
      case Some(in) => timer.triggerIn(in)
      case None     => ZIO.unit


object MessageScheduler:

  /**
   * The slice of configuration the scheduler needs.
   *
   * @param limit the most entries one call moves per part of the store
   */
  final case class Config(limit: Int)
