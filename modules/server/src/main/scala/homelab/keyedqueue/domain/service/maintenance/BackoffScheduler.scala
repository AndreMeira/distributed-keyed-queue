package homelab.keyedqueue.domain.service.maintenance


import homelab.common.monitor.Monitor
import homelab.keyedqueue.domain.service.persistence.QueueStore
import zio.*


/**
 * The loop that makes a held-back key claimable again once its backoff has ended.
 *
 * A nack's wait holds back its key (C6). Woken by its own [[Timer]]: on every tick it asks the store to release
 * what has ended, then asks the timer for a tick when the next backoff ends. Runs on every instance without
 * coordination, as the [[MessageScheduler]] does, and with the same shape: a release is idempotent, a full call is
 * repeated at once, and a failed call is retried by the backstop.
 *
 * Every release is measured as `BackoffScheduler.release`, its repeats included. A failed call is recorded by the
 * store's own trace; what a release released is not recorded.
 *
 * See `docs/research/tick-driven-mover.md`.
 *
 * @param monitor what each release is counted and timed against
 * @param store where held-back keys wait
 * @param timer what wakes it, and what it asks for the next wake-up
 * @param config how much one call may release
 */
final class BackoffScheduler(monitor: Monitor, store: QueueStore, timer: Timer, config: BackoffScheduler.Config):

  /**
   * Release ended backoffs on every tick, for ever.
   *
   * @return never completes
   */
  def run: UIO[Nothing] = (timer.await *> release).forever

  /**
   * Release what has ended: one call to the store, repeated at once while a call comes back full, then a request
   * for a tick when the next backoff ends.
   *
   * @return noop; a failed call ends the release, the loop continues, and the next backstop retries
   */
  private def release: UIO[Unit] =
    monitor.measure("BackoffScheduler.release"):
      store.releaseDue(config.limit)
        .repeatWhile(continueReleasing)
        .flatMap(scheduleNext)
        .ignore

  /**
   * Whether to release again at once.
   *
   * A full call means more may have ended right now. `released > 0` keeps a non-positive limit from turning an
   * empty call into an immediate one, for ever.
   *
   * @param result what the store released
   * @return true when the call came back full and released something, so another call follows at once
   */
  private def continueReleasing(result: QueueStore.Released): Boolean =
    result.full && result.released > 0

  /**
   * Ask the timer for a tick when the next backoff ends.
   *
   * @param result what the store reported, including when the next backoff ends
   * @return noop; nothing is asked when no backoff is pending, and the backstop fires regardless
   */
  private def scheduleNext(result: QueueStore.Released): UIO[Unit] =
    result.nextDueIn match
      case Some(in) => timer.triggerIn(in)
      case None     => ZIO.unit


object BackoffScheduler:

  /**
   * The slice of configuration the backoff scheduler needs.
   *
   * @param limit the most backoffs one call releases per part of the store
   */
  final case class Config(limit: Int)
