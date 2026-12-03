package homelab.keyedqueue.domain.service.maintenance

/**
 * The two timers of an instance, one per kind of due work, as one dependency.
 *
 * Bundled because two [[Timer]]s cannot sit in the environment under the same type: each scheduler is woken by its
 * own, and each use case that creates due work asks the matching one. Holds no logic, like
 * [[homelab.keyedqueue.domain.service.usecase.lock.LockUseCases]].
 *
 * @param schedules wakes the [[MessageScheduler]]; asked by the schedule use case
 * @param backoffs wakes the [[BackoffScheduler]]; asked by the settle use case when a nack sets a backoff
 */
final case class Timers(schedules: Timer, backoffs: Timer)


object Timers:

  /**
   * How each timer fires.
   *
   * @param schedules the schedule timer's floor, slack and backstop
   * @param backoffs the backoff timer's floor, slack and backstop
   */
  final case class Config(schedules: Timer.Config, backoffs: Timer.Config)
