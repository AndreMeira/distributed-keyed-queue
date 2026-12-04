package homelab.keyedqueue.infrastructure.configuration


import homelab.keyedqueue.domain.service.maintenance.{ BackoffScheduler, LockCleanup, MessageScheduler, Timer, Timers, Watchdog }
import homelab.keyedqueue.domain.service.validation.{ LockInputValidation, QueueInputValidation }
import zio.ZLayer


/**
 * Wiring for configuration.
 *
 * Several layers rather than one, because the domain must not see [[QueueConfig]]: this is where a file full
 * of infrastructure settings is narrowed to the handful of rules each domain service actually needs.
 */
object Module:

  /** Every slice of the configuration the modules downstream read. */
  type Provided = QueueInputValidation.Config & LockInputValidation.Config & Watchdog.Config & LockCleanup.Config & Timers.Config &
    MessageScheduler.Config & BackoffScheduler.Config

  /** The configuration itself, which the composition root supplies. */
  type Required = QueueConfig

  /**
   * Every slice, as one layer.
   *
   * @return the layer
   */
  lazy val layer: ZLayer[Required, Nothing, Provided] =
    validation ++ lockValidation ++ watchdog ++ lockCleanup ++ timers ++ messageScheduler ++ backoffScheduler

  /**
   * The slice of it the parse is allowed to know.
   *
   * @return the layer
   */
  lazy val validation: ZLayer[QueueConfig, Nothing, QueueInputValidation.Config] =
    ZLayer.fromFunction((config: QueueConfig) =>
      QueueInputValidation.Config(config.maxWait, config.maxBatchLimit, config.maxScheduleAhead, config.maxRetryAfter)
    )

  /**
   * The lock validator's limit, read from the same config the queue's `max_wait` comes from — one ceiling
   * for how long any call is allowed to wait.
   *
   * @return the layer
   */
  lazy val lockValidation: ZLayer[QueueConfig, Nothing, LockInputValidation.Config] =
    ZLayer.fromFunction((config: QueueConfig) => LockInputValidation.Config(config.maxWait, config.lockMaxTtl))

  /**
   * The slice of it the repair loop is allowed to know.
   *
   * @return the layer
   */
  lazy val watchdog: ZLayer[QueueConfig, Nothing, Watchdog.Config] =
    ZLayer.fromFunction((config: QueueConfig) => Watchdog.Config(config.sweepInterval, config.sweepLimit))

  /**
   * The lock hygiene loop's slice: its own cadence and grace, the sweep's batch bound.
   *
   * @return the layer
   */
  lazy val lockCleanup: ZLayer[QueueConfig, Nothing, LockCleanup.Config] =
    ZLayer.fromFunction((config: QueueConfig) => LockCleanup.Config(config.lockTrimInterval, config.lockTrimGrace, config.sweepLimit))

  /**
   * The two timers' slices: each one's floor, slack and backstop.
   *
   * @return the layer
   */
  lazy val timers: ZLayer[QueueConfig, Nothing, Timers.Config] =
    ZLayer.fromFunction((config: QueueConfig) =>
      Timers.Config(
        schedules = Timer.Config(config.scheduleFloor, config.scheduleSlack, config.scheduleBackstop),
        backoffs = Timer.Config(config.backoffFloor, config.backoffSlack, config.backoffBackstop),
      )
    )

  /**
   * The backoff scheduler's slice: how much one call releases.
   *
   * @return the layer
   */
  lazy val backoffScheduler: ZLayer[QueueConfig, Nothing, BackoffScheduler.Config] =
    ZLayer.fromFunction((config: QueueConfig) => BackoffScheduler.Config(config.backoffLimit))

  /**
   * The message scheduler's slice: how much one call moves.
   *
   * @return the layer
   */
  lazy val messageScheduler: ZLayer[QueueConfig, Nothing, MessageScheduler.Config] =
    ZLayer.fromFunction((config: QueueConfig) => MessageScheduler.Config(config.scheduleLimit))
