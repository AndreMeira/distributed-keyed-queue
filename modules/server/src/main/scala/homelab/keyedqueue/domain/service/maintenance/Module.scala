package homelab.keyedqueue.domain.service.maintenance


import homelab.common.monitor.Monitor
import homelab.keyedqueue.domain.service.persistence.LockStore
import homelab.keyedqueue.domain.service.persistence.QueueStore
import zio.*


/** Wiring for maintenance. */
object Module:

  /** The repair loops, and the two schedulers with their timers, built and ready for [[init]] to start. */
  type Provided = Watchdog & LockCleanup & Timers & MessageScheduler & BackoffScheduler

  /** The intervals they run on, and the stores they work on. */
  type Required =
    Watchdog.Config & LockCleanup.Config & Timers.Config & MessageScheduler.Config & BackoffScheduler.Config & Monitor & QueueStore & LockStore

  /**
   * Start the repair loops, the two timers and the two schedulers, for the life of the caller's scope.
   *
   * Until this has run, nothing reclaims an abandoned claim, removes a lock hold left by a dead holder, moves a
   * scheduled message that has fallen due, or releases a key whose backoff has ended.
   *
   * @return noop once every loop is running
   */
  def init: ZIO[Watchdog & LockCleanup & Timers & MessageScheduler & BackoffScheduler & Scope, Nothing, Unit] =
    for
      watchdog  <- ZIO.service[Watchdog]
      cleanup   <- ZIO.service[LockCleanup]
      timers    <- ZIO.service[Timers]
      schedules <- ZIO.service[MessageScheduler]
      backoffs  <- ZIO.service[BackoffScheduler]
      _         <- watchdog.run.forkScoped.interruptible
      _         <- cleanup.run.forkScoped.interruptible
      _         <- timers.schedules.run.forkScoped.interruptible
      _         <- timers.backoffs.run.forkScoped.interruptible
      _         <- schedules.run.forkScoped.interruptible
      _         <- backoffs.run.forkScoped.interruptible
    yield ()

  /**
   * Every loop, as one layer.
   *
   * @return the layer
   */
  lazy val layer: ZLayer[Required, Nothing, Provided] =
    watchdog ++ lockCleanup ++ (timers >+> (messageScheduler ++ backoffScheduler))

  /**
   * The two timers, one per scheduler, built but not firing.
   *
   * @return the layer
   */
  lazy val timers: ZLayer[Timers.Config, Nothing, Timers] = ZLayer:
    for
      config    <- ZIO.service[Timers.Config]
      schedules <- Timer.make(config.schedules)
      backoffs  <- Timer.make(config.backoffs)
    yield Timers(schedules, backoffs)

  /**
   * The message scheduler, on the schedule timer, built but not running.
   *
   * @return the layer
   */
  lazy val messageScheduler: ZLayer[Monitor & QueueStore & Timers & MessageScheduler.Config, Nothing, MessageScheduler] =
    ZLayer.fromFunction: (monitor: Monitor, store: QueueStore, timers: Timers, config: MessageScheduler.Config) =>
      MessageScheduler(monitor, store, timers.schedules, config)

  /**
   * The backoff scheduler, on the backoff timer, built but not running.
   *
   * @return the layer
   */
  lazy val backoffScheduler: ZLayer[Monitor & QueueStore & Timers & BackoffScheduler.Config, Nothing, BackoffScheduler] =
    ZLayer.fromFunction: (monitor: Monitor, store: QueueStore, timers: Timers, config: BackoffScheduler.Config) =>
      BackoffScheduler(monitor, store, timers.backoffs, config)

  /**
   * The watchdog, built but not running.
   *
   * @return the layer
   */
  lazy val watchdog: ZLayer[QueueStore & Watchdog.Config, Nothing, Watchdog] = ZLayer:
    for
      store    <- ZIO.service[QueueStore]
      config   <- ZIO.service[Watchdog.Config]
      watchdog <- Watchdog.make(store, config)
    yield watchdog

  /**
   * The lock hygiene loop, built but not running.
   *
   * @return the layer
   */
  lazy val lockCleanup: ZLayer[LockStore & LockCleanup.Config, Nothing, LockCleanup] = ZLayer:
    for
      store  <- ZIO.service[LockStore]
      config <- ZIO.service[LockCleanup.Config]
    yield LockCleanup(store, config)
