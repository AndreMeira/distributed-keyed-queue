package homelab.keyedqueue.domain.service.usecase


import homelab.common.error.ApplicationError
import homelab.keyedqueue.domain.service.persistence.LockStore
import homelab.keyedqueue.domain.service.maintenance.{ Timers, Watchdog }
import homelab.keyedqueue.domain.service.persistence.QueueStore
import homelab.keyedqueue.domain.service.readiness.{ LockReadiness, QueueReadiness }
import homelab.keyedqueue.domain.service.usecase.lock.*
import homelab.keyedqueue.domain.service.usecase.queue.*
import homelab.keyedqueue.domain.service.validation.{ LockInputValidation, QueueInputValidation }
import zio.ZLayer


/**
 * Wiring for the synchronous use cases.
 *
 * Everything it needs is a port or a domain value, so this layer says exactly what the domain depends on:
 * somewhere to keep the queue, something that repairs abandoned work, and the parse that turns a request
 * into something the store accepts. The service's limits are not among them any more — they belong to the
 * parse, which is what enforces them. No adapter appears here, which is the property worth keeping.
 */
object Module:

  /** The DKQ use cases */
  type Provided = QueueUseCases & LockUseCases

  /** What use cases need to be built */
  type Required =
    QueueStore & Watchdog & Timers & QueueInputValidation & QueueReadiness & LockStore & LockInputValidation & LockReadiness

  /**
   * The queue and lock use cases, as one layer.
   *
   * @return the layer
   */
  lazy val layer: ZLayer[Required, ApplicationError, Provided] =
    queueUseCases ++ lockUseCases

  /**
   * The five use cases, as one dependency for whatever adapter serves them.
   *
   * @return the layer
   */
  lazy val queueUseCases: ZLayer[QueueStore & Watchdog & Timers & QueueInputValidation & QueueReadiness, Nothing, QueueUseCases] =
    ZLayer.fromFunction: (store: QueueStore, watchdog: Watchdog, timers: Timers, validation: QueueInputValidation, readiness: QueueReadiness) =>
      QueueUseCases(
        enqueue = EnqueueUseCase(store, watchdog, validation),
        dequeue = DequeueUseCase(store, watchdog, validation, readiness),
        settle = SettleUseCase(store, validation, timers.backoffs),
        heartbeat = HeartbeatUseCase(store),
        schedule = QueueScheduleUseCase(store, watchdog, validation, timers.schedules),
      )

  /**
   * The three lock use cases, as one dependency for the lock's gRPC surface.
   *
   * @return the layer
   */
  lazy val lockUseCases: ZLayer[LockStore & LockInputValidation & LockReadiness, Nothing, LockUseCases] =
    ZLayer.fromFunction: (store: LockStore, validation: LockInputValidation, readiness: LockReadiness) =>
      LockUseCases(
        acquire = LockAcquireUseCase(store, validation, readiness),
        tryAcquire = LockTryAcquireUseCase(store, validation),
        release = LockReleaseUseCase(store, validation),
        refresh = LockRefreshUseCase(store, validation),
      )
