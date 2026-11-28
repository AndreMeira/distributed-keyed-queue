package homelab.keyedqueue.domain.service.usecase.queue


import homelab.keyedqueue.domain.model.queue.{ Claim, Settlement }
import homelab.keyedqueue.domain.model.queue.Settlement.Verdict
import homelab.keyedqueue.domain.request.queue.SettleRequest
import homelab.keyedqueue.domain.request.queue.SettleRequest.MessageOutcome
import homelab.keyedqueue.domain.service.maintenance.{ DueTimer, MaintenanceSpecSupport }
import homelab.keyedqueue.domain.service.validation.QueueInputValidation
import homelab.keyedqueue.domain.types.*
import zio.*
import zio.test.*


/**
 * Settling, as far as backoffs go: a settle that asks for a backoff asks the backoff timer for a tick when it ends,
 * so the key is released on time. Over the in-memory store and a real timer on the `TestClock`.
 */
object SettleUseCaseSpec extends ZIOSpecDefault:
  import Support.*

  def spec = suite("SettleUseCase")(
    test("a nack with a backoff asks the timer for a tick when the backoff ends") {
      for
        fixture <- setUp
        _       <- fixture.timer.run.fork
        boot    <- fixture.timer.await.fork
        _       <- MaintenanceSpecSupport.done(boot, "the boot tick")
        _       <- fixture.settle(nack(5.seconds))
        tick    <- fixture.timer.await.fork
        _       <- TestClock.adjust(4.seconds)
        early   <- tick.poll
        _       <- TestClock.adjust(1.second)
        _       <- MaintenanceSpecSupport.done(tick, "the tick when the backoff ends")
      yield assertTrue(early.isEmpty)
    },
    test("the tick is asked for the backoff less the store's reply time, so a slow reply does not make it late") {
      // The store records, then takes 500 ms to answer: the backoff started when it recorded, so the tick must come
      // 5 s after the call, not 5 s after the reply.
      for
        fixture <- setUp
        _       <- fixture.timer.run.fork
        boot    <- fixture.timer.await.fork
        _       <- MaintenanceSpecSupport.done(boot, "the boot tick")
        release <- Promise.make[Nothing, Unit]
        _       <- fixture.store.holdWritesUntil(release)
        call    <- fixture.settle(nack(5.seconds)).fork
        _       <- settledWithin(fixture.store, MaintenanceSpecSupport.patience)
        _       <- TestClock.adjust(500.millis)
        _       <- release.succeed(())
        _       <- MaintenanceSpecSupport.done(call, "the settle")
        tick    <- fixture.timer.await.fork
        _       <- TestClock.adjust(4500.millis)
        _       <- MaintenanceSpecSupport.done(tick, "the tick at 5 s from the call")
      yield assertCompletes
    },
    test("a settle cancelled after the store recorded its backoff still asks for the tick") {
      // The store holds the call open just after writing: a cancellation then lands between the write and the tick
      // request. Split there, the key would wait for the 1 h backstop while this instance is healthy.
      for
        fixture <- setUp
        _       <- fixture.timer.run.fork
        boot    <- fixture.timer.await.fork
        _       <- MaintenanceSpecSupport.done(boot, "the boot tick")
        release <- Promise.make[Nothing, Unit]
        _       <- fixture.store.holdWritesUntil(release)
        call    <- fixture.settle(nack(5.seconds)).fork
        _       <- settledWithin(fixture.store, MaintenanceSpecSupport.patience)
        cancel  <- call.interrupt.fork
        _       <- release.succeed(())
        _       <- MaintenanceSpecSupport.done(cancel, "the cancellation")
        tick    <- fixture.timer.await.fork
        _       <- TestClock.adjust(5.seconds)
        _       <- MaintenanceSpecSupport.done(tick, "the tick for the recorded backoff")
      yield assertCompletes
    },
    test("a settle with no backoff asks for no tick") {
      for
        fixture <- setUp
        _       <- fixture.timer.run.fork
        boot    <- fixture.timer.await.fork
        _       <- MaintenanceSpecSupport.done(boot, "the boot tick")
        _       <- fixture.settle(nack(Duration.Zero))
        tick    <- fixture.timer.await.fork
        _       <- TestClock.adjust(1.minute)
        none    <- tick.poll
        _       <- tick.interrupt
        applied <- fixture.store.settled
      yield assertTrue(none.isEmpty, applied.size == 1)
    },
  ) @@ TestAspect.timeout(30.seconds)

  private object Support {

    /**
     * The use case, with the store it settles in and the timer it asks.
     *
     * @param settle the use case
     * @param store what it settles in
     * @param timer what it asks for a tick
     */
    final case class Fixture(settle: SettleUseCase, store: InMemoryQueueStore, timer: DueTimer)

    /**
     * A fresh use case over a fresh store, with a timer that is built but not firing; its backstop is an hour, so
     * only a requested tick comes within a test.
     *
     * @return the fixture
     */
    def setUp: UIO[Fixture] =
      for
        store <- InMemoryQueueStore.make
        timer <- DueTimer.make(DueTimer.Config(Duration.Zero, Duration.Zero, 1.hour))
        settle = SettleUseCase(store, QueueInputValidation(UseCaseSpecSupport.limits), timer)
      yield Fixture(settle, store, timer)

    /**
     * Wait until the store has recorded a settlement, or fail.
     *
     * @param store the store
     * @param patience how long, on the live clock, the wait lasts before it gives up
     * @return noop once a settlement is recorded; fails when none is within the patience
     */
    def settledWithin(store: InMemoryQueueStore, patience: Duration): IO[String, Unit] =
      Live.live(untilSettled(store).timeout(patience)).someOrFail("the settle was not recorded")

    /**
     * Look at the store, and look again after a yield while it holds no settlement.
     *
     * Unbounded on its own: [[settledWithin]] bounds it with the patience.
     *
     * @param store the store
     * @return noop once a settlement is recorded
     */
    def untilSettled(store: InMemoryQueueStore): UIO[Unit] =
      for
        recorded <- store.settled
        _        <- (ZIO.yieldNow *> untilSettled(store)).unless(recorded.nonEmpty)
      yield ()

    /**
     * A settle that reports one message failed, with a backoff.
     *
     * @param retryAfter how long the key should wait; zero for none
     * @return the request
     */
    def nack(retryAfter: Duration): SettleRequest =
      SettleRequest(Claim(QueueName("jobs"), MessageKey("k1"), Token(1)).reference, Chunk(MessageOutcome("m1", Verdict.Failed)), retryAfter)
  }
