package homelab.keyedqueue.client.queue.managed


import homelab.keyedqueue.client.ServiceError
import homelab.keyedqueue.client.queue.QueueClient
import homelab.keyedqueue.client.queue.model.{ Claim, DuplicatePolicy, Message, MessageId, MessageKey, Receipt, Verdict }
import homelab.keyedqueue.client.queue.request.*
import homelab.keyedqueue.client.queue.response.*
import zio.*
import zio.test.*

import java.time.Instant


/**
 * What the beat promises about its own fiber: one runs while claims are held, and a claim taken as the
 * last one is settled joins it rather than starting a second. And about its registry: what is still held
 * when its scope closes is handed back.
 */
object HeartbeatSpec extends ZIOSpecDefault:
  import Support.*

  def spec: Spec[TestEnvironment & Scope, Any] =
    suite("Heartbeat")(
      test("holding a new claim right after releasing the last one does not start a second beat") {
        // Counted against what a single beat can send, which is a ceiling a slow runner only falls under:
        // sleeping a cadence between beats is what bounds it, so the count rises above this only when
        // there is more than one beat sending. Taking the first bounds the cadence, which the ceiling
        // assumes and cannot itself check.
        for
          client    <- counting
          heartbeat <- Heartbeat.make(client)
          _         <- heartbeat.hold(claim("r1", "m1"))
          first     <- client.beats.take.timeout(soon)
          _         <- heartbeat.release(Receipt("r1")) *> heartbeat.hold(claim("r2", "m2"))
          _         <- client.beats.takeAll
          _         <- ZIO.sleep(window)
          sent      <- client.beats.size
        yield assertTrue(first.isDefined, sent <= alone + 2)
      },
      test("a claim still held when the scope closes is handed back, every message failed, with no wait") {
        for
          client <- counting
          _      <- ZIO.scoped:
                      Heartbeat
                        .make(client)
                        .flatMap: heartbeat =>
                          heartbeat.hold(claim("r1", "m1")) *>
                            heartbeat.hold(claim("r2", "m2")) *>
                            heartbeat.release(Receipt("r2"))
          sent   <- client.settles.takeAll
        yield assertTrue(sent == Chunk((Receipt("r1"), Chunk(Verdict(MessageId("m1"), Verdict.Outcome.Failed)), Duration.Zero)))
      },
    ) @@ TestAspect.withLiveClock @@ TestAspect.timeout(30.seconds)

  private object Support:

    val lease = 20.millis

    /** Ten cadences, so the window counts beats rather than catching one. */
    val window = lease * 5

    /** The most one beat sends in the window: a cadence is half the lease, and one falls on its edge. */
    val alone = (window.toMillis / (lease.toMillis / 2) + 1).toInt

    /** Long enough that a loaded runner is not the thing under test, short enough to fail a beat keeping to
      * a span of its own rather than to the lease it was granted. */
    val soon = lease * 25

    def message(id: String): Message.Incoming =
      Message.Incoming(MessageKey("k1"), MessageId(id), "order.v1", "application/json", Chunk.empty, Instant.EPOCH, 1)

    def claim(receipt: String, of: String): Claim =
      Claim(Receipt(receipt), NonEmptyChunk(message(of)), Instant.EPOCH, lease, backlogDepth = 0)

    /** A client that records every beat and every settle, and answers each beat on the same lease. */
    final class Counting(
      val beats: Queue[Chunk[Receipt]],
      val settles: Queue[(Receipt, Chunk[Verdict], Duration)],
    ) extends QueueClient:

      override def schedule(request: ScheduleRequest): IO[ServiceError, ScheduleResponse] =
        ZIO.succeed(ScheduleResponse.Recorded(request.deliverAfter))

      override def enqueue(request: EnqueueRequest): IO[ServiceError, EnqueueResponse] =
        ZIO.succeed(EnqueueResponse(0L))

      override def dequeue(request: DequeueRequest): IO[ServiceError, DequeueResponse] =
        ZIO.succeed(DequeueResponse.Idle)

      override def settle(request: SettleRequest): IO[ServiceError, SettleResponse] =
        settles.offer((request.receipt, request.verdicts, request.retryAfter)).as(SettleResponse.Applied)

      override def heartbeat(request: HeartbeatRequest): IO[ServiceError, HeartbeatResponse] =
        beats.offer(request.receipts).as(HeartbeatResponse(Chunk.empty, Instant.EPOCH, lease))

    def counting: UIO[Counting] =
      for
        beats   <- Queue.unbounded[Chunk[Receipt]]
        settles <- Queue.unbounded[(Receipt, Chunk[Verdict], Duration)]
      yield Counting(beats, settles)
