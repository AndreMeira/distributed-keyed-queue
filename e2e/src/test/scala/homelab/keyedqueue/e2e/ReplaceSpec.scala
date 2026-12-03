package homelab.keyedqueue.e2e


import homelab.keyedqueue.client.queue.QueueClient
import homelab.keyedqueue.client.queue.model.*
import homelab.keyedqueue.client.queue.request.*
import homelab.keyedqueue.client.queue.response.*
import homelab.keyedqueue.client.{ Endpoint, ServiceError }
import zio.*
import zio.test.*

import java.nio.charset.StandardCharsets


/**
 * Replacing a message with the same id (D6), as a consumer of the client sees it, against the deployment: a
 * replacement sent through one instance while the other's consumer works the old content does not disturb that
 * consumer, and is what the next claim gets.
 */
object ReplaceSpec extends ZIOSpecDefault:
  import Support.*

  def spec: Spec[TestEnvironment & Scope, Any] =
    suite("replacing a message, against the deployment")(
      test("a replacement sent while the old content is in flight is delivered next, with a fresh delivery count") {
        for
          dkq   <- ZIO.service[Deployment]
          name   = dkq.queue("replace-in-flight")
          a     <- client(dkq.a)
          b     <- client(dkq.b)
          _     <- a.enqueue(EnqueueRequest(name, message("m1", "v1")))
          first <- b.dequeue(DequeueRequest(name, 5.seconds, 1))
          _     <- a.enqueue(EnqueueRequest(name, message("m1", "v2"), DuplicatePolicy.Replace))
          _     <- settle(b, first)
          next  <- a.dequeue(DequeueRequest(name, 5.seconds, 1))
          _     <- settle(a, next)
        yield assertTrue(delivered(first) == Chunk("v1" -> 1), delivered(next) == Chunk("v2" -> 1))
      },
      test("a replace of unchanged content while it is in flight is not delivered again, though each call has its own sent_at") {
        // QueueClient stamps every call with the moment it was sent, so the two calls' bytes differ: only the content
        // is compared.
        for
          dkq   <- ZIO.service[Deployment]
          name   = dkq.queue("replace-retry")
          a     <- client(dkq.a)
          b     <- client(dkq.b)
          _     <- a.enqueue(EnqueueRequest(name, message("m1", "v1")))
          first <- b.dequeue(DequeueRequest(name, 5.seconds, 1))
          _     <- ZIO.sleep(5.millis) // a different millisecond, so a different sent_at
          _     <- a.enqueue(EnqueueRequest(name, message("m1", "v1"), DuplicatePolicy.Replace))
          _     <- settle(b, first)
          next  <- a.dequeue(DequeueRequest(name, 1.second, 1))
        yield assertTrue(delivered(first) == Chunk("v1" -> 1), next == DequeueResponse.Idle)
      },
    ).provideShared(Deployment.layer, Scope.default)
      @@ TestAspect.withLiveClock
      @@ TestAspect.sequential
      @@ TestAspect.timeout(2.minutes)

  private object Support {

    /**
     * A queue client pointed at one instance, closed with the suite's scope.
     *
     * @param at which instance to dial
     * @return the client; aborts with `ServiceError` when it cannot be dialled
     */
    def client(at: Instance): ZIO[Scope, ServiceError, QueueClient] =
      QueueClient.scoped(Endpoint(at.host, at.port))

    /**
     * A message for key `k1`, with its own id and content, so two can share an id and carry different things.
     *
     * @param id the id
     * @param content what it carries
     * @return the message
     */
    def message(id: String, content: String): Message.Outgoing =
      Message.Outgoing(MessageKey("k1"), MessageId(id), "test.Text", "text/plain", Chunk.fromArray(content.getBytes(StandardCharsets.UTF_8)))

    /**
     * What a dequeue was handed: each message's content and delivery count, in order.
     *
     * @param dequeued what it answered
     * @return the contents and counts; empty when it was idle
     */
    def delivered(dequeued: DequeueResponse): Chunk[(String, Int)] =
      dequeued match
        case DequeueResponse.Claimed(claim) => claim.messages.toChunk.map(reading)
        case DequeueResponse.Idle           => Chunk.empty

    /**
     * One delivered message's content and delivery count.
     *
     * @param message the message
     * @return its content, as text, and its count
     */
    def reading(message: Message.Incoming): (String, Int) =
      String(message.payload.toArray, StandardCharsets.UTF_8) -> message.attempt

    /**
     * Acknowledge everything a dequeue was handed.
     *
     * @param client the client it was dequeued with
     * @param dequeued what it answered
     * @return noop once settled; aborts with `ServiceError` when the settle does not land
     */
    def settle(client: QueueClient, dequeued: DequeueResponse): IO[ServiceError, Unit] =
      dequeued match
        case DequeueResponse.Claimed(claim) => client.settle(SettleRequest(claim.receipt, claim.messages.toChunk.map(done), Duration.Zero)).unit
        case DequeueResponse.Idle           => ZIO.unit

    /**
     * A message reported done.
     *
     * @param message the message
     * @return its verdict
     */
    def done(message: Message.Incoming): Verdict = Verdict(message.id, Verdict.Outcome.Done)
  }
