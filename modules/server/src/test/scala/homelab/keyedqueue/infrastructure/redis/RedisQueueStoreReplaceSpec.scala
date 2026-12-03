package homelab.keyedqueue.infrastructure.redis


import homelab.common.error.ApplicationError
import homelab.keyedqueue.SpecHelper
import homelab.keyedqueue.domain.model.queue.Settlement.Result
import homelab.keyedqueue.domain.model.queue.{ DuplicatePolicy, Grant, Message, ScheduledSubmission, Settlement, Submission }
import homelab.keyedqueue.domain.service.persistence.QueueStore
import homelab.keyedqueue.domain.types.*
import zio.*
import zio.test.*

import java.nio.charset.StandardCharsets
import java.time.Instant


/**
 * A message that replaces one with the same id (D6), against a real substrate: it takes the other's place with its
 * own content and a fresh delivery count; a copy in flight stays with its consumer, whose settle of that id is then a
 * no-op on the message; identical content, `sent_at` aside, changes nothing. Keeping the first (D5) is `RedisQueueStoreSpec`'s.
 *
 * Also the delivery count per key, which this change fixed: two keys sharing an id used to share one count.
 */
object RedisQueueStoreReplaceSpec extends ZIOSpecDefault:
  import Support.*

  def spec: Spec[TestEnvironment & Scope, Any] = {
    suite("QueueStore over Redis: replacing a message with the same id")(
      test("a replace of a queued message takes its place in line, with the new content") {
        for
          store <- ZIO.service[QueueStore]
          queue  = QueueName("replace-queued")
          _     <- store.enqueue(kept(queue, "m1", "v1"))
          _     <- store.enqueue(kept(queue, "m2", "other"))
          depth <- store.enqueue(replacing(queue, "m1", "v2"))
          held  <- claimed(store, queue, 2)
        yield assertTrue(depth == 2L, contents(held) == Chunk("v2", "other"))
      },
      test("a replace of a message that failed before restarts its delivery count") {
        for
          store <- ZIO.service[QueueStore]
          queue  = QueueName("replace-attempts")
          _     <- store.enqueue(kept(queue, "m1", "v1"))
          first <- claimed(store, queue, 1)
          _     <- store.settle(settlement(first, "m1", Result.Failed))
          _     <- store.enqueue(replacing(queue, "m1", "v2"))
          again <- claimed(store, queue, 1)
        yield assertTrue(contents(again) == Chunk("v2"), again.messages.head.attempt == 1)
      },
      test("a replace in flight: its consumer's ack does not delete the replacement, which the next claim gets") {
        for
          store   <- ZIO.service[QueueStore]
          queue    = QueueName("replace-in-flight-ack")
          _       <- store.enqueue(kept(queue, "m1", "v1"))
          first   <- claimed(store, queue, 1)
          _       <- store.enqueue(replacing(queue, "m1", "v2"))
          applied <- store.settle(settlement(first, "m1", Result.Done))
          next    <- claimed(store, queue, 1)
        yield assertTrue(
          contents(first) == Chunk("v1"),
          applied, // the claim was the caller's: a no-op on the message, not a stale settle
          contents(next) == Chunk("v2"),
          next.messages.head.attempt == 1,
        )
      },
      test("a replace in flight: its consumer's nack asks for no backoff, since what failed was the old content") {
        for
          store <- ZIO.service[QueueStore]
          queue  = QueueName("replace-in-flight-nack")
          _     <- store.enqueue(kept(queue, "m1", "v1"))
          first <- claimed(store, queue, 1)
          _     <- store.enqueue(replacing(queue, "m1", "v2"))
          _     <- store.settle(settlement(first, "m1", Result.Failed, 5.seconds))
          next  <- store.attemptClaim(queue, 1)
        yield assertTrue(next.map(contents).contains(Chunk("v2")))
      },
      test("a replace in flight: a claim that lapses hands the replacement to the next claim") {
        for
          store <- ZIO.service[QueueStore]
          queue  = QueueName("replace-in-flight-lapsed")
          _     <- store.enqueue(kept(queue, "m1", "v1"))
          _     <- claimed(store, queue, 1)
          _     <- store.enqueue(replacing(queue, "m1", "v2"))
          _     <- ZIO.sleep(leaseTtl + 500.millis)
          _     <- store.sweep(queue, 100)
          next  <- claimed(store, queue, 1)
        yield assertTrue(contents(next) == Chunk("v2"), next.messages.head.attempt == 1)
      },
      test("a replace in flight within a batch: the key stays with its claim until the replaced message is settled") {
        // Taking the replaced id out of the claim instead would end it at the ack of m1, and hand the key to another
        // consumer while this one still works m2's old content: two workers on one key.
        for
          store   <- ZIO.service[QueueStore]
          queue    = QueueName("replace-in-flight-batch")
          _       <- store.enqueue(kept(queue, "m1", "first"))
          _       <- store.enqueue(kept(queue, "m2", "v1"))
          batch   <- claimed(store, queue, 2)
          _       <- store.enqueue(replacing(queue, "m2", "v2"))
          _       <- store.settle(settlement(batch, "m1", Result.Done))
          blocked <- store.attemptClaim(queue, 2)
          _       <- store.settle(settlement(batch, "m2", Result.Done))
          next    <- claimed(store, queue, 2)
        yield assertTrue(blocked.isEmpty, contents(next) == Chunk("v2"))
      },
      test("a replace with identical content changes nothing, so a retry while in flight is not delivered twice") {
        for
          store <- ZIO.service[QueueStore]
          queue  = QueueName("replace-identical")
          _     <- store.enqueue(kept(queue, "m1", "v1"))
          first <- claimed(store, queue, 1)
          _     <- store.enqueue(replacing(queue, "m1", "v1"))
          _     <- store.settle(settlement(first, "m1", Result.Done))
          next  <- store.attemptClaim(queue, 1)
        yield assertTrue(next.isEmpty)
      },
      test("a replace with the same content sent later changes nothing: sent_at is not content") {
        // A client stamps every call with its own sent_at, so a retry of unchanged content never has the same bytes.
        for
          store <- ZIO.service[QueueStore]
          queue  = QueueName("replace-identical-later")
          _     <- store.enqueue(Submission(queue, sent("m1", "v1", earlier), DuplicatePolicy.KeepFirst))
          first <- claimed(store, queue, 1)
          _     <- store.enqueue(Submission(queue, sent("m1", "v1", later), DuplicatePolicy.Replace))
          _     <- store.settle(settlement(first, "m1", Result.Done))
          next  <- store.attemptClaim(queue, 1)
        yield assertTrue(next.isEmpty)
      },
      test("a replacement is delivered with its own sent_at") {
        for
          store <- ZIO.service[QueueStore]
          queue  = QueueName("replace-sent-at")
          _     <- store.enqueue(Submission(queue, sent("m1", "v1", earlier), DuplicatePolicy.KeepFirst))
          _     <- store.enqueue(Submission(queue, sent("m1", "v2", later), DuplicatePolicy.Replace))
          next  <- claimed(store, queue, 1)
        yield assertTrue(contents(next) == Chunk("v2"), next.messages.head.message.sentAt.contains(later))
      },
      test("keeping the first while a copy is in flight still drops the newcomer") {
        for
          store <- ZIO.service[QueueStore]
          queue  = QueueName("keep-in-flight")
          _     <- store.enqueue(kept(queue, "m1", "v1"))
          first <- claimed(store, queue, 1)
          _     <- store.enqueue(kept(queue, "m1", "v2"))
          _     <- store.settle(settlement(first, "m1", Result.Done))
          next  <- store.attemptClaim(queue, 1)
        yield assertTrue(next.isEmpty)
      },
      test("two keys sharing an id count their deliveries apart") {
        // One count per queue used to be shared: k1's failed delivery would have made k2's first one read 2.
        for
          store  <- ZIO.service[QueueStore]
          queue   = QueueName("attempts-per-key")
          _      <- store.enqueue(Submission(queue, message("k1", "m1", "a"), DuplicatePolicy.KeepFirst))
          _      <- store.enqueue(Submission(queue, message("k2", "m1", "b"), DuplicatePolicy.KeepFirst))
          first  <- claimed(store, queue, 1)
          _      <- store.settle(settlement(first, "m1", Result.Failed))
          second <- claimed(store, queue, 1)
        yield assertTrue(first.claim.key == MessageKey("k1"), second.claim.key == MessageKey("k2"), second.messages.head.attempt == 1)
      },
      test("a replacing schedule takes the earlier schedule's place: its content and its due time") {
        for
          store  <- ZIO.service[QueueStore]
          queue   = QueueName("replace-schedule")
          first  <- store.schedule(ScheduledSubmission(kept(queue, "m1", "v1"), 10.seconds))
          second <- store.schedule(ScheduledSubmission(replacing(queue, "m1", "v2"), 100.millis))
          _      <- ZIO.sleep(200.millis)
          moved  <- store.moveDue(100)
          next   <- claimed(store, queue, 1)
        yield assertTrue(
          first.scheduled,
          second == QueueStore.Scheduled(scheduled = true, dueIn = 100.millis),
          moved.moved == 1,
          contents(next) == Chunk("v2"),
        )
      },
      test("a replacing scheduled message falling due replaces the queued copy instead of being discarded") {
        for
          store <- ZIO.service[QueueStore]
          queue  = QueueName("replace-due")
          _     <- store.enqueue(kept(queue, "m1", "v1"))
          _     <- store.schedule(ScheduledSubmission(replacing(queue, "m1", "v2"), 100.millis))
          _     <- ZIO.sleep(200.millis)
          moved <- store.moveDue(100)
          next  <- claimed(store, queue, 5)
        yield assertTrue(moved.moved == 1, moved.discarded == 0, contents(next) == Chunk("v2"))
      },
      test("a replacing scheduled message falling due while its copy is in flight leaves that consumer's ack harmless") {
        for
          store <- ZIO.service[QueueStore]
          queue  = QueueName("replace-due-in-flight")
          _     <- store.enqueue(kept(queue, "m1", "v1"))
          first <- claimed(store, queue, 1)
          _     <- store.schedule(ScheduledSubmission(replacing(queue, "m1", "v2"), 100.millis))
          _     <- ZIO.sleep(200.millis)
          _     <- store.moveDue(100)
          _     <- store.settle(settlement(first, "m1", Result.Done))
          next  <- claimed(store, queue, 1)
        yield assertTrue(contents(next) == Chunk("v2"))
      },
      test("a replacing scheduled message with the queued copy's content, sent later, is discarded when it falls due") {
        for
          store <- ZIO.service[QueueStore]
          queue  = QueueName("replace-due-identical-later")
          _     <- store.enqueue(Submission(queue, sent("m1", "v1", earlier), DuplicatePolicy.KeepFirst))
          _     <- store.schedule(ScheduledSubmission(Submission(queue, sent("m1", "v1", later), DuplicatePolicy.Replace), 100.millis))
          _     <- ZIO.sleep(200.millis)
          moved <- store.moveDue(100)
        yield assertTrue(moved.moved == 0, moved.discarded == 1)
      },
      test("a replacing scheduled message with the queued copy's bytes is discarded when it falls due") {
        for
          store <- ZIO.service[QueueStore]
          queue  = QueueName("replace-due-identical")
          _     <- store.enqueue(kept(queue, "m1", "v1"))
          _     <- store.schedule(ScheduledSubmission(replacing(queue, "m1", "v1"), 100.millis))
          _     <- ZIO.sleep(200.millis)
          moved <- store.moveDue(100)
        yield assertTrue(moved.moved == 0, moved.discarded == 1)
      },
    ) @@ RedisSpecSupport.Aspect.init @@ SpecHelper.Aspect.common
  }.provideSomeShared[Scope](RedisSpecSupport.config(leaseTtl) >+> RedisSpecSupport.layer)

  private object Support {

    /** The lease these tests run with, short enough that a test waiting for one to lapse stays quick. */
    val leaseTtl: Duration = 1.second

    /** When the first of two sends of one content left its producer. */
    val earlier: Instant = Instant.ofEpochSecond(1_700_000_000L)

    /** When the second left, a second after the first. */
    val later: Instant = Instant.ofEpochSecond(1_700_000_001L)

    /** The key every test uses, unless it is about keys. */
    val key: String = "k1"

    /**
     * A message with its own id and content, so two of them can share an id and differ in what they carry.
     *
     * @param key the key it is ordered by
     * @param id its id
     * @param content what it carries, as text
     * @return the message
     */
    def message(key: String, id: String, content: String): Message =
      Message(MessageKey(key), MessageId(id), "test.Text", "application/json", None, Chunk.fromArray(content.getBytes(StandardCharsets.UTF_8)))

    /**
     * A message for [[key]] stamped with when its producer sent it, as a client stamps every call.
     *
     * @param id its id
     * @param content what it carries
     * @param at when it was sent
     * @return the message
     */
    def sent(id: String, content: String, at: Instant): Message =
      message(key, id, content).copy(sentAt = Some(at))

    /**
     * A message for [[key]] that keeps a message already there under its id.
     *
     * @param queue where it goes
     * @param id its id
     * @param content what it carries
     * @return the submission
     */
    def kept(queue: QueueName, id: String, content: String): Submission =
      Submission(queue, message(key, id, content), DuplicatePolicy.KeepFirst)

    /**
     * A message for [[key]] that replaces a message already there under its id.
     *
     * @param queue where it goes
     * @param id its id
     * @param content what it carries
     * @return the submission
     */
    def replacing(queue: QueueName, id: String, content: String): Submission =
      Submission(queue, message(key, id, content), DuplicatePolicy.Replace)

    /**
     * Claim from a queue that these tests expect to hold something claimable.
     *
     * @param store the store
     * @param queue the queue
     * @param batch the most to take
     * @return the claim; fails when nothing was claimable
     */
    def claimed(store: QueueStore, queue: QueueName, batch: Int): IO[ApplicationError | String, Grant] =
      store.attemptClaim(queue, batch).someOrFail(s"nothing was claimable in $queue")

    /**
     * What a claim's messages carry, in the order it was handed them.
     *
     * @param grant the claim
     * @return each message's content, as text
     */
    def contents(grant: Grant): Chunk[String] =
      grant.messages.toChunk.map(content)

    /**
     * What one held message carries.
     *
     * @param owned the message, as the claim holds it
     * @return its content, as text
     */
    def content(owned: Grant.Owned): String =
      String(owned.message.payload.toArray, StandardCharsets.UTF_8)

    /**
     * A settle of one message of a claim.
     *
     * @param grant the claim
     * @param id the message
     * @param result what became of it
     * @param retryAfter how long the key should wait, for a nack
     * @return the settlement
     */
    def settlement(grant: Grant, id: String, result: Result, retryAfter: Duration = Duration.Zero): Settlement =
      Settlement(grant.claim, NonEmptyChunk(Settlement.Outcome(MessageId(id), result)), Option.when(retryAfter > Duration.Zero)(retryAfter))
  }
