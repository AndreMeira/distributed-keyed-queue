package homelab.keyedqueue.client.codec


import com.google.protobuf.ByteString
import com.google.protobuf.duration.Duration as ProtoDuration
import com.google.protobuf.timestamp.Timestamp
import homelab.keyedqueue.client.ServiceError
import homelab.keyedqueue.client.queue.*
import homelab.keyedqueue.client.queue.model.{ Claim, DuplicatePolicy, Message, MessageId, MessageKey, Receipt, Verdict }
import homelab.keyedqueue.client.queue.request.{ EnqueueRequest, ScheduleRequest }
import homelab.keyedqueue.client.queue.response.*
import homelab.keyedqueue.v1
import zio.*
import zio.test.*

import java.time.Instant


/**
 * Reading the protobuf responses, which can state more than the client can hold.
 *
 * A claim is a receipt and fields that mean something only when one was granted, so the cases worth
 * testing are the ones where those disagree.
 */
object QueueCodecsSpec extends ZIOSpecDefault:
  import Support.*

  def spec: Spec[TestEnvironment & Scope, Any] = suite("QueueCodecs")(
    suite("enqueue")(
      test("what a message does to a duplicate goes out with it, for an enqueue and a schedule alike") {
        val outgoing = Message.Outgoing(MessageKey("k1"), MessageId("m1"), "order.v2", "application/json", Chunk(1.toByte))
        assertTrue(
          QueueCodecs.encode(
            EnqueueRequest("orders", outgoing, DuplicatePolicy.Replace),
            moment,
          ).onDuplicate == v1.OnDuplicate.ON_DUPLICATE_REPLACE,
          QueueCodecs.encode(
            EnqueueRequest("orders", outgoing, DuplicatePolicy.KeepFirst),
            moment,
          ).onDuplicate == v1.OnDuplicate.ON_DUPLICATE_KEEP_FIRST,
          QueueCodecs.encode(
            ScheduleRequest("orders", outgoing, 1.second, DuplicatePolicy.Replace),
            moment,
          ).onDuplicate == v1.OnDuplicate.ON_DUPLICATE_REPLACE,
        )
      },
      test("a message goes out as an envelope around bytes, stamped with the moment it was sent") {
        val outgoing = Message.Outgoing(MessageKey("k1"), MessageId("m1"), "order.v2", "application/json", Chunk(1.toByte))
        val request  = QueueCodecs.encode(EnqueueRequest("orders", outgoing, DuplicatePolicy.KeepFirst), moment)
        assertTrue(
          request.queue == "orders",
          request.message.map(_.key).contains("k1"),
          request.message.map(_.messageId).contains("m1"),
          request.message.map(_.payloadType).contains("order.v2"),
          request.message.map(_.encoding).contains("application/json"),
          request.message.flatMap(_.sentAt).map(_.seconds).contains(1_700_000_000L),
          request.message.map(_.payload.toByteArray.toList).contains(List(1.toByte)),
        )
      },
      test("the depth comes back as the service counted it") {
        assertTrue(QueueCodecs.decode(v1.EnqueueResponse(7L)) == EnqueueResponse(7L))
      },
    ),
    suite("schedule")(
      test("a schedule goes out as the enqueue's envelope, with the delay beside it") {
        val outgoing = Message.Outgoing(MessageKey("k1"), MessageId("m1"), "order.v2", "application/json", Chunk(1.toByte))
        val request  = QueueCodecs.encode(ScheduleRequest("orders", outgoing, 90.seconds, DuplicatePolicy.KeepFirst), moment)
        assertTrue(
          request.queue == "orders",
          request.message == QueueCodecs.encode(EnqueueRequest("orders", outgoing, DuplicatePolicy.KeepFirst), moment).message,
          request.deliverAfter.contains(ProtoDuration(seconds = 90)),
        )
      },
      test("a recorded schedule and an ignored one read as what they are, with their delay") {
        assertTrue(
          QueueCodecs.decode(v1.ScheduleResponse(scheduled = true, Some(ProtoDuration(seconds = 5)))) ==
            Right(ScheduleResponse.Recorded(5.seconds)),
          QueueCodecs.decode(v1.ScheduleResponse(scheduled = false, Some(ProtoDuration(seconds = 2)))) ==
            Right(ScheduleResponse.Ignored(2.seconds)),
        )
      },
      test("a delay of zero is one: an earlier schedule may already be due") {
        assertTrue(
          QueueCodecs.decode(v1.ScheduleResponse(scheduled = false, Some(ProtoDuration()))) == Right(ScheduleResponse.Ignored(Duration.Zero))
        )
      },
      test("an answer with no delay, or a negative one, is unreadable rather than guessed") {
        assertTrue(
          QueueCodecs.decode(v1.ScheduleResponse(scheduled = true, None)).isLeft,
          QueueCodecs.decode(v1.ScheduleResponse(scheduled = true, Some(ProtoDuration(seconds = -1)))).isLeft,
        )
      },
    ),
    suite("dequeue")(
      test("no head is an idle queue, which is an answer rather than an error") {
        assertTrue(QueueCodecs.decode(claimed(head = None)) == Right(DequeueResponse.Idle))
      },
      test("a claim carries its receipt, its batch in order, and the lease it runs under") {
        val response = claimed(Some(delivery("m1", "first")), Seq(delivery("m2", "second", attempt = 3)))
        val claim    = claimOf(response)
        assertTrue(
          claim.map(_.receipt).contains(Receipt("receipt")),
          claim.map(_.messages.map(_.id).toList).contains(List(MessageId("m1"), MessageId("m2"))),
          claim.map(_.messages.map(_.attempt).toList).contains(List(1, 3)),
          claim.map(_.messages.head.payloadType).contains("order.v2"),
          claim.map(_.messages.head.sentAt).contains(moment),
          claim.map(_.leaseTtl).contains(30.seconds),
          claim.map(_.leaseExpiresAt).contains(moment),
          claim.map(_.backlogDepth).contains(4),
        )
      },
      test("a claim with no receipt is refused: nothing could settle it") {
        val response = claimed(Some(delivery("m1", "first"))).copy(receipt = "")
        assertTrue(QueueCodecs.decode(response).left.exists(unreadable))
      },
      test("a delivery with no message is refused rather than carried inwards") {
        val response = claimed(Some(v1.Delivery("m1", None, 1)))
        assertTrue(QueueCodecs.decode(response).left.exists(unreadable))
      },
      test("a delivery whose send time is absent or names no instant is refused, and the error says so") {
        // Fails if `sent_at` is read as a deadline again: the message would name a deadline it never had.
        def sentAt(at: Option[Timestamp]) = claimed(Some(v1.Delivery("m1", Some(protoMessage("m1", "first").copy(sentAt = at)), 1)))
        assertTrue(
          QueueCodecs.decode(sentAt(None)) == Left(ServiceError.Unreadable("a delivery arrived with no send time")),
          QueueCodecs.decode(sentAt(Some(Timestamp(Long.MaxValue, 0)))) ==
            Left(ServiceError.Unreadable("a delivery arrived with a send time that names no instant")),
        )
      },
      test("a claim with no lease deadline or no span is refused: nothing could time its beats") {
        val noDeadline = claimed(Some(delivery("m1", "first"))).copy(leaseExpiresAt = None)
        val noSpan     = claimed(Some(delivery("m1", "first"))).copy(leaseTtl = None)
        assertTrue(
          QueueCodecs.decode(noDeadline).left.exists(unreadable),
          QueueCodecs.decode(noSpan).left.exists(unreadable),
        )
      },
      test("an unreadable message in the batch is refused the same as one in the head") {
        val response = claimed(Some(delivery("m1", "first")), Seq(v1.Delivery("m2", None, 1)))
        assertTrue(QueueCodecs.decode(response).left.exists(unreadable))
      },
    ),
    suite("settle")(
      test("applied and stale are both answers") {
        assertTrue(
          QueueCodecs.decode(v1.SettleResponse(v1.Applied.APPLIED_OK)) == Right(SettleResponse.Applied),
          QueueCodecs.decode(v1.SettleResponse(v1.Applied.APPLIED_STALE)) == Right(SettleResponse.Stale),
        )
      },
      test("an unspecified outcome says nothing about the claim, so it is refused") {
        assertTrue(QueueCodecs.decode(v1.SettleResponse(v1.Applied.APPLIED_UNSPECIFIED)).left.exists(unreadable))
      },
      test("a verdict names the message and what became of it") {
        assertTrue(
          QueueCodecs.encode(Verdict(MessageId("m1"), Verdict.Outcome.Done)) ==
            v1.MessageOutcome("m1", v1.Outcome.OUTCOME_DONE),
          QueueCodecs.encode(Verdict(MessageId("m2"), Verdict.Outcome.Failed)) ==
            v1.MessageOutcome("m2", v1.Outcome.OUTCOME_FAILED),
        )
      },
    ),
    suite("heartbeat")(
      test("a renewal carries the new deadline, the span it runs for, and what is no longer held") {
        val response = v1.HeartbeatResponse(Seq("gone-1", "gone-2"), Some(stamp), Some(span))
        assertTrue(
          QueueCodecs.decode(response) ==
            Right(HeartbeatResponse(Chunk(Receipt("gone-1"), Receipt("gone-2")), moment, 30.seconds))
        )
      },
      test("a renewal with no span is refused: the next beat would have nothing to time itself by") {
        val response = v1.HeartbeatResponse(Seq.empty, Some(stamp), None)
        assertTrue(QueueCodecs.decode(response).left.exists(unreadable))
      },
    ),
  )

  private object Support:

    val stamp  = Timestamp(1_700_000_000L, 0)
    val moment = Instant.ofEpochSecond(1_700_000_000L)
    val span   = ProtoDuration(30L, 0)

    def protoMessage(id: String, body: String): v1.Message =
      v1.Message("k1", id, "order.v2", "application/json", Some(stamp), ByteString.copyFromUtf8(body))

    def delivery(id: String, body: String, attempt: Int = 1): v1.Delivery =
      v1.Delivery(id, Some(protoMessage(id, body)), attempt)

    def claimed(head: Option[v1.Delivery], tail: Seq[v1.Delivery] = Seq.empty): v1.DequeueResponse =
      v1.DequeueResponse("receipt", head, tail, Some(stamp), 4, Some(span))

    def claimOf(response: v1.DequeueResponse): Option[Claim] =
      QueueCodecs.decode(response).toOption.flatMap(granted)

    def granted(dequeued: DequeueResponse): Option[Claim] =
      dequeued match
        case DequeueResponse.Claimed(claim) => Some(claim)
        case DequeueResponse.Idle           => None

    def unreadable(error: ServiceError): Boolean =
      error match
        case ServiceError.Unreadable(_) => true
        case _                          => false
