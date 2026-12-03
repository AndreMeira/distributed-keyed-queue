package homelab.keyedqueue.infrastructure.codecs.grpc.v1


import com.google.protobuf.ByteString
import com.google.protobuf.duration.Duration as ProtoDuration
import com.google.protobuf.timestamp.Timestamp
import homelab.keyedqueue.domain.model.queue.Claim
import homelab.keyedqueue.domain.model.queue.Message
import homelab.keyedqueue.domain.response.lock.{ AcquireResponse, RefreshResponse, ReleaseResponse }
import homelab.keyedqueue.domain.response.queue.*
import homelab.keyedqueue.domain.response.queue.SettleResponse.Applied
import homelab.keyedqueue.domain.types.*
import homelab.keyedqueue.v1
import io.scalaland.chimney.Transformer
import io.scalaland.chimney.dsl.*
import zio.{ Chunk, Duration }

import java.time.Instant


/**
 * Domain to v1.
 *
 * Total, unlike [[Inbound]]: everything the domain can hold has a protobuf representation, because the proto is
 * strictly the wider of the two — it also has the `UNSPECIFIED` cases the domain refuses to carry. That
 * asymmetry is the point, and it is why only one direction needs to be able to fail.
 */
object Outbound:

  /**
   * Every ScalaPB message carries an `unknownFields` the domain has no counterpart for, and every one has a
   * default. Enabling defaults once here is what keeps these transformers derivable rather than hand-written
   * — the alternative is a `define`/`buildTransformer` incantation per message, which would bury the one
   * thing worth noticing: that nothing else needs mapping.
   */
  transparent inline private given TransformerConfiguration[?] =
    TransformerConfiguration.default.enableDefaultValues

  private given Transformer[QueueName, String]  = identity(_)
  private given Transformer[MessageKey, String] = identity(_)
  private given Transformer[MessageId, String]  = identity(_)
  private given Transformer[Claim.Ref, String]  = identity(_)

  // proto3 has no presence for a scalar, so absence is the empty string — which is what "no claim" looks
  // like in a `v1.DequeueResponse`, and why `deliveries` being empty says the same thing.
  private given Transformer[Option[Claim.Ref], String] = _.getOrElse(Claim.Ref(""))

  // Likewise for the lease: no claim, no deadline.
  private given Transformer[Option[Instant], Option[Timestamp]] = {
    case None          => None
    case Some(instant) => Some(instant.transformInto[Timestamp])
  }

  private given Transformer[Chunk[Byte], ByteString] =
    bytes => ByteString.copyFrom(bytes.toArray)

  private given Transformer[Instant, Timestamp] =
    instant => Timestamp(seconds = instant.getEpochSecond, nanos = instant.getNano)

  private given Transformer[Duration, ProtoDuration] =
    duration => ProtoDuration(seconds = duration.getSeconds, nanos = duration.getNano)

  // proto3 wraps a message field in an Option; a response always has its delay.
  private given Transformer[Duration, Option[ProtoDuration]] =
    duration => Some(duration.transformInto[ProtoDuration])

  private given Transformer[Instant, Option[Timestamp]] =
    instant => Some(instant.transformInto[Timestamp])

  private given Transformer[Applied, v1.Applied] =
    case Applied.Ok    => v1.Applied.APPLIED_OK
    case Applied.Stale => v1.Applied.APPLIED_STALE

  private given Transformer[Message, Option[v1.Message]] =
    message => Some(toProto(message))

  private given Transformer[DequeueResponse.Delivery, v1.Delivery] =
    Transformer.derive[DequeueResponse.Delivery, v1.Delivery]

  /**
   * A message as a `v1.Message`, which is also how it is stored.
   *
   * Built field by field rather than derived: the derivation filled `sent_at` with an empty `Timestamp` (the epoch)
   * instead of using the transformer above, so every stored and delivered message lost when it was sent.
   *
   * @param message the message
   * @return its `v1.Message`
   */
  def toProto(message: Message): v1.Message =
    v1.Message(
      key = message.key,
      messageId = message.messageId,
      payloadType = message.payloadType,
      encoding = message.encoding,
      sentAt = message.sentAt.map(timestamp),
      payload = ByteString.copyFrom(message.payload.toArray),
    )

  /**
   * An instant as a protobuf `Timestamp`.
   *
   * Visible to the other codecs so the stored form's stamp is built from it, without serialising a whole message.
   *
   * @param instant the instant
   * @return its `Timestamp`
   */
  private[codecs] def timestamp(instant: Instant): Timestamp =
    Timestamp(seconds = instant.getEpochSecond, nanos = instant.getNano)

  extension (response: EnqueueResponse)
    /** @return the `v1.EnqueueResponse` */
    def toProto: v1.EnqueueResponse =
      response.transformInto[v1.EnqueueResponse]

  extension (response: DequeueResponse)
    /**
     * The one response the derivation cannot carry alone: the domain states "claim or nothing" as a choice,
     * `v1.DequeueResponse` states it as fields that are absent together. Matching here is what keeps that flattening in
     * the codec, where protobuf concerns belong, rather than in a domain shaped around the proto.
     *
     * @return the `v1.DequeueResponse`; an empty one is a timeout, not an error
     */
    def toProto: v1.DequeueResponse = response match
      case DequeueResponse.Empty             => v1.DequeueResponse()
      case granted: DequeueResponse.NonEmpty => granted.transformInto[v1.DequeueResponse]

  extension (response: ScheduleResponse)
    /** @return the `v1.ScheduleResponse` */
    def toProto: v1.ScheduleResponse = response.transformInto[v1.ScheduleResponse]

  extension (response: SettleResponse)
    /** @return the `v1.SettleResponse` */
    def toProto: v1.SettleResponse = response.transformInto[v1.SettleResponse]

  extension (response: HeartbeatResponse)
    /** @return the `v1.HeartbeatResponse` */
    def toProto: v1.HeartbeatResponse = response.transformInto[v1.HeartbeatResponse]

  extension (response: AcquireResponse)
    /**
     * The lock's "granted or nothing" stated as fields: an unavailable acquire is `acquired = false` with
     * the rest empty. The fence is exposed as its own number, unlike the queue's — a holder stamps its
     * downstream writes with it.
     *
     * @return the `v1.AcquireResponse`
     */
    def toProto: v1.AcquireResponse = response match {
      case AcquireResponse.Unavailable =>
        v1.AcquireResponse(acquired = false)

      case AcquireResponse.Granted(receipt, token, until, ttl) =>
        v1.AcquireResponse(
          acquired = true,
          receipt,
          token,
          Some(until.transformInto[Timestamp]),
          Some(ttl.transformInto[ProtoDuration]),
        )
    }

  extension (response: ReleaseResponse)
    /** @return the `v1.ReleaseResponse` */
    def toProto: v1.ReleaseResponse = response.transformInto[v1.ReleaseResponse]

  extension (response: RefreshResponse)
    /** @return the `v1.RefreshResponse`; a lost hold is `renewed = false` with no deadline */
    def toProto: v1.RefreshResponse = response match {
      case RefreshResponse.Lost =>
        v1.RefreshResponse(renewed = false)

      case RefreshResponse.Renewed(until, ttl) =>
        v1.RefreshResponse(
          renewed = true,
          until.transformInto[Option[Timestamp]],
          ttl.transformInto[Option[ProtoDuration]],
        )
    }
