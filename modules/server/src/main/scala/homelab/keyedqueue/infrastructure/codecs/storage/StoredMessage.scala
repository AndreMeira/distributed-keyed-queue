package homelab.keyedqueue.infrastructure.codecs.storage


import homelab.keyedqueue.domain.model.queue.Message
import homelab.keyedqueue.infrastructure.codecs.grpc.v1.{ Inbound, Outbound }
import homelab.keyedqueue.v1
import zio.Chunk

import java.nio.charset.StandardCharsets
import scala.util.Try


/**
 * How a message is written into a store, and read back.
 *
 * Serialisation is the storing adapter's business in the same way key layout is: `QueueStore` speaks in
 * messages, and whoever implements it decides what a message looks like at rest. A message is written
 * exactly as it arrived, so there is one schema to evolve rather than two — at the cost that stored bytes
 * live by the proto's compatibility rules.
 *
 * '''At rest a message is `<byte length of content>:<content><stamp>`.''' `content` is the message without its
 * `sent_at`, and `stamp` a message holding only the `sent_at`. The store's scripts build the form from the two parts
 * and compare messages by `content` alone: `sent_at` is stamped per call, so a retry of unchanged content would
 * otherwise never compare equal (D6). The prefix is a length because the parts are arbitrary bytes, and Lua cannot
 * read protobuf. Reading back joins the two parts: protobuf merges concatenated encodings, so `content ++ stamp`
 * parses as the whole message.
 */
object StoredMessage:

  /**
   * Why a stored message could not be read back.
   *
   * Belongs to the decoder, not to any one store: a backend maps this to whatever it reports failures with.
   */
  enum Failure:

    /** The bytes are not a stored message at all: no length prefix, or not protobuf after it. */
    case NotAMessage(reason: String)

    /** A message this version cannot read — an encoding it does not know, written by a newer peer. */
    case Unreadable(reason: String)

    /**
     * What went wrong, phrased for whoever reports it.
     *
     * @return the description
     */
    def message: String = this match
      case NotAMessage(reason) => s"a stored message is not a message: $reason"
      case Unreadable(reason)  => s"a stored message cannot be read: $reason"

  /**
   * What a message is, for comparing two of them: everything but its `sent_at`, serialised through the same
   * transformer the gRPC layer uses.
   *
   * @param message the message
   * @return the content's bytes
   */
  def content(message: Message): Chunk[Byte] =
    Chunk.fromArray(Outbound.toProto(message.copy(sentAt = None)).toByteArray)

  /**
   * When a message was sent, on its own: a message holding only the `sent_at`, empty when there is none.
   *
   * @param message the message
   * @return the stamp's bytes
   */
  def stamp(message: Message): Chunk[Byte] =
    Chunk.fromArray(v1.Message(sentAt = message.sentAt.map(Outbound.timestamp)).toByteArray)

  /**
   * The form a store keeps, as its scripts build it from [[content]] and [[stamp]].
   *
   * @param message the message
   * @return `<byte length of content>:<content><stamp>`
   */
  def toBytes(message: Message): Chunk[Byte] =
    val body = content(message)
    Chunk.fromArray(s"${body.size}:".getBytes(StandardCharsets.US_ASCII)) ++ body ++ stamp(message)

  /**
   * Read back the form [[toBytes]] describes.
   *
   * @param bytes what the store handed back
   * @return the message, or why it could not be read
   */
  def fromBytes(bytes: Chunk[Byte]): Either[Failure, Message] =
    unprefixed(bytes)
      .flatMap(parsed)
      .flatMap: message =>
        Inbound.message(message).left.map(Failure.Unreadable(_))

  /**
   * The stored form without its length prefix: the content and the stamp, back to back.
   *
   * The length is checked, not only skipped: one longer than what follows is not a form this code wrote.
   *
   * @param bytes the stored form
   * @return what follows the prefix; `NotAMessage` when there is no prefix or it is not a length of what follows
   */
  private def unprefixed(bytes: Chunk[Byte]): Either[Failure, Chunk[Byte]] =
    val colon  = bytes.indexOf(':'.toByte)
    val length = String(bytes.take(colon.max(0)).toArray, StandardCharsets.US_ASCII).toIntOption
    length match
      case Some(size) if colon > 0 && size <= bytes.size - colon - 1 => Right(bytes.drop(colon + 1))
      case _                                                         => Left(Failure.NotAMessage("no length prefix before the content"))

  /**
   * The content and the stamp, parsed as the one message they encode.
   *
   * @param bytes the content followed by the stamp
   * @return the protobuf message; `NotAMessage` when the bytes are not one
   */
  private def parsed(bytes: Chunk[Byte]): Either[Failure, v1.Message] =
    Try(v1.Message.parseFrom(bytes.toArray)).toEither.left.map(error => Failure.NotAMessage(error.getMessage))
