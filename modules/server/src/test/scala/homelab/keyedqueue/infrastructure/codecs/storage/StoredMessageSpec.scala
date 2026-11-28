package homelab.keyedqueue.infrastructure.codecs.storage


import homelab.keyedqueue.domain.model.queue.Message
import homelab.keyedqueue.domain.types.{ MessageId, MessageKey }
import zio.*
import zio.test.*

import java.nio.charset.StandardCharsets
import java.time.Instant


/**
 * The form a message takes at rest, `<byte length of content>:<content><stamp>`: it reads back whole, `sent_at`
 * included, and two sends of one content compare equal whatever their `sent_at`, which is what a replace relies on.
 */
object StoredMessageSpec extends ZIOSpecDefault:
  import Support.*

  def spec: Spec[TestEnvironment & Scope, Any] = suite("StoredMessage")(
    test("a message reads back whole, its sent_at included") {
      val sent = message(Some(Instant.ofEpochSecond(1_700_000_000L, 5_000)))
      assertTrue(StoredMessage.fromBytes(StoredMessage.toBytes(sent)) == Right(sent))
    },
    test("a message without a sent_at reads back without one") {
      val unsent = message(None)
      assertTrue(StoredMessage.fromBytes(StoredMessage.toBytes(unsent)) == Right(unsent))
    },
    test("two sends of one content have the same content, whatever their sent_at") {
      val first  = message(Some(Instant.ofEpochSecond(1L)))
      val second = message(Some(Instant.ofEpochSecond(2L)))
      assertTrue(StoredMessage.content(first) == StoredMessage.content(second), StoredMessage.toBytes(first) != StoredMessage.toBytes(second))
    },
    test("bytes without a length prefix, or with one longer than what follows, are not a stored message") {
      assertTrue(
        refused(StoredMessage.fromBytes(Chunk.fromArray("no prefix".getBytes(StandardCharsets.US_ASCII)))),
        refused(StoredMessage.fromBytes(Chunk.fromArray("99:short".getBytes(StandardCharsets.US_ASCII)))),
      )
    },
  )

  private object Support {

    /**
     * One message, sent or not.
     *
     * @param sentAt when it was sent, if it says
     * @return the message
     */
    def message(sentAt: Option[Instant]): Message =
      Message(MessageKey("k1"), MessageId("m1"), "test.Text", "application/json", sentAt, Chunk.fromArray("v1".getBytes(StandardCharsets.UTF_8)))

    /**
     * Whether a read was refused as not a stored message.
     *
     * @param read what the read made of the bytes
     * @return whether it is `NotAMessage`
     */
    def refused(read: Either[StoredMessage.Failure, Message]): Boolean =
      read match
        case Left(StoredMessage.Failure.NotAMessage(_)) => true
        case _                                          => false
  }
