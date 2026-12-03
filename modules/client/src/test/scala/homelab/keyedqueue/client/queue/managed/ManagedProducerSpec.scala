package homelab.keyedqueue.client.queue.managed


import homelab.keyedqueue.client.ServiceError
import homelab.keyedqueue.client.queue.model.{ DuplicatePolicy, Message, MessageId, MessageKey, Receipt, Verdict }
import homelab.keyedqueue.client.queue.request.*
import homelab.keyedqueue.client.queue.response.*
import homelab.keyedqueue.client.queue.{ MessageDecoder, MessageEncoder, Partition }
import homelab.keyedqueue.client.queue.{ Provider, QueueClient }
import zio.*
import zio.schema.{ DeriveSchema, Schema }
import zio.test.*

import java.time.Instant


/**
 * What a producer adds over the client: a value names itself, and the envelope is built from what it said.
 */
object ManagedProducerSpec extends ZIOSpecDefault:
  import Support.{ *, given }

  def spec: Spec[TestEnvironment & Scope, Any] = suite("ManagedProducer")(
    test("a value is sent under the name and key it gives for itself") {
      for
        client   <- fake
        producer <-
          Provider(client).producerWith[Order](Provider.ProducerConfig("orders"))(value => MessageId(value.id) -> MessageKey(value.customer))
        _        <- producer.emit(order)
        sent     <- client.sent.get
      yield assertTrue(
        sent.map(_.queue) == Chunk("orders"),
        sent.map(_.message.id) == Chunk(MessageId("o-1")),
        sent.map(_.message.key) == Chunk(MessageKey("c-9")),
        sent.map(_.message.payloadType) == Chunk("order.v2"),
        sent.map(_.message.encoding) == Chunk(MessageEncoder.protobuf),
      )
    },
    test("the same value sends the same id, so a repeated emit is one message rather than two") {
      for
        client   <- fake
        producer <- Provider(client).producer[Order](Provider.ProducerConfig("orders"))
        _        <- producer.emit(order) *> producer.emit(order)
        sent     <- client.sent.get
      yield assertTrue(sent.map(_.message.id).distinct == Chunk(MessageId("o-1")), sent.length == 2)
    },
    test("the bytes are the encoder's, and read back as the value") {
      for
        client   <- fake
        producer <- Provider(client).producer[Order](Provider.ProducerConfig("orders"))
        _        <- producer.emit(order)
        sent     <- client.sent.get
        arrived   = sent.map(outgoing =>
                      Message.Incoming(
                        outgoing.message.key,
                        outgoing.message.id,
                        outgoing.message.payloadType,
                        outgoing.message.encoding,
                        outgoing.message.payload,
                        Instant.EPOCH,
                        attempt = 1,
                      )
                    )
      yield assertTrue(arrived.map(MessageDecoder.derive[Order].decode) == Chunk(Right(order)))
    },
    test("a producer keeps the first by default, and replaces when configured to") {
      for
        client    <- fake
        keeping   <- Provider(client).producer[Order](Provider.ProducerConfig("orders"))
        replacing <- Provider(client).producer[Order](Provider.ProducerConfig("orders", DuplicatePolicy.Replace))
        _         <- keeping.emit(order) *> replacing.emit(order)
        sent      <- client.sent.get
      yield assertTrue(sent.map(_.duplicatePolicy) == Chunk(DuplicatePolicy.KeepFirst, DuplicatePolicy.Replace))
    },
    test("emitMany sends each in order") {
      for
        client   <- fake
        producer <- Provider(client).producer[Order](Provider.ProducerConfig("orders"))
        _        <- producer.emitMany(Chunk(order, Order("o-2", "c-9")))
        sent     <- client.sent.get
      yield assertTrue(sent.map(_.message.id) == Chunk(MessageId("o-1"), MessageId("o-2")))
    },
  )

  private object Support:

    final case class Order(id: String, customer: String)

    given Schema[Order] = DeriveSchema.gen[Order]

    given MessageEncoder[Order] = MessageEncoder.deriveAs[Order]("order.v2")

    val order = Order("o-1", "c-9")

    /** Names an order by its own id, and orders it against the customer it belongs to. */
    given Partition[Order] with
      override def messageId(value: Order): MessageId   = MessageId(value.id)
      override def messageKey(value: Order): MessageKey = MessageKey(value.customer)

    /** A client that records what it was asked to send. */
    final class Fake(val sent: Ref[Chunk[EnqueueRequest]]) extends QueueClient:

      override def schedule(request: ScheduleRequest): IO[ServiceError, ScheduleResponse] =
        ZIO.succeed(ScheduleResponse.Recorded(request.deliverAfter))

      override def enqueue(request: EnqueueRequest): IO[ServiceError, EnqueueResponse] =
        sent.update(_ :+ request).as(EnqueueResponse(3L))

      override def dequeue(request: DequeueRequest): IO[ServiceError, DequeueResponse] =
        ZIO.succeed(DequeueResponse.Idle)

      override def settle(request: SettleRequest): IO[ServiceError, SettleResponse] =
        ZIO.succeed(SettleResponse.Applied)

      override def heartbeat(request: HeartbeatRequest): IO[ServiceError, HeartbeatResponse] =
        ZIO.succeed(HeartbeatResponse(Chunk.empty, Instant.EPOCH, 30.seconds))

    def fake = Ref.make(Chunk.empty[EnqueueRequest]).map(Fake(_))
