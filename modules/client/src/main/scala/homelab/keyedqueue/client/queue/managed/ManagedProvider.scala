package homelab.keyedqueue.client.queue.managed


import homelab.common.error.ApplicationError.AdapterError
import homelab.common.messaging.{ Consumer, Producer }
import homelab.keyedqueue.client.queue
import homelab.keyedqueue.client.queue.MessageEncoder
import homelab.keyedqueue.client.queue.model.{ Message, Ready }
import homelab.keyedqueue.client.queue.{ Provider, QueueClient }
import zio.*


/**
 * The messaging ports over a client.
 *
 * Each consumer gets a registry and a beat of its own, so what it holds is renewed for as long as it is
 * open and dies with it. Several consumers renew separately, which is a call each rather than one: the
 * service renews the receipts a beat names and leaves the rest to their own leases.
 *
 * @param client what every call is made through
 */
final private[client] class ManagedProvider(client: QueueClient) extends Provider:

  /**
   * @param config which queue to take from, and how this consumer waits and retries
   * @return the consumer, beating for what it holds until the scope closes
   */
  override def messages(
    config: Provider.ConsumerConfig
  ): URIO[Scope, Consumer[AdapterError, Message.Incoming]] =
    for heartbeat <- Heartbeat.make(client)
    yield ManagedConsumer(client, heartbeat, config)

  /**
   * @param config which queue to take from, how many at once, and how this consumer waits and retries
   * @return the consumer, beating for what it holds until the scope closes
   */
  override def batchedMessages(
    config: Provider.BatchConsumerConfig
  ): URIO[Scope, Consumer.Batched[AdapterError, Message.Incoming]] =
    for heartbeat <- Heartbeat.make(client)
    yield ManagedBatch(client, heartbeat, config)

  /**
   * @param config which queue to send to, and what its messages do to one with the same id
   * @tparam A what it sends, which needs a [[queue.Partition]] in scope to name it
   * @return the producer
   */
  override def producer[A: {MessageEncoder, queue.Partition as partition}](
    config: Provider.ProducerConfig
  ): UIO[Producer[AdapterError, A]] =
    ZIO.succeed(ManagedProducer(client, config, partition))

  /**
   * @param name which queue to send to
   * @return the producer
   */
  override def signalProducer(name: String): UIO[Producer[AdapterError, Ready]] =
    ZIO.succeed(ManagedSignalProducer(client, name))
