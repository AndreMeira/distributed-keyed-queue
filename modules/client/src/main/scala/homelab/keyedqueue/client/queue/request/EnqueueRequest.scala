package homelab.keyedqueue.client.queue.request

import homelab.keyedqueue.client.queue.model.{ DuplicatePolicy, Message }

/**
 * An ask to hand a message to a key's queue.
 *
 * A message whose id is already in the key's backlog is dropped by default, which is what makes a retry harmless;
 * `DuplicatePolicy.Replace` puts this one's content in its place instead.
 *
 * @param queue which queue to send to
 * @param message what to send, already written by an encoder
 * @param duplicatePolicy what it does to a message with the same id already in its key's backlog
 */
final case class EnqueueRequest(queue: String, message: Message.Outgoing, duplicatePolicy: DuplicatePolicy = DuplicatePolicy.KeepFirst)
