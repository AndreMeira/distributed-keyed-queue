package homelab.keyedqueue.client.queue.request

import zio.Duration

/**
 * An ask to wait for a key's messages, and claim them.
 *
 * @param queue which queue to take from
 * @param maxWait how long to block for work, which the service may shorten to its own ceiling
 * @param maxBatch the most messages to claim at once, which the service may lower to its own ceiling
 */
final case class DequeueRequest(queue: String, maxWait: Duration, maxBatch: Int)
