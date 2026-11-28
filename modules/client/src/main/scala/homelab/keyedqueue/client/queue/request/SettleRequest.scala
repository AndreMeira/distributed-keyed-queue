package homelab.keyedqueue.client.queue.request


import homelab.keyedqueue.client.queue.model.{ Receipt, Verdict }
import zio.{ Chunk, Duration }


/**
 * A report of what became of some of a claim's messages.
 *
 * @param receipt the handle the claim came with
 * @param verdicts what became of each message named; ids this claim does not own are ignored
 * @param retryAfter how long the key should wait before anything failed here is delivered again
 */
final case class SettleRequest(receipt: Receipt, verdicts: Chunk[Verdict], retryAfter: Duration)
