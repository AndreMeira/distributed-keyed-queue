package homelab.keyedqueue.domain.request.queue


import homelab.keyedqueue.domain.model.queue.Settlement.Result
import zio.{ Chunk, Duration }


/**
 * A consumer's report of what became of some of what a claim owns.
 *
 * @param receipt the handle from the delivery, as it arrived
 * @param outcomes what became of each message named. What is not named stays owed, and the claim ends
 *                 once nothing is
 * @param retryAfter how long the key should wait before anyone works it again, asked for by a nack; zero
 *                   is no wait
 */
final case class SettleRequest(
  receipt: String,
  outcomes: Chunk[SettleRequest.MessageOutcome],
  retryAfter: Duration,
)


object SettleRequest:

  /**
   * What a consumer did with one message of its batch.
   *
   * @param messageId which message, as the delivery named it
   * @param outcome what became of it
   */
  final case class MessageOutcome(messageId: String, outcome: Result)
