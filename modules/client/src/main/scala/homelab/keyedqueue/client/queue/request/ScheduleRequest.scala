package homelab.keyedqueue.client.queue.request


import homelab.keyedqueue.client.queue.model.{ DuplicatePolicy, Message }
import zio.Duration


/**
 * An ask to hand a message to a key's queue, to be appended after a delay rather than now.
 *
 * Until it falls due no consumer sees it; from then on it is an ordinary message of its key. Its id is what makes
 * a repeated call harmless: a message with this id already scheduled for the key wins, and this one is `Ignored`.
 * An id still queued for the key when it falls due is the same message, so this one is then discarded, as a
 * repeated enqueue would be. With `DuplicatePolicy.Replace`, this one takes the earlier schedule's place, content and
 * due time, and once due it replaces a queued copy's content instead of being discarded.
 *
 * @param queue which queue to send to
 * @param message what to send, already written by an encoder
 * @param deliverAfter how long from now it becomes claimable, measured on the service's clock; must be greater than
 *                     zero and within the service's horizon (7 days by default)
 * @param duplicatePolicy what it does to a message with the same id already scheduled, and once due queued, for its key
 */
final case class ScheduleRequest(
  queue: String,
  message: Message.Outgoing,
  deliverAfter: Duration,
  duplicatePolicy: DuplicatePolicy = DuplicatePolicy.KeepFirst,
)
