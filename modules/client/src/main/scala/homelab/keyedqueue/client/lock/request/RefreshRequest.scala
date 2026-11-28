package homelab.keyedqueue.client.lock.request


import homelab.keyedqueue.client.lock.model.Receipt
import zio.Duration


/**
 * An ask to push a held lease forward.
 *
 * @param receipt the handle the grant came with
 * @param ttl how much longer to hold it, from now
 */
final case class RefreshRequest(receipt: Receipt, ttl: Duration)
