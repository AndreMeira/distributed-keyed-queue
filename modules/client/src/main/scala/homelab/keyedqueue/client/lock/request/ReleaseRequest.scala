package homelab.keyedqueue.client.lock.request

import homelab.keyedqueue.client.lock.model.Receipt

/**
 * An ask to give up a lock this caller holds, so a waiter may take it.
 *
 * @param receipt the handle the grant came with
 */
final case class ReleaseRequest(receipt: Receipt)
