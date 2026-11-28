package homelab.keyedqueue.client.queue.request


import homelab.keyedqueue.client.queue.model.Receipt
import zio.Chunk


/**
 * An ask to renew every claim a consumer still holds, in one call.
 *
 * @param receipts everything it believes it holds; empty is legal
 */
final case class HeartbeatRequest(receipts: Chunk[Receipt])
