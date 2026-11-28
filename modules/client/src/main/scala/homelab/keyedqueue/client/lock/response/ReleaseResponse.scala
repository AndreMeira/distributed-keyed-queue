package homelab.keyedqueue.client.lock.response

/**
 * What giving up a lock answered.
 *
 * @param released whether it applied; `false` says the hold had already been revoked
 */
final case class ReleaseResponse(released: Boolean)
