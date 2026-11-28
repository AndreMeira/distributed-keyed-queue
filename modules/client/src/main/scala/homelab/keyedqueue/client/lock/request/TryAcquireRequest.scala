package homelab.keyedqueue.client.lock.request

import zio.Duration

/**
 * An ask to take the named lock only if it is free and unqueued right now.
 *
 * @param name the lock to take
 * @param ttl how long the hold survives without a refresh
 */
final case class TryAcquireRequest(name: String, ttl: Duration)
