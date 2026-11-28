package homelab.keyedqueue.client.lock.request

import zio.Duration

/**
 * An ask to take the named lock, waiting up to `maxWait` for a holder to release it.
 *
 * @param name the lock to take
 * @param ttl how long the hold survives without a refresh
 * @param maxWait how long to wait for it; the service clamps this to its own ceiling
 */
final case class AcquireRequest(name: String, ttl: Duration, maxWait: Duration)
