package homelab.keyedqueue.infrastructure.redis


import homelab.common.monitor.Monitor
import homelab.keyedqueue.domain.model.queue.{ Claim, Grant, ScheduledSubmission, Settlement, Submission }
import homelab.keyedqueue.domain.service.persistence.QueueStore
import homelab.keyedqueue.infrastructure.codecs.storage.StoredMessage
import homelab.keyedqueue.domain.types.*
import homelab.keyedqueue.infrastructure.redis.keys.{ KeyLayout, QueueKeys }
import homelab.keyedqueue.infrastructure.redis.script.QueueScripts
import homelab.keyedqueue.infrastructure.redis.script.queue.{ BackoffScript, ClaimScript, MoveScript, RenewScript }
import zio.*

import java.time.Instant


/**
 * The queue over Redis.
 *
 * Nothing here blocks in Redis: every operation is one script that answers at once, so they all share a
 * single connection. The only command in the process that parks is the wake path's `XREAD`, on connections
 * of its own — see [[WakeConsumer]].
 *
 * A claim is granted in one call, so a key is either queued or claimed and the lease is the only thing that
 * expires: no connection announces itself, and nothing has to be kept alive on its behalf.
 *
 * Everything that reaches the substrate opens a span, and none of it records a metric — the RPC above
 * already counts and times what a caller asked for. `attempt` is traced although it is private, because it
 * is the one that repeats: its span count shows the redundant attempts a lost race pays for.
 *
 * See `docs/architecture/redis-connections.md` and `docs/research/redis-keyed-queue.md`.
 *
 * @param monitor what each call on the substrate is traced against
 * @param connection where its connection comes from
 * @param scripts the loaded script digests
 * @param leaseTtl how long a claim survives without a heartbeat
 */
final class RedisQueueStore(
  monitor: Monitor,
  connection: Connection,
  scripts: QueueScripts,
  layout: KeyLayout,
  val leaseTtl: Duration,
) extends QueueStore:

  /**
   * One `enqueue` call. The conditional add inside it is what keeps a key in `ready` at most once, and so
   * cannot be split into a read and a write here.
   *
   * The message is serialised here rather than by the caller: what a message looks like at rest is this
   * adapter's choice — see [[StoredMessage]].
   *
   * @param submission the queue to append in, and the message; the key it carries decides where it lands
   * @return the key's depth after the append
   */
  override def enqueue(submission: Submission): IO[RedisFailure, Long] =
    monitor.trace("RedisQueueStore.enqueue"):
      connection.provide:
        scripts.enqueue.execute(layout.queue(submission.queue), submission.message, submission.duplicatePolicy)

  /**
   * Claim whatever is claimable, without waiting.
   *
   * @param queue the queue to claim from
   * @param batch how much to take
   * @return the claim, or `None` when nothing was claimable; aborts with `RedisFailure` when the store fails
   */
  override def attemptClaim(queue: QueueName, batch: Int): IO[RedisFailure, Option[Grant]] =
    monitor.trace("RedisQueueStore.attemptClaim"):
      connection.provide:
        val keys = layout.queue(queue)
        scripts.claim
          .execute(keys, leaseTtl, batch)
          .map:
            case None          => None
            case Some(claimed) => Some(granted(keys, claimed))

  /**
   * One `settle` call, which checks the token every time and advances it only when the claim ends — a
   * partial settle has to leave the receipt usable for the rest of the batch.
   *
   * So it is not the fence that makes a replay harmless here: settling removes the id from the claim's
   * owned set, and removing it a second time finds nothing. The fence is what invalidates the receipt
   * once the claim is over, or once the watchdog has revoked it.
   *
   * @param settlement the claim, what became of the messages it names, and any backoff
   * @return whether it applied
   */
  override def settle(settlement: Settlement): IO[RedisFailure, Boolean] =
    monitor.trace("RedisQueueStore.settle"):
      connection.provide:
        scripts.settle.execute(layout.queue(settlement.claim.queue), settlement)

  /**
   * One `renew` call per queue, because claims are namespaced by queue while a caller's receipts are not:
   * a consumer holding work in three queues costs three round trips here.
   *
   * No worker entry is written, because there are none: a consumer is known by its receipts, and its
   * claims are found by fence token.
   *
   * @param claims every claim the caller still holds, across any number of queues
   * @return the new deadline and the claims already revoked
   */
  override def renew(claims: Chunk[Claim]): IO[RedisFailure, (Instant, Chunk[Claim])] =
    monitor.trace("RedisQueueStore.renew"):
      connection.provide:
        ZIO
          .foreach(claims.groupBy(_.queue).toList): (queue, held) =>
            scripts.renew.execute(layout.queue(queue), leaseTtl, held).map(renewed(held, _))
          .map: results =>
            val (when, chunk) = results.unzip
            when.maxOption.getOrElse(Instant.EPOCH) -> Chunk.fromIterable(chunk).flatten

  /**
   * One `sweep` call, the reclaim of lapsed claims.
   *
   * @param queue the queue to repair
   * @param limit the most entries to handle in one pass
   * @return what it repaired
   */
  override def sweep(queue: QueueName, limit: Int): IO[RedisFailure, QueueStore.Swept] =
    monitor.trace("RedisQueueStore.sweep"):
      connection.provide:
        scripts.sweep.execute(layout.queue(queue), limit)

  /**
   * One `schedule` call, in the partition the queue falls in. Whether the id is already scheduled and the
   * recording are one script, so two racing schedules for one id cannot both be recorded.
   *
   * @param scheduled where the message goes, the message, and how long until it is due
   * @return whether it was recorded, and how long until the recorded schedule is due
   */
  override def schedule(scheduled: ScheduledSubmission): IO[RedisFailure, QueueStore.Scheduled] =
    monitor.trace("RedisQueueStore.schedule"):
      connection.provide:
        scripts.schedule.execute(layout.schedule(scheduled.submission.queue), scheduled)

  /**
   * One `move` call per partition, all of them at once and every one tried even when another fails, so an
   * unreachable node does not stop the moves on every partition after it.
   *
   * The result is all or nothing: a partition that fails fails the call, with the first failure. The reachable
   * partitions are still moved; only their report is lost, and the message scheduler's backstop retries. Reporting the
   * reachable ones' next due time instead would only matter on a cluster with a node down, which is outside the
   * scope DKQ assumes (`docs/research/tick-driven-mover.md`).
   *
   * Each partition's next due time is "in X ms" as of when its script ran, on the store's clock. It is counted from
   * when the calls were sent, on this service's clock: every script runs after its call is sent, so the instant
   * reported is never later than the real next due time, and early by at most the time a call took to reach its
   * script.
   *
   * @param limit the most entries one partition's call moves
   * @return the partitions' results combined; aborts with the first partition's failure when any failed
   */
  override def moveDue(limit: Int): IO[RedisFailure, QueueStore.Moved] =
    monitor.trace("RedisQueueStore.moveDue"):
      connection.provide:
        for
          sent    <- Clock.instant
          results <- ZIO.validatePar(layout.schedules)(scripts.move.execute(_, limit))
                       .withParallelism(layout.partitions)
                       .mapError(_.head)
        yield moved(sent, results)

  /**
   * The partitions' answers as one move: counts summed, full if any partition was, and the earliest next due time.
   *
   * @param sent when the calls were sent, which each answer's next due time is counted from
   * @param outputs every partition's answer
   * @return what the move did across every partition
   */
  private def moved(sent: Instant, outputs: Chunk[MoveScript.Output]): QueueStore.Moved =
    outputs.foldLeft(QueueStore.Moved(0, 0, false, None)) { (total, output) =>
      QueueStore.Moved(
        moved = total.moved + output.moved,
        discarded = total.discarded + output.discarded,
        full = total.full || output.full,
        nextDueAt = earliest(total.nextDueAt, dueAt(sent, output.nextDueIn)),
      )
    }

  /**
   * One `backoff` call per partition, all of them at once and every one tried even when another fails, as for
   * [[moveDue]], and all or nothing as it is; each partition's next end is counted from when the calls were sent,
   * as for [[moveDue]].
   *
   * @param limit the most backoffs one partition's call releases
   * @return the partitions' results combined; aborts with the first partition's failure when any failed
   */
  override def releaseDue(limit: Int): IO[RedisFailure, QueueStore.Released] =
    monitor.trace("RedisQueueStore.releaseDue"):
      connection.provide:
        for
          sent    <- Clock.instant
          results <- ZIO.validatePar(layout.backoffs)(scripts.backoff.execute(_, limit))
                       .withParallelism(layout.partitions)
                       .mapError(_.head)
        yield released(sent, results)

  /**
   * The partitions' answers as one release: counts summed, full if any partition was, and the earliest next end.
   *
   * @param sent when the calls were sent, which each answer's next end is counted from
   * @param outputs every partition's answer
   * @return what the release did across every partition
   */
  private def released(sent: Instant, outputs: Chunk[BackoffScript.Output]): QueueStore.Released =
    outputs.foldLeft(QueueStore.Released(0, false, None)) { (total, output) =>
      QueueStore.Released(
        released = total.released + output.released,
        full = total.full || output.full,
        nextDueAt = earliest(total.nextDueAt, dueAt(sent, output.nextDueIn)),
      )
    }

  /**
   * A partition's next due time as an instant, counted from when its call was sent.
   *
   * @param sent when the call was sent
   * @param nextDueIn the delay the partition reported, as of when its script ran, if any
   * @return the instant, never later than the real due time; `None` when there was none
   */
  private def dueAt(sent: Instant, nextDueIn: Option[Duration]): Option[Instant] =
    nextDueIn match
      case Some(delay) => Some(sent.plus(delay))
      case None        => None

  /**
   * The earlier of two optional instants.
   *
   * @param left one
   * @param right the other
   * @return the earlier, or whichever is present, or `None`
   */
  private def earliest(left: Option[Instant], right: Option[Instant]): Option[Instant] =
    (left, right) match
      case (Some(a), Some(b)) => Some(if a.isBefore(b) then a else b)
      case (Some(a), None)    => Some(a)
      case (None, other)      => other

  /**
   * The claim a granted reply amounts to.
   *
   * The reply names the key the script chose; only this caller knows which queue it was chosen from, which
   * is why the script answers with less than a `Grant`.
   *
   * @param keys the queue that was claimed from
   * @param claimed what the script granted
   * @return the claim, as the port promises it
   */
  private def granted(keys: QueueKeys, claimed: ClaimScript.Claimed): Grant =
    Grant(Claim(keys.queue, claimed.key, claimed.token), claimed.batch, claimed.deadline, leaseTtl, claimed.backlog)

  /**
   * Match the keys a beat could not renew back to the claims it was sent with.
   *
   * The script reports keys, and the caller has to stop working *claims* — a key alone would not say which
   * claim it lost, which is why only the beat that was sent can pair them up.
   *
   * @param held the claims the beat carried
   * @param reply the deadline every renewed claim now carries, and the keys that were not renewed
   * @return the deadline, and the claims that had already been revoked
   */
  private def renewed(held: Chunk[Claim], reply: RenewScript.Output): (Instant, Chunk[Claim]) =
    (reply.renewedUntil, held.filter(claim => reply.lost.toSet.contains(claim.key)))
