package homelab.keyedqueue.domain.service.readiness


import homelab.keyedqueue.domain.types.QueueName
import zio.*


/**
 * One readiness token per queue: offered when a key becomes claimable, taken by the consumer that acts on it.
 *
 * A token says "there may be something to claim"; what to do about one, and what becomes of it afterwards, is
 * the taker's. A token offered with nobody waiting is kept for the next look, and repeats collapse into one, so
 * a spare costs one look and cannot pile up.
 *
 * See `docs/architecture/readiness-and-wake.md`.
 *
 * @param queues queue → its token buffer, made on first use
 */
final class QueueReadiness(queues: Ref[Map[QueueName, Queue[Unit]]]):

  /**
   * Announce that a queue may have work. Repeated announcements with nobody waiting collapse into one.
   *
   * @param queue what became claimable
   * @return noop
   */
  def ready(queue: QueueName): UIO[Unit] =
    buffer(queue).flatMap(_.offer(())).unit

  /**
   * Announce every queue this instance knows of: what a reported gap ([[ReadinessSignal.Gap]]) asks for, since
   * any of them may have been announced and missed.
   *
   * @return noop
   */
  def readyAll: UIO[Unit] =
    queues.get.flatMap(current => ZIO.foreachDiscard(current.keys)(ready))

  /**
   * A signal for this queue's tokens.
   *
   * Every subscriber to a name shares its one buffer, so a token one takes another does not see. A taker
   * that wants the next subscriber to look offers the token back through [[ready]].
   *
   * @param queue the queue to take tokens for
   * @return the signal
   */
  def subscribe(queue: QueueName): UIO[QueueReadiness.Signal] =
    buffer(queue).map(QueueReadiness.Signal(_))

  /**
   * A queue's token buffer, made on first use and starting with a token, so a queue nobody has announced still
   * gets one look. Two callers racing on a new name both build a buffer; one wins, and the other takes the
   * winner's and discards its own.
   *
   * @param name the queue whose buffer is wanted
   * @return the buffer
   */
  private def buffer(name: QueueName): UIO[Queue[Unit]] =
    for {
      // get or create the token queue
      queue <- queues.get.flatMap: known =>
                 known.get(name) match
                   case Some(q) => ZIO.succeed(q)
                   case None    => Queue.sliding[Unit](1).tap(_.offer(()))

      // get or install the token queue
      installed <- queues.modify: known =>
                     known.get(name) match
                       case Some(raced) => raced -> known
                       case None        => queue -> known.updated(name, queue)
    } yield installed


object QueueReadiness:

  /**
   * What a consumer waits on.
   *
   * @param buffer the queue's token buffer
   */
  final class Signal(buffer: Queue[Unit]):

    /**
     * Take a token, waiting at most `patience` for one.
     *
     * A token is put back when the wait gives up or is interrupted, since a give-up cannot tell whether it took
     * one; the buffer holds one, so a spare costs one look and cannot pile up
     * (`docs/architecture/readiness-and-wake.md`).
     *
     * @param patience the longest to wait
     * @return whether a token was taken; never fails
     */
    def await(patience: Duration): UIO[Boolean] =
      ZIO.uninterruptibleMask: restore =>
        restore(buffer.take.timeout(patience))
          .onInterrupt(buffer.offer(()))
          .flatMap:
            case Some(_) => ZIO.succeed(true)
            case None    => buffer.offer(()).as(false)

  /**
   * An empty registry, with no queues yet.
   *
   * @return the registry
   */
  def make: UIO[QueueReadiness] =
    Ref.make(Map.empty[QueueName, Queue[Unit]]).map(QueueReadiness(_))
