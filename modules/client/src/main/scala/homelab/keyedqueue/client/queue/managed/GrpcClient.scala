package homelab.keyedqueue.client.queue.managed


import homelab.keyedqueue.client.ServiceError
import homelab.keyedqueue.client.codec.{ Protos, QueueCodecs }
import homelab.keyedqueue.client.queue.QueueClient
import homelab.keyedqueue.client.queue.request.*
import homelab.keyedqueue.client.queue.response.*
import homelab.keyedqueue.v1
import homelab.keyedqueue.v1.ZioKeyedQueueService.KeyedQueueClient
import io.grpc.{ CallOptions, StatusException }
import scalapb.zio_grpc.ClientTransform
import zio.*

import java.util.concurrent.TimeUnit


/**
 * The queue client over the generated stub.
 *
 * Every method is the same three steps — build the request, make the call, read the answer — so the
 * translation stays in one place and a reader comparing a method to its RPC sees nothing else.
 *
 * Every call carries a deadline, so one that does not come back does not hold the caller: the transport
 * gives up and the failure is read like any other. A dequeue is allowed its own wait on top, because
 * blocking for work is what it is for.
 *
 * @param stub the generated client, already dialled
 * @param patience how long a call may take beyond what it was asked to wait for
 */
final private[client] class GrpcClient(stub: KeyedQueueClient, patience: Duration) extends QueueClient:

  /**
   * One `Enqueue` call, stamped with the moment it was sent.
   *
   * @param request where it goes, what it is, and what it does to a message with the same id
   * @return how deep the key is now; aborts with the [[ServiceError]] a transport failure amounts to
   */
  override def enqueue(request: EnqueueRequest): IO[ServiceError, EnqueueResponse] =
    for
      now    <- Clock.instant
      encoded = QueueCodecs.encode(request, now)
      answer <- call(within(patience).enqueue(encoded))
    yield QueueCodecs.decode(answer)

  /**
   * One `Schedule` call, stamped with the moment it was sent.
   *
   * @param request where it goes, what it is, how long until it is due, and what it does to a message with the
   *                same id
   * @return which schedule it will arrive by; aborts with the [[ServiceError]] a transport failure amounts to,
   *         or `Unreadable` when the answer carries no usable delay
   */
  override def schedule(request: ScheduleRequest): IO[ServiceError, ScheduleResponse] =
    for
      now    <- Clock.instant
      encoded = QueueCodecs.encode(request, now)
      answer <- call(within(patience).schedule(encoded))
      read   <- ZIO.fromEither(QueueCodecs.decode(answer))
    yield read

  /**
   * One `Dequeue` call, which blocks on the service until work arrives or the wait elapses.
   *
   * @param request which queue, how long to block, and the most messages to claim at once
   * @return the claim, or that nothing became ready; aborts with the [[ServiceError]] a transport failure
   *         amounts to
   */
  override def dequeue(request: DequeueRequest): IO[ServiceError, DequeueResponse] =
    for
      encoded = v1.DequeueRequest(request.queue, Some(Protos.encode(request.maxWait)), request.maxBatch)
      answer <- call(within(request.maxWait + patience).dequeue(encoded))
      read   <- ZIO.fromEither(QueueCodecs.decode(answer))
    yield read

  /**
   * One `Settle` call, naming some or all of a claim's messages.
   *
   * @param request the claim, what became of each message named, and how long a failure holds the key back
   * @return whether it applied; aborts with the [[ServiceError]] a transport failure amounts to
   */
  override def settle(request: SettleRequest): IO[ServiceError, SettleResponse] =
    for
      encoded = v1.SettleRequest(request.receipt, Some(Protos.encode(request.retryAfter)), request.verdicts.map(QueueCodecs.encode))
      answer <- call(within(patience).settle(encoded))
      read   <- ZIO.fromEither(QueueCodecs.decode(answer))
    yield read

  /**
   * One `Heartbeat` call, renewing everything this consumer holds at once.
   *
   * @param request everything it believes it holds
   * @return the new deadline and what it no longer holds; aborts with the [[ServiceError]] a transport
   *         failure amounts to
   */
  override def heartbeat(request: HeartbeatRequest): IO[ServiceError, HeartbeatResponse] =
    for
      encoded = v1.HeartbeatRequest(request.receipts)
      answer <- call(within(patience).heartbeat(encoded))
      read   <- ZIO.fromEither(QueueCodecs.decode(answer))
    yield read

  /**
   * The stub, for a call the transport gives up on after a while.
   *
   * A deadline rather than an interruption: settling runs where a caller's interruption does not reach,
   * so a call that never answers there is one nothing else can stop.
   *
   * @param deadline how long the call may take
   * @return the stub, bounded
   */
  private def within(deadline: Duration): KeyedQueueClient =
    stub.transform(ClientTransform.mapCallOptions(by(deadline)))

  /**
   * A deadline on a call's options.
   *
   * @param deadline how long the call may take
   * @param options what the call would have been made with
   * @return them, with the deadline
   */
  private def by(deadline: Duration)(options: CallOptions): CallOptions =
    options.withDeadlineAfter(deadline.toMillis, TimeUnit.MILLISECONDS)

  /**
   * Make one call, reporting a transport failure in this client's terms.
   *
   * @param rpc the call to make
   * @tparam A what it answers with
   * @return the answer; aborts with the [[ServiceError]] the failure amounts to
   */
  private def call[A](rpc: IO[StatusException, A]): IO[ServiceError, A] =
    rpc.mapError(Protos.failure)
