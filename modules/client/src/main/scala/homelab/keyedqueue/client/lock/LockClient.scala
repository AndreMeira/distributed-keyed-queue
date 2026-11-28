package homelab.keyedqueue.client.lock


import homelab.keyedqueue.client.lock.managed.GrpcClient
import homelab.keyedqueue.client.lock.model.Hold
import homelab.keyedqueue.client.lock.request.*
import homelab.keyedqueue.client.lock.response.*
import homelab.keyedqueue.client.{ Endpoint, ServiceError }
import homelab.keyedqueue.v1.ZioKeyedLockService.KeyedLockClient
import io.grpc.ManagedChannelBuilder
import scalapb.zio_grpc.ZManagedChannel
import zio.*


/**
 * The lock service's four calls, in Scala types.
 *
 * One method per RPC and nothing withheld: the fence is in [[model.Hold]], the wait is the caller's, and
 * try-acquire is its own verb rather than a wait of zero, which the service refuses. What `v1.AcquireResponse` states
 * as a flag and three fields arrives here as a choice.
 */
trait LockClient:

  /**
   * Take the named lock, waiting up to the request's `maxWait` for a holder to release it.
   *
   * @param request the lock, how long to hold it, and how long to wait
   * @return the grant, or `Unavailable` when the wait elapsed; aborts with `Rejected` when the request is
   *         malformed, or `Unreachable` when the deployment did not answer
   */
  def acquire(request: AcquireRequest): IO[ServiceError, AcquireResponse]

  /**
   * Take the named lock only if it is free and unqueued right now.
   *
   * @param request the lock, and how long to hold it
   * @return the grant, or `Unavailable` when somebody holds it or is already queued for it; aborts with
   *         `Rejected` when the request is malformed, or `Unreachable` when the deployment did not answer
   */
  def tryAcquire(request: TryAcquireRequest): IO[ServiceError, AcquireResponse]

  /**
   * Give up a lock this caller holds, so a waiter may take it.
   *
   * @param request the handle the grant came with
   * @return whether it applied; aborts with `Rejected` when the receipt is not one the service issued
   */
  def release(request: ReleaseRequest): IO[ServiceError, ReleaseResponse]

  /**
   * Push a held lease forward.
   *
   * @param request the handle the grant came with, and how much longer to hold it
   * @return the new deadline, or `Lost` when the hold is gone; aborts with `Rejected` when the receipt is
   *         not one the service issued
   */
  def refresh(request: RefreshRequest): IO[ServiceError, RefreshResponse]


object LockClient:

  /**
   * Dial a deployment, closed with the scope.
   *
   * @param endpoint where it answers
   * @return the client; aborts with `Failed` when the channel cannot be built
   */
  def scoped(endpoint: Endpoint): ZIO[Scope, ServiceError, LockClient] =
    scoped(ZManagedChannel(channel(endpoint)), endpoint.patience)

  /**
   * Dial over a channel the caller built, for TLS, interceptors or an in-process transport.
   *
   * @param channel the channel to talk over, closed with the scope
   * @param patience how long a call may take beyond what it was asked to wait for
   * @return the client; aborts with `Failed` when the stub cannot be built
   */
  def scoped(channel: ZManagedChannel, patience: Duration = 10.seconds): ZIO[Scope, ServiceError, LockClient] =
    KeyedLockClient.scoped(channel).map(GrpcClient(_, patience)).mapError(dialling)

  /**
   * What a failure to dial amounts to in this client's terms.
   *
   * The transport raises before any call is made, so there is no status to read: what a caller can do
   * about it is look at the cause.
   *
   * @param cause what the transport raised
   * @return the error to report
   */
  private def dialling(cause: Throwable): ServiceError =
    ServiceError.Failed(cause)

  /**
   * The channel an endpoint describes.
   *
   * @param endpoint where the deployment answers
   * @return the builder, ready to dial
   */
  private def channel(endpoint: Endpoint): ManagedChannelBuilder[?] =
    val builder = ManagedChannelBuilder.forAddress(endpoint.host, endpoint.port)
    if endpoint.plaintext then builder.usePlaintext() else builder
