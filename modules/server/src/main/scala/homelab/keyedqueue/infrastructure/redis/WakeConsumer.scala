package homelab.keyedqueue.infrastructure.redis


import homelab.common.messaging.Consumer
import homelab.keyedqueue.domain.service.readiness.{ ReadinessSignal, ReadinessSignalConsumer }
import homelab.keyedqueue.infrastructure.redis.keys.{ KeyLayout, RedisKey }
import homelab.keyedqueue.infrastructure.redis.script.LuaScript
import io.lettuce.core.XReadArgs.StreamOffset
import io.lettuce.core.{ Limit, Range, StreamMessage, XReadArgs }
import zio.*

import scala.jdk.CollectionConverters.*


/**
 * The wake streams, as a [[Consumer.Batched]] of [[ReadinessSignal]]s: everything about Redis that the
 * wake path needs, behind one `consume`.
 *
 * One reader per partition — a blocking `XREAD` holds its connection for the whole wait and may not span
 * slots — feeding one queue that `consume` drains, so a caller sees a single intake however the streams are
 * spread. A batch is what had accumulated rather than what one read returned, and repeated names within it
 * collapse. A read that fails does not reach the caller: the reader backs off and carries on from the id it
 * already holds.
 *
 * See `docs/architecture/readiness-and-wake.md`.
 *
 * @param connection the blocking connections the streams are read on
 * @param layout which partitions there are, and the stream each one announces on
 * @param positions wake stream -> the last entry id read from it; the key set never changes
 * @param wakes what the readers fill and `consume` drains
 * @param block how long one read waits before going round again
 */
final class WakeConsumer(
  connection: Connection,
  layout: KeyLayout,
  positions: Ref[Map[RedisKey, WakeConsumer.EntryId]],
  wakes: Queue[ReadinessSignal],
  block: Duration,
) extends ReadinessSignalConsumer:

  /**
   * Take everything that has arrived, waiting for the first, and hand it over as one batch.
   *
   * @param logic what to do with the batch
   * @tparam E2 the widened error, admitting `logic`'s failures
   * @return noop once the batch is handled
   */
  override def consume[E2 >: RedisFailure](logic: Chunk[ReadinessSignal] => IO[E2, Unit]): IO[E2, Unit] =
    wakes.takeBetween(1, WakeConsumer.drain).flatMap(batch => logic(batch.distinct))

  /**
   * Read every partition's stream, forever, into the queue.
   *
   * @return never completes
   */
  def start: UIO[Nothing] =
    ZIO.foreachParDiscard(layout.partitionIds) { partition =>
      read(partition).flatMap(wakes.offerAll).catchAll(recovered).forever
    } *> ZIO.never

  /**
   * Check that every partition has a connection to read on, before any reader is forked.
   *
   * A partition without one is this code wired wrong, and a reader cannot report it: its loop retries every
   * failure, so the mistake would show up as a stream nobody reads. Refusing here makes it a
   * startup failure instead.
   *
   * @return noop; aborts with `PartitionConnectionMissing` when a partition has no connection
   */
  def reachable: IO[RedisFailure, Unit] =
    ZIO.foreachDiscard(layout.partitionIds): partition =>
      connection.provideBlocking(partition)(ZIO.unit)

  /**
   * Record where each stream this will read stands right now.
   *
   * Taken from the same stream set the reads are issued with, so what is positioned is exactly what will be
   * read.
   *
   * @return noop; aborts with `Unavailable` when a position cannot be read
   */
  def positioned: IO[RedisFailure, Unit] =
    connection.provide:
      ZIO
        .foreach(layout.wakeStreamKeys.toChunk)(position)
        .flatMap(resolved => positions.set(resolved.toMap))

  /**
   * What a failed read leaves behind: a pause before trying again.
   *
   * No gap is reported: the stream replays, so the next read resumes from the id this one holds and a
   * failure delays entries rather than losing them. A trim while the reader was away costs latency — a
   * waiter sleeps until its recheck or its patience — and never work. A reader that lands here every round
   * has degraded into interval polling. Nothing in DKQ reports it: the read is not traced (the Java agent's
   * `XREAD` span is the one record), and a log line waits for a logging guideline.
   *
   * @param error why the read failed, not reported
   * @return noop
   */
  private def recovered(error: RedisFailure): UIO[Unit] =
    ZIO.sleep(WakeConsumer.retryBackoff)

  /**
   * One `XREAD` on this partition's stream, resuming from where it was left.
   *
   * @param partition the partition whose wake stream to read
   * @return what the entries announce; one naming no known kind is dropped; aborts with `Unavailable` when
   *         the read fails
   */
  private def read(partition: KeyLayout.Partition): IO[RedisFailure, Chunk[ReadinessSignal]] =
    for
      stream     = layout.wakeStream(partition)
      current   <- positions.get
      from       = current.getOrElse(stream, WakeConsumer.EntryId.beginning)
      delivered <- entries(partition, StreamOffset.from[String](stream, from))
      _         <- recordPosition(delivered)
    yield Chunk.fromIterable(delivered.flatMap(WakeConsumer.wakeOf))

  /**
   * Move each stream's position to the last entry it delivered.
   *
   * @param delivered what the read returned, oldest first
   * @return noop
   */
  private def recordPosition(delivered: List[StreamMessage[String, Array[Byte]]]): UIO[Unit] =
    val ahead = delivered.map(entry => RedisKey(entry.getStream) -> WakeConsumer.EntryId(entry.getId)).toMap
    positions.update(_.map((stream, id) => stream -> ahead.getOrElse(stream, id)))

  /**
   * The raw read, on the connection this partition has to itself.
   *
   * @param partition whose connection to block on
   * @param offset what to read, and from where
   * @return the entries that arrived, oldest first; aborts with `Unavailable` when the read fails, and with
   *         `PartitionConnectionMissing` when this partition has no connection to read on
   */
  private def entries(
    partition: KeyLayout.Partition,
    offset: StreamOffset[String],
  ): IO[RedisFailure, List[StreamMessage[String, Array[Byte]]]] =
    connection.provideBlocking(partition):
      Connection.useBlocking: commands =>
        ZIO
          .attemptBlocking:
            commands.xread(XReadArgs.Builder.block(block.toMillis).count(WakeConsumer.count), offset)
          .mapBoth(LuaScript.failure, reply => Option(reply).map(_.asScala.toList).getOrElse(Nil))

  /**
   * Where a wake stream is right now: the id of its last entry, or the beginning when nothing has been
   * appended.
   *
   * Asked on the shared connection: this answers at once, and the per-partition ones are for commands that
   * block.
   *
   * @param stream the wake stream
   * @return the stream, with the id to read after it; aborts with `Unavailable` when the read fails
   */
  private def position(
    stream: RedisKey
  ): ZIO[Connection.Commands, RedisFailure, (RedisKey, WakeConsumer.EntryId)] =
    Connection.use: commands =>
      ZIO
        .fromCompletionStage(commands.xrevrange(stream, Range.unbounded[String](), Limit.create(0, 1)))
        .mapBoth(LuaScript.failure, reply => stream -> WakeConsumer.EntryId(Option(reply)))


object WakeConsumer:

  /**
   * The most entries one read may return — a cap on a single reply, not a batch to fill. A high count costs
   * nothing in latency (a read returns as soon as one entry exists) and buys catch-up for a reader that
   * fell behind.
   */
  private val count: Long = 1000

  /** The most wakes one `consume` drains at once; a burst larger than this arrives as several batches. */
  private val drain: Int = 1000

  /** How long to wait after a failed read; short, because a retrying reader is a reader hearing nothing. */
  private val retryBackoff: Duration = 200.millis

  /**
   * Where a reader has got to in a stream: the id of the last entry it was handed.
   *
   * A stream's name and a position in it are both strings, and they travel together. Naming this one is
   * what stops the pair being passed the wrong way round, which would compile and resume from a position
   * that means nothing.
   */
  type EntryId = EntryId.Type

  object EntryId:

    opaque type Type <: String = String

    /** Where a stream nothing has been appended to stands: read after this and the first entry is next. */
    val beginning: EntryId = "0-0"

    /**
     * An id, trusted.
     *
     * @param value the id as Redis reported it
     * @return the id
     */
    def apply(value: String): EntryId = value

    /**
     * Where a stream stands, from what `XREVRANGE … COUNT 1` answered: the id of its newest entry, or
     * [[beginning]] when the stream is empty or has never been written.
     *
     * @param reply what Redis answered, absent when it answered nothing at all
     * @return the id to read after
     */
    def apply(reply: Option[java.util.List[StreamMessage[String, Array[Byte]]]]): EntryId =
      reply.flatMap(_.asScala.toList.headOption).map(_.getId).getOrElse(beginning)

  /**
   * A consumer over every partition's wake stream, not yet positioned and not yet reading.
   *
   * Starting it is three steps, in this order, and `Module.init` takes them: [[reachable]], so a partition
   * with no connection fails startup; [[positioned]], which resolves "from now" to a concrete id per
   * stream, so every read resumes from a fixed point and nothing appended between two reads is stepped
   * over; then [[start]], forked. Reading before positioning would read each stream from its beginning.
   *
   * @param connection the blocking connections to read on, and the shared one that resolves the positions
   * @param layout which partitions there are, and the stream each one announces on
   * @param block how long one read waits before going round again
   * @return the consumer, with nothing running yet; never fails
   */
  def make(connection: Connection, layout: KeyLayout, block: Duration): ZIO[Scope, RedisFailure, WakeConsumer] =
    for
      wakes     <- Queue.unbounded[ReadinessSignal]
      positions <- Ref.make(Map.empty[RedisKey, EntryId])
    yield WakeConsumer(connection, layout, positions, wakes, block)

  /**
   * What an entry announces: the kind of thing, and its name.
   *
   * Both fields are required, so an entry missing either — or naming a kind this code does not have — is
   * not something this can deliver, and is reported as nothing to deliver.
   *
   * @param entry one stream entry
   * @return what it announces, absent when either field cannot be read
   */
  private def wakeOf(entry: StreamMessage[String, Array[Byte]]): Option[ReadinessSignal] =
    for
      body <- Option(entry.getBody)
      kind <- Option(body.get("kind")).map(field)
      name <- Option(body.get("name")).map(field)
      wake <- ReadinessSignal.read(kind, name)
    yield wake

  /**
   * One entry field, as it was written.
   *
   * @param bytes the field's value
   * @return its text
   */
  private def field(bytes: Array[Byte]): String = String(bytes, "UTF-8")
