package homelab.keyedqueue.domain.service.readiness

import homelab.keyedqueue.domain.types.{ LockName, QueueName }


/**
 * What a reader of the wake streams hands on: a name that became ready, or a gap, meaning the reader may have
 * missed announcements.
 */
enum ReadinessSignal:

  /**
   * A queue that may have work.
   *
   * @param name the queue
   */
  case Queue(name: QueueName)

  /**
   * A lock that came free.
   *
   * @param name the lock
   */
  case Lock(name: LockName)

  /** The reader may have missed announcements, so every name is to be treated as possibly ready. */
  case Gap


object ReadinessSignal:

  /**
   * The wake an entry's two fields state.
   *
   * `q` and `l` are what the Lua writes into stored entries, so the tokens are part of the stored schema:
   * changing either means bumping `KeyLayout.schemaVersion` with it.
   *
   * @param kind the entry's `kind` field
   * @param name the entry's `name` field
   * @return the wake, absent when no kind goes by that token
   */
  def read(kind: String, name: String): Option[ReadinessSignal] = kind match
    case "q" => Some(Queue(QueueName(name)))
    case "l" => Some(Lock(LockName(name)))
    case _   => None
