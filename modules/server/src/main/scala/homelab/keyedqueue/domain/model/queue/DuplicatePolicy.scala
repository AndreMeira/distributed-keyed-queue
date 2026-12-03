package homelab.keyedqueue.domain.model.queue


/**
 * What a message does to one with the same id already in its key's backlog: queued, in flight, or scheduled.
 *
 * Asked per message by its producer, so a producer that sends state (only the latest is worth delivering) and one
 * that sends events (a repeat is a retry) can share a queue.
 */
enum DuplicatePolicy:

  /**
   * The message already there wins, and this one is accepted and dropped (D5).
   *
   * The default, and what makes a producer retrying an at-least-once send harmless: the repeat is not delivered
   * twice.
   */
  case KeepFirst

  /**
   * This message's content replaces the one already there, which keeps its place in its key's line.
   *
   * Its delivery count starts again. A copy in flight is not touched: its consumer already has it, and its settle
   * of that id is a no-op on the message, so the replaced content is delivered by the next claim. Identical bytes
   * change nothing, so a retry of the same content is still harmless. A scheduled copy is replaced too, due time
   * included. See `docs/architecture/guarantees.md`, D6.
   */
  case Replace
