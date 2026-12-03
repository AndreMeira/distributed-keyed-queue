package homelab.keyedqueue.client.queue.model


/**
 * What a message does to one with the same id already in its key's backlog: queued, in flight, or scheduled.
 */
enum DuplicatePolicy:

  /**
   * The message already there wins, and this one is accepted and dropped. The default, and what makes a retry of an
   * at-least-once send harmless.
   */
  case KeepFirst

  /**
   * This message's content replaces the one already there, which keeps its place in line, and its delivery count
   * starts again. A copy in flight stays with its consumer, whose settle of that id is then a no-op on the message:
   * the replacement is delivered by the next claim. Identical content, `sent_at` aside, changes nothing. A scheduled copy is replaced
   * too, due time included.
   */
  case Replace
