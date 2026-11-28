---
title: "What dkq guarantees — the invariants a consumer may rely on"
type: architecture
status: current
updated: 2026-11-28
tags: [guarantees, invariants, ordering, delivery, scheduling, contract, testing]
---

# What dkq guarantees

The contract, in terms a caller can design against and a test can assert. **No implementation appears
here** — nothing below depends on which store is behind it, and every statement should survive a change of
substrate. If one does not, either the substrate is wrong or this page is.

Two audiences: someone writing a producer or consumer and deciding what their code must handle, and someone
writing tests, for whom each invariant below is meant to read as an assertion.

## The one-sentence version

**A key is worked by one consumer at a time, its messages are handed out in the order they were sent, and
nothing is lost when a consumer dies** — at the cost of at-least-once delivery, and of ordering that is
about *handing out*, not about the order effects land in.

## Vocabulary

- **Queue** — an address. Messages sent to different queues share nothing. Its name is required and may not
  contain `:`; a key and a message id may hold any character.
- **Key** — what ordering and exclusivity are defined by. Chosen by the producer; every message carries one.
- **Message id** — a message's name, unique among the messages currently queued for its key.
- **Claim** — a consumer's exclusive hold on a key, covering one or more of its messages. Identified by a
  **receipt**, and valid until its lease expires.
- **Settle** — reporting what became of a message: acknowledged (done with it) or nacked (not done with it).

---

## Ordering

**O1. Messages for one key are handed out in the order they were enqueued.** For a single key, a consumer
receives message *n* before message *n+1*, on every delivery, including redeliveries.

**O2. A message that is not acknowledged keeps its place.** Nacking, or dying, does not move a message
behind later ones. Its next delivery is still ahead of everything sent after it.

**O3. Ordering is per key and nothing else.** No ordering is promised between different keys, between
queues, or between messages a producer sent concurrently without keying them together.

**O4. Order is about delivery, not about effects.** A consumer holding several messages may acknowledge
them in any order, and may nack one and acknowledge the next. The nacked message is then retried *after*
the later one already ran. If effects for a key must land in order, the consumer must stop at its first
failure — the service will not stop for it.

## Exclusivity

**E1. At most one consumer is authorised to work a key at a time.** While one holds a key, no other
receives any message for it. A consumer that loses its claim — by letting the lease lapse, or by being
declared dead — is no longer authorised, cannot reclaim what it was holding without a fresh claim, and its
settles are refused.

**E2. Authorisation ends the moment the lease does, and a consumer must stop with it.** dkq revokes the
claim and refuses everything the old holder sends. What it **cannot** do is stop that consumer's code from
running: a process that has stalled past its lease — a long pause, a partition — may still be executing a
handler while a new consumer starts on the same key. Nothing the service can do reaches inside a process it
cannot talk to.

This is the one place where "one at a time" depends on the consumer as well as the service, so it is worth
being exact about who owes what:

- **dkq owes:** never hand a key to a second consumer while the first is authorised, and never accept work
  from a consumer that is not.
- **The consumer owes:** stop when it can no longer renew. A handler that outlives its lease must abandon
  what it is doing rather than finish and settle.
- **For effects outside dkq** — a database write, a call to another service — neither of the above is
  enough on its own, because the stalled consumer's write lands before anyone notices. Pass the receipt to
  that system as a fencing token and have it reject a stale one. That is the only way to make "one at a
  time" true end to end.

**E3. A claim covers messages, not the whole key's future.** Messages enqueued for a held key are accepted
and wait; they are not part of the live claim, and the holder may or may not see them.

**E4. Within one claim, working one message at a time is the consumer's job.** A consumer that asks for
several receives several, and nothing prevents it working them concurrently. The service guarantees only
that no *other* consumer has that key. A consumer that parallelises inside its own batch breaks per-key
serialisation, and nothing will report it.

**E5. Nothing is promised about which consumer gets a key**, or in what order keys become claimable
relative to each other.

## Delivery

**D1. At least once.** Every enqueued message is delivered at least once, unless it is acknowledged first.

**D2. Never silently lost.** A message stays queued until it is acknowledged. A consumer that crashes,
stalls, or is partitioned away loses only the acknowledgements it had not sent.

**D3. Duplicates are possible and must be tolerated.** A consumer may finish its work and die before
acknowledging; the message will be delivered again. Handlers must be idempotent, or accept re-running.

These duplicates are *sequential* — the second delivery happens after the first consumer stopped being
authorised. The one case where two consumers can be running handlers at the same moment is E2, and it needs
one of them to have stalled past its own lease.

**D4. `attempt` counts deliveries of that message.** It starts at 1 and rises on every redelivery, whatever
the cause. It is the signal to read for "this message keeps failing". It is counted per key, so two keys sharing a
message id count apart, and a replace (D6) starts it again: to its consumer the new content is a new message.

**D5. Enqueueing the same message id twice for one key is one message** — for as long as the first is still
queued or in flight. Once acknowledged, the same id may be sent again and is a new message. This is a defence
against a producer retry, not a permanent deduplication log. It is the default (`on_duplicate` unset, or
`KEEP_FIRST`); a message may ask to replace the first instead (D6).

**D6. A message sent with `on_duplicate = REPLACE` replaces the one already queued under its id**, for its key:
- **its content takes the other's place in line**, and its `attempt` starts again (D4);
- **a copy in flight stays with its consumer**, and that consumer's settle of the id — ack or nack — changes
  nothing about the message and asks for no backoff: it is about the old content. The claim still ends only once
  its consumer has settled everything it took, so nobody else works the key meanwhile (E1), and the next claim
  gets the replacement;
- **identical content changes nothing**, `sent_at` aside (a client stamps it on every call), so a retry of the same
  content is still delivered once;
- **"latest" means the last to arrive**, not the newest version: a late retry of an older content overwrites a
  newer one. dkq does not read versions.

## Claims and settling

**C1. A claim is valid until its lease expires.** The response says when. Renewing (heartbeat) extends it.

**C2. An expired claim is revoked, and its settles are refused.** After revocation the messages become
available to others; a settle arriving late is reported stale and changes nothing. There is no window in
which a revoked claim can still act.

**C3. A settle may name any subset of what the claim owns.** What is not named stays owed. The key stays
held until nothing is owed.

**C4. Naming a message the claim does not own does nothing, and is not an error.** This includes messages
of other keys, ids that never existed, and ids the same claim already settled.

**C5. A settle may be retried safely.** Sending it twice has the same effect as sending it once.

**C6. A nack may ask the key to wait before anyone works it again.** The wait applies to the *key*, not to
one message. Where several nacks in a claim ask for different waits, the longest applies, and a wait longer than
`max-retry-after` (1 hour by default) is clamped to it. The **backoff** ends
within about 10 ms of the wait's end (one backoff floor plus the slack) while the instance that took the nack
runs, and within the backoff backstop (5 s by default) if that instance dies. On a cluster, while a partition cannot be
reached, backoffs are released once per backoff backstop, at most one batch per reachable partition each time, and
the unreachable partition's backoffs wait for it to come back (see [`scheduling.md`](scheduling.md), "Not built"). The key is then claimable at once,
**unless a claim still holds it**: after a partial nack, the claim lives on while it owes other messages, and the
key becomes claimable when that claim is settled or its lease lapses (E1 comes first).

**C7. One outstanding `Dequeue` per consumer is the intended shape**, though it costs less to ignore than
it used to. A consumer parallelises by processing claims concurrently, not by polling concurrently: claim a
key, hand it to your own executor, poll again.

The reason this was once emphatic has gone. QueueReadiness used to be a broadcast, so every wake woke every
parked poll on that queue and the wasted claim attempts scaled with how many were parked. A wake is now a
token that reaches exactly one, and a consumer that finds work passes it on — so extra parked polls cost a
fiber each rather than a round trip each. What remains is that they are still fibers, and that one poll per
consumer is the simpler thing to reason about.

## Recovery

**R1. Recovery is bounded by the lease, not immediate.** After a consumer stops responding, its messages
become available again once the lease expires and the service notices — not at the moment it died.

**R2. A consumer that dies mid-work loses no message.** Everything it had not acknowledged is delivered
again, in order, with `attempt` incremented.

**R3. Recovery does not depend on the consumer coming back.** No consumer identity has to be re-established
for its work to be reclaimed.

**R4. A wake is an accelerator, and losing one costs latency rather than work.** Instances learn that a key
became claimable by reading a stream; a read that fails resumes from the id it already held, so entries are
delayed rather than lost. The exception nothing detects is a stream trimmed while a reader was away — more
than a thousand wakes on one partition during an outage. A consumer that misses the wake finds the work on
its next `Dequeue`, so the exposure is bounded by how long a caller waits before asking again, at most
`max_wait`. Nothing is lost, and no key is left claimed.

## Scheduling

A message sent with `Schedule` instead of `Enqueue` (see [`scheduling.md`](scheduling.md) for how it works).

**S1. A scheduled message is never claimable before its due time,** on the store's clock: `deliver_after` is
added to the store's own clock, so no caller's clock is compared with it.

**S2. After its due time it is an ordinary message of its key.** It takes its place in the key's line when it is
moved, behind whatever was sent for the key in between, and O1–O4, E1–E5, D1–D6, C1–C7 and R1–R4 apply from
then on. By default the first schedule of an id wins (a repeat is answered `scheduled = false`), and an id still
queued for the key when it falls due is the same message (D5): the scheduled copy is discarded. A schedule sent
with `on_duplicate = REPLACE` takes an earlier schedule's place, content and due time (the way to move a
schedule), and once due replaces a queued copy's content (D6).

**S3. Lateness is bounded.** A scheduled message joins its key's line within one floor plus the slack of its due
time (about 100 ms at most, and usually on time: see [`scheduling.md`](scheduling.md), "Lateness") while the
instance that accepted it runs, and within one backstop (60 s by default) if that instance dies.
Delivery to a consumer then follows the ordinary path.

**S4. A scheduled message is as durable as the store's persistence, no more.** It waits in the store's memory
until it is due; with persistence off, a store restart loses it. Scheduled messages are the most exposed to
this, because they wait hours where a queued message waits seconds.

**S5. Messages of one key due in the same millisecond join its line in message-id order**, not in the order they
were scheduled.

---

## What is *not* guaranteed

Stated plainly, because each of these is something a reader might otherwise assume:

- **Not exactly-once.** See D1 and D3.
- **Not ordered across keys.** See O3.
- **Not ordered in effect under retry.** See O4.
- **Not serialised within a batch.** See E4.
- **Not protected against a consumer that ignores its lease.** See E2 — the service can refuse its settles,
  not stop its code.
- **No priority.** Messages are handed out in the order they joined their key's line. A nack's wait delays a
  key; `Schedule` delays one message until its due time, after which it is ordered like any other (S2).
- **No rescheduling and no cancel.** A scheduled message arrives by the first schedule of its id; to move a
  deadline, schedule a new message with its own id.
- **No fairness promise between consumers.** Every instance reads every wake entry, so instances race to
  claim; within an instance a readiness token wakes one consumer rather than all of them, and consumers are
  served in the order the token reaches them. The instance that just finished a key is often the one that
  takes it next. A hot key therefore
  tends to stay on one instance. Nothing is lost — a key is worked by one consumer at a time regardless —
  but do not read "several consumers" as "the work is spread across them" for a single key.
- **No fairness promise between keys.**
- **Backlog counts are a lower bound, not a snapshot.** Producers may append to a key while it is held, so
  any count of what is queued behind may be larger by the time it is read.
- **Durability is the store's, not the service's.** If the backing store loses data, messages go with it.
  What "durable" means here is a deployment question, not a property of this contract.

## Writing tests against this

Each invariant above is meant to be assertable. Some need care:

- **Anything about exclusivity (E) needs two consumers**, and needs the second to *try* while the first
  holds. A test with one consumer proves nothing about E1.
- **E2 is only half testable.** That a lapsed consumer's settle is refused is easy to assert. That it is no
  longer *running* is not observable from outside — the assertion is on the service's side of the contract,
  and the consumer's side is a code review, not a test.
- **Anything about recovery (R) needs a real lease to expire**, so it needs a real clock, and a lease short
  enough that the test is not slow — but not so short that a slow machine expires it mid-handler and turns
  a correctness test into a flake.
- **Anything about ordering (O) needs at least three messages.** Two cannot distinguish "kept its place"
  from "went to the back".
- **O4 and E4 are the two that pass by accident.** A test that settles in order, or works one message at a
  time, will pass whether or not the service enforces anything. To test them, deliberately settle out of
  order.
- **D3 cannot be asserted positively** — a duplicate may or may not occur. What is testable is that a
  consumer *forced* to duplicate (kill after work, before settle) sees the message again with a higher
  `attempt`.
- **Prefer asserting through the API.** A test that reaches into the store asserts an implementation, and
  will fail for the wrong reason when the implementation changes. Where the store must be inspected — the
  cases where a fault is invisible from outside — say so in the test, and say what would otherwise hide it.
