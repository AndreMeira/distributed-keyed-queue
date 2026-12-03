---
title: "Every request, and what it does to Redis"
type: learning-material
status: current
updated: 2026-11-28
tags: [redis, walkthrough, keys, lua, claims, debugging]
---

# Every request, and what it does to Redis

One worked example, traced through every structure, for reading a live instance or reasoning about a bug.
What each structure is *for* is [`../architecture/redis-data-structures.md`](../architecture/redis-data-structures.md);
what the service promises is [`../architecture/guarantees.md`](../architecture/guarantees.md). This page is
the middle: the mechanics in motion.

Throughout: queue `orders`, key `k1`, worker `w1`. Names are shortened — every one really carries the
`{p:0}:v5:q:orders` prefix — partition 0, which on a single server is the only one (a cluster spreads names
across sixteen), and `v5` the schema version. Empty structures are omitted.

## Where we start

Nothing exists. A queue that has never been used has no keys at all; absence is the empty state everywhere,
which is why an idle key costs nothing.

---

## Enqueue

Three messages for one key, sent in order.

**`Enqueue(orders, k1, m1)`**

```
payloads:k1  {m1: …}          HSET — the id is new, so the message is stored
msgs:k1      [m1]             appended
seq          1                INCR: the next place in line
ready        {k1: 1}          the key was in none of ready/claimed/delayed, so it becomes claimable
```

**`Enqueue(orders, k1, m2)`, `Enqueue(orders, k1, m3)`**

```
payloads:k1  {m1: …, m2: …, m3: …}
msgs:k1      [m1, m2, m3]
seq          1                unchanged — nothing new became claimable
ready        {k1: 1}          same entry, same score: the key is claimable once, not once per message,
                              and it does not lose its place because a later message arrived
```

> **That guard is the whole point.** A key in `ready` twice is two claimers for one key. Every path that
> adds to `ready` first checks the key is in none of `ready`, `claimed` or `delayed` — the three ways a key
> is already accounted for.

**`Enqueue(orders, k1, m2)` again** — a producer retry:

```
payloads:k1  unchanged        m2 is already there, so nothing is written (D5)
msgs:k1      unchanged        so the append is skipped too
```

Nothing changes, and the caller is told the depth. Deduplication lasts only while the message is queued;
once acknowledged, the id is free again.

---

## Dequeue

One call. The key leaves `ready` and the claim exists in the same script, so there is no moment in which it
belongs to nobody:

```
ready        {}                       ZPOPMIN takes the lowest score, inside the script
msgs:k1      [m1, m2, m3]             UNCHANGED — claimed messages do not move
owned:k1     {m1, m2}                 the claim holds the first two
claimed      {k1: <now+lease>}        the lease, and the record that the key is held
fence        {k1: 1}                  the token this claim will settle with
attempts:k1  {m1: 1, m2: 1}           one delivery each
```

This used to be two steps — a blocking move into a per-connection holding list, then a script — and the gap
between them was the most delicate thing in the design: a key off `ready` with no lease, recoverable only by
tracking each connection's liveness. Making the claim atomic deleted the gap, the holding list, the worker
identities, and the sweep that recovered them.

**If the consumer dies now**, `claimed` holds the lease and the lapsed-claim sweep is the whole recovery
story. Nothing else can be holding a key.

**If nothing was claimable**, the script answers with nothing and the caller waits for a readiness token,
offered when an entry naming that queue arrives on its partition's `wake` stream — appended by whatever next
makes a key claimable. A token wakes '''one''' consumer, which claims and hands the token on if it found
work, so a burst drains one consumer at a time instead of waking all of them for one key. That wait costs a
fiber, not a connection: one listener per instance reads the partitions from startup — on a single server
that is every one of them on a single connection, on a cluster one connection per slot — so a queue nobody
has asked for yet is heard as promptly as a busy one.

---

## Settle

**`Settle(receipt, [m1: ack])`** — one of the two:

```
owned:k1     {m2}                     m1 is no longer owed
msgs:k1      [m2, m3]                 m1 leaves the order
payloads:k1  {m2: …, m3: …}           and its message
attempts:k1  {m2: 1}                  and its count
```

`owned:k1` is not empty, so **the claim is still live**: the fence does not move, the lease stays, the key
is still nobody else's. The same receipt settles the rest.

**`Settle(receipt, [m2: nack])`** — the other one fails:

```
owned:k1     {}                       nothing is owed any more
msgs:k1      [m2, m3]                 UNCHANGED — a nack puts nothing back, because nothing moved
attempts:k1  {m2: 1}                  kept, so the next delivery counts 2
fence        {k1: 2}                  the claim is over; the old token is now worthless
claimed      {}                       lease released
seq          2                        INCR: a fresh place in line
ready        {k1: 2}                  claimable again — behind anything that was already waiting
```

The next claim hands out `m2` first — it never lost its place — with `attempt: 2`.

**With a backoff.** Had the nack asked the key to wait:

```
delayed      {k1: <now+wait>}
ready        {}                       NOT added: the key waits
```

The key is accounted for by the partition's `delayed` alone, its member naming queue and key, until the backoff
scheduler releases it when the wait ends — which is also what stops a producer adding it back to `ready` in the
meantime.

**Naming something the claim does not own** — another key's message, or one already settled — changes
nothing and is not an error. **Repeating a settle** is the same: the second finds nothing owed.

**Settling with a spent token** — after the claim ended, or after a reclaim — matches nothing in `fence`
and is refused. Nothing changes.

---

## Heartbeat

**`Heartbeat([receipt])`**

```
claimed      {k1: <now+lease>}        the lease is pushed out — only for a claim still there, still owned
```

A receipt is reported back as stale rather than renewed for either of two reasons: its token no longer
matches, so the claim was handed on while the consumer was not listening, or the key is no longer in
`claimed` at all, so the watchdog has already taken it. Nothing else changes — a heartbeat never moves a
message, and beating twice in quick succession is not a problem: writing the deadline the claim already had
is still a renewal.

**A consumer holding nothing has nothing to beat for.** It is known by its receipts, not by a registration,
so there is no liveness of its own to keep alive.

---

## The repair sweeps

Run by every instance, on a timer, without coordination.

**Lapsed claim** — `claimed` says the deadline passed. With the claim granted in one call, this is the
only kind of death there is:

```
owned:k1     {}                       ownership forgotten
fence        {k1: +1}                 the silent consumer's token is now worthless
claimed      {}                       lease dropped
ready        {k1: <next>}             …unless `delayed` says the key is still waiting
msgs:k1      unchanged                nothing to restore: nothing had moved
payloads:k1  unchanged
attempts:k1  unchanged                a reclaim IS a delivery that did not finish, and it shows
```

**Elapsed backoff** — `delayed` says the wait is over (the backoff scheduler's `backoff.lua`, not the watchdog's):

```
delayed      {}
ready        [k1]
```

---

## Reading a live instance

What each structure tells you when something looks wrong:

| symptom | look at |
|---|---|
| a key seems stuck | `claimed` (is there a lease, and is it in the past?), `delayed` (waiting out a backoff?) |
| a consumer's settles are refused | `fence` versus the token in its receipt — something revoked its claim |
| work is not being handed out | `ready` (empty?), `delayed` (waiting?), `claimed` (all held?) |
| a message keeps coming back | `attempts` for its id — and whether anything ever acknowledges it |
| a key is worked twice at once | whether the key is in `ready` *and* `claimed`. A sorted set cannot hold it twice, but it must never be in both |
| memory grows | `payloads:<key>` against `msgs:<key>` — they should hold the same ids |

That last row is the one invariant no request depends on but every leak would show in: **every id in
`payloads:<key>` is either in `msgs:<key>` or being settled right now.** Anything else is an orphan.
