---
title: "What a client of dkq must do — the obligations the protobuf contract does not state"
type: architecture
status: current
updated: 2026-11-29
tags: [client, contract, grpc, protobuf, heartbeat, deadlines, errors, lock, signals]
---

# What a client must do

The protobuf files under `modules/protocol/src/main/protobuf` are the wire contract, and
[`guarantees.md`](guarantees.md) and [`lock-guarantees.md`](lock-guarantees.md) are what the service promises. This
page is the third part: what a **client** has to do for those promises to hold, which no `.proto` can say.

The Scala client (`modules/client`) does the protocol's mechanics: deadlines, total decoding, heartbeats,
settling, handing back, refreshing and releasing. A client in another language has to do them as well. **Stopping
the application's work when a lease is lost, and fencing its external effects, are not mechanics**: no client can
do them for the application, the Scala one included. Its heartbeat stops renewing a stale receipt but does not
interrupt the handler working it, and `DistributedLock` lets the protected effect run on when the hold is lost.
Those two duties are marked below as the application's.

## Getting the contract

- **The `.proto` files carry no generator options of any language.** Scala's live in `build.sbt`. They import only
  Google's well-known types (`duration.proto`, `timestamp.proto`), which every protobuf toolchain ships.
- **`buf.yaml` at the repository root** is the module: `buf lint` and `buf breaking` run in CI, so a change that
  would break a client built from the base branch fails before it is merged. Generate from a release tag.
- **Rust:** the `dkq-protocol` crate in `modules/protocol-rs` is the messages and the tonic client and server stubs,
  generated from these files when it builds. It is not on crates.io: depend on it through git, at a release tag,
  which is its version:
  `dkq-protocol = { git = "https://github.com/AndreMeira/distributed-keyed-queue", tag = "v…" }`. How it is built
  and versioned: [`rust-bindings.md`](rust-bindings.md).
- **Package `homelab.keyedqueue.v1`**; services `KeyedQueue` and `KeyedLock`. The paths, like
  `/homelab.keyedqueue.v1.KeyedQueue/Enqueue`, are part of the contract.
- **Transport:** gRPC over HTTP/2, plaintext, no authentication today.

## Every call

- **Set a deadline on every call.** A call that never answers must not hold the caller. The Scala client gives each
  call a *patience* (10 s by default) beyond what it asked to wait for: `max_wait + patience` for `Dequeue` and
  `Acquire`, `patience` for everything else. A `Dequeue` deadline shorter than its `max_wait` turns every idle wait
  into a `DEADLINE_EXCEEDED`.
- **Read failures by status code:**

  | code | what it means | what to do |
  |---|---|---|
  | `INVALID_ARGUMENT` | the request is malformed; the description names every problem | fix the request; retrying changes nothing |
  | `UNAVAILABLE`, `DEADLINE_EXCEEDED` | the deployment did not answer in time | retry; a lease or a ticket deadline is the backstop |
  | anything else | a fault on the service's side | report it |

- **Read answers totally.** A `Timestamp` or `Duration` in a response can be malformed (out of protobuf's range,
  nanos outside a second). Refuse it as unreadable rather than converting it blindly, which can overflow or read as
  another value. A grant missing its receipt, deadline or lease span is unreadable too: nothing could release, time
  or renew it.

## Requests the service refuses

What validation refuses, so a client can refuse it first or at least not be surprised:

- a queue name that is empty or contains `:`; an empty message key, message id or encoding;
- a `Dequeue` or `Acquire` without a `max_wait` greater than zero (unset reads as zero);
- a `Dequeue` with a `max_batch` of 2^31 or more: it is a `uint32` on the wire but read as a signed 32-bit integer,
  so such a value arrives negative and is refused before any clamping;
- a `Schedule` without a `deliver_after` greater than zero, or beyond the horizon (7 days by default);
- a `Settle` naming no message, or the same id twice; a receipt the service did not issue;
- an `on_duplicate` value it does not know.

What it **clamps** instead, without telling the caller: a `max_wait` above its ceiling (30 s), a `max_batch` above
its ceiling (32) and below 2^31, a lock `ttl` above its ceiling (10 min), and a `retry_after` above
`max-retry-after` (1 h).

## Producing

- **Stamp `sent_at`** with the moment the call is sent. The service keeps it for consumers and never reads it.
- **Choose message ids deliberately.** An id is what deduplicates (D5): derive it from what is being sent, so a
  retried send is the same message. `on_duplicate = REPLACE` (D6) is for state, where only the latest content is
  worth delivering; unset keeps the first.
- **`payload_type` and `encoding` are the client's convention**, opaque to the service. The Scala client writes
  `application/x-protobuf` and a stated schema name, or `*` when nobody named one.
- **Signals** (`signalProducer` in the Scala client) are messages whose key is the key worth looking at. Their id is
  fresh on every emit (a UUID), so each emit is a message of its own; `payload_type` is `*` and the payload a
  protobuf message with the key as field 1, a string. A client that only consumes signals can ignore the payload:
  the message key says it all.

## Consuming

- **Heartbeat while working a claim.** One `Heartbeat` renews every receipt a consumer holds. Send it every half of
  the `lease_ttl` the last answer stated (a claim states one, and so does every renewal), so a ceiling that moves is
  followed.
- **Keep a local deadline for every claim, and stop the work when it passes.** The deadline is the last confirmed
  lease end, measured on the client's own clock from when the request that confirmed it was *sent* (so a slow
  answer can only bring it earlier), minus a safety margin. A renewal that answers moves it; one that fails or times
  out does not. During a partition every heartbeat can fail while the lease expires and another consumer takes the
  key, so no `stale` ever arrives: the local deadline is what bounds how long the old handler can run. When it
  passes, stop and do not settle (E2). *The application's to do*: the client can tell it, not stop it.
- **Stop at the first stale answer**, too. A receipt named in `stale` is no longer the consumer's: another
  consumer may already be working the key. Stop the work and do not settle it (E2). The service cannot stop a
  process it cannot reach; this half of "one at a time" is the client's, and the application's.
- **Settle every claim, however the work ends.** Name each message `DONE` or `FAILED`; a claim holds its key until
  everything it took is settled (C3). Work that was interrupted or failed is `FAILED`, so it comes back. A
  `retry_after` holds back the **key**, not the message (C6).
- **Hand back what cannot be finished.** A consumer that is stopping with claims still held settles them `FAILED`
  with no `retry_after`, so each claim ends at once instead of when its lease lapses. Its messages are delivered
  again as soon as the key is free: at once, unless an earlier nack in the same claim asked for a backoff, which
  still holds the key (C6). That includes a claim that arrived while the caller was being cancelled: once a
  `Dequeue` has answered, its claim exists, and only a settle or a lapsed lease ends it.
- **One outstanding `Dequeue` per consumer** is the intended shape (C7): parallelise by working claims
  concurrently, not by polling concurrently. Work a claim's messages one at a time (E4): nothing else enforces the
  key's order inside a batch.

## Locking

- **Refresh half a lease before the current one lapses**, asking for the span currently held, and time the next
  refresh by the lease each answer grants. `renewed = false` means the hold is lost: stop at once.
- **Keep a local deadline for the hold, and stop the protected work when it passes**, exactly as for a claim: the
  last confirmed lease end, measured from when the confirming request was sent, minus a margin. Refreshes that keep
  failing or timing out never answer `renewed = false`, while the hold expires and another holder takes the lock.
  *The application's to do*, and the fence is what protects a resource from a holder that misses it.
- **Release when done**, on every exit, so a waiter does not wait out the lease. A client whose language cannot run
  asynchronous work on scope exit has to make release explicit, or spawn it.
- **A grant nobody receives is the client's to release.** If the caller is cancelled after `Acquire` answered with a
  grant, release it rather than letting it block everyone until the lease lapses.
- **Use the fence** to stamp writes to a resource that can reject a stale one. It rises with every grant of the
  lock, and it is the only way to make "one holder" true end to end ([`lock-guarantees.md`](lock-guarantees.md)).

## Testing a client

The image is published to this repository's GitHub Container Registry, and `docker-compose.e2e.yml` shows a
two-instance deployment with its Valkey. A client's integration tests can compose the same thing; the guarantees
above are what they should check.
