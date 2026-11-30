# CLAUDE.md

The conventions every homelab repository follows are in
`homelab-conventions`, a private repository. The review workflow checks it out into `.homelab-conventions/`, and
these imports load it there; locally, the homelab workspace's `CLAUDE.md` imports the same files.

@.homelab-conventions/CONVENTIONS.md
@.homelab-conventions/REVIEW.md

What follows is specific to this repository.

## What dkq is

A gRPC service holding a per-key exclusive queue and a fair distributed lock on Redis or Valkey: modules `protocol`
(the contract), `protocol-zio-grpc`, `client`, `server`, `protocol-rs` (Rust bindings), plus `demo` and `e2e`. It is
infrastructure, not a domain service: its contract stays here, never in `homelab-schema`.

## What a change must keep true

- **The guarantees.** [`docs/architecture/guarantees.md`](docs/architecture/guarantees.md) (the queue, labelled C1…,
  D1…, E1…) and [`lock-guarantees.md`](docs/architecture/lock-guarantees.md) are what the service promises. A change
  that weakens one is a correctness finding, not a style one; a change that alters one updates the doc.
- **The store layout's schema version.** `KeyLayout.schemaVersion` is bumped whenever an older instance would
  misread the store: a structure changing type, an encoding changing form. A change to a Lua script or a stored
  encoding without that bump is a finding ([`redis-cluster.md`](docs/architecture/redis-cluster.md)). Every key a
  script touches is declared and shares its partition's hash tag; `claim.lua` and `sweep.lua` build key names at
  runtime, so a key-name change must reach them too.
- **Store, not repository.** `QueueStore` and `LockStore` are stores: each method is atomic on its own (a Lua
  script), so they take no `Tx`.
- **The contract.** The `.proto` files carry no language's generator options. `buf lint` and `buf breaking` run in
  CI, but the client obligations a proto cannot state are in
  [`client-contract.md`](docs/architecture/client-contract.md): a change to what the service refuses, clamps or
  requires of a client updates that page. A new `.proto` file is added to `PROTOS` in `modules/protocol-rs/build.rs`.
- **Docs that describe structures.** [`redis-data-structures.md`](docs/architecture/redis-data-structures.md) lists
  every key and script; a change to either updates it.

## Known gaps, not patterns

- No `infrastructure/inmemory/` adapter and no run-mode CLI dispatch: the in-memory store lives in test sources.
- The queue use cases (`EnqueueUseCase`, `DequeueUseCase`, `SettleUseCase`, `HeartbeatUseCase`) predate the
  `<Subject><Action>UseCase` rule; the lock use cases show the right shape. Don't copy the old names.
- The end-to-end suite (`sbt e2e`) is not run in CI, only compiled ([`ci.md`](docs/architecture/ci.md)).
