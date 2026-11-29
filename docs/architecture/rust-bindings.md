---
title: "The Rust bindings: how dkq-protocol is built, versioned and taken"
type: architecture
status: current
updated: 2026-11-29
tags: [rust, cargo, protobuf, tonic, prost, contract, build]
---

# The Rust bindings

`modules/protocol-rs` is the crate `dkq-protocol`: the contract's messages, the tonic clients `KeyedQueueClient`
and `KeyedLockClient`, and the server traits `KeyedQueue` and `KeyedLock`, all under `dkq_protocol::v1`. It is the
Rust counterpart of the `protocol` and `protocol-zio-grpc` jars. It is not a client: what a client must do with
these types, such as deadlines, heartbeats and local lease deadlines, is [`client-contract.md`](client-contract.md),
and a managed client belongs to a Rust project of its own.

## How it builds

Nothing generated is committed. `build.rs` runs `protoc` when the crate builds:

1. **The files** are the four `.proto` files of the buf module, read from `../protocol/src/main/protobuf`, the
   directory `buf.yaml` names. Rust is generated from exactly the files the Scala build compiles and CI's `buf lint`
   and `buf breaking` check, so there is one copy of the contract.
2. **`protoc`** comes from the `protoc-bin-vendored` build dependency, which also ships Google's well-known types
   (`duration.proto`, `timestamp.proto`). It is handed to prost through `Config::protoc_executable`, not the
   `PROTOC` environment variable, because a build script could only set that with `std::env::set_var`, which is
   `unsafe` in edition 2024. Nobody installs `protoc`: not CI, not a consumer.
3. **`tonic-prost-build`** generates one file, `homelab.keyedqueue.v1.rs`, into cargo's `OUT_DIR`, and `src/lib.rs`
   includes it as `v1` with `tonic::include_proto!`. The well-known types are not generated: they map to
   `prost_types::Duration` and `prost_types::Timestamp`.
4. **Rebuilds** follow the protos: under cargo, the generator emits `rerun-if-changed` for each file and the
   include path, so editing a `.proto` regenerates on the next build and nothing else does.

**A new `.proto` file must be added to `PROTOS` in `build.rs`.** The list is explicit, like `buf.yaml`'s module is a
directory: a file nobody lists and nobody imports would be silently left out of the crate.

## How it is taken: git, at a tag

```toml
dkq-protocol = { git = "https://github.com/AndreMeira/distributed-keyed-queue", tag = "v…" }
```

The crate is not on any registry, and `publish = false` keeps it that way:

- **GitHub Packages has no Cargo registry**, so the Maven route the Scala artifacts take has no Rust equivalent.
- **crates.io would need a copy of the contract.** A published crate holds only its own folder, so `build.rs` could
  not reach `../protocol`; the `.proto` files would have to be copied in at release and kept in step.
- **A git dependency needs neither.** Cargo checks out the whole repository at the tag and builds the crate in
  place, so `build.rs` finds the files where they are. The repository is public: no credentials.

So **the tag is the version.** `Cargo.toml` says `version = "0.0.0"` because cargo requires one, and it never
changes: a dkq release, `vX.Y.Z`, is the crate's release too, and `release.yml` does nothing for it. Take the
same tag as the server you talk to, as the Scala artifacts take the same version.

**`Cargo.lock` is committed and used only here.** CI builds with `--locked`, so it never resolves dependencies of
its own. A consumer's build ignores it, as cargo ignores every dependency's lock file, and resolves `prost`,
`prost-types` and `tonic` 0.14 against its own: a consumer's `tonic` must be 0.14 too, because the generated client
takes tonic's channel types.

## When the contract changes

`buf breaking` keeps the **wire** compatible: a client built from an older tag still talks to a newer server.
It says nothing about **Rust source** compatibility, and moving to a newer tag can fail to compile where the wire
is fine:

- **A new field breaks a struct literal.** prost's structs are exhaustive, so `EnqueueRequest { queue, message,
  on_duplicate }` stops compiling when the message gains a field. Write requests with `..Default::default()` and a
  new field takes its default, which is what an older client sends anyway.
- **A new enum value breaks an exhaustive match.** Enum fields are `i32` on the struct; read one with
  `Outcome::try_from(value)`, and a value the enum does not know is an `Err`, not a panic. Matching on the enum
  needs a `_` arm to keep compiling when a value is added.

## What checks it

The `protocol-rs` job in `tests.yml` runs `cargo fmt --check`, `clippy -D warnings`, `cargo test` and `cargo doc`
with `-D warnings` on every pull request ([`ci.md`](ci.md)). A contract change that breaks Rust generation, or a
proto comment rustdoc cannot read, fails in dkq's CI, not in the Rust project that takes the next tag.
