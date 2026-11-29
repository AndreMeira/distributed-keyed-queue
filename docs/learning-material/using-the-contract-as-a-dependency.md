---
title: "Talking to dkq from another service"
type: learning-material
status: current
updated: 2026-11-29
tags: [sbt, cargo, rust, dependencies, github-packages, grpc, client, lock, pat]
---

# Talking to dkq from another service

> **Early, and versioned accordingly.** The contract is settled enough to publish and not settled enough to
> promise stability: expect breaking changes between minor versions while the service is a POC, and pin an
> exact version rather than a range.

## Which version

Releases are cut as GitHub Releases tagged `vX.Y.Z`; the artifact version is the tag without the `v`. The
current one is whatever the [Releases page](https://github.com/AndreMeira/distributed-keyed-queue/releases)
shows at the top — this page does not name a version, so that it cannot go stale.

All three artifacts are released together and share a version. **Pin them to the same one**: mixing a
`protocol` with a `protocol-zio-grpc` from a different release is neither tested nor supported, and the
client is built against the contract of its own release.

## What you can depend on

Three artifacts, and which you want depends on how much you need:

| artifact | what it is | what it drags in |
|---|---|---|
| `distributed-keyed-queue-protocol` | the message types | `scalapb-runtime`, and nothing else |
| `distributed-keyed-queue-protocol-zio-grpc` | the RPC stubs, ZIO-native | the above, plus `zio-grpc-core` and `zio` |
| `distributed-keyed-queue-client` | the lock and the queue as Scala types | the above, plus `grpc-netty`, `zio-schema` and `homelab-common` |

**Take the smaller one if you only handle the data** — building a message, reading one out of somewhere
else, writing a test fixture. It has no effect system and no transport, deliberately. Only a service
actually calling dkq needs the stubs.

**Take the client if you want the lock or the queue** rather than the RPCs they are made of. Each half is
two layers, and the upper one is what most callers want:

```scala
ZIO.scoped:
  for
    client <- LockClient.scoped(Endpoint("dkq", 9000))
    answer <- DistributedLock(client).acquire("the-key", ttl = 30.seconds, maxWait = 5.seconds):
                doTheWorkThatNeedsExclusivity
  yield answer // None when the wait elapsed with somebody else holding it
```

`acquire` keeps the lease alive while your effect runs and gives the lock back however the effect ends — an
answer, a failure, an interruption. `LockClient` underneath it is the four RPCs one for one, and hands you
the fencing token, which is what you need if you are stamping downstream writes.

The queue half is the same shape: `QueueClient` is its four RPCs, and a `Provider` above it hands out
consumers that heartbeat and settle for you and producers that name each message from the value being
sent.

Each half has a page of its own: [`taking-a-lock.md`](taking-a-lock.md) and
[`consuming-and-producing.md`](consuming-and-producing.md).

The two contract artifacts carry no transport. That is not an omission: whether you dial over netty,
in-process, or something else is yours to choose. The client does carry `grpc-netty`, because
`LockClient.scoped(config)` dials for you and a channel needs a provider at runtime. To use a different
transport — or TLS, or interceptors, or an in-process channel for tests — build the channel yourself and
hand it to `LockClient.scoped(channel)`, excluding `grpc-netty` from the dependency.

## Getting them

They resolve from **GitHub Packages**, which serves Maven only to authenticated callers. There is no
anonymous fetch at any visibility — but *authorisation* is a separate gate from authentication, and these
packages are public, so any authenticated identity may read them. Which is to say: what a consumer is
missing is a way to authenticate, not a permission.

**In CI that is free.** Every Actions run has a built-in `GITHUB_TOKEN`; pass it as the sbt credential
(`GITHUB_ACTOR` / `GITHUB_TOKEN`) with `permissions: packages: read` and nothing has to be created. dkq's
own tests resolved the toolkit that way for a week before any secret existed.

**On a laptop it is not**, because there is no built-in token, and it has to be a **classic** PAT — the
Maven registry predates fine-grained tokens and rejects them. One token with `read:packages` covers every
package on the account, so if you already consume `homelab-toolkit-zio` you have what you need and can skip
the rest of this section.

```
# ~/.sbt/1.0/credentials — never in a repo
realm=GitHub Package Registry
host=maven.pkg.github.com
user=<your-github-username>
password=<your-classic-pat>
```

The realm string is fixed by GitHub. Get it wrong and sbt silently skips the credentials, which surfaces as
a 401 that reads like a bad token.

Full recipe, including the CI half: the toolkit's
[`using-modules-as-a-dependency.md`][toolkit-deps].

[toolkit-deps]: https://github.com/AndreMeira/homelab-toolkit-zio/blob/main/docs/learning-material/using-modules-as-a-dependency.md

```scala
resolvers += "distributed-keyed-queue" at
  "https://maven.pkg.github.com/AndreMeira/distributed-keyed-queue"

libraryDependencies ++= Seq(
  "com.andremeira.homelab" %% "distributed-keyed-queue-protocol-zio-grpc" % dkqVersion,
  "io.grpc"                 % "grpc-netty"                                % grpcVersion,
)
```

For the lock or the queue, one line replaces both — the client brings the stubs and a transport with it,
and a second resolver because its messaging ports come from the toolkit's registry:

```scala
resolvers += "homelab-toolkit-zio" at "https://maven.pkg.github.com/AndreMeira/homelab-toolkit-zio"

libraryDependencies += "com.andremeira.homelab" %% "distributed-keyed-queue-client" % dkqVersion
```

A published pom does not name where its dependencies came from, so without that second resolver the build
fails on `homelab-common` with nothing to say why.

> **Pin Netty to what your `grpc-netty` was built against.** `grpc-netty` reaches into Netty's HTTP/2
> internals, and mixing versions produces corrupt HPACK header blocks once several requests are in flight —
> the client reports `Incomplete header block fragment`, the server reports a truncated request, and neither
> is the culprit. It never appears in a single-threaded test. If anything else in your build pulls a newer
> Netty (Lettuce does), override it down. `build.sbt` here does exactly that, with the reasoning.

## From Rust

The crate `dkq-protocol`, in `modules/protocol-rs`, is the contract's messages and its tonic client and server stubs,
generated from the `.proto` files when it builds. It is taken through git at a release tag, the same tag as the
server, and needs no credentials: the repository is public, and nothing comes from GitHub Packages.

```toml
[dependencies]
dkq-protocol = { git = "https://github.com/AndreMeira/distributed-keyed-queue", tag = "v…" }
tonic = "0.14"   # the same minor as the crate's: the generated client takes tonic's channel
tokio = { version = "1", features = ["rt-multi-thread", "macros"] }
```

```rust
use dkq_protocol::v1::{EnqueueRequest, Message, keyed_queue_client::KeyedQueueClient};

let mut client = KeyedQueueClient::connect("http://dkq:9000").await?;
let message = Message {
    key: "order-42".into(),
    message_id: "order-42-created".into(),
    payload_type: "*".into(),
    encoding: "application/json".into(),
    payload: br#"{"id":42}"#.to_vec(),
    sent_at: Some(std::time::SystemTime::now().into()),
    ..Default::default()
};
let mut request = tonic::Request::new(EnqueueRequest { queue: "orders".into(), message: Some(message), ..Default::default() });
request.set_timeout(std::time::Duration::from_secs(10)); // the patience; see client-contract.md
let answer = client.enqueue(request).await?;
```

`..Default::default()` ends every literal on purpose: a field added in a later tag then compiles to its default
rather than breaking it. The timeout is the deadline every call needs, so a server that stops answering cannot hold
the caller; the rest of what a client must do is
[`../architecture/client-contract.md`](../architecture/client-contract.md). How the crate is built and versioned
is [`../architecture/rust-bindings.md`](../architecture/rust-bindings.md).

These are the stubs, not a client: nothing heartbeats or settles for you, which is the next section.

## What the contract does not give you

**Anything above the stubs, if you only take the contract.** The generated stub is a stub: for `Dequeue`,
`Settle` and `Heartbeat` the correctness is yours, and two parts of it are easy to get wrong —
heartbeating while you work, and settling on success, failure *and* interruption. A claim that outlives
its lease is revoked underneath its handler; a claim that is never settled holds its key until the lease
lapses.

The client artifact is what takes those on, so a consumer built with it writes neither. Read
[`../architecture/guarantees.md`](../architecture/guarantees.md) before writing either yourself. Its
Exclusivity section says what the service will and will not do for you — including the one obligation that
stays yours whatever you build on: **stop working a key the moment you can no longer renew it**, because
nothing on the server side can stop your code from running.

**Anything for another language, Rust aside.** The `.proto` files under `modules/protocol/src/main/protobuf/`
are the contract, and any language's protobuf toolchain can generate from them: they carry no generator options
of any language. Apart from the Rust crate above, nothing else is shipped: no TypeScript package, no descriptor
set. Generating from the protos at a release tag is the supported route.
