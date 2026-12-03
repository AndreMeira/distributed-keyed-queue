---
title: "CI: what runs on a pull request, on main, and on a release"
type: architecture
status: current
updated: 2026-12-03
tags: [ci, github-actions, sbt, buf, docker, ghcr, release, github-packages, rust, cargo]
---

# CI

Three workflows under `.github/workflows/`, one per moment:

| Workflow | Runs on | Does | Publishes |
|---|---|---|---|
| `tests.yml` | every pull request; called by `build-deploy.yml` | the unit and integration suites, the contract checks, the Rust bindings | nothing |
| `build-deploy.yml` | every push to `main` | `tests.yml`, then the image | `ghcr.io/andremeira/distributed-keyed-queue:<sha>` and `:latest` |
| `release.yml` | a published GitHub Release, or by hand with a tag | the suites again, then the artifacts, then the image | the Maven artifacts at `<version>`, and the image at `:<version>` |

Nothing deploys. dkq sits where a database or a broker sits: whatever runs it pins a version and moves when its
operator decides to ([`../learning-material/running-the-image.md`](../learning-material/running-the-image.md)).

## On a pull request: `tests.yml`

Three jobs, which run side by side. Pull requests only: a `push` trigger as well would run the same suite twice for
every commit on a branch with an open PR. A second push to the branch cancels the run in progress.

### `test`

| Step | Command | Fails when |
|---|---|---|
| Java 21, sbt | `actions/setup-java` (with the sbt cache), `sbt/setup-sbt` | |
| Check formatting | `scalafmtCheckAll` on `server`, `client`, `e2e` and `demo` | a source file, main or test, is not formatted as `.scalafmt.conf` says. Named per module because the root aggregate leaves out `e2e` and `demo`; `build.sbt` is not checked |
| Test | `sbt -batch test` | a compilation fails under the strict `scalacOptions`, or a spec fails. The Redis and gRPC specs start a Valkey through Testcontainers, on the runner's Docker daemon |
| Compile the end-to-end suite | `sbt -batch e2e/Test/compile` | the e2e sources no longer compile |
| Generate the client's docs | `sbt client/doc`, then a grep | a Scaladoc link in the client does not resolve |

The doc step greps rather than relying on an exit code: scaladoc reports a dead link as a warning that neither
`-Wconf` nor `-Xfatal-warnings` promotes, and `doc` exits 0 with one in it. A dead link once reached a published
artifact (0.0.5) from a package move the compiler was happy with.

### `contract`

The protobuf contract on its own, in seconds and without sbt. It matters because clients live outside this repo
([`client-contract.md`](client-contract.md)): the Scala client compiling is no proof that a proto change is safe
for them.

| Step | Command | Fails when |
|---|---|---|
| buf | `bufbuild/buf-action` with `setup_only` | |
| Lint | `buf lint` | a proto breaks the `STANDARD` rules, less the four `buf.yaml` exempts with their reasons |
| Breaking | `buf breaking` against the PR's base branch | a change breaks a `FILE`-level rule: removing or renumbering a field, changing its type, renaming or moving a message, renaming a service or an RPC. Adding fields with new numbers does not |

The breaking step skips itself, with a notice, when the base branch has no `buf.yaml`. That was true only for the
change that introduced it, whose base still imported `scalapb.proto`.

### `protocol-rs`

The Rust bindings in `modules/protocol-rs`, generated from the same `.proto` files when the crate builds. A contract
change that breaks Rust generation fails here, not in the Rust project that takes the next tag.

| Step | Command | Fails when |
|---|---|---|
| cache | `Swatinem/rust-cache` | |
| Check formatting | `cargo fmt --check` | `build.rs` or `src/` is not formatted as rustfmt says |
| Lint | `cargo clippy --locked --all-targets -- -D warnings` | clippy warns, on the hand-written code or the generated |
| Test | `cargo test --locked` | the crate does not build, or a doctest fails |
| Generate the docs | `cargo doc --locked --no-deps` with `RUSTDOCFLAGS=-D warnings` | rustdoc cannot read a comment carried over from a `.proto` |

`--locked` builds what the committed `Cargo.lock` says. The runner's preinstalled stable toolchain carries clippy
and rustfmt, and `protoc` comes from the crate's `protoc-bin-vendored` build dependency, so nothing is installed.
The crate is not released by `release.yml`: a git tag is its release.

## On `main`: `build-deploy.yml`

1. **`test`** calls `tests.yml`, so a merge runs exactly the suite its PR ran. The image is gated on it.
2. **`build-deploy`** sets `RELEASE_VERSION` to the commit SHA, logs in to GHCR, and runs
   `sbt server/Docker/publish`. The image gets two tags: the SHA, which is immutable and what a manifest names, and
   `latest`, which the compose files use so a developer can pull instead of build.

The image is built by sbt-native-packager, not by a Dockerfile, so it is the same image `sbt server/Docker/publishLocal`
gives a developer and the one the end-to-end suite composes. It is a Java 25 JRE on Alpine (`eclipse-temurin:25-jre-alpine`),
published for **amd64 and arm64** under one tag: `dockerBuildxPlatforms` makes `Docker/publish` run
`docker buildx build --push`, and the workflow sets up QEMU and buildx first, because the runner is amd64.
`Docker/publishLocal` builds for the host's architecture only.

## On a release: `release.yml`

Triggered by **publishing a GitHub Release**, not by pushing a tag: a release created in the GitHub UI creates its
tag internally and emits only the release webhook. `workflow_dispatch` takes a tag, to re-run a release by hand.
Two releases published back to back both run; neither cancels the other.

1. **`publish`**: checks out the tag, runs `sbt test` again (a green `main` is no proof that this tree publishes,
   and a published version cannot be overwritten), derives the version from the tag (`v0.8.0` → `0.8.0`), and runs
   `sbt publish`. What publishes is every module that has not opted out with `publish / skip`: today `protocol`,
   `protocol-zio-grpc` and `client`.
2. **`image`**, after `publish`: builds the image from the tagged tree and pushes it at the version. It leaves
   `latest` where `build-deploy.yml` put it, on the newest `main` build, so a release cut from an older tag cannot
   move it back. A job of its own so that a failed build or push can be re-run alone: re-running `publish` would
   fail on the versions it already pushed before reaching the image.

## Credentials

Reading and writing GitHub Packages want different tokens, and they are never merged:

| What | Token | Why |
|---|---|---|
| Resolving the homelab toolkit (`homelab-common` and friends), from another repo's Maven registry | `HOMELAB_PACKAGES_PAT`, falling back to the built-in `GITHUB_TOKEN` | GitHub Packages serves Maven only to authenticated callers. The toolkit's packages are public, so any identity may read them; the PAT is what keeps this working if they ever go private |
| Publishing the Maven artifacts to this repo's registry | the built-in `GITHUB_TOKEN`, with `packages: write` | a write to the repo's own registry needs no personal token |
| Pushing the image to GHCR | the built-in `GITHUB_TOKEN`, through `docker/login-action` | the same: the repo's own registry |

**The image's visibility is a setting of its package, not of the workflow.** The package is public, so anonymous
pulls work (checked 2026-11-29). Linking a package to a repository passes on the repository's access permissions,
not its visibility, and a new container package starts private. If the package is ever deleted and recreated,
check its visibility under the repository's Packages settings: nothing here sets it.

## What CI does not do

- **Run the end-to-end suite.** It builds an image and composes a two-instance deployment, a suite whose value is
  before a release rather than on every commit. Its sources are compiled, so it cannot rot unnoticed. Run it with
  `sbt e2e`, and with `DKQ_E2E_STACK=cluster` for the cluster stack
  ([`end-to-end-testing.md`](end-to-end-testing.md)).
- **Review.** Copilot reviews a pull request when asked; it is not a check, and nothing gates a merge on it.
- **Deploy.** See above.
