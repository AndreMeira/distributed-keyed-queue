---
title: "2026-12-03 — renames, scheduler measures, due times as instants; amd64-only images to fix"
type: session
status: current
updated: 2026-12-03
tags: [cleanup, renames, schedulers, monitor, timer, docker, multi-arch]
---

# 2026-12-03 — renames, scheduler measures, due times as instants

## To fix

- **The published image is amd64 only** ([#104](https://github.com/AndreMeira/distributed-keyed-queue/issues/104)).
  The registry's index for `latest` and `0.0.7` lists only `amd64`, so an arm64 host (an Apple Silicon Mac, an
  arm64 node) can only run it emulated with `--platform linux/amd64`. sbt-native-packager stays: it supports
  `dockerBuildxPlatforms`, and CI needs QEMU and buildx before `Docker/publish`. The issue has the plan.

## What was done

All merged into `main`, in PRs #99 to #103.

- **Renames** (#99):
  - `Settlement.Verdict` → `Settlement.Result`, and `Settlement.claimed` → `claim`;
  - `OnDuplicate` → `DuplicatePolicy` in the server and the Scala client; the protobuf keeps `OnDuplicate` /
    `on_duplicate`;
  - `DueTimer(s)` → `Timer(s)`;
  - `ScheduleMover` → `MessageScheduler`, and `BackoffMover` → `BackoffScheduler`, with "mover" → "scheduler" in
    the comments and current docs.
- **Scheduler measures** (#100): `MessageScheduler.move` and `BackoffScheduler.release` are measured at the top of
  their definitions, the unit a caller would ask for, repeats included. A full call repeats with
  `repeatWhile(continueMoving / continueReleasing)`, and `scheduleNext` asks the timer for the next tick. A failed
  store call is recorded by the store's own trace.
- **Due times as instants** (#101): `QueueStore.Moved` and `Released` carry `nextDueAt: Option[Instant]`. The store
  reads the clock once before the calls, which gives a lower bound, and `Timer.triggerAt` takes it.
  `moveDue` / `releaseDue` run the partitions with `ZIO.validatePar`. `RedisFailure.DecodingError` and
  `PartitionConnectionMissing` gained doc comments.
- **Repair loops** (#102): `LockCleanup` and `Watchdog` repeat a full call with `repeatWhile(continueTrimming /
  continueSweeping)`, like the schedulers.
- **gRPC codecs** (#103): layout moves in `Inbound` and `Outbound`. `RefreshResponse.toProto` is covered by
  `OutboundSpec`.

## For the next release's notes

- **Breaking for Scala client users:** `DuplicatePolicy` / `duplicatePolicy`, `ProducerConfig` included.
- **Metric and trace names:** `MessageScheduler.move` and `BackoffScheduler.release` replace
  `ScheduleMover.move` and `BackoffMover.release`. Each now measures a whole move or release, repeats included, and
  doesn't count failures; the store's traces do.

## Open loose ends

- **The lambda rule's wording** (`homelab-conventions`, *No lambdas or effects as arguments*). The reviewers flag
  lambdas the owner considers fine: argument adaptation (`execute(_, limit)`), accessors (`_.head`), formatting,
  and fold steps that only assemble. The owner will reword it.
- **A pre-existing compiler warning:** "Alphanumeric method minus is not declared infix", on `… minus …` in
  `QueueScheduleUseCase`, `SettleUseCase` and `RedisQueueStore`. `.minus(…)` silences it.
- **Builds interfered with by a second sbt server on the same `target/`**: an IDE or BSP session, running since
  2026-12-02. While it runs, builds from another sbt fail now and then with missing class files. Closing it, or
  building in a copy of the tree, avoids that.
- **#74:** scripts are never re-registered after `NOSCRIPT`. Still open.
