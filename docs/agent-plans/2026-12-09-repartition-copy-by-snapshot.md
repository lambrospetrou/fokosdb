# RFC — Repartition copy by Durable Object snapshot, beside the page copy

**State:** Draft
**Date:** 2026-12-09
**Author:** Lambros Petrou

**Status:** M1, M2, M4, and M5 are built and tested with the test-only fake of the snapshot API
([the local snapshots RFC](2026-11-28-local-durable-object-snapshots.md)). Hash splits, range splits, and
promotions of partitions, and splits of coordinators, materialization partitions, and GSI partitions also ran on
Cloudflare by snapshot. M0 is partly done (Appendix A). The code paths in this document are relative to
`packages/fokosdb/src/`.

## Table of contents

- [1. Overview and context](#1-overview-and-context)
  - [1.1 The problem](#11-the-problem)
  - [1.2 Glossary](#12-glossary)
  - [1.3 Platform facts](#13-platform-facts)
  - [1.4 The page copy today](#14-the-page-copy-today)
- [2. Goals and requirements](#2-goals-and-requirements)
- [3. Milestones](#3-milestones)
- [4. Proposed solution](#4-proposed-solution)
  - [4.1 High-level overview](#41-high-level-overview)
  - [4.2 Technical details](#42-technical-details)
  - [4.3 Open questions](#43-open-questions)
  - [4.4 Future improvements](#44-future-improvements)
- [5. Alternative options](#5-alternative-options)
- [6. Frequently asked questions](#6-frequently-asked-questions)
- [7. References](#7-references)
- [Appendix A. Deployed checks](#appendix-a-deployed-checks)

## 1. Overview and context

### 1.1 The problem

A repartition copies the slice of each target from its source. The only copy method today is the page copy of
[the repartition RFC](2026-09-17-unified-repartition-flow.md). The target pulls the slice one bounded page at a time.

The cost of the page copy grows with the slice:

- A page holds at most 20 MiB and at most 20,000 rows (`DEFAULT_RUNTIME_CONFIG`).
- A hash split of a 500 MB partition (the default `maxSizeMb`) with `hashSplitN = 2` gives each child about 250 MB.
  Each child pulls at least 13 pages. With 100-byte items, the row limit applies first, and each child pulls about 125
  pages.
- A partition near the 10 GB limit of a Durable Object gives each of two children at least 250 pages.
- The source builds each page, beside its traffic. The source is the partition that is too large.
- From cutover until the target is `imported`, each write to the slice fails with `partition_migrating`. Each read of
  the slice takes one more hop, through the source.

The Durable Object snapshot API copies all the storage of the source into a target in one step. The time of a restore
does not depend on the number of rows. The target then deletes the rows that it does not own.

The snapshot API is experimental. It needs the compatibility flag `durable_object_snapshots`, and Cloudflare enables
it for each account. A deployment can have the methods and still get a throw from them. Thus FokosDB must keep the page
copy, and it must select the copy method for each repartition.

### 1.2 Glossary

- **Copy method**: how a target gets the data of its slice: `pages` or `snapshot`.
- **Page copy**: the copy method of today. The target pulls bounded pages (`migrationPull`).
- **Snapshot copy**: the new copy method. Each target restores a snapshot of its source.
- **Copying**: the new source state `copying`. The source still owns the slice, and the targets prepare their copies.
- **Write pause**: the source refuses each change of the slice, and it serves each read of the slice.
- **Fork**: one target restores a snapshot of its source. A fork replaces all the storage of the target.
- **Fork marker**: the KV key `__fokos/fork`. The restore writes it. It tells the new instance that its storage is a
  copy of the source.
- **Adopt**: the step of the runtime constructor that turns the copied storage into the storage of the target.
- **Foreign row**: a copied row that the target does not own.
- **Prepare**: the bounded steps between adopt and `ready`. They fix each small table, and they make the headroom.
- **Headroom**: the space that the prepare steps free, so that the target can take writes from cutover.
- **Trim**: the background work that deletes the foreign rows of `items`. It has a state of its own.
- **Share**: the part of the source storage that one target owns, from 0 to 1.

### 1.3 Platform facts

| Fact | Source |
| --- | --- |
| `ctx.storage.snapshot({ bookmark? })` returns an opaque `DurableObjectSnapshot`. It can travel only over RPC. Code cannot store it. | workerd `snapshot.h`, the local snapshots RFC |
| `ctx.storage.onNextSessionRestore(snapshotOrBookmark, { kvData? })` schedules a restore for the next start, and returns an undo bookmark. The caller must restart the DO. | workerd `actor-state.h` |
| `kvData` holds at most 20 keys and 3,072 bytes. The restore writes it before the constructor runs. It works only with a snapshot. | workerd `actor-state.c++` |
| A restore replaces the SQL data and the KV data. It does not restore the alarm, and it deletes the alarm of the target. | The backup RFC, section 1.3 |
| A restore into another DO takes about 20 s at p90 and 50 to 65 s at p99. It moves all the storage of the DO. | The backup RFC, section 1.3 (author notes, not public) |
| While a restore lands, the requests to the DO wait in a queue. A request fails after a timeout, or with an overloaded error when the queue is too long. | The author (check D1) |
| FokosDB maps an overloaded error to `FokosThrottledError` with the code `overloaded`, and a caller must not retry it. | `shared/errors.ts` |
| `snapshot()` costs about one remote call. No limit applies to the number of restores that run at the same time. | The backup RFC, section 1.3 (author notes, not public) |
| With the flag, both methods exist in local workerd, and both throw. Without the flag, both are absent. | The local snapshots RFC, section 1.1 |
| The public storage API page documents the point-in-time restore only, not `snapshot()`. | [SQLite storage API](https://developers.cloudflare.com/durable-objects/api/sqlite-storage-api/) |
| A SQLite-backed DO stores at most 10 GB. One invocation has 30 s of CPU time by default. | [Durable Objects limits](https://developers.cloudflare.com/durable-objects/platform/limits/) |
| A delete counts as rows written. | [Durable Objects pricing](https://developers.cloudflare.com/durable-objects/platform/pricing/) |
| `databaseSize` counts the pages in use only. A delete that frees a page makes it smaller at once. | [The space reclamation exploration](../ideas/2026-10-19-exploration-sqlite-space-reclamation.md) |
| `blockConcurrencyWhile()` has a timeout of 30 s. After it, the runtime resets the DO. | [Durable Object state API](https://developers.cloudflare.com/durable-objects/api/state/) |

Appendix A lists the facts that nobody has measured on Cloudflare. M0 measures them before code depends on them.

### 1.4 The page copy today

The source goes `queued → planned → cutover → completed → cleaned`. The target goes
`awaiting_data → importing → imported → active`.

The `init` action creates each target before cutover. At cutover, routing moves to all the targets in one transaction.
The `startImport` action, or the fallback alarm of the target, starts the page pulls. In `awaiting_data` and
`importing`, the target reads through its source and refuses writes. The target stores `imported`, and then it
acknowledges. After the last acknowledgement, the source is `completed`.

The host of a FokosDB partition moves four streams: `items`, `pending_tx`, `producer_fences`, and `outbox`
(`shared/partition/fokos-migration-host.ts`).

## 2. Goals and requirements

### 2.1 In scope

- A second copy method, `snapshot`, for each repartition of the three hosts: the partition, the transaction coordinator,
  and the materialization partition.
- One new source state, `copying`, for a snapshot plan only.
- One new target state, `staging`, for a snapshot copy only.
- The trim, with a state of its own that is not part of the import state.
- A method that lets a subclass delete the foreign rows of its own tables.
- A choice of the copy method for each plan, and a fallback to `pages` for each target.
- A setting of the runtime configuration, and an option of the admin repartition request, that select the copy method.
- Tests with the fake of [the local snapshots RFC](2026-11-28-local-durable-object-snapshots.md).

### 2.2 Out of scope

- **The write log.** A later change can let the source take writes while the targets copy. The source then sends these
  writes to the targets before cutover. This RFC does not build it. The source states must allow it (R15, section
  4.2.13).
- **A copy of the tables of a subclass in the page copy.** The page copy continues to move the FokosDB tables only
  (section 4.2.17).
- **The removal of the page copy.** FokosDB keeps it while the snapshot API is experimental.
- **Backup and restore** ([the backup RFC](../ideas/2026-11-17-consistent-backup-and-restore.md)). It can use the same
  storage seam (section 4.2.3).

### 2.3 Requirements

Ownership and availability:

- R1. The source must own the slice until cutover. From the cutover transaction, the targets own it. This is the
  meaning of `cutover` for each copy method.
- R2. One transaction must move all the targets of a repartition.
- R3. No route can point at a target while its restore can land. Section 4.2.4 gives the one exception.
- R4. The source must serve each read of the slice in `copying`, read transactions included.
- R5. The write pause must end. It must not depend on the time to delete all the foreign rows.
- R6. A target that is `ready` must take reads and writes from the moment that it knows of the cutover.
- R7. A page plan must keep the states of today.

Correctness:

- R8. The snapshot copy must give a target the same logical state as a page copy, plus foreign rows of `items`. Section
  4.2.1 defines "the same".
- R9. Until the trim ends, no read, sweep, export, or split decision of the target can use a foreign row.
- R10. A target must restart at once after it schedules a restore. It must not write between the two.
- R11. Adopt must run in one `transactionSync`, before the runtime loads its identity. Its work must not depend on the
  number of items.
- R12. Each prepare step and each trim step must commit in one `transactionSync` with its cursor, and must be bounded.
- R13. Each target must be able to use the page copy, until its restore lands.

Structure:

- R14. `sharding/` must not import a FokosDB module. A host without the fork hooks must always get the page copy.
- R15. A later write log must fit with no new source state and no new cutover rule.
- R16. Production code must have no test hook.

## 3. Milestones

Each milestone must build, pass `pnpm test`, and be safe to ship alone.

| Milestone | Delivers |
| --- | --- |
| M0 | The deployed checks of Appendix A, in a test Worker on an account with the flag. No FokosDB code. |
| M1 | The target side: the storage seam, the `fork` action, the fork marker, adopt, `staging`, the prepare steps, the trim job, import record schema 3, and the fork hooks of the partition host. No source sends `fork`. |
| M2 | The source side: `copying`, the write pause, the fork step, the `forkReady` handler, the deadlines, the status fields, the setting `repartitionCopy` of section 4.2.2 with the default `pages`, and the `copy` field of the admin request. |
| M3 | The value `auto` as the default, with limits that are measured on Cloudflare. |
| M4 | The fork hooks of the coordinator host and of the materialization host. |
| M5 | The method `fokosTrimStep` of the partition class, which cleans the tables of a subclass (section 4.2.17). |

The design is correct only when D2, D3, and D14 have the answers that it uses. The author gave these answers
(Appendix A). M0 must confirm them on Cloudflare.

## 4. Proposed solution

### 4.1 High-level overview

The source stays the owner of the slice while the targets copy it. The targets get no traffic in this time. When every
target is ready, one transaction moves the slice to all of them.

```text
page plan:      queued -> planned ------------> cutover -> completed -> cleaned     (no change)
snapshot plan:  queued -> planned -> copying -> cutover -> completed -> cleaned
```

In `copying`, the source serves all the reads of the slice, and it pauses the writes of the slice. It takes one
snapshot and sends it to each target. Each target restores it, adopts it, and does the prepare steps. The prepare steps
fix each small table and delete about 100 MB of foreign items, not all of them. The target then tells the source that it
is ready.

When every target is ready, the source cuts over. A ready target has all its data. Thus it takes reads and writes from
the moment that it knows of the cutover, with no import. The trim deletes the other foreign rows in the background,
beside the traffic. The trim can take minutes, and no client waits for it.

```text
source P                                                target C (one of N)
────────                                                ───────────────────
queued -> planned
init -------------------------------------------------> identity, import record { awaiting_data, copy: snapshot }
planned -> copying      (P still owns the slice)
  reads of the slice:  P serves them
  writes of the slice: partition_migrating
  s = ctx.storage.snapshot()
  fork { schedule, s } -------------------------------> onNextSessionRestore(s, kvData: { __fokos/fork })
  <------------------------------ abort --------------- ctx.abort(FORK_RESTART_SENTINEL)
  fork { status } (starts C) -------------------------> the restore lands (20 s at p90)
                                                        adopt: identity of C, import record { staging }, trim record
                                                        prepare: fix the small tables, delete ~100 MB of foreign items
  <------------------------------ forkReady ----------- ready
copying -> cutover      (when every target is ready)
  startImport ----------------------------------------> staging -> imported: C takes reads and writes
  <------------------------------ migrationAck -------- imported -> active
completed -> cleaned
                                                        the trim deletes the other foreign rows in the background
```

What a client sees:

| Phase | Reads of the slice | Writes of the slice |
| --- | --- | --- |
| Before `copying` | The source | The source |
| `copying` | The source, with no extra hop | Paused: `partition_migrating`, which the client retries |
| Cutover, until the target knows of it (one RPC) | The target, through the source. A read transaction fails with `partition_migrating`, as today | Paused |
| From `imported` | The target | The target |

The write pause is the time of the slowest target: its restore, adopt, and its prepare steps. D1 gives the times up to
2 GB, from a small number of runs. A slow restore can take 50 to 65 s (section 1.3).

A target that cannot restore uses the page copy after cutover, as today. The repartition always completes.

A later write log can remove most of the write pause. In `copying`, the source then takes the writes, records them, and
sends them to the targets before cutover. The states and the cutover rule do not change (section 4.2.13).

### 4.2 Technical details

#### 4.2.1 Why the copy is correct

The source takes the snapshot after the write pause starts. The slice does not change from then until the source is
`completed`. Thus the snapshot holds the final state of the slice.

| Source state | Why it does not change after the write pause starts |
| --- | --- |
| `items` of the slice | The request gate refuses each change of the slice (section 4.2.5). The TTL sweep skips the slice. |
| `pending_transactions` of the slice | The gate refuses `txPrepare`, `txCommit`, and `txCancel` on the slice. The stale-transaction sweep skips it. |
| `materialization_outbox` of the slice | The pause transaction raises the export epoch, and the export claims skip the slice. An export call that started before can still delete a row. The raised epoch fences it, as at a cutover today. |
| `deletion_metadata`, `producer_fences` | They only go up. The source of a promotion can raise them for its other keys. A higher value is also valid. |

An operation that planned before the pause must not write after it. The gate thus runs in the same synchronous block as
the handler (section 4.2.5), and not at the plan. The owner of a key does not change at the pause, so the ownership
epoch does not change.

"The same logical state" in R8 means, for the rows that the target owns:

- the same rows in `items`, `pending_tx_info`, `pending_transactions`, and `materialization_outbox`, with the same
  column values, except `outbox_id`;
- the same `fokos_repartitions`, `fokos_repartition_targets`, and `fokos_route_overrides` rows as `#applyOverrides`
  writes, except the repartition IDs, the sequence numbers, and the timestamps;
- equal or higher values of `deletion_metadata`, `item_id_counter`, and `producer_fences`;
- equal `item_stats` facts for each routingHash. The bucket bounds can differ;
- the `ancestor_fences` and `materialization_export_state` rows that `importExportFences` writes.

When the trim ends, the target has no foreign row, and its state is the same as after a page copy.

#### 4.2.2 The choice of the copy method

The runtime configuration (`FokosRuntimeConfig`) gets the setting `repartitionCopy`. A Durable Object class sets it in
its `fokosRuntimeConfig()` override. The override can read `this.env`, so a deployment can change the value with a
variable.

| Value | Effect |
| --- | --- |
| `pages` | Always the page copy. The default until M3. |
| `snapshot` | The snapshot copy for each size of slice, when it is available. |
| `auto` | The snapshot copy when it is available and the slice is large enough. The default from M3. |

The snapshot copy is available when the storage has the snapshot API (section 4.2.3) and the host has the fork hooks.
When it is not available, the method is `pages` for each value. Thus the same code runs on an account with the API and
on an account without it.

`repartitionCopy` is the first setting that is not a number. `validate` checks its three values.

The admin request of [the admin repartition RFC](2026-12-06-admin-repartition.md) gets the optional field
`copy?: "pages" | "snapshot" | "auto"`. It replaces the setting for that repartition only. The queue transaction stores
it in the plan head as `queue.copy`. `#requestRepartition` builds a new request for each hop, so it must copy the field.
The partition refuses another value with `admin_repartition_invalid`.

`#plan` selects the method in its transaction, and it stores `pages` or `snapshot` in the plan head as `planned.copy`.
The method of a plan does not change after that. Each target can still fall back to `pages`.

The rule of `auto`, when the snapshot copy is available:

1. The size of the slice is `databaseSize / hashSplitN` for a hash split, and `databaseSize / rangeSplitN` for a range
   split. For a key promotion, the host gives it with the hook `fork.promotionBytes(routingHash)`. The partition host
   reads it from `item_stats`, which is one row.
2. When the size is below `snapshotMinShare` of `databaseSize`, the method is `pages`. The default is 0.25.
   With four equal targets, `auto` thus selects `snapshot`. The reads are then faster during the split. The write pause
   is shorter with small items, and longer with large items (section 4.2.15).
3. When the size is below `snapshotMinPages` pages of `migrationPageBytes`, the method is `pages`. The default is 3,
   which is 60 MiB. Section 4.2.15 has the measurements.
4. Otherwise the method is `snapshot`.

The reasons:

- Each target restores all the source, and the time of a restore grows with that size (D1). A small slice has a shorter
  write pause by pages.
- A fork copies all the source into each target. For N targets, the trims delete about `(N − 1)` times the rows of the
  source. The page copy writes these rows one time. With two equal targets, the two costs are equal.
- The page count uses bytes only. With small items, the real count is higher. Thus the rule selects `pages` too often,
  not too rarely.

The value of `snapshotMinPages` decides if `auto` uses the snapshot copy at the default sizes. A 500 MB partition with
two children has slices of about 13 pages. A promotion starts at `promotionFraction` (0.25) of the split size, which is
about 6 pages. With the limit of 3 pages, `auto` selects `snapshot` for both.

#### 4.2.3 The storage seam

`sharding/` adds one interface. The runtime makes it from `ctx.storage`.

```ts
export interface FokosSnapshotStorage {
	/** False when the storage has no snapshot method, or when a call of this isolate threw `unsupported`. */
	canSnapshot(): boolean;
	snapshot(): Promise<DurableObjectSnapshot>;
	scheduleRestore(snapshot: DurableObjectSnapshot, kvData: Record<string, unknown>): Promise<string>;
}
```

- Without the flag, both methods are absent, and `canSnapshot()` is false.
- With the flag and no back-end, both methods throw. The seam then keeps `unsupported = true` in the memory of the
  isolate. It does not store this value, because an account can get the flag later.
- A throw that says that the back-end does not implement snapshots is `unsupported`. Each other throw is transient, and
  the step retries it. `TODO`: M0 records the exact messages (D11).

#### 4.2.4 The source

**Stored state.** `fokos_repartition_targets` gets the column `copy_state TEXT NOT NULL DEFAULT 'none'`, through a new
migration of `sharding/sharding-store.ts`:

| `copy_state` | Meaning |
| --- | --- |
| `none` | The source knows of no restore of this target. |
| `scheduled` | The target scheduled a restore and restarted. |
| `restored` | The restore landed, but the target did not finish its prepare steps before the deadline. |
| `ready` | The target finished its prepare steps. |
| `pages` | The target uses the page copy. No restore of it can land. |

`ALTER TABLE` puts the column after the wide key columns, so a read of it can read overflow pages. Only the steps in
`copying` and the status read it, for at most 255 rows.

The plan head stays at schema 1 and gets three optional fields: `queue.copy`, `planned.copy`, and
`planned.copyingSince`.

**Start of the pause.** When every target is `initialized`, `#leavePlanned` runs one transaction. It calls `#cutover`
for a page plan. For a snapshot plan, it starts the pause:

1. It checks the state and the target counts again.
2. It asks `beforeCutover`. A false answer holds the plan in `planned`, as today.
3. It calls the new optional hook `onRepartitionPause(plan)`. The partition host raises the export epoch in it.
4. It writes `planned.copyingSince = now`, and it sets the state to `copying`.

**The fork step.** It runs for a `copying` row when a target is due:

1. It selects at most `REPARTITION_RPC_CONCURRENCY` due targets. It moves their attempts and deadlines forward in one
   transaction, before the calls.
2. When a selected target is in `none`, it calls `snapshot()` one time. All the schedule calls of the step use this
   snapshot.
3. It sends the `fork` action to each selected target. Before `copyDeadlineMs`, it sends `schedule` to a target in
   `none`, and `status` to a target in `scheduled`. From the deadline, it sends `status` with `final: true` to both, and
   it takes no snapshot. The `snapshot()` call and each `fork` call wait at most `forkCallTimeoutMs` (5 s,
   `TODO: measure`).
4. After a schedule call that ended in the restart error or in a timeout, it stores `scheduled` and sends one `status`
   call. This call starts the target, because the restore deletes its alarm and no route points at it. The call uses a
   new stub, because the restart breaks the stub of the schedule call. With a broken stub, the target starts only at
   the next retry of the step, and the write pause is longer by that backoff.

| Result of the call | New `copy_state` |
| --- | --- |
| The restart error, or a timeout of a schedule call | `scheduled` |
| A timeout of a status call | No change. The step retries with the backoff of today, and from the deadline after at most `forkCallTimeoutMs`. |
| A timeout of the `snapshot()` call | `pages`, for each target in `none`. Each more attempt would block all the requests of the source again. |
| `{ outcome: "ready" }` | `ready` |
| `{ outcome: "restored" }` before the deadline | `scheduled`. The source waits for the push, and it takes no other snapshot. |
| `{ outcome: "restored" }` from the deadline | `restored` |
| `{ outcome: "not_landed" }` | `none`. A later step schedules again with a new snapshot. |
| `{ outcome: "pages" }` | `pages` |
| Another error, also of `snapshot()` | No change. The step retries as after a timeout of a status call. |

A step does not wait for a restore to land, because the source runs one pass at a time.

**The snapshot call.** The source takes the snapshot in one `blockConcurrencyWhile` block:

1. It awaits `ctx.storage.sync()` and `ctx.storage.getCurrentBookmark()`. After them, each earlier write is committed.
2. It calls `snapshot()`.

No other event writes between these steps. The reads of the source also wait for the block, which is about one remote
call. A block that throws or that takes 30 s resets the DO. Thus the limit `forkCallTimeoutMs` applies inside the block,
it must be less than 30 s, and an error does not leave the block.

**The first start of a target.** A snapshot expires after 30 days, so a restore must not wait for the first request of a
client. The `status` call of the fork step starts the target at once, and the step retries it. After the cutover, at the
latest at `copyHardMaxMs`, the source sends `startImport` until the target answers.

**The `forkReady` handler.** The target pushes `forkReady` when its prepare steps are done. In one transaction, the
source checks the target as `acceptAck` does, and it stores `ready`. It answers `{ cutOver: boolean }`. It then arms the
alarm and calls `scheduleWork()`, as `acceptAck` does. A repeated push changes nothing.

**The cutover rule.** The source cuts over when one of these is true:

- each target is `ready` or `pages`;
- the deadline passed, and each target is `ready`, `restored`, or `pages`;
- the hard maximum passed.

`#cutover` for a `copying` row does not ask `beforeCutover` again, because a hold makes the pause longer. It calls
`onRepartitionCutover` and increments the ownership epoch, as today. It also resets the deadline of each target to
`now`. Without the reset, `#notifyStart` waits for the backoff of the fork step.

**The deadlines.** Both start at `copyingSince`:

| Setting | Default | Effect |
| --- | --- | --- |
| `copyDeadlineMs` | 30 s, `TODO: measure` | The source schedules no new restore. A target that did not restore uses pages. |
| `copyHardMaxMs` | 180 s, `TODO: measure` | The source cuts over in all cases, and logs an error for each target with no answer. |

The source runs the jobs of one pass one after the other. Thus a slow call of another job, for example the `init` of
another promotion, can delay the two deadlines by the time of that call. The scheduler reads `canRun` again before each
step, so a job that the pause stops does not start in the pass that starts the pause.

The deadline does not stop a restore that is in progress. A restore cannot be cancelled, and the target cannot import
pages before it lands. When the source cuts over in this time, the reads of that slice wait in the queue of the target.
Thus the source waits, and the reads stay available. The deadline has two effects. A target with no restore uses pages,
and a target with a slow prepare does not hold the other targets.

After `copyHardMaxMs`, a route can point at a target whose restore can still land. This is the exception of R3.

**Wakes.** A deadline must be in a column that the scheduler reads. Thus `REPARTITION_HAS_STEP` and
`refreshRepartitionDue` must include `copying`, and each deadline goes to `next_attempt_at`. A `copying` row must
always have a deadline, because the scheduler deletes the alarm when no job has one.

#### 4.2.5 The write pause

In `copying`, the source still owns the slice. For a split, the slice is the whole partition. For a promotion, it is one
routingHash, and the other keys of the source take writes.

- **The gate.** After the runtime resolves the owner of a key, it checks the pause. When the key is in a paused slice
  and the operation is not `readOnly`, it throws `partition_migrating` with the attribute `writesPaused: true`. The
  check goes in `#runParts` and `#runLocalScope`, because a promotion pauses only some keys of a request. For a split,
  a `local` operation with `whileMigrating: "throw"` also throws.
- **The gate reads `readOnly`, not `whileMigrating`.** `txReadForTransaction` and `txReadSnapshot` have
  `whileMigrating: "throw"`, but they write nothing (`readForTransactionLocal`). Both are `readOnly: true`, so
  read transactions run on the source in `copying`.
- **Keys outside the footprint.** A custom operation can write each key that the partition owns, but the gate sees only
  its route key. Thus each local write of a custom operation calls `assertWritable(op, hashKey)`. It throws the same
  error, and the transaction of the handler rolls back.
- **The progress.** A refused write starts a pass of the scheduler. A restart in the pause can lose the early alarm of a
  pass, and the source must not wait for a later alarm while it refuses writes.
- **A failed part.** A paused part of a `fan_out` fails as the part of an importing target fails today.
- **The background work.** The TTL sweep, `TransactionParticipant`, and `MaterializationExporter` select their rows with
  `ownerCheck()`. They must use the new check `writableCheck()`: owned and not paused. `FokosLifecycle.writesPaused` is
  true for a split in `copying`, and the local sweeps read it. `owns()` and `ownerCheck()` must stay true for a
  paused key, because a read-only custom operation calls `call.owns`.
- **Exports.** The changes of the slice that the source did not export wait for the target. Thus a GSI is older by the
  time of the write pause.

The pause is a property of `copying`, not a stored field. The write log later adds an optional field for the write mode,
and its absence means "paused" (section 4.2.13).

#### 4.2.6 The `fork` and `forkReady` actions

```ts
type FokosForkRequest = {
	repartitionId: string;
	source: FokosPartitionRef;
} & ({ kind: "schedule"; snapshot: FokosSnapshotHandle } | { kind: "status"; final: boolean });

type FokosForkResult = { outcome: "ready" | "restored" | "not_landed" | "pages" };

type FokosForkReadyRequest = { repartitionId: string; target: FokosPartitionRef };
type FokosForkReadyResult = { cutOver: boolean };
```

The types go in `protocol/sharding/control.ts`. `FokosSnapshotHandle` is `object`, because the generated types of a
Worker have `DurableObjectSnapshot` only with the flag. Both actions need an entry in `FokosShardingActionShapes`,
`RPC_OPERATION_NAMES`, and the switch of `fokosRpc`. The `init` action gets the field `copy`.

The target handles `fork` in this order:

1. The import record must hold `repartitionId` and `source`. Otherwise it throws, as `startImport` does.
2. In `staging`, it answers `ready` when the prepare steps are done, and `restored` when they are not. In `imported` and
   `active`, it answers `ready` when `copy` is `snapshot`.
3. When `copy` is `pages`, it answers `pages`.
4. The state is `awaiting_data`, so no restore landed. Each earlier restore of this target landed at the start of this
   instance, or it never lands (D14).
5. For `status`: when `final` is true, it stores `copy: "pages"` and answers `pages`. Otherwise it answers `not_landed`.
6. For `schedule`: when `canSnapshot()` is false, it stores `copy: "pages"` and answers `pages`.
7. In one `blockConcurrencyWhile` block, it calls `scheduleRestore` and then `ctx.abort(FORK_RESTART_SENTINEL)` (R10).
   The restart deletes each write of this time. Thus no request and no page of an import can run in the block, and a
   destroy waits and fails with the restart. The platform also ends a block that hangs.

When `scheduleRestore` throws `unsupported`, the target stores `copy: "pages"` and answers `pages`. After any other
throw, it still aborts, because a rejected call can have scheduled the restore (D5). The next start shows the result.

The stored `copy: "pages"` closes a race. A schedule call that arrives late finds it, and does not replace the storage
of a target that imports pages. `startImport` on a target in `awaiting_data`, and the first page of an import, also
store it.

`FORK_RESTART_SENTINEL` goes beside `DESTROY_ABORT_SENTINEL` in `shared/cf-utils.ts`. M2 adds `isForkRestart(error)`
there, and the source logs this restart at the info level.

#### 4.2.7 The fork marker and adopt

The restore writes one `kvData` key, `__fokos/fork`:

```ts
type FokosForkMarker = {
	schema: 1;
	repartitionId: string;
};
```

The marker holds no partition ID and no identity. The partition ID of a range partition contains its two boundaries, so
it can be too large for the 3,072 bytes of `kvData`. Adopt gets both from the copy.

Adopt runs in the `blockConcurrencyWhile` block of the runtime constructor, after `runMigrations()` and before
`getIdentity()`. Without the marker, the constructor does not change. With it, adopt runs one `transactionSync`:

1. It checks the schema of the marker.
2. It reads the copied identity, which is the identity of the source. It reads the copied repartition row and its plan
   head. The repartition row must be in `copying`.
3. It finds the target row whose `DurableObjectId` is the ID of this DO. It compares the ID and not the name, because
   the platform gives no complete `ctx.id.name` for a name above 1,024 bytes.
4. It makes the `FokosInitRequest` from these values. M1 moves `#targetContext` and `materializeSlice` into one pure
   function, `targetInitRequest`. `#initializeTargets` and adopt both call it, so both give the same identity.
5. It deletes the copied repartition row, its target rows, its route override, and its plan chain.
6. It deletes the copied `__fokos/import` and `__fokos/jobs`, and each copied row of `fokos_admin_outbox`.
7. It writes the identity and the policy of the target.
8. It writes the import record in `staging`, and the trim record (section 4.2.9).
9. It deletes the marker.

Before the transaction, adopt sets the alarm to now, because the restore deleted the alarm. When adopt fails, this
alarm starts the retry.

Adopt can touch only the tables and the keys of `sharding/`. The migrations of the host run later in the constructor.

The copy can hold rows of older promotions. In a split they are terminal, because a split row blocks a new promotion,
and a hash split waits for each unfinished one. In a promotion, the source can have other unfinished promotions. Thus
the jobs `source_repartition` and `source_cleanup` do nothing in `staging`. A prepare step cleans the rows (section
4.2.8).

`fokos_range_hierarchy`, `__fokos/cache/hash_arena`, and `__fokos/cache/promotion_bloom` stay. They hold hints, and each
read checks a hint.

When a check fails, the transaction rolls back and the marker stays. The constructor sets `#initError`, and the
partition answers `partition_init_failed`. Such a failure is a defect. Adopt keeps the copy as the evidence.

#### 4.2.8 The prepare steps and `ready`

```text
awaiting_data --fork, the restore lands, adopt--> staging --prepared and cut over--> imported --> active
      |
      +--no restore, startImport--> importing --> imported --> active     (the page copy of today)
```

In `staging`, the target refuses writes. A read goes through the source, as in `importing`. No route points at the
target before cutover, so these gates matter only for a target that is late.

The job `target_import` runs the prepare steps, at most `importPagesPerPass` in one pass. The import record holds their
phase and cursor:

| Phase | Owner | Work |
| --- | --- | --- |
| `sharding` | Runtime | Keep each terminal promotion whose routingHash is in the slice, and change `completed` to `cleaned`. Delete each other copied row of `fokos_repartitions`, `fokos_repartition_targets`, and `fokos_route_overrides`, with its plan chain. |
| `fix` | Host | Fix each host table except `items`. |
| `headroom` | Host | Run trim steps (section 4.2.9) until the headroom exists. |

The `fix` phase of the partition host:

| Table or key | Work |
| --- | --- |
| `pending_transactions`, `pending_tx_info` | Delete the foreign locks, and each transaction with no lock left. `deletePendingTxCopiesBatch` has this rule. |
| `materialization_outbox` | Delete the foreign rows. |
| `ancestor_fences`, `materialization_export_state` | Last, set the state that `importExportFences(sourceActorId, epoch, inherited)` gives after a page copy. `sourceActorId` is the `DurableObjectId` of the source, which the target makes from the DO name. `epoch` and `inherited` come from the copied rows. |
| `item_stats`, for a promotion only | When the promoted routingHash has no bucket, write its first bucket. It then has at most 16 items, so the step counts them. |
| `deletion_metadata`, `item_id_counter`, `producer_fences`, `__fokosdb/*/sql_schema_version` | Keep. |

The work of `sharding` and `fix` depends on the number of locks, outbox rows, and promotions, not on the number of
items.

**The headroom.** The source of a split is near or above its size limit, and each target starts with the same size. A
target with no headroom refuses the writes that make it larger. The `headroom` phase ends when one of these is true:

- `databaseSize` is lower than the size limit by the same number of bytes as in the next rule. The source of a
  promotion can be far below the limit, and then the target deletes no item in the write pause.
- `databaseSize` is lower than at adopt by `min(prepareTrimMaxBytes, prepareTrimPercent of the size limit)`. The
  defaults are 100 MiB and 20 percent. `TODO: measure`.
- No foreign row of `items` is left.
- The policy has no size limit.

The size limit comes from the hook `maxSizeBytes`. No traffic runs in this phase, so its steps are larger than the steps
of the background trim.

**Ready.** After the last phase, the target sends `forkReady` until the source answers `{ cutOver: true }`:

- On `{ cutOver: false }`, it sends the push again after `notCutOverRetryMs` (10 s today). `startImport` normally
  arrives first.
- On `{ cutOver: true }`, or on `startImport`, it goes to `imported` in one transaction. The acknowledgement follows, as
  today.

A target that is not prepared when `startImport` arrives finishes its prepare steps. Its push then gets
`{ cutOver: true }`. Thus the target stores no "cut over" flag, and a lost `startImport` costs at most one retry.

#### 4.2.9 The trim

The trim has its own record, `__fokos/trim`. It is not part of the import state or of the repartition state.

```text
no record --adopt--> { cursor } --no foreign item and no too large bucket is left, and the subclass is done--> no record
```

```ts
type FokosTrimRecord = {
	schema: 1;
	/** Opaque host data: the position of the next step. */
	cursor: unknown;
	/** `databaseSize` at adopt. The headroom rule and the status use it. */
	startSize: number;
	/** The earliest time of the next step of the job `trim`. */
	nextStepAt: number;
};
```

The trim record exists in `staging`, `imported`, and `active`. In the `headroom` phase, `target_import` runs the trim
steps. After that, the new job `trim` runs them. It gives a deadline to the scheduler, so a restart continues the trim.

The host gives one object with three hooks. Without it, the host never gets a fork (R14).

```ts
interface MigrationHost {
	// ... buildPage, applyPage, validatePage as today ...
	fork?: {
		/** One bounded step of the `fix` phase. It runs inside the transaction of the runtime. */
		fixStep(cursor: unknown, input: FokosForkInput): { nextCursor: unknown | null };
		/** Deletes one bounded chunk of foreign items. It runs inside the transaction of the runtime. */
		trimStep(cursor: unknown, input: FokosForkInput): { nextCursor: unknown | null; foreignRowsLeft: boolean };
		/** The bytes of a routingHash that the source can promote. The rule `auto` reads it. */
		promotionBytes(routingHash: RoutingHash): number;
	};
}

type FokosForkInput = {
	slice: FokosSlice;
	interval: FokosStorageInterval;
	/** False for a key of a promotion that the target inherited. */
	belongsToTarget: (key: RouteKey) => boolean;
	/** The first inherited promotion of `interval` after a routingHash. */
	nextInheritedPromotion: (after: RoutingHash | null) => RoutingHash | null;
	budget: { rows: number; bytes: number };
	sourceActorId: string;
};
```

One trim step of the partition host:

1. It finds the end of the chunk. It reads the keys and `item_bytes` from the cursor, in storage order, until the budget
   of rows or bytes is full. It reads no item data.
2. It deletes the chunk with one range `DELETE ... RETURNING` of the keys and the facts. `items` has the storage order
   `(routing_hash, hk, sk)`, so a range delete frees whole pages.
3. It calls `itemStats.subtractRows()` with the facts, in the same transaction.

It deletes the rows below `interval`, then the rows above it, then the rows of each inherited promotion inside it.

**`item_stats` needs no other work for a split.** The copied facts match the copied items. Each later write and each
trim step changes the items and the facts in one transaction, so they always match. A range split can cut a bucket in
two. `subtractRows` then subtracts only the foreign part, and `rangeBoundaries` accepts a bucket bound below the start
of its slice.

**A promotion must divide one bucket.** `item_stats` divides the items of a routingHash into buckets, and the planner of
a range split reads one bucket to find a boundary. A hash leaf needs no boundary inside a routingHash, so it keeps one
bucket for it. A range leaf keeps buckets of 2,048 to 4,096 items (`RANGE_BUCKET_MIN_ITEMS`). A page copy makes these
buckets while it inserts the items. A snapshot copies the one bucket of the hash leaf. Its facts are correct, but it is
too large.

`ItemStats` divides a too large bucket at its middle at each insert, until the bucket of the new item is small enough.
Each division counts the items of both halves. For a bucket with all the items of a promoted key, one insert then reads
each item about three times. Thus M1 changes two things:

- When a bucket has more than 8,192 items, `ItemStats` cuts off its first 2,048 items as a new bucket. It counts only
  these items, and it subtracts their facts from the large bucket. One insert does one cut at most.
- After the last foreign row is deleted, the trim does the same cuts in its steps, until no bucket has more than 4,096
  items. This reads each item of the key one time, beside the traffic. It adds nothing to the write pause.

No split of the target starts before the trim ends, so the planner never reads the too large bucket.

`statsSelfCheck` reports each routingHash with items and no bucket as an error on a range leaf. A hash leaf can have no
bucket for a small routingHash, so the copy can have such foreign rows. The check must read the owned interval only.

**A trim delete is not a delete of the user.** It writes no change to `materialization_outbox`, and it does not raise
`deletion_metadata`. The item still exists on its owner.

**The pace.** Each step stores `nextStepAt`, which is `fastPathDelayMs` (50 ms) later. It is the deadline of the job
`trim`. Requests run between the steps.

**The cost for each other partition.** Each write and each pass asks whether a trim record exists. The store keeps the
answer in memory, as it does for the destroy fence.

| Setting | Default | Use |
| --- | --- | --- |
| `prepareStepRows`, `prepareStepBytes` | 100,000 rows, 64 MiB, `TODO: measure` (D18) | One step in `staging`. |
| `trimStepRows`, `trimStepBytes` | 5,000 rows, 8 MiB, `TODO: measure` (D17) | One step beside traffic. |

**The end.** The last step deletes the trim record. The target then runs `PRAGMA optimize`, and the runtime signals
`evaluateSplit`.

**The size rule does not change.** The target cannot know how many foreign bytes are left, so the size rule uses
`databaseSize`. When the target is above its limit, it refuses the writes that make it larger until the trim frees the
space.

#### 4.2.10 The target while the trim runs

| Reader | Why it does not use a foreign row |
| --- | --- |
| A point operation, a transaction part, a custom operation | The runtime resolves the key first. A foreign key is `out_of_range`, or it goes to its range tree. |
| `apiScanItems`, `apiQueryItems` | The runtime gives a local visit only a part of `ownedStorageInterval()`. |
| The TTL sweep | It filters by `ownerCheck()`. A scan with only foreign rows continues from its last position. |
| The stale-transaction sweep, the exports | The `fix` phase deleted the foreign locks and outbox rows. |
| `evaluateSplit`, promotions, admin repartitions | The runtime starts none while the trim record exists (below). |
| The code of a subclass that reads its own tables | It must check the owner of each row (section 4.2.17). |

A target with a trim record must not split or promote. `databaseSize` includes the foreign rows, so a split decision is
wrong. A second fork also copies the foreign rows again. The gate covers each entry: `#applySignals`,
`requestSplitEvaluation`, `#requestPromotion`, and `#repartitionRefusal`. An admin request gets the new refusal reason
`trim_in_progress`.

`fokosInspect` shows the storage as it is, so its items and its `databaseSizeBytes` include foreign rows.

#### 4.2.11 Changes in the lists of states

Each reader of a list of states must handle the new values. A reader that misses one is a defect.

The sections 4.2.1 to 4.2.10 name the tables of the partition host. Section 4.2.18 gives those of the other two hosts.

`copying` on the source:

| Reader | Behavior in `copying` |
| --- | --- |
| `routerRole()`, `cutOver()` in `sharding/runtime.ts` | False. Routing does not move. |
| `#walkFrom` in `sharding/client.ts` | Not cut over. Today it tests for "not `queued` and not `planned`". With no change, an owners walk visits the source and the targets. |
| `servePage`, `acceptAck`, `resolveCallerSlice` | `repartition_not_cut_over`, as in `planned`. |
| `hasUnfinishedPromotion`, `countUnfinishedPromotions`, `firstActiveRepartition` | Unfinished. |
| `REPARTITION_HAS_STEP`, `refreshRepartitionDue`, `sourceStep` | A step exists (section 4.2.4). |
| `FokosLifecycle.activeRepartition`, and the alarm repair of `#refused` | Active. |
| `canSweepLocally` | False for a split. A promotion skips only its routingHash. |
| `canDriveLocally` of the coordinator, `#canRunLocally` of the materialization host | False (section 4.2.18). |

`staging` on the target:

| Reader | Behavior in `staging` |
| --- | --- |
| `isImporting()` | True. |
| `IMPORT_ORDER` | Between `importing` and `imported`. Adopt writes a new record, so the order check does not apply to it. |
| The deadline of `target_import` | `nextAttemptAt` of the import record. |
| `canSweepLocally`, and `#canRunLocally` of the materialization host | False. |
| `canDriveLocally` of the coordinator | Not allowed. |
| `isAwaitingData`, `awaitingData` | False. The target has an identity. |
| `FokosRepartitionStatus`, `FokosWalkNode`, `FokosStatusPage` | A new value of a public type. |

The status also shows:

- `copy` of the import, of the split, and of the promotion. It is null while the repartition is `queued`.
- `copyState` of each child of a split, which is the `copy_state` of the target.
- `trim: { startSizeBytes }`, or null when the partition has no trim record.

`RepartitionDebugInfo` records the copy method, because the cleanup deletes the plan head.

The import record gets schema 3:

```ts
type FokosImportRecord = {
	schema: 3;
	state: "awaiting_data" | "importing" | "staging" | "imported" | "active";
	/** `init` sets it from the plan. It changes only from `snapshot` to `pages`. */
	copy: "pages" | "snapshot";
	/** Set in `staging`. Null when the target is prepared, and in each other state. */
	prepare: { phase: "sharding" | "fix" | "headroom"; cursor: unknown } | null;
	// ... repartitionId, source, slice, cursor, attempts, nextAttemptAt, updatedAt as in schema 2 ...
};
```

`checkSchema` accepts one schema only. For this record it must accept 2 and 3. A record with `copy: "pages"` has schema
2 in storage, and it reads as `copy: "pages"` and `prepare: null`.

#### 4.2.12 Failure cases

| Case | Result |
| --- | --- |
| `snapshot()` throws `unsupported`. | The source sets each target to `pages` and cuts over. |
| `snapshot()` throws another error. | The step retries until `copyDeadlineMs`. Then each target uses `pages`. |
| `onNextSessionRestore()` throws. | Section 4.2.6. The target uses `pages`, or it restarts and the source asks again. |
| The target stops between the schedule and the abort. | The next start applies the restore. The result is the same. |
| The `status` call that starts the target is lost. | The step retries it with backoff. |
| The restore does not land. | The target answers `not_landed`. The source schedules again until `copyDeadlineMs`. Then the target uses `pages`. |
| The restore is slow. | The write pause continues, at most until `copyHardMaxMs`. The source serves the reads. |
| `forkReady` is lost. | The target retries it. A `status` call also gives the answer. |
| The source stops during the fork step. | The rows and the deadlines are stored. A target that restored pushes `forkReady`. |
| Two schedule calls reach one target. | The second replaces the first, or it finds the copy of the first. Both snapshots are correct. |
| A target gives no answer until `copyHardMaxMs`. | The source cuts over. The target adopts a late restore, or it imports pages. Its slice can be unavailable until then. |
| A restore fails at the start of the target. | The constructor does not run while the restore is pending (D14). Thus a target that starts with no copy has no pending restore, and it can use pages. |
| Adopt fails a check. | The target answers `partition_init_failed`. The source cuts over at `copyHardMaxMs`. An operator must act. |
| A prepare step or a trim step fails. | The transaction rolls back, and the job retries with backoff. |
| A step uses more than the CPU limit. | The DO resets, and the same step fails again. Thus the budgets must be far below the limit (D18). |
| The target stops during the trim. | The alarm continues from the stored cursor. |
| `fokosTrimStep` of a subclass always throws. | The partition does not split or promote a key, and the size rule can refuse its writes, because `databaseSize` includes the foreign rows. The log has the error, and the status shows the trim. A deploy with a correct method continues the trim. |
| The writes grow faster than the trim frees space. | The size rule refuses the writes. The trim continues. |
| `prepareDestroy` during `copying`, `staging`, or the trim. | The destroy fence stops the jobs, as for an import today. |

A transaction that prepared on the slice before the pause keeps its locks during the pause. In `COMMITTING`, its
coordinator retries until the target owns the slice. In `PREPARING`, the coordinator cancels it after
`maxPreparingHoldMs` ([the bounded preparing hold RFC](2026-09-09-bounded-preparing-hold.md)), which is 25 s by default.
The write pause can be longer, so it can cancel a transaction that prepares on the slice. The client can start the
transaction again. This is also the behavior of a page copy that takes more than 25 s. A longer hold keeps the locks on
the other partitions for more time, so the hold does not change.

A split of a coordinator can stop a transaction in `PREPARING`, for each copy method. Its keys keep their locks until
the client sends the same `clientRequestToken` again, or until the new coordinator drives it after
`staleTransactionMs` (5 s). On Cloudflare, a client that sent each request one time only got
`transaction_cancelled` for new transactions on these keys for about 5 s. The client of FokosDB sends the token again,
and none of its transactions failed: the longest took 3.1 s with the snapshot copy and 0.9 s with the page copy.

#### 4.2.13 What the write log needs

This section shows that the design allows the write log (R15). It does not specify the log.

- **The mode.** The plan head gets an optional write mode. In `logged`, the source takes the writes of the slice and
  records each changed key. In `paused`, it refuses them. An absent mode means `paused`.
- **The order.** The log starts before `snapshot()`. A key can then be in the snapshot and in the log. This is safe,
  because the log gives the last value of the key.
- **The catch-up.** After its prepare steps, a target pulls the changed keys of its slice, in rounds. This is one more
  phase of `staging`.
- **The cutover.** The source goes from `logged` to `paused`, each target pulls the last changes and pushes `forkReady`,
  and the source cuts over. The cutover rule does not change.
- **The limit.** When the log is larger than its limit, the source goes to `paused`, which is the behavior of this RFC.
- **The scope.** The log must also cover the locks and the outbox rows. Otherwise the transactions on the slice stay
  paused.

A page plan can use the same state. The targets can then pull pages in `copying`, before cutover.

#### 4.2.14 Releases and stored formats

The new formats are:

- the `fork` and `forkReady` actions, and the fields `copy` of `init` and of the admin request;
- the values `copying` and `staging` in storage and in the status answers, and the refusal reason `trim_in_progress`;
- the `copy_state` column, the new fields of the plan head, import record schema 3, and `__fokos/trim`.

A fork copies the storage of the source into a target that can run a different release. The runtime
runs its migrations on the copied tables before adopt, and the host runs its migrations after adopt. Thus the target
must know each stored format of the source.

This change ships before release 1.0. Thus the protocol level stays 1, and no level step is necessary
([the wire protocol RFC](2026-12-09-wire-protocol-version.md)). A source must not send `fork` to a target that cannot
read these formats. M1 before M2 gives this order, and `repartitionCopy` stays `pages` until M3.

A target of a page copy stores its import record with schema 2. Thus a rollback to a release before M1 is possible until
the first snapshot repartition. After it, the import record of each target of a snapshot keeps schema 3, and an older
release refuses to read it.

Each deployment that uses the snapshot copy needs the flag in its `wrangler.jsonc`. The deploy fails while Cloudflare
does not accept the flag (D11). Thus the examples and the documentation must not set the flag by default.

#### 4.2.15 Performance and cost

For a split of a source of size S into N targets:

| Cost | Page copy | Snapshot copy |
| --- | --- | --- |
| Writes of the slice fail | From cutover to `imported`: page count × page time | From `copying` to `imported`: restore + prepare + 2 RPCs |
| Reads of the slice | One more hop from cutover to `imported` | No extra hop in `copying`. One more hop for one RPC after cutover |
| Bytes moved | S | N × S |
| Rows written | The rows of S | (N − 1) × the rows of S, as deletes |
| Work on the source | It builds each page | One `snapshot()` call |
| Peak storage of each target | S / N | S, until the trim ends |
| Work on the target after cutover | None | The trim, beside the traffic |

The write pause of the page copy grows with the slice. The write pause of the snapshot copy grows with the source (D1).
Below some size, the page copy is better.

`POST /api/bench/repartition` of the HTTP example gave the longest time that a write waited, on Cloudflare. The items
are random bytes, so they do not compress:

| Source | Targets | Items | Page copy | Snapshot copy |
| --- | --- | --- | --- | --- |
| 100 MB | 2 | 950 KB | 2.6 s | 2.6 s |
| 100 MB | 4 | 950 KB | 2.1 to 2.3 s | 2.8 to 3.3 s |
| 100 MB | 4 | 20 KB | 2.6 s | 2.0 s |
| 500 MB | 2 | 950 KB | 10.9 s | 6.4 s |
| 500 MB | 4 | 950 KB | 5.5 to 7.2 s | 8.5 to 10.8 s |
| 1 GB | 4 | 950 KB | 11.3 to 11.8 s | 13.5 to 19.0 s |
| 95 MB | 2 | 1 KB | 4.9 to 5.2 s | 3.4 s |
| 189 MB | 4 | 1 KB | 8.4 s | 3.2 s |

A range is two to six runs, and one value is one run. With large items, the 99th percentile of the reads during the
split was 0.7 to 1.3 s with the page copy, and 0.2 to 0.6 s with the snapshot copy. With items of 1 KB, it was 3.5 to
7.0 s with the page copy, and 1.0 to 1.2 s with the snapshot copy. The snapshot copy ended its trim after 6 to 7 s at
100 MB, and after 41 to 49 s at 1 GB, with four targets. With 189 MB of 1 KB items, it ended after 11.7 s.

- The time of the page copy depends on the largest slice, and on the number of its items. It was about 45 s for each GB
  of the slice with large items, and 100 to 180 s with items of 1 KB.
- The time of the snapshot copy depends on the source: about 13 to 22 s for each GB from 500 MB up, and more below.
- Thus, with large items, the share of the slice decides, and the two are equal at a share of about one third. With
  items of 1 KB, the snapshot copy had the shorter write pause also with four targets.
- The time of a restore also depends on the data. With items that repeat the same 48 KB of text, the snapshot copy of
  500 MB to four targets took 3.75 s, and with random text 7.75 s. The times in Appendix A are from repeated text, so
  they are too short for other data.

#### 4.2.16 Testing

The tests use the fake of the local snapshots RFC (`test/snapshot/`). The other suites have the flag and the methods
that throw. Thus they also test the fallback to pages. `snapshotTestSettings` injects the faults of the snapshot calls
and of the `fokosRpc` calls into `SnapshotPartitionDO`.

- **Equality.** After the trim, the state of each target is the state after a page copy, by section 4.2.1. It runs for
  a hash split, a range split, and a key promotion.
- **Reads.** A get, a query, and a scan of the slice succeed in each state of the repartition. A read transaction
  succeeds in `copying`, and again from `imported`.
- **The write pause.** Each change of the slice fails with `partition_migrating` in `copying`. The sweeps and the export
  skip the slice. The other keys of a promotion source take writes. One batch or transaction that has the promoted key
  and other keys is refused as a whole.
- **Cutover.** The source cuts over after the last `forkReady`. A ready target takes a write after `startImport`, while
  foreign rows are left. A lost `startImport` ends with the push of the target.
- **The walk.** In `copying`, an owners walk visits the source only.
- **The headroom.** The prepare steps stop at the headroom, and they do not delete all the foreign rows.
- **The trim.** Between two trim steps, no read or sweep gives a foreign row. The stats self-check passes after each
  step. No split starts. The last step signals `evaluateSplit`. A trim delete gives no change to a GSI, and it raises no
  delete watermark.
- **The buckets of a promotion.** One insert into a too large bucket reads at most a fixed number of items. When the
  trim ends, no bucket has more than 4,096 items. A promoted key with fewer than 16 items gets its first bucket.
- **The tables of a subclass.** For each kind, a target keeps its own rows only, also when an earlier split left foreign
  rows on the source. No step runs before the cutover. The writes of a step that throws or returns a promise roll back,
  and the trim continues after a restart.
- **The choice.** Each value of `repartitionCopy` and of `copy`, with and without the snapshot API.
- **Inherited promotions.** The split of a source with a promotion in `completed` and in `cleaned`.
- **Faults.** Each row of section 4.2.12.
- **The coordinator.** Each transaction goes to one owner with all its rows. A drive that waits for a prepare answer
  when the pause starts commits one time, through the target. A target has no foreign open transaction after `fix`.
- **The materialization partition.** The rows of the targets are the same for a page copy, a snapshot, and a fallback
  after the pause. The runner sends nothing in the pause, and an answer from before it changes nothing. After the pause,
  each open item is sent with the fence of the source.

A simulator of [the DST RFC](2026-11-16-protocol-aware-deterministic-simulation-testing.md) must inject a late restore,
a lost restore, and a second schedule. It must also inject a lost push, and a restart between each two steps. Its end
condition must include "no trim record".

The P model of the transactions has no repartition, so it does not change.

#### 4.2.17 The tables of a subclass (M5)

A subclass of `FokosDBPartitionDO` can own tables and KV keys beside those of FokosDB ([the custom operations
RFC](2026-12-10-custom-partition-operations.md)). A page copy leaves them on the source. A snapshot copies all of them
to each target. FokosDB does not know which key a row belongs to, so only the subclass can delete the foreign rows.

The subclass overrides one protected method. The default returns null:

```ts
protected fokosTrimStep(step: FokosTrimStep<unknown>): { cursor: unknown } | null;

type FokosTrimStep<C> = {
	/** The cursor that the last step returned. Null in the first step. */
	readonly cursor: C | null;
	/** The number of rows that one step must not exceed: `trimStepRows`. */
	readonly maxRows: number;
	/** True when this partition owns the key. */
	readonly owns: (key: { hashKey: HashKey; sortKey?: SortKey }) => boolean;
};
```

- **The steps.** FokosDB calls the method again with the cursor of its last answer, until it answers null. The cursor is
  data that structured clone can copy.
- **When it runs.** The steps are the last part of the trim, after the items and the buckets. They run only in the job
  `trim`, so they add nothing to the write pause. The `headroom` phase can delete the last foreign item. Thus the first
  step of the subclass is always a separate trim step, which the `headroom` phase does not run.
- **The transaction.** The writes of a step and its cursor commit in the transaction of the trim step. A restart
  continues from the last cursor. The method must be synchronous. When it returns a promise, the step throws
  `sharding_local_must_be_sync`, and its writes from before the first `await` roll back.
- **An error.** The writes roll back, the scheduler logs the error, and the job runs the step again after
  `fallbackAlarmMs`.
- **`owns`.** It is `ownerCheck()` of the runtime, for a key in the form of the API, and it gives the same answer as
  `opCtx.owns`. `belongsToTarget` is not sufficient: for a hash child, it tests the digit of the last level only,
  because its callers also use `interval`. The tables of a subclass can have rows from outside the source, for example
  when an earlier split ran before the subclass had this method.
- **The key of a row.** It is the route key of the operation that wrote the row. A row of an operation with no sort key
  belongs to the first range partition of its hash key.
- **The gate.** The trim record exists until the method answers null. Until then the partition does not split or promote
  a key (section 4.2.10), so a second snapshot does not copy the foreign rows again.

The partition host does this work. Its trim cursor gets one more value after the item positions, `{ at: "subclass",
from }`. The runtime sees an opaque cursor, as before, so it does not change. The coordinator host and the
materialization host have no such method, because they have no custom operations.

**The limits of the cleanup.** The documentation must state them:

- The tables of the subclass can have foreign rows at any time. A target has them until its cleanup ends. The source of
  a promotion keeps the rows of the promoted key, for each copy method, because the method runs on the targets only. The
  code of the subclass must always check the owner of a row before it uses the row.
- `databaseSize` includes the foreign rows. When the method always throws, the size rule can refuse the writes of the
  partition.
- FokosDB can call the method on a partition that ran no operation of the subclass. Thus the constructor must create the
  tables.
- A page copy moves no row of these tables, and each target can fall back to `pages`. Thus a subclass must keep only
  data in them that it can make again. All other data goes in items.

#### 4.2.18 The coordinator host and the materialization host

Both hosts use the same source states, target states, prepare phases, and trim job. Each one gives its own fork hooks.

**The transaction coordinator.** It has hash splits only, so a write pause stops the whole coordinator.

- **The write pause.** The gate refuses `initiateWrite` and `recoverTransaction`. The caller tries again with the same
  token, and gets the target after cutover. The jobs do not run.
- **A drive that started before the pause.** It can get answers in the pause. Each state transition tests
  `writableCheck()` in the synchronous block of its write. After the pause starts, it writes nothing and throws
  `partition_migrating`. Thus no participant gets a decision that the snapshot does not have, and `COMMITTING` stays the
  point of no return.
- **The writes that are not a transition**, for example a prepare answer or the answer of a commit call. They need no
  test. When the snapshot does not have one, the target sends the call again. `prepare`, `commit`, and `cancel` are
  idempotent.
- **`fix`.** It deletes each foreign transaction that is not terminal, from all the ledger tables. The recovery job
  finds the open transactions by time and does not test their owner. A copy that stays would get a second driver.
- **The trim.** It deletes the foreign terminal transactions, below the interval and then above it. One step stops at
  the budget of transactions, or at the budget of the result bytes. The `idempotency_sweep` job can delete such a copy
  first, with no effect.

**The materialization partition.** It has the three kinds.

- **The write pause.** The gate refuses each `applyLatestImages` call that has a paused key. The base partition keeps
  its outbox rows and exports them again. The pause transaction raises the epoch of each target.
- **The target runner and the cleanup stop** while a target copies a snapshot, for a split and also for a promotion. The
  read-only field `FokosLifecycle.snapshotCopyActive` tells the host. The answer of a call that started before the pause
  has no effect, because its epoch is too low. The new owner sends these items again. Its calls carry the ancestor fence
  of the source, so each receiver rejects a late call of the source.
- **Why a promotion stops the runner for the other keys too.** The runner claims the items by position, for all the keys
  of the partition. With the runner on, the source could send a promoted item after the snapshot, with the epoch of the
  snapshot. The fence of the target has the same epoch and does not reject this call, so a late call could replace a
  newer image from the target. The cost is that the GSIs of the other keys are older by the time of the pause. The
  source continues to accept the images of these keys.
- **`fix`.** It marks each `retry` row as inherited, in bounded steps by row ID. Then one step adds the source to
  `ancestor_fences`, deletes the cursor snapshots of the promotions of the source, and creates the first bucket of a
  promoted routingHash.
- **The foreign change positions and `retry` rows stay after `fix`.** A target that was down for a long time can have
  millions of positions, so a delete in `staging` would make the pause longer. The runner tests the owner of each item
  that it claims, and it steps over a foreign item.
- **The trim.** It uses the regions and the buckets of the partition host. One step also deletes the change positions,
  the `target_retry` rows, and the `target_index_keys` rows of each foreign item of its chunk.
- **The end of the ancestor fences.** The trim can delete the position at `until_id` before the cursor gets to it. Thus
  the fences of a target end when no position up to `until_id` is above its cursor, and it has no inherited `retry` row.

When the trim ends, a target has the rows of a page copy, with two exceptions. It keeps the epoch and `is_batch_open`
of its source, which are correct for any producer ID. It can have positions at or below the lowest cursor, which the
cleanup deletes.

### 4.3 Open questions

#### 1. When can each user deploy the flag?

Cloudflare accepts the flag for some users only, and not for each user of an account (D11). Until each user can deploy
it, a Worker that has the flag cannot be the default example.
`TODO`: the author must get the date from Cloudflare.

#### 2. What does a DO do when its restore is pending for more than 30 days?

A snapshot expires after 30 days (D4). The design does not let a restore wait for that time (section 4.2.4), so no code
depends on the answer.

#### 3. Can the target start itself after the abort?

M0 answers it (D16). When an alarm of the old storage still fires after the schedule, the source needs no `status` call
to start the target.

### 4.4 Future improvements

This RFC builds none of these. A later RFC specifies them. Their target is one flow for all repartitions, in which the
source serves the reads and the writes of a slice until the target of that slice is ready.

#### 1. Take writes during the copy

The write pause is as long as the copy, thus it grows with the partition (section 4.2.15). With a log of the changed
keys, the source takes writes while the targets copy. A target then copies the changed keys in rounds, and the writes
wait only for the last round. Section 4.2.13 gives the rules that a log must follow.

- The log needs its own table. `materialization_outbox` has almost the same columns, but it exists only for a table that
  captures its changes, and the export deletes its rows.
- The log needs a limit. TODO: decide what the source does at the limit. It can slow the writes, start the copy again,
  or stop the writes.
- The page copy can use the same flow, when its targets pull the pages in `copying`.

#### 2. Cut over each target when it is ready

Today, all the targets of a split cut over in one transaction, thus the slowest target sets the write pause of each
slice. With a cutover for each target, a target that is slow or stopped delays its own slice only, and a target that is
ready can also split.

- A source then owns some slices and routes the others, as a hash partition does today after a promotion. Each key still
  has exactly one owner, and one transaction of the source moves a slice.
- The scans, the queries, the transactions, and the background jobs of the source must use only the slices that it owns.
- The topology of the split becomes visible when the last target cuts over. The source is then only a router, and its
  routing costs the same as today.

## 5. Alternative options

| Option | Decision |
| --- | --- |
| Cut over first, then fork. | Rejected. Requests go to a target while its restore lands. They wait in its queue, and then fail with a timeout or an error that a caller must not retry. The reads of the slice fail for 20 to 65 s. |
| Cut over each target when it is ready. | Rejected. Routing, the topology, the route caches, the client walk, the acknowledgement, and the cleanup all use one state for all the targets of a split. It helps only when one target is slower than the others. A later change can add it (section 4.4). |
| Delete all the foreign rows before cutover. | Rejected. The write pause then grows with the source, because it includes the delete of some hundred MB. |
| Delete no foreign row before cutover. | Rejected. Each target starts at the size of the source, near or above its limit. It then refuses writes until the trim frees space. |
| Subtract the foreign bytes that are left in the size rule. | Rejected. The target cannot know this value at a low cost. The headroom gives the same result for the first writes. |
| Keep the foreign rows and ignore them. | Rejected. Each target stores S for ever, and it can never split by size. |
| Copy the owned rows to new tables, drop the old tables, and rename the new ones. | Not measured. It writes the owned rows and not the foreign rows, which is less work only when the share is below 0.5. It needs the space for both. |
| Build the write log now. | Out of scope. The page copy also pauses the writes. A later change can add it (section 4.4). |
| A job of the subclass that cleans its tables. | Rejected. The subclass must then store its position, and handle a restart and the next split. The trim job does this already. |
| Declare the tables of a subclass and their key columns. | Not built. FokosDB could then delete the rows itself, but only from a table with key columns. It can come later on top of `fokosTrimStep`. |
| Copy the tables of a subclass in the page copy. | Out of scope. The pages need more streams, which changes the wire format. |
| Replace the page copy. | Rejected. The snapshot API is experimental, and it throws in local workerd. |
| Restore into a scratch DO, then move it to the target. | Rejected. The DO name is the address of the data, and storage moves between DOs only by another restore. |
| Put the identity or the partition ID of the target in `kvData`. | Rejected. Each one can be above 3,072 bytes for a range partition. |
| Answer the `fork` call, then abort in a later task. | Rejected. Another request can write between the answer and the abort, and the restore discards that write. |
| The source polls each target until it is ready. | Rejected. Each poll waits in the restore queue of the target. The target pushes `forkReady` when it is ready. |
| Call `onRepartitionCutover` at the start of the pause. | Rejected. The hook then has two meanings. The pause has its own hook. |

## 6. Frequently asked questions

**Why does the source pause the writes?** A write after the snapshot is not in the copy of the target. The page copy
stops the writes at cutover for the same reason.

**Why does the target need `init` before the fork?** The import record of `init` tells the target which source and which
repartition it can accept a fork from. A target that uses pages also needs its identity.

**Why does the source send a `status` call after each schedule call?** The restore deletes the alarm of the target, and
no route points at the target. Nothing else starts it.

**Why does a target in `staging` read through the source?** A target is in `staging` after cutover only for a short
time, or when it is late. The read-through path of the page copy already covers this case, so it needs no new code.

**What occurs when a target needs a split before its trim ends?** It waits. When it is above its limit, it refuses the
writes that make it larger. The headroom makes this case rare.

**What does the target do with the undo bookmark of `onNextSessionRestore`?** It logs it with the repartition ID. An
operator can use it to undo a restore by hand.

## 7. References

- [The repartition RFC](2026-09-17-unified-repartition-flow.md)
- [The sharding runtime RFC](2026-09-19-fokos-sharding-runtime.md)
- [Promotion moves its locks](2026-09-29-promotion-moves-its-locks.md)
- [Item size facts and range split](2026-10-31-item-size-facts-and-range-split.md)
- [The bounded preparing hold RFC](2026-09-09-bounded-preparing-hold.md)
- [The local snapshots RFC](2026-11-28-local-durable-object-snapshots.md)
- [The admin repartition RFC](2026-12-06-admin-repartition.md)
- [The wire protocol RFC](2026-12-09-wire-protocol-version.md)
- [The custom operations RFC](2026-12-10-custom-partition-operations.md)
- [The DST RFC](2026-11-16-protocol-aware-deterministic-simulation-testing.md)
- [The backup RFC](../ideas/2026-11-17-consistent-backup-and-restore.md)
- [The space reclamation exploration](../ideas/2026-10-19-exploration-sqlite-space-reclamation.md)
- [Durable Objects SQLite storage API](https://developers.cloudflare.com/durable-objects/api/sqlite-storage-api/)
- [Durable Object state API](https://developers.cloudflare.com/durable-objects/api/state/)
- [Durable Objects limits](https://developers.cloudflare.com/durable-objects/platform/limits/)
- [Durable Objects pricing](https://developers.cloudflare.com/durable-objects/platform/pricing/)
- [workerd `actor-state.h`](https://github.com/cloudflare/workerd/blob/v1.20261123.1/src/workerd/api/actor-state.h)
- [workerd `snapshot.h`](https://github.com/cloudflare/workerd/blob/v1.20261123.1/src/workerd/api/snapshot.h)

## Appendix A. Deployed checks

M0 runs each check on Cloudflare, with the flag, in a test Worker with two DO classes. Each result goes in this table.

| Check | Question | Result |
| --- | --- | --- |
| D1 | Does a request to a DO wait while a restore lands? For how long, at 100 MB, 1 GB, and 5 GB? | It waits. From the restart to the first answer: 0.5 to 0.8 s at 40 MB, 2.7 to 3 s at 500 MB, and 9 to 10.6 s at 2 GB, with four targets at the same time. The times at 5 GB: TODO |
| D2 | Does a snapshot include each write that committed before the call? Include a `transactionSync` and a write that is not durable yet. | It has all the writes up to the call (the author). For safety, the source also waits for its earlier writes (section 4.2.4). |
| D3 | Does the restore write `kvData` before the constructor, and delete the alarm? | Yes to both. The constructor of each target found the `kvData` and adopted the snapshot. |
| D4 | How long is a snapshot handle valid? Can one handle restore into many DOs? After the source is evicted? | 30 days. One handle can restore into many DOs (the author). After an eviction: TODO |
| D5 | Can `onNextSessionRestore()` reject and still schedule the restore? | TODO |
| D6 | Does a second `onNextSessionRestore()` replace the first? | TODO |
| D7 | Does `databaseSize` fall during the trim? Does the stored size that Cloudflare bills fall too? | `databaseSize` falls: each of the four targets of a 2 GB source went to 500 to 522 MB. The stored size: TODO |
| D8 | How many rows written does a range delete of N rows of `items` count, with its two indexes? | TODO |
| D9 | The trim rate in rows a second, at 1 KB and 100 B items. Include the `RETURNING` facts and the update of `item_stats`. | TODO |
| D10 | Can a DO in a jurisdiction restore a snapshot of a DO in the same jurisdiction? | Yes. It works in a jurisdiction and with no jurisdiction (the author). |
| D11 | What do both methods throw on an account without the flag enabled? | The deploy itself fails with the API code 10021: "The compatibility flag durable_object_snapshots is experimental and cannot yet be used in Workers deployed to Cloudflare." |
| D12 | The time of one 20 MiB page of the page copy, from the source build to the target commit. | TODO |
| D13 | The timeout of a request that waits for a restore, and the queue length that gives an overloaded error. | TODO |
| D14 | Does a scheduled restore land at the next start or never? Can it land at a later start? | It lands at the next start. The constructor does not run while a restore is pending (the author). |
| D15 | When the caller stops waiting while a restore lands, does the start of the DO continue? | Yes. With a source of 1.5 GB and calls that stop after 5 s, the targets were ready after 6.7 to 8.5 s, with no other request to them. |
| D16 | Does an alarm that a DO writes before `onNextSessionRestore()` fire after the abort, and start the DO? | TODO |
| D17 | The effect of the trim on the latency of a target that serves traffic. | TODO |
| D18 | The wall time and the CPU time of one step that deletes 64 MiB or 100,000 rows of `items`, at 100 B and 1 KB items. | On the local runtime, 100,000 items of 120 B: 0.7 s on a hash leaf, and 2.0 s on a range leaf. The times on Cloudflare: TODO |
