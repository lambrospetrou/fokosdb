# RFC — Repartition copy by Durable Object snapshot, beside the page copy

**State:** Draft
**Date:** 2026-12-09
**Author:** Lambros Petrou

## Table of contents

- [1. Overview and context](#1-overview-and-context)
  - [1.1 The problem](#11-the-problem)
  - [1.2 Glossary](#12-glossary)
  - [1.3 Platform facts](#13-platform-facts)
  - [1.4 The current copy, in short](#14-the-current-copy-in-short)
- [2. Goals and requirements](#2-goals-and-requirements)
- [3. Milestones](#3-milestones)
- [4. Proposed solution](#4-proposed-solution)
  - [4.1 High-level overview](#41-high-level-overview)
  - [4.2 Technical details](#42-technical-details)
  - [4.3 Open questions](#43-open-questions)
- [5. Alternative options](#5-alternative-options)
- [6. Frequently asked questions](#6-frequently-asked-questions)
- [7. References](#7-references)
- [Appendix A. Deployed checks](#appendix-a-deployed-checks)

## 1. Overview and context

### 1.1 The problem

A repartition copies the slice of each target from its source. Today the only copy method is the page copy of
[the repartition RFC](2026-09-17-unified-repartition-flow.md). The target pulls the slice one bounded page at a time.

The cost of the page copy grows with the slice:

- With the defaults of `DEFAULT_RUNTIME_CONFIG`, a page holds at most 20 MiB and at most 20,000 rows.
- A hash split of a 500 MB partition (the default `maxSizeMb`) with `hashSplitN = 2` gives each child about 250 MB.
  Each child pulls at least 13 pages. With 100-byte items, the row limit applies first, and each child pulls about
  125 pages.
- A partition near the 10 GB storage limit of a Durable Object gives each of two children at least 250 pages.
- The source builds every page. The source is the partition that is too large or too busy, and the page work runs in
  its isolate beside its traffic.
- From cutover until the target is `imported`, each write to the slice fails with `partition_migrating`, and each read
  of the slice takes one more hop through the source.

The Durable Object snapshot API can copy all the storage of the source into a target in one step. The restore time
does not depend on the number of rows. The target then deletes the rows that it does not own.

The snapshot API is experimental. It needs the compatibility flag `durable_object_snapshots`, and Cloudflare enables
it for each account. A deployment can have the methods and still get a throw from them. Thus FokosDB must keep the
page copy, and it must choose the copy method for each repartition at run time.

### 1.2 Glossary

- **Copy method**: how a target gets the data of its slice. The value is `pages` or `snapshot`.
- **Page copy**: the copy method of today. The target pulls bounded pages (`migrationPull`).
- **Snapshot copy**: the new copy method. The source freezes the slice and takes a snapshot. Each target restores it,
  trims it, and waits for cutover.
- **Freeze**: the source state `frozen`. The source still serves the reads of the slice, and it refuses every change
  of the slice. Routing does not move.
- **Fork**: one target restores a snapshot of its source. A fork replaces all the storage of the target.
- **Fork marker**: the KV key `__fokos/fork`. The restore writes it through `kvData`. It tells the new instance that
  its storage is a copy of the source.
- **Adopt**: the step of the runtime constructor that turns the copied storage into the storage of the target.
- **Trim**: the bounded background steps that delete each copied row that the target does not own.
- **Share**: the part of the source storage that one target owns, from 0 to 1.

### 1.3 Platform facts

| Fact | Source |
| --- | --- |
| `ctx.storage.snapshot({ bookmark? })` returns an opaque `DurableObjectSnapshot`. It can travel only over RPC. Code cannot store it. | workerd `snapshot.h`, the local snapshots RFC |
| `ctx.storage.onNextSessionRestore(snapshotOrBookmark, { kvData? })` schedules a restore for the next start, and returns an undo bookmark. The caller must restart the DO. | workerd `actor-state.h` |
| `kvData` holds at most 20 keys and 3,072 bytes. The restore writes it before the constructor runs. It works only with a snapshot target. | workerd `actor-state.c++` |
| A restore replaces the SQL data and the KV data. It does not restore the alarm, and it deletes the alarm of the target. | The backup RFC, section 1.3 |
| A restore into another DO downloads and uploads all the storage of the DO. It takes about 20 s at p90 and 50 to 65 s at p99. | The backup RFC, section 1.3 (author notes, not public) |
| While a restore lands, the requests to the DO wait in a queue until the start ends. A waiting request fails after a timeout, or with an overloaded error when the queue is too long. | The author, 2026-12-09 (check D1) |
| FokosDB maps an overloaded error to `FokosThrottledError` with the code `overloaded`, and a caller must not retry it. | `shared/errors.ts` |
| `snapshot()` costs about one remote call. No limit applies to the number of restores that run at the same time. A snapshot works across namespaces. | The backup RFC, section 1.3 (author notes, not public) |
| With the flag, both methods exist in local workerd, and both throw. Without the flag, both are absent. | The local snapshots RFC, section 1.1 |
| The public SQLite storage API page documents PITR only. It does not document `snapshot()` or `onNextSessionRestore()` on 2026-12-09. | [SQLite storage API](https://developers.cloudflare.com/durable-objects/api/sqlite-storage-api/) |
| A SQLite-backed Durable Object stores at most 10 GB. | [Durable Objects limits](https://developers.cloudflare.com/durable-objects/platform/limits/) |
| Deletes count as rows written. Rows written cost $1.00 for each million after 50 million in a month. | [Durable Objects pricing](https://developers.cloudflare.com/durable-objects/platform/pricing/) |
| `databaseSize` counts the pages in use only. A delete that frees a page makes it smaller at once. | [The space reclamation exploration](../ideas/2026-10-19-exploration-sqlite-space-reclamation.md) |
| `blockConcurrencyWhile()` has a timeout of 30 s. After it, the runtime resets the DO. | [Durable Object state API](https://developers.cloudflare.com/durable-objects/api/state/) |

Appendix A lists the facts that nobody has measured on Cloudflare yet. M0 measures them before any code depends on
them.

### 1.4 The current copy, in short

The source state machine is `queued → planned → cutover → completed → cleaned`. The target state machine is
`awaiting_data → importing → imported → active`. The `init` action creates each target before cutover. At cutover,
routing moves to the targets. The `startImport` action, or the fallback alarm of the target, starts the page pulls. A
target in `awaiting_data` or `importing` reads through its source (`executeLocal`) and refuses writes with
`partition_migrating`. The target persists `imported`, and then it acknowledges. After the last acknowledgement, the
source is `completed`.

The data of the slice moves in two phases. The flow owns the `overrides` phase. The host owns the `host` phase. The
FokosDB partition host has four streams: `items`, `pending_tx`, `producer_fences`, and `outbox`
(`shared/partition/fokos-migration-host.ts`).

## 2. Goals and requirements

### 2.1 In scope

- A second copy method, `snapshot`, for hash splits, range splits, and key promotions.
- One new source state, `frozen`, for a snapshot plan only.
- A choice of the copy method for each repartition at plan time, and a fallback to `pages` for each target.
- The fork marker, the adopt step, and the trim steps on the target.
- The trim of the FokosDB partition host.
- A configuration setting and an admin option that select the copy method.
- Tests with the local fake of [the local snapshots RFC](2026-11-28-local-durable-object-snapshots.md).

### 2.2 Out of scope

- The coordinator host and the materialization host. They keep the page copy until each one adds a trim (M4).
- The removal of the page copy. FokosDB keeps it while the snapshot API is experimental.
- Backup and restore ([the backup RFC](../ideas/2026-11-17-consistent-backup-and-restore.md)). It uses the same
  storage seam (section 4.2.3).
- The DST simulator. Section 4.2.13 lists the faults that it must inject when it exists.

### 2.3 Requirements

- R1. A page plan must keep the source state machine of today. Only a snapshot plan goes through `frozen`, between
  `planned` and `cutover`. Arbitration must not change.
- R2. No route may point at a target while its restore can land. Routing moves to the targets only at cutover, and a
  snapshot target is complete or back on the page copy before cutover.
- R3. The snapshot copy must give a target the same logical state as a page copy whose pages the source served at one
  instant after the freeze. Section 4.2.1 defines "the same".
- R4. A target must restart at once after it schedules a restore. No durable step of the target may follow a
  scheduled restore in the same instance.
- R5. Each target can fall back to the page copy until it is `forked`.
- R6. The fork marker and every other `kvData` value must stay inside the limits of `kvData`: 20 keys and 3,072 bytes.
- R7. The adopt step must run in one `transactionSync`, before the runtime loads its identity. Its work must be
  bounded, independent of the number of rows.
- R8. A trim step must commit in one `transactionSync` with its cursor. Each step deletes at most `trimStepRows` rows.
- R9. Until cutover and its `startImport`, a snapshot target must serve nothing of its own: it refuses writes with
  `partition_migrating`, and it runs no TTL, stale-transaction, or export job.
- R10. Each copied `fokos_` row and `__fokos/` key that the target does not own must go. This is R9 of the backup RFC.
- R11. The `sharding/` code must not import a FokosDB module. The snapshot calls go through a storage seam that the
  runtime owns.
- R12. A host without a trim hook must always get the page copy.
- R13. The configuration must decide the copy method at each plan. A change of the setting needs no deploy of new code.
- R14. A source must not freeze, or send the `fork` action, before every release in the deployment reads the new
  formats (section 4.2.12).
- R15. Production code must get no test hook. The tests use the fake of the local snapshots RFC.
- R16. The freeze must end. After `freezeMaxMs`, the source stops new forks, and it cuts over when no restore can land
  any more. Each target that is not `forked` then uses the page copy.

## 3. Milestones

Each milestone must build, pass `pnpm test`, and be safe to ship alone.

| Milestone | Delivers | Ships |
| --- | --- | --- |
| M0 | The deployed checks of Appendix A, on a Cloudflare account with the flag. A test Worker, not FokosDB code. D1 is answered. | Measurements in Appendix A |
| M1 | The reader: the storage seam, the `frozen` source state and its gates, the target column `fork_state`, import record schema 3, the `trimming` and `forked` states in every gate, the fork marker, adopt, the trim job, the FokosDB partition trim, and the `fork` action handler. No source freezes. | One release |
| M2 | The sender: the choice of section 4.2.2, the freeze, the fork step, the cutover rule of section 4.2.4, the fallbacks, `repartitionCopy` with the default `pages`, and the admin option. | One release, after M1 is on every DO |
| M3 | The default `auto`, with the thresholds that M0 and M2 measure. | A config change |
| M4 | The trim of the coordinator host and of the materialization host. | One release for each host |

Decisions of 2026-12-09:

- The default of `repartitionCopy` is `pages` until the measurements of M0 exist. An operator selects `snapshot` for
  each table or for each admin request.
- D1 shows that requests wait while a restore lands. Thus the source freezes, forks, and then cuts over. The fork after
  cutover of the first draft is rejected (section 5).
- The coordinator host and the materialization host keep the page copy until M4.

## 4. Proposed solution

### 4.1 High-level overview

The snapshot copy changes how a target gets its data, and when the source cuts over. Routing, acknowledgement,
completion, and cleanup stay as they are.

For a snapshot plan, the source freezes the slice before it cuts over. In `frozen`, the source still owns the slice and
serves its reads, and it refuses each change of the slice. The source then takes a snapshot and sends it to each
target. Each target restores, trims, and waits in `forked`. No route points at a target during this time, so no request
waits for a restore (R2). When every target is `forked`, the source cuts over. The targets then serve at once.

```text
source P                                                  target C (one of N)
────────                                                  ───────────────────
queued -> planned           (no change)
init ---------------------------------------------------> identity + import record
                                                            { state: awaiting_data, copy: snapshot }
#freeze: planned -> frozen  (routing does NOT move)
  reads of the slice: local
  writes, commits, cancels of the slice: partition_migrating
  export epoch raised, export claims skip the slice
#forkStep:
  s = ctx.storage.snapshot()
  fork { repartitionId, source, sourceActorId, s } ------> check the import record
                                                          write the fork attempt
                                                          onNextSessionRestore(s, kvData: { __fokos/fork })
  <--------------------------- abort (FORK_RESTART) ----- ctx.abort(FORK_RESTART_SENTINEL)
  (poll after forkPollMs)
  fork (poll, no snapshot) -------------------------------> next start: the restore lands (20 s p90)
                                                          adopt, in the constructor, one transaction:
                                                            identity of C, import record { state: trimming }
                                                            delete the copied split row, delete the marker
                                                          trim job, bounded steps
                                                          last trim step: state = forked
  <--------------------------- { outcome: "forked" } -----
target row: fork_state = forked
#cutover: frozen -> cutover, when every target is forked   (routing moves here)
#notifyStart:
  startImport --------------------------------------------> forked -> imported
  <--------------------------- migrationAck -------------- sendAck (no change)
acceptAck -> completed      (no change)                   active
```

The time with no writes to the slice is the time from the freeze to the cutover. It is about the time from cutover to
`imported` of the fork after cutover, but reads stay available on the source for all of it.

The copy method is chosen at three points:

1. **At plan.** The source decides `pages` or `snapshot` from the configuration, the capability of its storage, the
   trim hook of the host, and the expected share of each target. It stores the decision in the plan head.
2. **On the source, before or during the freeze.** When `snapshot()` throws `unsupported`, the plan becomes `pages`,
   and the source cuts over at once. At `freezeMaxMs`, the source stops the forks and cuts over. Each target that is
   not `forked` uses pages.
3. **On the target.** When the target cannot schedule the restore, or the restore does not land after
   `forkMaxAttempts` tries, the target answers that it uses pages. After cutover, it imports by pages.

### 4.2 Technical details

#### 4.2.1 Why a snapshot of a frozen source is a correct copy

A page copy can serve each page at any instant between cutover and completion. Every page reads the frozen rows of the
slice. The freeze freezes the slice earlier, from the freeze transaction until completion. Thus a snapshot at any
instant in that window holds the final state of the slice. It equals a page copy that served every page at that
instant, plus rows outside the slice, which the trim deletes.

The slice is frozen on the source from the freeze until completion, for each kind of state:

| Source state | Why it does not change after the freeze |
| --- | --- |
| `items` of the slice | In `frozen`, the request gate refuses each operation with `whileMigrating: "throw"` on the slice (section 4.2.10). From cutover, the source forwards each request, as today. The TTL sweep and the stale-transaction sweep skip the slice: `owns()` and `ownerCheck()` answer false for a frozen slice. |
| `pending_transactions` of the slice | `txCommit` and `txCancel` are operations with `whileMigrating: "throw"`, so the gate refuses them in `frozen`. After cutover, they route to the target, and the target refuses them until it is `imported`. A promotion source keeps the locks of its key as transfer copies and does not resolve them. |
| `materialization_outbox` of the slice | The freeze transaction raises the export epoch, and the export claims skip the slice from then on, through `ownerCheck()`. An export call that started before the freeze can still delete a row of the slice. The page copy has the same race. The raised epoch fences each such call. |
| `deletion_metadata`, `producer_fences` | They can only go up. A promotion source can raise them for its other keys. The page copy sends the value of the page time, so a later and higher value is also valid. |

A local operation that planned before the freeze must not write after it. The freeze transaction increments the
ownership epoch (`runtimeInternalOnCutover`), so `#assertEpoch` makes such an operation plan again, as at cutover.

"The same logical state" in R3 means:

- the same rows in `items`, `pending_tx_info`, `pending_transactions`, and `materialization_outbox`, with the same
  column values, except `outbox_id`;
- the same `fokos_repartitions`, `fokos_repartition_targets`, and `fokos_route_overrides` rows as `#applyOverrides`
  writes, except the repartition IDs, the sequence numbers and the timestamps;
- `deletion_metadata`, `item_id_counter`, and `producer_fences` values that are equal or higher;
- `item_stats` facts that are equal for each routingHash. The bucket bounds can differ, and each bucket obeys the rules
  of `ItemStats`;
- `ancestor_fences` and `materialization_export_state` as `importExportFences` writes them at the end of the outbox
  stream.

#### 4.2.2 The choice of the copy method

The setting `FokosRuntimeConfig.repartitionCopy` has three values. The runtime reads it at each plan (R13).

| Value | Effect |
| --- | --- |
| `pages` | Always the page copy. The default until M3. |
| `snapshot` | The snapshot copy when the capability check and the host allow it. Otherwise `pages`. For tests and for an operator. |
| `auto` | The rule below. The default from M3. |

The admin request of [the admin repartition RFC](2026-12-06-admin-repartition.md) gets the optional field
`copy?: "pages" | "snapshot"`. The queue transaction stores it in the plan head (`queue.copy`). It replaces the setting
for that repartition only.

`#plan` decides the method in its transaction and stores it as `planned.copy`. The rule of `auto` is:

1. When the storage seam has no snapshot capability (section 4.2.3), the method is `pages`.
2. When `hooks.migration.trimStep` is absent, the method is `pages` (R12).
3. The share `s` of each target is `1 / hashSplitN` for a hash split, and `1 / rangeSplitN` for a range split. For a
   key promotion, it is the facts of the routingHash in `item_stats` divided by `databaseSize`.
4. When `s < snapshotMinShare`, the method is `pages`. The default is 0.25. TODO: measure.
5. The expected page count of each target is `ceil(databaseSize × s / migrationPageBytes)`. When it is less than
   `snapshotMinPages`, the method is `pages`. The default is 32. TODO: measure.
6. Otherwise, the method is `snapshot`.

The reasons for the rule:

- A fork copies all the source into each target. A split into N targets thus moves N times the source size, and each
  target deletes `(1 − s)` of it. Deletes are rows written (section 1.3). For N targets, the trims write about
  `(N − 1)` times the rows of the source. The page copy writes the rows of the source one time. At `s = 0.5`, the two
  costs are equal.
- A restore takes about 20 s at p90 and up to 65 s at p99 for any size, and the slice takes no write during it. A
  small slice is faster by pages.
- The page count uses bytes only. With small items, the row limit of a page applies first, and the real count is
  higher. Thus the rule picks `pages` more often than the real count does, which is the safe side.
- A key promotion usually moves a small share, so `auto` usually picks `pages` for it.

`hashSplitN` is the value of the table, and it must be at least 2. With `snapshotMinShare = 0.25`, `auto` uses the
snapshot copy only for `hashSplitN` and `rangeSplitN` from 2 to 4.

#### 4.2.3 The storage seam and the capability check

`sharding/` adds one interface. The runtime makes it from `ctx.storage`. A test can give its own (R11, R15).

```ts
/** The snapshot calls of the runtime. Backup uses the same seam. */
export interface FokosSnapshotStorage {
	/** False when the storage has no snapshot method, or when a call of this isolate threw `unsupported`. */
	canSnapshot(): boolean;
	snapshot(): Promise<DurableObjectSnapshot>;
	scheduleRestore(snapshot: DurableObjectSnapshot, kvData: Record<string, unknown>): Promise<string>;
}
```

The capability check has two steps:

1. **Static.** `typeof ctx.storage.snapshot === "function"` and `typeof ctx.storage.onNextSessionRestore ===
   "function"`. Without the flag, both are absent, and `canSnapshot()` is false.
2. **Dynamic.** With the flag, local workerd has both methods, and both throw. When `snapshot()` or
   `onNextSessionRestore()` throws, the seam keeps `unsupported = true` in memory for the life of the isolate, and
   `canSnapshot()` is false. The runtime does not store this value: a new isolate tries again, because an account can
   get the flag later.

The seam classifies a throw:

- A throw whose message says that the back-end does not implement snapshots, or `TypeError` for a missing method, is
  `unsupported`.
- Each other throw is transient. The step retries with the backoff of the step.

TODO: M0 records the exact messages on Cloudflare (check D11), so that the classification uses them.

#### 4.2.4 The source

The source state machine gets one state for a snapshot plan:

```text
page plan:      queued -> planned ----------> cutover -> completed -> cleaned
snapshot plan:  queued -> planned -> frozen -> cutover -> completed -> cleaned
```

`fokos_repartition_targets` gets the column `fork_state TEXT NOT NULL DEFAULT 'none'`, through a migration of
`FokosShardingStore`. Its values are `none`, `forked` (the target has its data), and `pages` (the target uses the page
copy, and no restore of it can land). Only `none` can change, and only to one of the two others.

**Plan.** `#plan` is unchanged, except that it also writes `planned.copy` (section 4.2.2).

**Freeze.** `#advancePlanned` reads `planned.copy`. For `pages`, it is unchanged. For `snapshot`, when every target is
`initialized`, it runs `#freeze` in place of `#cutover`. `#freeze` is one transaction:

1. It checks the state and the counts again, as `#cutover` does.
2. It consults `beforeCutover`. A false answer holds the plan, as today.
3. It runs `onRepartitionCutover` and `runtimeInternalOnCutover`. For a snapshot plan, these run at the freeze, and
   `#cutover` does not run them again. Each runs one time for each repartition, as today.
4. It writes `planned.freezeDeadline = now + freezeMaxMs` in the plan head. The default of `freezeMaxMs` is 180 s,
   about three times the restore time at p99. TODO: measure.
5. It sets the state to `frozen`.

When the capability check is false at the freeze, the source writes `planned.copy = "pages"` and cuts over in place of
the freeze.

**Fork step.** A `frozen` row is due while a target has `fork_state = 'none'` and a passed deadline, or when the
cut-over rule below is true. The fork step:

1. It selects up to `REPARTITION_RPC_CONCURRENCY` due targets with `fork_state = 'none'`, and moves their attempts and
   deadlines forward in one transaction.
2. Before `freezeDeadline`, it calls `snapshot()` one time for the step. When the call throws `unsupported`, the step
   writes `planned.copy = "pages"` and cuts over. Each target then imports by pages.
3. It sends the `fork` action to each selected target with `Promise.allSettled`. Before `freezeDeadline`, each request
   carries the snapshot. From `freezeDeadline`, each request is a poll with no snapshot (section 4.2.5). Each target
   gets the same snapshot. TODO: check D4 confirms that one snapshot can restore into many DOs. If it cannot, the step
   takes one snapshot for each target.
4. For each result:
   - `{ outcome: "forked" }`: the step sets `fork_state = 'forked'`.
   - `{ outcome: "pending" }`: the restore landed, and the target trims. It is due again after `forkPollMs`.
   - `{ outcome: "pages" }`: the step sets `fork_state = 'pages'`.
   - The fork restart error (section 4.2.5): a restore is scheduled. The target is due again after `forkPollMs`
     (default 5 s). The next call starts the target, and the restore lands.
   - An unknown action error: the target runs an older release. The step sets `fork_state = 'pages'`.
   - Any other error: the backoff of today.

The step waits for each `fork` call at most `forkCallTimeoutMs` (default 10 s, TODO: measure). A call that times out
counts as the fork restart error. A restore can take 65 s, and a step must not hold the single-flight pass of the
source for that time. Only the poll of the source waits in the queue of the target, because no route points at the
target.

Each step before `freezeDeadline` takes a new snapshot. Every snapshot after the freeze is a correct copy (section
4.2.1), so two targets can restore from two different snapshots.

**Cut-over rule.** The source runs `#cutover` for a `frozen` row when one of these is true:

- every target has `fork_state` `forked` or `pages`. From `freezeDeadline`, each poll ends in one of the two, so this
  rule ends the freeze one poll after the deadline, unless a target does not answer;
- `freezeHardMaxMs` passed. The default is 600 s. TODO: measure. A target that did not answer can still have a restore
  that lands later. Requests that reach it after cutover then wait in its queue until the restore lands. This is the
  only case where R2 does not hold. The source logs it as an error.

`#cutover` for a `frozen` row sets `cutover` and does not run the hooks again.

**After cutover.** `#notifyStart` is unchanged. It sends `startImport` to each target with `start_notified = 0`. A
`forked` target moves to `imported` and acknowledges. Any other target imports by pages, as today.

`servePage`, `acceptAck`, and `resolveCallerSlice` treat `frozen` as `planned`: they answer
`repartition_not_cut_over`. `sourceCleanupStep` does not change.

#### 4.2.5 The `fork` action on the target

```ts
type FokosForkRequest = {
	repartitionId: string;
	source: FokosPartitionRef;
	/** The `DurableObjectId` of the source, in hex: the ancestor ID of its export fence. */
	sourceActorId: string;
	/** Absent in a poll: the target only answers its state. */
	snapshot?: DurableObjectSnapshot;
};

type FokosForkResult =
	| { outcome: "forked"; state: FokosImportState }
	| { outcome: "pending"; state: FokosImportState }
	| {
			outcome: "pages";
			reason: "copy_is_pages" | "restore_unsupported" | "attempts_exhausted" | "deadline";
			state: FokosImportState;
	  };
```

`FokosShardingActions` gets `fork: { req: FokosForkRequest; res: FokosForkResult }`, and `FokosRepartitionPeer` gets
`"fork"`.

The target runs these checks in order:

1. The import record must exist and hold `req.repartitionId` and `req.source`. Otherwise, it throws
   `repartition_unknown` or `partition_context_mismatch`, as `startImport` does.
2. In `forked`, `imported`, or `active`, it answers `forked`.
3. In `trimming`, it answers `pending`. The source polls again.
4. When the record has `copy: "pages"`, it answers `pages`.
5. When the request is a poll, it writes `copy: "pages"` and answers `pages` with `deadline`. A poll never schedules a
   restore. The poll itself started this instance, so a restore that this target scheduled earlier has landed at this
   start, or it never lands (check D14).
6. When `fork.attempts >= forkMaxAttempts`, it writes `copy: "pages"` and answers `pages` with `attempts_exhausted`.
   When `canSnapshot()` is false, it writes `copy: "pages"` and answers `pages` with `restore_unsupported`.
7. It writes `fork: { id, attempts: attempts + 1, scheduledAt: now }` in the import record. The new `id` is
   `crypto.randomUUID()`.
8. It calls `scheduleRestore(req.snapshot, { "__fokos/fork": marker })`.
9. It calls `ctx.abort(FORK_RESTART_SENTINEL)` at once, with no `await` between step 8 and step 9 (R4).

When step 8 throws `unsupported`, the target writes `copy: "pages"` and answers `pages`. When step 8 throws any other
error, the target still aborts. A rejected call can still have scheduled the restore (check D5), and a restart is the
only state that is safe in both cases. The next start shows which case occurred: with the fork marker, the restore
landed. Without it, the restore did not land.

The write of step 7 is in the old storage. The restore discards it when it lands. The write is useful only when the
restore does not land: then the constructor finds `fork.scheduledAt` with no fork marker, and the attempt counts as
failed. After `forkMaxAttempts` (default 3) failed attempts, step 6 answers `pages`.

The runtime adds `FORK_RESTART_SENTINEL` beside `DESTROY_ABORT_SENTINEL` in `shared/cf-utils.ts`, with the caller-side
check `isForkRestart(error)`. The source logs it at info level, not as an error.

A target in `awaiting_data` with `copy: "snapshot"` keeps its fallback alarm of today. Before cutover, its pulls get
`repartition_not_cut_over` and apply nothing, so the page copy cannot start before cutover. Thus a fork and a page
import cannot race.

#### 4.2.6 The fork marker

The restore writes one `kvData` key, `__fokos/fork`:

```ts
type FokosForkMarker = {
	schema: 1;
	forkId: string;
	repartitionId: string;
	sourcePartitionId: string;
	sourceActorId: string;
	targetPartitionId: string;
};
```

The largest marker is below 600 bytes: a UUID, a local repartition ID, two partition IDs, and a 64-character actor ID.
`scheduleRestore` measures the V8-serialized size and throws above 2,048 bytes, to keep a margin under the limit of
3,072 bytes (R6).

The marker holds no identity. A range identity holds up to 20 ancestors with keys of up to 1,024 bytes, so it cannot
fit in `kvData`. The adopt step derives the identity from the copy instead (section 4.2.7).

#### 4.2.7 Adopt

The runtime constructor runs adopt in its `blockConcurrencyWhile` block. Adopt runs after `this.#store.runMigrations()`
and before `getIdentity()`. Without the fork marker, the constructor does not change.

With the marker, adopt runs one `transactionSync` (R7):

1. It checks the marker schema. When `ctx.id.name` is set, the target `doName` of `targetPartitionId` must equal it.
2. It reads the copied identity and policy. They are the identity and the policy of the source.
   `identity.ref.partitionId` must equal `sourcePartitionId`.
3. It reads the copied repartition row `repartitionId`. The row must be in `frozen`. It reads the target row of
   `targetPartitionId` and the plan head.
4. It builds the `FokosInitRequest` from these values with the same function that `#initializeTargets` uses. M1
   extracts `#targetContext` and `materializeSlice` of `RepartitionSource` into one pure function
   `targetInitRequest(sourceCtx, row, target, planned)`. Thus adopt derives the identity that `init` wrote.
5. It deletes the copied repartition row, its target rows, its route override (for a key promotion), and its plan
   chain.
6. It deletes the copied `__fokos/import` and `__fokos/jobs`. `__fokos/destroying` must be absent or false.
7. It writes the identity and the policy of the target, as `#applyTargetIdentity` does.
8. It writes the import record of schema 3 in `trimming`, with a null trim cursor.
9. It deletes the fork marker.

After the transaction, adopt puts the new identity in memory, and it sets the alarm to now. The restore deleted the
alarm, and the trim job must start without a request.

When a check fails, the transaction rolls back. The marker stays, and the constructor sets `#initError`. The partition
then answers `partition_init_failed`, and an operator reads the log. A failed check shows a protocol defect, because the
source sends only snapshots of a frozen source. Adopt does not delete the copy, because the copy is the evidence. The
source then cuts over at `freezeHardMaxMs`, and this target stays unavailable until an operator acts.

Step 5 removes a copied row that changes the request path. A copied split row in `cutover` makes `routerRole()` true,
and the target then forwards each request to its siblings and to itself. A snapshot of a frozen source holds the row in
`frozen`, not in `cutover`, but adopt deletes it in all cases.

Adopt does not touch the other copied rows. Its work is bounded by the targets of one repartition, at most 255 rows.
The other copied promotion rows and route overrides do not change routing, because the target serves nothing until the
trim ends, and the promotion rows are all terminal: a split row blocks each new promotion.

#### 4.2.8 Trim

The `target_import` job runs the trim when the import record is in `trimming`. One step is one `transactionSync` with
the trim cursor (R8). A step deletes at most `trimStepRows` rows. The default is 5,000. TODO: measure. A pass runs
`importPagesPerPass` steps, as for pages.

Each delete is idempotent: a row outside the slice that is already gone stays gone. Thus a lost cursor costs time, not
correctness.

The trim has two phases, in this order:

1. **`sharding`.** The runtime owns this phase.
   - For a hash split, the terminal promotions whose routingHash is inside the slice of the target stay. Each step sets
     them to `cleaned`, with `initialization = 'initialized'`, `start_notified = 1`, and `acknowledged = 1`, as
     `#applyOverrides` writes them.
   - Each other copied row of `fokos_repartitions`, `fokos_repartition_targets`, and `fokos_route_overrides` goes,
     with its plan chain.
   - Each copied row of `fokos_admin_outbox` goes. The source sends its own topology events.
   - `fokos_range_hierarchy`, `__fokos/cache/hash_arena`, and `__fokos/cache/promotion_bloom` stay. They are learned
     hints about the whole shard group, and each read checks them.
2. **`host`.** The runtime calls `hooks.migration.trimStep` until it answers a null cursor.

The host hook:

```ts
interface MigrationHost {
	// ... buildPage, applyPage, validatePage as today ...
	/**
	 * One bounded trim step after a fork. It runs inside the trim transaction, so it is synchronous. It deletes the
	 * rows that `interval` does not hold and the rows that `belongsToTarget` refuses, and at the end it fixes the
	 * values that a page copy writes. Absent: the runtime never forks this host.
	 */
	trimStep?(cursor: unknown, input: FokosTrimInput): { nextCursor: unknown | null };
}

type FokosTrimInput = {
	slice: FokosSlice;
	interval: FokosStorageInterval;
	belongsToTarget: (key: RouteKey) => boolean;
	maxRows: number;
	source: { partitionId: string; actorId: string; kind: "hash" | "range" };
};
```

`belongsToTarget` reads the route overrides of the target. The `sharding` phase runs first, so the overrides that it
keeps are the terminal overrides of the slice. The interval is the interval that `#targetInterval` gives today.

The FokosDB partition trim deletes and fixes these tables, in this order:

| Table or key | Rule | How |
| --- | --- | --- |
| `items` | Delete the rows outside `interval`, then the rows inside it that `belongsToTarget` refuses. | Two range deletes in storage order, below the start and from the end. For a hash child, one range delete for each terminal override routingHash. |
| `item_stats` | Equal facts for each routingHash. | Delete the buckets of each routingHash that the target does not hold. For a range slice that cuts a routingHash, subtract the facts of each deleted row (`subtractRows`). When the source is a hash leaf and the target is a range leaf (a promotion), rebuild the buckets of the routingHash with `addRows` in bounded steps. |
| `pending_transactions` | As `items`. | Range deletes in storage order. |
| `pending_tx_info` | Delete each row with no lock row left. | A bounded scan by `transaction_id`. |
| `materialization_outbox` | As `items`. | Range deletes by the unique key. |
| `ancestor_fences`, `materialization_export_state` | As `importExportFences(sourceActorId, epoch, inherited)` writes them. | The last step reads the copied fences (the inherited fences) and the copied epoch, deletes the copied rows, sets the export state to epoch 1 with no open call, and calls `importExportFences` after the outbox rows are trimmed. The freeze raised the copied epoch. |
| `deletion_metadata`, `item_id_counter`, `producer_fences` | Keep. | The copied values equal the values that a page copy merges, or are higher. |
| `__fokosdb/*/sql_schema_version` | Keep. | The schema is the schema of the copied tables. |

After the last host step, the same transaction writes `forked` with a null trim cursor. The target then runs `PRAGMA
optimize`. It waits for `startImport`.

A range delete frees whole pages, because `items`, `pending_transactions`, and `item_stats` keep the storage order
`(routing_hash, hk, sk)`. Thus `databaseSize` falls to about the size of the slice as the trim runs.

#### 4.2.9 The target state machine and the import record

```text
init --> awaiting_data --(after cutover) pull, non-final page--> importing --final page--> imported --> active
              |                                                                               ^
              +--fork: schedule the restore, restart                                          |
                    |                                                                         |
                    +--restore landed: adopt --> trimming --last trim step--> forked --startImport
                    |
                    +--restore did not land: attempts + 1 ; after forkMaxAttempts: copy = pages
```

`trimming` and `forked` are new values of `FokosImportState`. In `IMPORT_ORDER`, both sit after `importing` and before
`imported`, and `forked` is after `trimming`. Adopt writes a new record over the copied one, so the order check of
`#putImport` does not apply to that write.

`startImport` moves a `forked` target to `imported`, in one transaction, and the acknowledgement follows as today. For
any other target, `startImport` keeps its meaning of today, and it also sets `copy: "pages"`.

A `forked` target must not move to `imported` before `startImport`. `forked` means that the data is complete, but the
source still owns the slice until cutover. `startImport` comes only after cutover.

The import record gets schema 3:

```ts
type FokosImportRecord = {
	schema: 3;
	state: "awaiting_data" | "importing" | "trimming" | "forked" | "imported" | "active";
	repartitionId: string;
	source: Pick<FokosPartitionRef, "partitionId">;
	slice: FokosSlice;
	/** The copy method. `init` sets it from the plan. Only `snapshot -> pages` can occur after that. */
	copy: "pages" | "snapshot";
	/** The page cursor. Null in `trimming` and `forked`. */
	cursor: FokosMigrationCursor | null;
	/** The trim cursor. Non-null only in `trimming`. */
	trim: { phase: "sharding" | "host"; inner: unknown } | null;
	/** The last fork attempt, in the storage that the restore replaces. */
	fork: { id: string; attempts: number; scheduledAt: number } | null;
	attempts: number;
	nextAttemptAt: number;
	updatedAt: number;
};
```

A reader of schema 2 reads `copy: "pages"`, `trim: null`, and `fork: null`. The `init` action gets the field `copy`,
which sets the field of the record.

#### 4.2.10 The gates

**The source in `frozen`.** The request gate of the source treats the frozen slice as the gate of an importing target
treats its slice, with one difference: the source runs reads itself.

| Reader | Change |
| --- | --- |
| The request gate (`#dispatch`) | For an operation on the frozen slice: `whileMigrating: "throw"` throws `partition_migrating` with the attribute `frozen: true`. `whileMigrating: "read_source"` runs locally. A local operation with `whileMigrating: "throw"` throws. For a split, the frozen slice is the whole partition. For a key promotion, it is the promoted routingHash. |
| `owns()`, `ownerCheck()` | False for a key of the frozen slice. The export claims and the host sweeps then skip it. |
| `routerRole()` | False in `frozen`. Routing does not move. |
| `FokosDBPartitionDO.canSweepLocally` | False for a split source in `frozen`. For a promotion source, the sweeps skip the routingHash through `owns()` and the override row. |
| `hasUnfinishedPromotion()` | True for a promotion in `frozen`. |
| `REPARTITION_HAS_STEP` (`sharding-store.ts`) | A `frozen` row is due by the fork step rule of section 4.2.4. |
| `FokosLifecycle.activeRepartition.state` | Gets `frozen`. |
| `servePage`, `acceptAck`, `resolveCallerSlice` | `frozen` answers `repartition_not_cut_over`, as `planned` does. |

**The target in `trimming` and `forked`.** Each reader that names import states one by one must treat both as
`importing` (R9):

| Reader | Change |
| --- | --- |
| `RepartitionTarget.isImporting()` | True for `trimming` and `forked`. The request gate and `whileMigrating` read it. |
| `target_import` job deadline (`runtime.ts`) | A deadline for `trimming`. None for `forked`: it waits for `startImport`. |
| `FokosDBPartitionDO.canSweepLocally` | False for `trimming` and `forked`. Without this, the TTL, stale-transaction and export jobs run over the rows of other targets. |
| `FokosDBMaterializationDO` sweep gate | The same change. |
| `derivedMigrationStatus` (`do-partition.ts`) | `trimming` and `forked` map to `migration_migrating`. Today its default branch maps an unknown state to `migration_completed`. |
| `FokosLifecycle.import.state`, `FokosStatusPage.importState` | The public type gets `trimming` and `forked`. |
| The `executeLocal` path | No change. Before cutover, no route reaches the target. After cutover, a `forked` target reads through the source until `startImport` arrives. |
| `awaitingData` (`client.ts`) and `isAwaitingData` (`runtime.ts`) | No change. A target in `trimming` or `forked` has an identity, so the fallback of `awaiting_data` does not apply. |

M1 also replaces each list of states in these readers with one function, so that a later state cannot fall into a
default branch.

#### 4.2.11 Failure cases

| Case | What happens |
| --- | --- |
| The capability check is false at the freeze. | The plan becomes `pages`, and the source cuts over with no freeze. |
| `snapshot()` throws `unsupported` in `frozen`. | The plan becomes `pages`, and the source cuts over. The freeze cost one step. |
| `snapshot()` throws another error. | The step retries with backoff, until `freezeDeadline`. |
| The `fork` action is unknown on the target. | The target runs an older release. The source treats it as `pages`. R14 makes this case a defect of the deploy. |
| `onNextSessionRestore()` throws `unsupported`. | The target writes `copy: "pages"` and answers `pages`. |
| `onNextSessionRestore()` throws another error. | The target restarts. The next start shows whether the restore landed. |
| The target crashes after it schedules the restore and before it aborts. | Each next start applies the restore. The result is the same as the abort. |
| The restore never lands. | The constructor counts the attempt. After `forkMaxAttempts`, the target answers `pages`. When a restore can land at a later start than the next one, a target on the page copy can lose its writes. Check D14 must show that this cannot occur. |
| The source crashes during the fork step. | `fork_state` stays `none`. The next step takes a new snapshot and sends `fork` again. |
| Two `fork` calls arrive at one instance. | The second schedule replaces the first (D6). Both snapshots are correct. |
| `freezeDeadline` passes with restores in flight. | The source sends polls only. Each poll starts its target, and a scheduled restore lands. A target that trims answers `pending` and then `forked`. A target with no landed restore answers `pages`. The source cuts over when each target has `forked` or `pages`. |
| A target does not answer until `freezeHardMaxMs`. | The source cuts over. Requests to that target wait until its restore lands, or the target imports by pages. The source logs an error. |
| Adopt fails a check. | `#initError` stands, and the target answers `partition_init_failed`. The source cuts over at `freezeHardMaxMs`. An operator investigates. |
| The trim fails a step. | The transaction rolls back, and the step retries with `importRetryBaseMs` backoff. |
| A request reaches a `forked` target before cutover. | It comes from a wrong route. A write fails with `partition_migrating`. A read through the source gets `repartition_not_cut_over`, and a speculative read falls back, as today. |
| `prepareDestroy` during the freeze or the trim. | The destroy fence stops the fork step and the trim job. The traversal can visit the range roots of copied promotions that the trim has not deleted yet. The traversal removes duplicates by `doName`, so a second visit has no effect. |
| A rollback to a release before M1 while a source is `frozen` or a target is `trimming`. | M1 is the reader release, and no source freezes before M2. A rollback from M2 to M1 keeps all readers. |

#### 4.2.12 Releases, versions, and stored formats

[The wire protocol RFC](2026-12-09-wire-protocol-version.md) needs "the reader first". This change has these new
formats:

- the `fork` action;
- the `frozen` value of the repartition state, in SQL and in the status answers;
- the `fork_state` column of `fokos_repartition_targets`;
- the `trimming` and `forked` values of the import state, in storage and in the status answers;
- import record schema 3, and the plan head fields `planned.copy`, `planned.freezeDeadline`, and `queue.copy`.

M1 adds all the readers and never sends or stores the new formats. M2 sends them. M2 must not ship before each DO runs
M1 (R14). When the protocol level of that RFC exists, M1 and M2 each raise it by one.

A fork also copies storage between releases. The source can run release X and the target release Y. The stored-format
rule of the wire protocol RFC already covers this: Y reads the storage of X when the two releases are next to each
other. The constructor of Y runs its SQL migrations on the copied tables before adopt.

The documentation of the hook `onRepartitionCutover` changes: for a snapshot plan, it runs in the freeze transaction.
A host that reads the hook as "routing moved" must read `FokosLifecycle.role` instead.

#### 4.2.13 Testing

The tests use the fake of the local snapshots RFC (R15). The partition table of a snapshot test uses the namespace of
`SnapshotPartitionDO`. The normal `FokosDBPartitionDO` of the suites has the flag and the throwing methods, so each
existing suite also tests the fallback to pages.

The new tests:

- The choice of section 4.2.2, as a unit test of the rule.
- A hash split, a range split, and a key promotion by snapshot: the target state after the trim equals the state after
  a page copy of the same source, by the definition of section 4.2.1.
- The split of a hash child that inherited terminal overrides, with a promotion in `completed` whose rows are still on
  the source.
- A source that splits while its own import is `imported`.
- The source in `frozen`: reads succeed locally, writes, commits and cancels fail with `partition_migrating`, the TTL
  and stale-transaction sweeps and the export claims skip the slice, and a local operation that planned before the
  freeze plans again.
- A key promotion in `frozen`: the other keys of the source take writes.
- Every row of section 4.2.11, with the fake: `snapshot()` throws, the restore never lands, two schedules, a crash
  between the schedule and the abort, adopt with a corrupt marker, `freezeDeadline` with a restore in flight,
  `freezeHardMaxMs`, a destroy during the freeze and during the trim.
- `canSweepLocally` and `derivedMigrationStatus` in `trimming` and `forked`.
- A mixed split: some targets by snapshot, some by pages after the deadline.
- A size test with the fake for 100 MiB and 1 GiB, as `snapshot-sizes.test.ts` does.

When the DST simulator exists, it must inject these faults: a restore that lands late, a restore that never lands, a
second schedule, a restart between each pair of steps, and a deadline that passes while a restore lands.

The P model of the transactions does not model repartitions. The snapshot copy moves the locks as the page copy moves
them, so the model does not change.

#### 4.2.14 Performance and cost

For a split of a source of size S into N targets of share `s = 1 / N`:

| Cost | Page copy | Snapshot copy |
| --- | --- | --- |
| Bytes over the network | S | N × S (each restore downloads and uploads S) |
| Rows written | the rows of S | (N − 1) × the rows of S, as trim deletes |
| Rows read on the source | the rows of S, in page scans | none |
| Source CPU | page builds and serialization | one `snapshot()` call for each fork step |
| Peak storage of each target | s × S | S, until the trim ends |
| Writes to the slice fail | from cutover to `imported`: the page count × the page time | from the freeze to the cutover: the restore time + the trim time + one poll |
| Reads of the slice | through the source, one more hop, from cutover to `imported` | local on the source until cutover, then local on the target |

TODO: M0 measures the page time, the trim rate in rows a second, and the restore time for 100 MB, 1 GB and 5 GB. M3
sets `snapshotMinShare`, `snapshotMinPages`, `freezeMaxMs`, and `freezeHardMaxMs` from these values.

With N targets, the shard group stores `(N + 1) × S` until the trims end. Cloudflare bills storage by the daily peak.
Thus a split by snapshot costs up to one day of `N × S` storage more.

### 4.3 Open questions

1. **How long does a snapshot handle stay valid?** The source takes a new one at each step, so the answer matters only
   when it is shorter than one step. Check D4.
2. **Can one snapshot restore into many DOs?** The fake allows it. Check D4.
3. **Can the trim run while the target serves its own slice?** No: in this design, the target serves nothing before
   cutover, and the freeze holds writes until every trim ends. A trim after cutover can shorten the freeze, but it
   needs a clip to the slice of each whole-table read (scan, TTL, stale transactions, export, item stats,
   `databaseSize`).
4. **What do the coordinators see during a long freeze?** A transaction that prepared on the slice before the freeze
   cannot commit until the target is `imported`. The page copy has the same wait from cutover. The bounded preparing
   hold of the coordinator must cover `freezeMaxMs` plus the restore time. TODO: check against
   [the bounded preparing hold RFC](2026-09-09-bounded-preparing-hold.md).

## 5. Alternative options

| Option | Result | Decision |
| --- | --- | --- |
| Fork after cutover, with the source state machine of today. | Routing points at a target while its restore lands. D1 shows that each request then waits in a queue and fails with a timeout or an overloaded error, which a caller must not retry. Reads of the slice fail for 20 to 65 s. The page copy keeps them available through the source. | Rejected, 2026-12-09. |
| Replace the page copy with the snapshot copy. | The API is experimental, needs a flag for each account, and throws in local workerd. | Rejected. FokosDB keeps both (section 1.1). |
| Take the snapshot with no freeze, then pull the changes since the snapshot. | Writes stay available during the restore. The source has no change log: `deletion_metadata` holds one value for the whole partition, so a delete leaves no trace of its key. | Rejected for now. It needs a tombstone log. |
| After cutover, let the source serve the reads of a target whose restore can land, in place of a forward. | It helps only the requests that go through the source. A client that learned the route of a target sends to the target and waits. | Rejected. The freeze keeps every route off the target. |
| Restore into a scratch DO, then move it to the target. | The DO name is the address of the data, and storage cannot move between DOs except by another restore. | Rejected. |
| Put the whole identity in `kvData`. | A range identity can exceed 3,072 bytes. | Rejected. Adopt derives the identity from the copy (section 4.2.6). |
| Answer the `fork` call, then abort in a later task. | Another request can run in the doomed instance between the answer and the abort, and its writes go to storage that the restore discards. R4 forbids that window. | Rejected. The target aborts at once, and the source polls. |
| Keep the rows outside the slice and ignore them. | Each target stores S for ever, `databaseSize` stops matching the slice, and each whole-table job reads rows of other targets. | Rejected. |
| Decide the copy method on the target only. | The target cannot take a snapshot of its source. | Rejected. The source decides, and each target can fall back. |
| Store the copy method in a new SQL column. | It needs a migration of `fokos_repartitions`. The plan head is the place for values of one repartition. | Rejected. `planned.copy` in the plan head. The `fork_state` column is progress of one target, so it goes in the target row. |

## 6. Frequently asked questions

**Why does the target still need `init` before the freeze?** The source state machine needs every target
`initialized` before the freeze, as before cutover. The `init` action also gives the target the import record that the
`fork` action checks. When the target falls back to pages, it has its identity already.

**Why does adopt derive the identity instead of keeping the identity of `init`?** The restore replaces all the storage,
the identity of `init` included. `targetInitRequest` gives the same identity from the same inputs, because the copy
holds the plan head and the target row of the source.

**Why does the freeze refuse writes, and not only route them?** A write to the slice after the snapshot is missing from
the copy of each target. The page copy avoids this because the source stops writes at cutover. The freeze stops them
earlier, at the snapshot.

**Why is a key promotion usually by pages?** A promoted key is usually a small part of its source. A fork copies all the
source into the range root, and the trim deletes almost all of it. The freeze of a promotion covers only the promoted
routingHash, so the other keys of the source take writes during it.

**What does the target do with the undo bookmark of `onNextSessionRestore`?** It logs it with the fork ID. Only an
operator uses it, to undo a restore by hand.

## 7. References

- [The repartition RFC](2026-09-17-unified-repartition-flow.md)
- [The sharding runtime RFC](2026-09-19-fokos-sharding-runtime.md)
- [Promotion moves its locks](2026-09-29-promotion-moves-its-locks.md)
- [The bounded preparing hold RFC](2026-09-09-bounded-preparing-hold.md)
- [The local snapshots RFC](2026-11-28-local-durable-object-snapshots.md)
- [The backup RFC](../ideas/2026-11-17-consistent-backup-and-restore.md)
- [The admin repartition RFC](2026-12-06-admin-repartition.md)
- [The wire protocol RFC](2026-12-09-wire-protocol-version.md)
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
| D1 | Does a request to a DO wait while a restore lands? For how long, at 100 MB, 1 GB and 5 GB? | Yes. The requests wait in a queue until the start ends. A request fails after a timeout, or with an overloaded error when the queue is too long (the author, 2026-12-09). The times: TODO. |
| D2 | Does a snapshot include the writes of a `transactionSync` that committed just before the call? | TODO |
| D3 | Does the restore write `kvData` before the constructor, and delete the alarm? | TODO |
| D4 | How long does a snapshot handle stay valid? Can one handle restore into many DOs? After the source is evicted? | TODO |
| D5 | Can `onNextSessionRestore()` reject and still schedule the restore? | TODO |
| D6 | Does a second `onNextSessionRestore()` replace the first? | TODO |
| D7 | Does `databaseSize` fall during the trim? Does the stored size that Cloudflare bills fall too? | TODO |
| D8 | How many rows written does a range delete of N rows of `items` count, with its two indexes? | TODO |
| D9 | The trim rate, in rows a second and in rows for each step of 1 s, at 1 KB and 100 B items. | TODO |
| D10 | Can a DO in a jurisdiction restore a snapshot of a DO in the same jurisdiction? | TODO |
| D11 | What do `snapshot()` and `onNextSessionRestore()` throw on an account without the flag enabled? | TODO |
| D12 | The page time of the page copy for one 20 MiB page, source build to target commit. | TODO |
| D13 | The timeout of a request that waits for a restore, and the queue length that gives an overloaded error. | TODO |
| D14 | Does a scheduled restore always land at the next start, or never? Can it land at a later start? | TODO |
