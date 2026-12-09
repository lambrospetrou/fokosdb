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
- [Appendix B. Variant B: freeze, fork, then cut over](#appendix-b-variant-b-freeze-fork-then-cut-over)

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
- **Snapshot copy**: the new copy method. The source takes a snapshot after cutover. The target restores it, and then
  trims.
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
| `snapshot()` costs about one remote call. No limit applies to the number of restores that run at the same time. A snapshot works across namespaces. | The backup RFC, section 1.3 (author notes, not public) |
| With the flag, both methods exist in local workerd, and both throw. Without the flag, both are absent. | The local snapshots RFC, section 1.1 |
| The public SQLite storage API page documents PITR only. It does not document `snapshot()` or `onNextSessionRestore()` on 2026-12-09. | [SQLite storage API](https://developers.cloudflare.com/durable-objects/api/sqlite-storage-api/) |
| A SQLite-backed Durable Object stores at most 10 GB. | [Durable Objects limits](https://developers.cloudflare.com/durable-objects/platform/limits/) |
| Deletes count as rows written. Rows written cost $1.00 for each million after 50 million in a month. | [Durable Objects pricing](https://developers.cloudflare.com/durable-objects/platform/pricing/) |
| `databaseSize` counts the pages in use only. A delete that frees a page makes it smaller at once. | [The space reclamation exploration](../ideas/2026-10-19-exploration-sqlite-space-reclamation.md) |
| `blockConcurrencyWhile()` has a timeout of 30 s. After it, the runtime resets the DO. | [Durable Object state API](https://developers.cloudflare.com/durable-objects/api/state/) |

The facts that nobody has measured on Cloudflare are in Appendix A. M0 measures them before any code depends on them.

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
- A choice of the copy method for each repartition at plan time, and a fallback to `pages` for each target at any time
  before the target is `imported`.
- The fork marker, the adopt step, and the trim steps on the target.
- The trim of the FokosDB partition host.
- A configuration setting and an admin option that select the copy method.
- Tests with the local fake of [the local snapshots RFC](2026-11-28-local-durable-object-snapshots.md).

### 2.2 Out of scope

- The coordinator host and the materialization host. They keep the page copy until each one adds a trim (M5).
- Variant B of Appendix B. It changes the source state machine. M4 decides it after the measurements of M0.
- The removal of the page copy. FokosDB keeps it while the snapshot API is experimental.
- Backup and restore ([the backup RFC](../ideas/2026-11-17-consistent-backup-and-restore.md)). It uses the same
  storage seam (section 4.2.3).
- The DST simulator. Section 4.2.13 lists the faults that it must inject when it exists.

### 2.3 Requirements

- R1. The source state machine and its arbitration must not change.
- R2. The snapshot copy must give a target the same logical state as a page copy whose pages the source served at one
  instant after cutover. Section 4.2.1 defines "the same".
- R3. A target must restart at once after it schedules a restore. No durable step of the target may follow a
  scheduled restore in the same instance.
- R4. Each target can fall back to the page copy at any time before it is `imported`.
- R5. The fork marker and every other `kvData` value must stay inside the limits of `kvData`: 20 keys and 3,072 bytes.
- R6. The adopt step must run in one `transactionSync`, before the runtime loads its identity. Its work must be
  bounded, independent of the number of rows.
- R7. A trim step must commit in one `transactionSync` with its cursor. Each step deletes at most `trimStepRows` rows.
- R8. From the restore until the trim is complete, the target must act as an importing target: it reads through the
  source, it refuses writes with `partition_migrating`, and it runs no TTL, stale-transaction, or export job.
- R9. Each copied `fokos_` row and `__fokos/` key that the target does not own must go. This is R9 of the backup RFC.
- R10. The `sharding/` code must not import a FokosDB module. The snapshot calls go through a storage seam that the
  runtime owns.
- R11. A host without a trim hook must always get the page copy.
- R12. The configuration must decide the copy method at each plan. A change of the setting needs no deploy of new code.
- R13. A source must not send the `fork` action before every release in the deployment reads it (section 4.2.12).
- R14. Production code must get no test hook. The tests use the fake of the local snapshots RFC.

## 3. Milestones

Each milestone must build, pass `pnpm test`, and be safe to ship alone.

| Milestone | Delivers | Ships |
| --- | --- | --- |
| M0 | The deployed checks of Appendix A, on a Cloudflare account with the flag. A test Worker, not FokosDB code. | Measurements in Appendix A |
| M1 | The reader: the storage seam, import record schema 3, the `trimming` state in every gate, the fork marker, adopt, the trim job, the FokosDB partition trim, and the `fork` action handler. No source sends `fork`. | One release |
| M2 | The sender: the choice of section 4.2.2, the `fork` step of the source, the fallbacks, `repartitionCopy` with the default `pages`, and the admin option. | One release, after M1 is on every DO |
| M3 | The default `auto`, with the thresholds that M0 and M2 measure. | A config change |
| M4 | A decision about Variant B (Appendix B), from the restore-blocking measurement D1. | A spec update |
| M5 | The trim of the coordinator host and of the materialization host. | One release for each host |

## 4. Proposed solution

### 4.1 High-level overview

The snapshot copy changes only how a target gets its data. Routing, cutover, acknowledgement, completion, and cleanup
stay as they are. The source still moves routing first. Then it takes a snapshot and sends it to the targets in place
of `startImport`.

After cutover, the slice on the source is frozen: no request, job, or hook of the source changes a row of the slice
(section 4.2.1). Thus a snapshot at any instant after cutover holds the final state of each slice. A page copy reads the
same frozen rows, page by page. The snapshot reads them all at one instant.

```text
source P                                                  target C (one of N)
────────                                                  ───────────────────
queued -> planned           (no change)
init ---------------------------------------------------> identity + import record
                                                            { state: awaiting_data, copy: snapshot }
cutover                     (no change; routing moves)
#notifyStart, copy = snapshot:
  s = ctx.storage.snapshot()
  fork { repartitionId, source, sourceActorId, s } ------> check the import record
                                                          write the fork attempt
                                                          onNextSessionRestore(s, kvData: { __fokos/fork })
  <--------------------------- abort (FORK_RESTART) ----- ctx.abort(FORK_RESTART_SENTINEL)
  (retry after forkPollMs, with a new snapshot)
  fork ---------------------------------------------------> next start: the restore lands (20 s p90)
                                                          adopt, in the constructor, one transaction:
                                                            identity of C, import record { state: trimming }
                                                            delete the split row, delete the marker, set alarm
  <--------------------------- { outcome: "forked" } ----- the fork handler sees `trimming`
start_notified = 1
                                                          trim job, bounded steps:
                                                            sharding rows, then host streams
                                                          last step: state = imported
  <--------------------------- migrationAck -------------- sendAck (no change)
acceptAck -> completed      (no change)                   active
```

The copy method is chosen at three points:

1. **At plan.** The source decides `pages` or `snapshot` from the configuration, the capability of its storage, the
   trim hook of the host, and the expected share of each target. It stores the decision in the plan head.
2. **At start.** When `snapshot()` throws, the source changes the plan to `pages` and sends `startImport`.
3. **On the target.** When the target cannot schedule the restore, or when no fork lands in time, the target falls back
   to `pages` by itself.

### 4.2 Technical details

#### 4.2.1 Why a snapshot after cutover is a correct copy

A page copy can serve each page at any instant between cutover and completion. Every target page reads the frozen rows
of the slice. Thus "serve every page at the same instant t" is a valid schedule of the page copy. The snapshot copy
gives that schedule, plus rows outside the slice, which the trim deletes.

The slice is frozen on the source from cutover until completion, for each kind of state:

| Source state | Why it does not change after cutover |
| --- | --- |
| `items` of the slice | A split source is a router (`routerRole()`): it forwards every request. A promotion source forwards the promoted routingHash (`ownedByRangeTree`). The TTL sweep and the stale-transaction sweep stop on a router (`canSweepLocally`). The TTL sweep skips a routingHash with an override row. |
| `pending_transactions` of the slice | `txCommit` and `txCancel` route to the target, and the target refuses them until it is `imported`. A promotion source keeps the locks of its key as transfer copies and does not resolve them (`owns()`). |
| `materialization_outbox` of the slice | The export claims skip the moved rows after cutover. An export call that started before cutover can still delete a row of the slice. The page copy has the same race. The epoch that `onRepartitionCutover` raises fences each such call. |
| `deletion_metadata`, `producer_fences` | They can only go up. A promotion source can raise them for its other keys. The page copy sends the value of the page time, so a later and higher value is also valid. |

"The same logical state" in R2 means:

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

The setting `FokosRuntimeConfig.repartitionCopy` has three values. The runtime reads it at each plan (R12).

| Value | Effect |
| --- | --- |
| `pages` | Always the page copy. The default of M2. |
| `snapshot` | The snapshot copy when the capability check and the host allow it. Otherwise `pages`. For tests and for an operator. |
| `auto` | The rule below. The default from M3. |

The admin request of [the admin repartition RFC](2026-12-06-admin-repartition.md) gets the optional field
`copy?: "pages" | "snapshot"`. The queue transaction stores it in the plan head (`queue.copy`). It replaces the setting
for that repartition only.

`#plan` decides the method in its transaction and stores it as `planned.copy`. The rule of `auto` is:

1. When the storage seam has no snapshot capability (section 4.2.3), the method is `pages`.
2. When `hooks.migration.trimStep` is absent, the method is `pages` (R11).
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
- A restore takes about 20 s at p90 and up to 65 s at p99 for any size. A small slice is faster by pages.
- The page count uses bytes only. With small items, the row limit of a page applies first, and the real count is
  higher. Thus the rule picks `pages` more often than the real count does, which is the safe side.
- A key promotion usually moves a small share, so `auto` usually picks `pages` for it.

`hashSplitN` is the value of the table, and it must be at least 2. With `snapshotMinShare = 0.25`, `auto` uses the
snapshot copy only for `hashSplitN` and `rangeSplitN` from 2 to 4.

#### 4.2.3 The storage seam and the capability check

`sharding/` adds one interface. The runtime makes it from `ctx.storage`. A test can give its own (R10, R14).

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

`#plan` is unchanged, except that it also writes `planned.copy` (section 4.2.2).

`#notifyStart` reads `planned.copy`:

- For `pages`, it is unchanged.
- For `snapshot`, it runs the fork step below.

The fork step:

1. It selects up to `REPARTITION_RPC_CONCURRENCY` due targets with `start_notified = 0`. A target with
   `acknowledged = 1` needs no data: the step marks it `start_notified` with no call.
2. It moves the attempts and the deadlines of the targets forward in one transaction, as today.
3. It calls `snapshot()` one time for the step. When the call throws `unsupported`, the step writes `planned.copy =
   "pages"` and logs the reason in one transaction. The next step sends `startImport`. Each target then imports by
   pages.
4. It sends the `fork` action to each selected target with `Promise.allSettled`. Each target gets the same snapshot.
   TODO: check D4 confirms that one snapshot can restore into many DOs. If it cannot, the step takes one snapshot for
   each target.
5. For each result:
   - `{ outcome: "forked" }`: the step marks the target `start_notified`.
   - `{ outcome: "refused" }`: the target imports by pages, or it already has its data. The step sends `startImport`
     to it in the same step. A success marks it `start_notified`.
   - The fork restart error (section 4.2.5): the restore is scheduled. The target stays due after `forkPollMs`
     (default 5 s), and the next step calls it again with a new snapshot. That call starts the target, and the restore
     lands.
   - An unknown action error: the target runs an older release. The step sends `startImport`, as for `refused`.
   - Any other error: the backoff of today.

The step waits for each `fork` call at most `forkCallTimeoutMs` (default 10 s, TODO: measure). A call that times out
counts as the fork restart error. The restore of a target can take 65 s, and a step must not hold the single-flight
pass of the source for that time.

Each step takes a new snapshot. Every snapshot after cutover is a correct copy (section 4.2.1), so two targets can
restore from two different snapshots.

`servePage`, `acceptAck`, `resolveCallerSlice`, `#cutover`, and `sourceCleanupStep` do not change. A target can switch
to pages at any time, and `servePage` serves it as today.

#### 4.2.5 The `fork` action on the target

```ts
type FokosForkRequest = {
	repartitionId: string;
	source: FokosPartitionRef;
	/** The `DurableObjectId` of the source, in hex: the ancestor ID of its export fence. */
	sourceActorId: string;
	snapshot: DurableObjectSnapshot;
};

type FokosForkResult =
	| { outcome: "forked"; state: FokosImportState }
	| {
			outcome: "refused";
			reason: "importing_by_pages" | "copy_is_pages" | "restore_unsupported";
			state: FokosImportState;
	  };
```

`FokosShardingActions` gets `fork: { req: FokosForkRequest; res: FokosForkResult }`, and `FokosRepartitionPeer` gets
`"fork"`.

The target runs these checks in order:

1. The import record must exist and hold `req.repartitionId` and `req.source`. Otherwise, it throws
   `repartition_unknown` or `partition_context_mismatch`, as `startImport` does.
2. In `trimming`, `imported`, or `active`, it answers `forked`. The restore landed in an earlier call.
3. When the record has `copy: "pages"` or a non-null page cursor, it answers `refused`. A fork now discards the pages
   that the target applied. The fork gives a correct copy, but the page work is lost.
4. When `canSnapshot()` is false, it writes `copy: "pages"` and answers `refused` with `restore_unsupported`.
5. It writes `fork: { id, attempts: attempts + 1, scheduledAt: now }` in the import record. The new `id` is
   `crypto.randomUUID()`.
6. It calls `scheduleRestore(req.snapshot, { "__fokos/fork": marker })`.
7. It calls `ctx.abort(FORK_RESTART_SENTINEL)` at once, with no `await` between step 6 and step 7 (R3).

When step 6 throws `unsupported`, the target writes `copy: "pages"` and answers `refused`. When step 6 throws any other
error, the target still aborts. A rejected call can still have scheduled the restore (check D5), and a restart is the
only state that is safe in both cases. The next start shows which case occurred: with the fork marker, the restore
landed. Without it, the restore did not land.

The write of step 5 is in the old storage. The restore discards it when it lands. The write is useful only when the
restore does not land: then the constructor finds `fork.scheduledAt` with no fork marker, and it counts the failed
attempt. After `forkMaxAttempts` (default 3) failed attempts, the target writes `copy: "pages"`, and its fallback
alarm starts the page copy.

The runtime adds `FORK_RESTART_SENTINEL` beside `DESTROY_ABORT_SENTINEL` in `shared/cf-utils.ts`, with the caller-side
check `isForkRestart(error)`. The source logs it at info level, not as an error.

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
3,072 bytes (R5).

The marker holds no identity. A range identity holds up to 20 ancestors with keys of up to 1,024 bytes, so it cannot
fit in `kvData`. The adopt step derives the identity from the copy instead (section 4.2.7).

#### 4.2.7 Adopt

The runtime constructor runs adopt in its `blockConcurrencyWhile` block. Adopt runs after `this.#store.runMigrations()`
and before `getIdentity()`. Without the fork marker, the constructor does not change.

With the marker, adopt runs one `transactionSync` (R6):

1. It checks the marker schema. When `ctx.id.name` is set, the target `doName` of `targetPartitionId` must equal it.
2. It reads the copied identity and policy. They are the identity and the policy of the source.
   `identity.ref.partitionId` must equal `sourcePartitionId`.
3. It reads the copied repartition row `repartitionId`. The row must be in `cutover`. It reads the target row of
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
source sends only snapshots from after cutover. Adopt does not delete the copy, because the copy is the evidence.

Step 5 is what makes adopt safe for the request path. The copied split row is in `cutover`, so when step 5 is missing,
`routerRole()` is true on the target, and the target forwards each request to its siblings and to itself.

Adopt does not touch the other copied rows. Its work is bounded by the targets of one repartition, at most 255 rows.
The other copied promotion rows and route overrides do not change routing, because the target refuses each write until
the trim ends, and the promotion rows are all terminal: a split row blocks each new promotion.

#### 4.2.8 Trim

The `target_import` job runs the trim when the import record is in `trimming`. One step is one `transactionSync` with
the trim cursor (R7). A step deletes at most `trimStepRows` rows. The default is 5,000. TODO: measure. A pass runs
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
| `ancestor_fences`, `materialization_export_state` | As `importExportFences(sourceActorId, epoch, inherited)` writes them. | The last step reads the copied fences (the inherited fences) and the copied epoch, deletes the copied rows, sets the export state to epoch 1 with no open call, and calls `importExportFences` after the outbox rows are trimmed. |
| `deletion_metadata`, `item_id_counter`, `producer_fences` | Keep. | The copied values equal the values that a page copy merges, or are higher. |
| `__fokosdb/*/sql_schema_version` | Keep. | The schema is the schema of the copied tables. |

After the last host step, the same transaction writes `imported` with a null trim cursor. The target then runs
`PRAGMA optimize` and acknowledges, as after a page copy.

A range delete frees whole pages, because `items`, `pending_transactions`, and `item_stats` keep the storage order
`(routing_hash, hk, sk)`. Thus `databaseSize` falls to about the size of the slice as the trim runs.

#### 4.2.9 The target state machine and the import record

```text
init --> awaiting_data --pull, non-final page---------------> importing --final page--> imported --> active
              |                                                                           ^
              +--fork: schedule the restore, restart                                      |
              |     |                                                                     |
              |     +--restore landed: adopt --> trimming --last trim step----------------+
              |     |
              |     +--restore did not land: attempts + 1 ; after forkMaxAttempts: copy = pages
              |
              +--startImport, or fallback after forkWaitMs--> copy = pages, then pull as above
```

`trimming` is a new value of `FokosImportState`. It sits between `importing` and `imported` in `IMPORT_ORDER`. Adopt
writes a new record over the copied one, so the order check of `#putImport` does not apply to that write.

The import record gets schema 3:

```ts
type FokosImportRecord = {
	schema: 3;
	state: "awaiting_data" | "importing" | "trimming" | "imported" | "active";
	repartitionId: string;
	source: Pick<FokosPartitionRef, "partitionId">;
	slice: FokosSlice;
	/** The copy method. `init` sets it from the plan. Only `snapshot -> pages` can occur after that. */
	copy: "pages" | "snapshot";
	/** The page cursor. Null in `trimming`. */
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

A reader of schema 2 reads `copy: "pages"`, `trim: null`, and `fork: null`.

The `init` action gets the optional field `copy`. A target with `copy: "snapshot"` sets its first import deadline to
`forkWaitMs` after `init`, in place of `importRetryBaseMs`. The default of `forkWaitMs` is 120 s, about two times the
restore time at p99. TODO: measure. At that deadline, with no fork, the target writes `copy: "pages"` and pulls, as
today. This fallback keeps each import alive when the source never sends a fork.

The fallback can start before the fork arrives, for example when the cutover comes late. The first page then sets a
non-null page cursor, the target refuses the fork (section 4.2.5, step 3), and the source sends `startImport`. Each
order of the two events gives a correct copy, and only the time differs.

An older target ignores the field `copy` and pulls at `importRetryBaseMs`. The result is the same race, so the field is
a hint that needs no new protocol level.

`startImport` keeps its meaning, and it also sets `copy: "pages"`. The source sends it only for a page copy.

#### 4.2.10 The gates that must read `trimming`

Each reader that names import states one by one must treat `trimming` as `importing` (R8):

| Reader | Change |
| --- | --- |
| `RepartitionTarget.isImporting()` | True for `trimming`. The request gate and `whileMigrating` read it. |
| `target_import` job deadline (`runtime.ts`) | A deadline for `trimming` too. |
| `FokosDBPartitionDO.canSweepLocally` | False for `trimming`. Without this, the TTL, stale-transaction and export jobs run over the rows of other targets. |
| `FokosDBMaterializationDO` sweep gate | The same change. |
| `derivedMigrationStatus` (`do-partition.ts`) | `trimming` maps to `migration_migrating`. Today its default branch maps an unknown state to `migration_completed`. |
| `FokosLifecycle.import.state`, `FokosStatusPage.importState` | The public type gets `trimming`. |
| The `executeLocal` path | No change. A target in `trimming` reads through the source, as in `importing`. |
| `awaitingData` (`client.ts`) and `isAwaitingData` (`runtime.ts`) | No change. A target in `trimming` has an identity, so the fallback of `awaiting_data` does not apply. |

M1 also replaces each list of states in these readers with one function, so that a later state cannot fall into a
default branch.

#### 4.2.11 Failure cases

| Case | What happens |
| --- | --- |
| `snapshot()` throws `unsupported` on the source. | The plan becomes `pages`. Each target gets `startImport`. |
| `snapshot()` throws another error. | The step retries with backoff. The targets stay `awaiting_data`. After `forkWaitMs`, each target falls back by itself. |
| The `fork` action is unknown on the target. | The target runs an older release. The source sends `startImport`. |
| `onNextSessionRestore()` throws `unsupported`. | The target writes `copy: "pages"` and answers `refused`. |
| `onNextSessionRestore()` throws another error. | The target restarts. The next start shows whether the restore landed. |
| The target crashes after it schedules the restore and before it aborts. | Each next start applies the restore. The result is the same as the abort. |
| The restore never lands. | The constructor counts the attempt. After `forkMaxAttempts`, the target uses pages. |
| The source crashes during the fork step. | `start_notified` stays 0. The next step takes a new snapshot and sends `fork` again. |
| Two `fork` calls arrive at one instance. | The second schedule replaces the first (D6). Both snapshots are correct. |
| A `fork` call arrives at a restored target. | The target answers `forked`. |
| Adopt fails a check. | `#initError` stands, and the target answers `partition_init_failed`. The source keeps the slice readable for the other targets. An operator investigates. |
| The trim fails a step. | The transaction rolls back, and the step retries with `importRetryBaseMs` backoff. |
| `prepareDestroy` during the trim. | The destroy fence stops the trim job, as it stops the import. The traversal can visit the range roots of copied promotions that the trim has not deleted yet. The traversal removes duplicates by `doName`, so a second visit has no effect. |
| A rollback to a release before M1 while a target is in `trimming`. | M1 is the reader release, and no source forks before M2. A rollback from M2 to M1 keeps a reader of `trimming`. |

#### 4.2.12 Releases, versions, and stored formats

[The wire protocol RFC](2026-12-09-wire-protocol-version.md) needs "the reader first". This change has three new
formats:

- the `fork` action;
- the `trimming` value of the import state, in storage and in the status answers;
- import record schema 3 and the plan head field `planned.copy`.

M1 adds all the readers and never sends or stores the new formats. M2 sends them. M2 must not ship before each DO runs
M1 (R13). When the protocol level of that RFC exists, M1 and M2 each raise it by one.

A fork also copies storage between releases. The source can run release X and the target release Y. The stored-format
rule of the wire protocol RFC already covers this: Y reads the storage of X when the two releases are next to each
other. The constructor of Y runs its SQL migrations on the copied tables before adopt.

#### 4.2.13 Testing

The tests use the fake of the local snapshots RFC (R14). The partition table of a snapshot test uses the namespace of
`SnapshotPartitionDO`. The normal `FokosDBPartitionDO` of the suites has the flag and the throwing methods, so each
existing suite also tests the fallback to pages.

The new tests:

- The choice of section 4.2.2, as a unit test of the rule.
- A hash split, a range split, and a key promotion by snapshot: the target state after the trim equals the state after
  a page copy of the same source, by the definition of section 4.2.1.
- The split of a hash child that inherited terminal overrides, with a promotion in `completed` whose rows are still on
  the source.
- A source that splits while its own import is `imported`.
- Every row of section 4.2.11, with the fake: `snapshot()` throws, the restore never lands, two schedules, a crash
  between the schedule and the abort, adopt with a corrupt marker, a destroy during the trim.
- Reads and writes during each target state: a write fails with `partition_migrating`, a read goes through the source.
- `canSweepLocally` and `derivedMigrationStatus` in `trimming`.
- A mixed split: some targets by snapshot, some by pages.
- A size test with the fake for 100 MiB and 1 GiB, as `snapshot-sizes.test.ts` does.

When the DST simulator exists, it must inject these faults: a restore that lands late, a restore that never lands, a
second schedule, a restart between each pair of steps, and a fork that races the fallback after `forkWaitMs`.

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
| Time to `imported` | the page count × the page time | the restore time + the trim time |
| Write unavailability of the slice | from cutover to `imported` | from cutover to `imported` |

TODO: M0 measures the page time, the trim rate in rows a second, and the restore time for 100 MB, 1 GB and 5 GB. M3
sets `snapshotMinShare` and `snapshotMinPages` from these values.

The peak storage of each target is S for the duration of the trim. With N targets, the shard group briefly stores
`(N + 1) × S`. Cloudflare bills storage by the daily peak. Thus a split by snapshot costs up to one day of `N × S`
storage more.

### 4.3 Open questions

1. **Does a request wait while a restore lands?** When it waits, each request to a target blocks for the restore time,
   up to 65 s at p99. The page copy answers each read through the source during that time. Check D1 measures it. When
   the wait is real, M4 decides about Variant B (Appendix B).
2. **How long does a snapshot handle stay valid?** The source takes a new one at each step, so the answer matters only
   when it is shorter than one step. Check D4.
3. **Can one snapshot restore into many DOs?** The fake allows it. Check D4.
4. **Can the trim run while the target serves its own slice?** It can halve the write unavailability. It needs a
   clip of every whole-table read (scan, TTL, stale transactions, export, item stats, `databaseSize`) to the slice. This
   RFC keeps the target closed until the trim ends.
5. **Must `databaseSize` drive the split policy of a target in `trimming`?** No request writes during the trim, so no
   split signal occurs. The question is open for the trim-while-serving option of question 4.

## 5. Alternative options

| Option | Result | Decision |
| --- | --- | --- |
| Replace the page copy with the snapshot copy. | The API is experimental, needs a flag for each account, and throws in local workerd. | Rejected. FokosDB keeps both (section 1.1). |
| Take the snapshot before cutover, then pull the changes since the snapshot. | The restore runs before routing moves, so no request waits for it. The source has no change log: `deletion_metadata` holds one value for the whole partition, so a delete leaves no trace of its key. | Rejected for now. It needs a tombstone log. |
| Freeze the source, fork, then cut over (Variant B). | No request waits for a restore, and reads stay local on the source. It adds a source state, and a deadline that falls back to the page copy. | Deferred to M4 and check D1. Appendix B. |
| Restore into a scratch DO, then move it to the target. | The DO name is the address of the data, and storage cannot move between DOs except by another restore. | Rejected. |
| Put the whole identity in `kvData`. | A range identity can exceed 3,072 bytes. | Rejected. Adopt derives the identity from the copy (section 4.2.6). |
| Answer the `fork` call, then abort in a later task. | Another request can run in the doomed instance between the answer and the abort, and its writes go to storage that the restore discards. R3 forbids that window. | Rejected. The target aborts at once, and the source polls. |
| Keep the rows outside the slice and ignore them. | Each target stores S for ever, `databaseSize` stops matching the slice, and each whole-table job reads rows of other targets. | Rejected. |
| Decide the copy method on the target only. | The target cannot take a snapshot of its source. | Rejected. The source decides, and each target can fall back. |
| Store the copy method in a new SQL column. | It needs a migration of `fokos_repartitions`. The plan head is the place for values of one repartition. | Rejected. `planned.copy` in the plan head. |

## 6. Frequently asked questions

**Why does the target still need `init` before cutover?** Between cutover and the restore, a request can reach the
target. With an identity and an import record, it reads through the source and refuses writes. Without them, it answers
`partition_not_initialized`. The source state machine also needs every target `initialized` before cutover (R1).

**Why does adopt derive the identity instead of keeping the identity of `init`?** The restore replaces all the storage,
the identity of `init` included. `targetInitRequest` gives the same identity from the same inputs, because the copy
holds the plan head and the target row of the source.

**Why does the trim run before `imported`, and not after?** In `imported`, the target serves its slice and runs its
whole-table jobs. The jobs then read, expire, export, and count the copied rows of other targets as rows of this target.

**Why is a key promotion usually by pages?** A promoted key is usually a small part of its source. A fork copies all the
source into the range root, and the trim deletes almost all of it.

**What does the source do with the undo bookmark of `onNextSessionRestore`?** The target logs it with the fork ID. Only
an operator uses it, to undo a restore by hand.

## 7. References

- [The repartition RFC](2026-09-17-unified-repartition-flow.md)
- [The sharding runtime RFC](2026-09-19-fokos-sharding-runtime.md)
- [Promotion moves its locks](2026-09-29-promotion-moves-its-locks.md)
- [The local snapshots RFC](2026-11-28-local-durable-object-snapshots.md)
- [The backup RFC](../ideas/2026-11-17-consistent-backup-and-restore.md)
- [The admin repartition RFC](2026-12-06-admin-repartition.md)
- [The wire protocol RFC](2026-12-09-wire-protocol-version.md)
- [The space reclamation exploration](../ideas/2026-10-19-exploration-sqlite-space-reclamation.md)
- [Durable Objects SQLite storage API](https://developers.cloudflare.com/durable-objects/api/sqlite-storage-api/)
- [Durable Objects limits](https://developers.cloudflare.com/durable-objects/platform/limits/)
- [Durable Objects pricing](https://developers.cloudflare.com/durable-objects/platform/pricing/)
- [Durable Object state API](https://developers.cloudflare.com/durable-objects/api/state/)
- [workerd `actor-state.h`](https://github.com/cloudflare/workerd/blob/v1.20261123.1/src/workerd/api/actor-state.h)
- [workerd `snapshot.h`](https://github.com/cloudflare/workerd/blob/v1.20261123.1/src/workerd/api/snapshot.h)

## Appendix A. Deployed checks

M0 runs each check on Cloudflare, with the flag, in a test Worker with two DO classes. Each result goes in this table.

| Check | Question | Result |
| --- | --- | --- |
| D1 | Does a request to a DO wait while a restore lands? For how long, at 100 MB, 1 GB and 5 GB? | TODO |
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

## Appendix B. Variant B: freeze, fork, then cut over

Variant B is for the case where check D1 shows that requests wait for a restore.

1. A new source state `frozen` sits between `planned` and `cutover`. The freeze transaction runs `beforeCutover`
   and `onRepartitionCutover`, and moves the state to `frozen`.
2. In `frozen`, the source serves reads locally and refuses writes, commits and cancels with `partition_migrating`.
   Its TTL, stale-transaction and export jobs stop. Thus its data is frozen, as after cutover.
3. The source takes a snapshot and sends `fork` to each target. The targets restore and trim. No route reaches them
   yet, so no request waits for a restore.
4. A trimmed target goes to a new state `forked`. It must not serve: its source still owns the slice.
5. When every target is `forked`, or after `freezeMaxMs`, the source cuts over. A target that is not `forked` then
   continues by pages, as today.
6. After cutover, `startImport` moves each `forked` target to `imported`.

Variant B keeps reads available during the restore, and it bounds the write freeze with `freezeMaxMs`. It changes the
source state machine, the request gate of the source, and the gate of every host job. It also adds the rule that a
target with complete data must not serve before cutover.
