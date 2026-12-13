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
  adopts it, and tells the source that it is ready. The source then cuts over.
- **Freeze**: the source state `frozen`. The source still owns the slice and serves its reads, and it refuses every
  change of the slice. Routing does not move.
- **Fork**: one target restores a snapshot of its source. A fork replaces all the storage of the target.
- **Fork marker**: the KV key `__fokos/fork`. The restore writes it through `kvData`. It tells the new instance that
  its storage is a copy of the source.
- **Adopt**: the step of the runtime constructor that turns the copied storage into the storage of the target.
- **Ready push**: the `forkReady` action. The target sends it to the source after adopt.
- **Foreign row**: a copied row that the target does not own.
- **Trim**: the bounded steps that delete the foreign rows. The trim has three phases: `sharding`, `fix`, and `items`.
- **Write gate**: the condition that lets a forked target take writes: cutover, the `sharding` and `fix` phases done,
  and `trimBeforeServeBytes` of foreign rows deleted (or no foreign row left).
- **Background trim**: the part of the `items` phase that runs after the write gate, while the target serves.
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
- One new source state, `frozen`, for a snapshot plan only. The meaning of `cutover` does not change: from cutover,
  the targets own the slice.
- One new target state, `trimming`.
- A choice of the copy method for each repartition at plan time, and a fallback to `pages` for each target.
- The fork marker, the adopt step, the ready push, the write gate, and the background trim on the target.
- The trim of the FokosDB partition host.
- A configuration setting and an admin option that select the copy method.
- Tests with the local fake of [the local snapshots RFC](2026-11-28-local-durable-object-snapshots.md).

### 2.2 Out of scope

- The coordinator host and the materialization host. They keep the page copy until each one adds a trim (M4).
- The removal of the page copy. FokosDB keeps it while the snapshot API is experimental.
- Backup and restore ([the backup RFC](../ideas/2026-11-17-consistent-backup-and-restore.md)). It uses the same
  storage seam (section 4.2.3).
- The DST simulator. Section 4.2.14 lists the faults that it must inject when it exists.

### 2.3 Requirements

- R1. A page plan must keep the source state machine of today. Only a snapshot plan goes through `frozen`, between
  `planned` and `cutover`. Arbitration must not change.
- R2. `cutover` must keep its meaning for each copy method: from the cutover transaction, the targets own the slice and
  routing points at them. The hook `onRepartitionCutover` must run in the cutover transaction for each plan.
- R3. No route may point at a target while its restore can land. A snapshot target has adopted its copy, or it uses the
  page copy, before cutover.
- R4. The snapshot copy must give a target the same logical state as a page copy whose pages the source served at one
  instant after the freeze, plus foreign rows that no read and no job of the target can see. Section 4.2.1 defines
  "the same".
- R5. A target must restart at once after it schedules a restore. No durable step of the target may follow a
  scheduled restore in the same instance.
- R6. Each target can fall back to the page copy until its restore lands.
- R7. The fork marker and every other `kvData` value must stay inside the limits of `kvData`: 20 keys and 3,072 bytes.
- R8. The adopt step must run in one `transactionSync`, before the runtime loads its identity. Its work must be
  bounded, independent of the number of rows.
- R9. A trim step must commit in one `transactionSync` with its cursor. In `trimming`, a step deletes about
  `trimChunkBytes` and at most `trimChunkMaxRows` rows. After the write gate, a step deletes at most `trimStepRows`
  rows.
- R10. The reads of the slice must not fail during the snapshot copy. The source serves them until cutover. The target
  serves them from cutover, also in `trimming`.
- R11. A target must refuse each write with `partition_migrating` until its write gate is open.
- R12. While foreign rows remain, each read, sweep, export claim, and size rule of the target must not see them
  (section 4.2.10).
- R13. Each copied `fokos_` row and `__fokos/` key that the target does not own must go. This is R9 of the backup RFC.
- R14. The `sharding/` code must not import a FokosDB module. The snapshot calls go through a storage seam that the
  runtime owns.
- R15. A host without a trim hook must always get the page copy.
- R16. The configuration must decide the copy method at each plan. A change of the setting needs no deploy of new code.
- R17. A source must not freeze, or send the `fork` action, before every release in the deployment reads the new
  formats (section 4.2.13).
- R18. Production code must get no test hook. The tests use the fake of the local snapshots RFC.
- R19. The freeze must end. After `freezeMaxMs`, the source stops new forks, and it cuts over when no restore can land
  any more. Each target that did not adopt a copy then uses the page copy.
- R20. The target, not the source, must report that its copy is ready. The source asks the target for its state only
  when no ready push arrived in time.

## 3. Milestones

Each milestone must build, pass `pnpm test`, and be safe to ship alone.

| Milestone | Delivers | Ships |
| --- | --- | --- |
| M0 | The deployed checks of Appendix A, on a Cloudflare account with the flag. A test Worker, not FokosDB code. D1 is answered. | Measurements in Appendix A |
| M1 | The reader: the storage seam, the `frozen` source state and its gates, the hook `onRepartitionFreeze`, the target column `fork_state`, import record schema 3, the `trimming` state in every gate, the fork marker, adopt, the `forkReady` handler, the trim job, the in-memory continuation of the scheduler, the write gate, the FokosDB partition trim, and the `fork` action handler. No source freezes, and no target sends `forkReady`. | One release |
| M2 | The sender: the choice of section 4.2.2, the freeze, the fork step, the wake call, the ready push, the cutover rule of section 4.2.4, the fallbacks, `repartitionCopy` with the default `pages`, and the admin option. | One release, after M1 is on every DO |
| M3 | The default `auto`, with the thresholds that M0 and M2 measure. | A config change |
| M4 | The trim of the coordinator host and of the materialization host. | One release for each host |

Decisions of 2026-12-09:

- The default of `repartitionCopy` is `pages` until the measurements of M0 exist. An operator selects `snapshot` for
  each table or for each admin request.
- D1 shows that requests wait while a restore lands. Thus the source freezes, forks, and then cuts over. The fork after
  cutover of the first draft is rejected (section 5).
- The coordinator host and the materialization host keep the page copy until M4.

Decisions of 2026-12-10:

- The target pushes `forkReady` to the source after adopt. The source does not poll the target. It sends one wake call
  after it schedules a restore, and one status call only when no push arrives in `forkReadyTimeoutMs`.
- `cutover` keeps its meaning for each copy method. The freeze gets its own hook, `onRepartitionFreeze`.
- The target serves reads from cutover, while it trims. It takes writes only after its write gate opens, at
  `trimBeforeServeBytes` of deleted foreign rows. The default is 64 MiB. The rest of the trim runs in the background.

Decisions of 2026-12-13:

- In `trimming`, the trim has priority. Each step deletes a chunk of about 64 MiB, and the job then yields for about
  2 ms. The next chunk starts from the in-memory timer of the scheduler. The alarm is only the fallback, as for the
  other jobs.

## 4. Proposed solution

### 4.1 High-level overview

The snapshot copy changes how a target gets its data, and when the source cuts over. Routing, the meaning of cutover,
acknowledgement, completion, and cleanup stay as they are.

For a snapshot plan, the source freezes the slice before it cuts over. In `frozen`, the source still owns the slice and
serves its reads, and it refuses each change of the slice. The source then takes a snapshot and sends it to each
target. Each target schedules the restore and restarts. The source wakes it with one call. The restore lands, and the
target adopts the copy and pushes `forkReady` to the source. No route points at a target during this time, so no
request of a client waits for a restore (R3). When every target is ready, the source cuts over. Routing moves to the
targets, as today.

From cutover, each forked target serves the reads of its slice from its own copy, while it trims. It refuses writes
until its write gate opens. Then it is `imported` and acknowledges, and the rest of the trim runs in the background.

```text
source P                                                  target C (one of N)
────────                                                  ───────────────────
queued -> planned           (no change)
init ---------------------------------------------------> identity + import record
                                                            { state: awaiting_data, copy: snapshot }
#freeze: planned -> frozen  (routing does NOT move)
  onRepartitionFreeze: export epoch raised
  reads of the slice: local
  writes, commits, cancels of the slice: partition_migrating
#forkStep:
  s = ctx.storage.snapshot()
  fork { kind: schedule, s } ----------------------------> check the import record, count the attempt
                                                          onNextSessionRestore(s, kvData: { __fokos/fork })
  <--------------------------- abort (FORK_RESTART) ----- ctx.abort(FORK_RESTART_SENTINEL)
  fork_state = scheduled
  fork { kind: wake } (one call, answer ignored) --------> next start: the restore lands (20 s p90)
                                                          adopt, in the constructor, one transaction:
                                                            identity of C, import record { state: trimming }
                                                            delete the copied split row and the marker
                                                          alarm: trim job starts (phases sharding, fix, items)
  <-------------------------- forkReady ----------------- the trim job pushes forkReady (retries until answered)
  fork_state = forked, { cutOver: false } --------------->
#cutover: frozen -> cutover, when every target is forked or pages   (routing moves here)
  onRepartitionCutover (as today)
#notifyStart:
  startImport --------------------------------------------> trimming, cutOver = true
                                                          reads: local. writes: partition_migrating
                                                          write gate opens: sharding + fix done, and
                                                            trimBeforeServeBytes deleted (or no foreign row)
                                                          trimming -> imported
  <--------------------------- migrationAck -------------- sendAck (no change)
acceptAck -> completed      (no change)                   active; the background trim deletes the rest
```

The writes to the slice fail from the freeze until the write gate of the target opens: the restore time, the adopt,
one push, and the trim of `trimBeforeServeBytes`. The reads of the slice do not fail: the source serves them until
cutover, and the target serves them from cutover.

The copy method is chosen at three points:

1. **At plan.** The source decides `pages` or `snapshot` from the configuration, the capability of its storage, the
   trim hook of the host, and the expected share of each target. It stores the decision in the plan head.
2. **On the source, during the freeze.** When `snapshot()` throws `unsupported`, the plan becomes `pages`, and the
   source cuts over at once. At `freezeMaxMs`, the source stops the forks. Each target that did not adopt a copy then
   uses pages.
3. **On the target.** When the target cannot schedule the restore, or the restore does not land after
   `forkMaxAttempts` tries, the target answers that it uses pages. After cutover, it imports by pages.

### 4.2 Technical details

#### 4.2.1 Why a snapshot of a frozen source is a correct copy

A page copy can serve each page at any instant between cutover and completion. Every page reads the frozen rows of the
slice. The freeze freezes the slice earlier, from the freeze transaction until completion. Thus a snapshot at any
instant in that window holds the final state of the slice. It equals a page copy that served every page at that
instant, plus the foreign rows, which the trim deletes.

The slice is frozen on the source from the freeze until completion, for each kind of state:

| Source state | Why it does not change after the freeze |
| --- | --- |
| `items` of the slice | In `frozen`, the request gate refuses each operation with `whileMigrating: "throw"` on the slice (section 4.2.10). From cutover, the source forwards each request, as today. The TTL sweep and the stale-transaction sweep skip the slice: `owns()` and `ownerCheck()` answer false for a frozen slice. |
| `pending_transactions` of the slice | `txCommit` and `txCancel` are operations with `whileMigrating: "throw"`, so the gate refuses them in `frozen`. After cutover, they route to the target, and the target refuses them until its write gate opens. A promotion source keeps the locks of its key as transfer copies and does not resolve them. |
| `materialization_outbox` of the slice | The hook `onRepartitionFreeze` raises the export epoch in the freeze transaction, and the export claims skip the slice from then on, through `ownerCheck()`. An export call that started before the freeze can still delete a row of the slice. The page copy has the same race at cutover. The raised epoch fences each such call. |
| `deletion_metadata`, `producer_fences` | They can only go up. A promotion source can raise them for its other keys. The page copy sends the value of the page time, so a later and higher value is also valid. |

A local operation that planned before the freeze must not write after it. The freeze transaction increments the
ownership epoch, so `#assertEpoch` makes such an operation plan again. The cutover transaction increments it again, as
today.

"The same logical state" in R4 means, for the rows that the target owns:

- the same rows in `items`, `pending_tx_info`, `pending_transactions`, and `materialization_outbox`, with the same
  column values, except `outbox_id`;
- the same `fokos_repartitions`, `fokos_repartition_targets`, and `fokos_route_overrides` rows as `#applyOverrides`
  writes, except the repartition IDs, the sequence numbers and the timestamps;
- `deletion_metadata`, `item_id_counter`, and `producer_fences` values that are equal or higher;
- `item_stats` facts that are equal for each routingHash. The bucket bounds can differ, and each bucket obeys the rules
  of `ItemStats`;
- `ancestor_fences` and `materialization_export_state` as `importExportFences` writes them at the end of the outbox
  stream.

From the write gate, the only difference from a page copy is the foreign rows of `items` that the background trim has
not deleted yet. Section 4.2.10 shows that nothing of the target reads them. After the background trim, the state is
the same as after a page copy.

#### 4.2.2 The choice of the copy method

The setting `FokosRuntimeConfig.repartitionCopy` has three values. The runtime reads it at each plan (R16).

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
2. When `hooks.migration.trimStep` is absent, the method is `pages` (R15).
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

`sharding/` adds one interface. The runtime makes it from `ctx.storage`. A test can give its own (R14, R18).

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

`cutover` has the same meaning in both plans: from the cutover transaction, the targets own the slice (R2).

`fokos_repartition_targets` gets the column `fork_state TEXT NOT NULL DEFAULT 'none'`, through a migration of
`FokosShardingStore`. Its values:

| Value | Meaning | Next values |
| --- | --- | --- |
| `none` | No restore of this target is known to the source. | `scheduled`, `forked`, `pages` |
| `scheduled` | The target scheduled a restore and restarted. The source waits for its push until the fork deadline of the row. | `none`, `forked`, `pages` |
| `forked` | The target adopted a copy. | none |
| `pages` | The target uses the page copy, and no restore of it can land. | none |

The fork deadline uses the attempt and deadline columns of the target row, as `init` uses them.

**Plan.** `#plan` is unchanged, except that it also writes `planned.copy` (section 4.2.2).

**Freeze.** `#advancePlanned` reads `planned.copy`. For `pages`, it is unchanged. For `snapshot`, when every target is
`initialized`, it runs `#freeze` in place of `#cutover`. `#freeze` is one transaction:

1. It checks the state and the counts again, as `#cutover` does.
2. It consults `beforeCutover`. A false answer holds the plan in `planned`, as today. The freeze starts the time with
   no writes, so the host decides before it.
3. It runs the new hook `onRepartitionFreeze`, and it increments the ownership epoch.
4. It writes `planned.freezeDeadline = now + freezeMaxMs` in the plan head. The default of `freezeMaxMs` is 180 s,
   about three times the restore time at p99. TODO: measure.
5. It sets the state to `frozen`.

The new hook:

```ts
interface FokosShardingHooks<TPolicy> {
	// ... the hooks of today ...
	/**
	 * Source side. Runs inside the freeze transaction of a snapshot plan. From this transaction, the slice must not
	 * change. The source still owns it. `onRepartitionCutover` still runs later, in the cutover transaction.
	 */
	onRepartitionFreeze?(plan: FokosRepartitionPlan<TPolicy>): void;
}
```

The FokosDB partition host raises the export epoch in `onRepartitionFreeze`. Its `onRepartitionCutover` does not
change, and it raises the epoch again at cutover. Two raises are safe: each one only fences the export calls that
started before it.

When the capability check is false at the freeze, the source writes `planned.copy = "pages"` and cuts over in place of
the freeze.

**Fork step.** A `frozen` row is due when one of its targets is due, or when the cut-over rule below is true. A target
is due:

- in `none`, before `freezeDeadline`, when its backoff passed: the step sends a schedule call;
- in `scheduled`, when its fork deadline passed: the step sends a status call;
- in `none` or `scheduled`, from `freezeDeadline`: the step sends a final status call.

The fork step:

1. It selects up to `REPARTITION_RPC_CONCURRENCY` due targets, and moves their attempts and deadlines forward in one
   transaction.
2. When a selected target needs a schedule call, the step calls `snapshot()` one time. When the call throws
   `unsupported`, the step writes `planned.copy = "pages"` and cuts over. Each target then imports by pages.
3. It sends the `fork` action to each selected target with `Promise.allSettled`. Each call waits at most
   `forkCallTimeoutMs` (default 10 s, TODO: measure). Each schedule call carries the same snapshot. TODO: check D4
   confirms that one snapshot can restore into many DOs. If it cannot, the step takes one snapshot for each target.
4. For each result:
   - The fork restart error, or a timeout of a schedule call: a restore can be scheduled. The step sets
     `fork_state = 'scheduled'` and the fork deadline to `now + forkReadyTimeoutMs` (default 90 s, more than the
     restore time at p99, TODO: measure). Then it sends one wake call (below).
   - `{ outcome: "forked" }`: the step sets `fork_state = 'forked'`.
   - `{ outcome: "not_landed" }`: no restore landed. The step sets `fork_state = 'none'`, and a later step sends a new
     schedule call with a new snapshot.
   - `{ outcome: "pages" }`: the step sets `fork_state = 'pages'`.
   - An unknown action error: the target runs an older release. The step sets `fork_state = 'pages'`.
   - Any other error: the backoff of today.

A restore can take 65 s, and a step must not hold the single-flight pass of the source for that time. Thus no call of
the step waits for a restore to land.

**The wake call.** After a target schedules a restore, it aborts. Its alarm does not start it: the restore deletes the
alarm (section 1.3), and the target cannot write a new alarm after the schedule (R5). No route points at the target, so
no client request starts it. Thus the source starts it with one `fork` status call. The source does not wait for the
answer and ignores it. The call waits in the queue of the target while the restore lands, and it can time out. TODO:
check D15 confirms that the start of the target continues when the caller stops waiting.

The wake call is not a poll. The source sends it one time for each schedule. The source learns the result from the
`forkReady` push of the target (section 4.2.8). It sends a status call again only when the fork deadline passes with no
push.

**The `forkReady` handler.** The source answers the push of a target in one transaction:

1. It reads the repartition row and the target row, as `acceptAck` does. An unknown target throws.
2. When `fork_state` is `none` or `scheduled`, it sets `forked`. When `fork_state` is `pages`, it logs an error and
   does not change the row. Section 4.2.12 shows that the copy of the target is still correct in that case.
3. It answers `{ cutOver: true }` when the row is in `cutover`, `completed`, or `cleaned`. Otherwise it answers
   `{ cutOver: false }`.

After the transaction, it calls `scheduleWork()`. The next step applies the cut-over rule. The handler does not cut
over itself, so that only the step of the source runs the cutover transaction.

**Cut-over rule.** The source runs `#cutover` for a `frozen` row when one of these is true:

- every target has `fork_state` `forked` or `pages`. From `freezeDeadline`, each final status call ends in one of the
  two, so this rule ends the freeze one call after the deadline, unless a target does not answer;
- `freezeHardMaxMs` passed. The default is 600 s. TODO: measure. A target that did not answer can still have a restore
  that lands later. Requests that reach it after cutover then wait in its queue until the restore lands. This is the
  only case where R3 does not hold. The source logs it as an error.

`#cutover` for a `frozen` row does not consult `beforeCutover` again, because a hold now extends the time with no
writes. It runs `onRepartitionCutover` and increments the ownership epoch, as for a page plan, and it sets `cutover`.

**After cutover.** `#notifyStart` is unchanged. It sends `startImport` to each target with `start_notified = 0`. A
forked target records the cutover, and it moves to `imported` when its write gate opens (section 4.2.9). Any other
target imports by pages, as today.

`servePage`, `acceptAck`, and `resolveCallerSlice` treat `frozen` as `planned`: they answer
`repartition_not_cut_over`. `sourceCleanupStep` does not change.

#### 4.2.5 The `fork` action on the target

```ts
type FokosForkRequest = {
	repartitionId: string;
	source: FokosPartitionRef;
	/** The `DurableObjectId` of the source, in hex: the ancestor ID of its export fence. */
	sourceActorId: string;
} & (
	| { kind: "schedule"; snapshot: DurableObjectSnapshot }
	/** A status call never schedules a restore. `final` is true from the freeze deadline of the source. */
	| { kind: "status"; final: boolean }
);

type FokosForkResult =
	| { outcome: "forked"; state: FokosImportState }
	| { outcome: "not_landed"; state: FokosImportState }
	| {
			outcome: "pages";
			reason: "copy_is_pages" | "restore_unsupported" | "attempts_exhausted" | "deadline";
			state: FokosImportState;
	  };
```

`FokosShardingActions` gets `fork: { req: FokosForkRequest; res: FokosForkResult }` and
`forkReady: { req: FokosForkReadyRequest; res: FokosForkReadyResult }`. `FokosRepartitionPeer` gets `"fork"` and
`"forkReady"`.

The target runs these checks in order:

1. The import record must exist and hold `req.repartitionId` and `req.source`. Otherwise, it throws
   `repartition_unknown` or `partition_context_mismatch`, as `startImport` does.
2. When the record has `copy: "pages"`, it answers `pages` with `copy_is_pages`.
3. In `trimming`, `imported`, or `active`, it answers `forked`.
4. The state is `awaiting_data`. The instance that runs this call started after any restore that this target
   scheduled earlier. Thus that restore landed at this start, or it never lands (check D14). It did not land, because
   the state is not `trimming`.
5. For a status call: when `final` is true, it writes `copy: "pages"` and answers `pages` with `deadline`. Otherwise it
   answers `not_landed`.
6. For a schedule call: when `fork.attempts >= forkMaxAttempts`, it writes `copy: "pages"` and answers `pages` with
   `attempts_exhausted`. When `canSnapshot()` is false, it writes `copy: "pages"` and answers `pages` with
   `restore_unsupported`.
7. It writes `fork: { id, attempts: attempts + 1, scheduledAt: now }` in the import record. The new `id` is
   `crypto.randomUUID()`.
8. It calls `scheduleRestore(req.snapshot, { "__fokos/fork": marker })`.
9. It calls `ctx.abort(FORK_RESTART_SENTINEL)` at once, with no `await` between step 8 and step 9 (R5).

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
3,072 bytes (R7).

The marker holds no identity. A range identity holds up to 20 ancestors with keys of up to 1,024 bytes, so it cannot
fit in `kvData`. The adopt step derives the identity from the copy instead (section 4.2.7).

#### 4.2.7 Adopt

The runtime constructor runs adopt in its `blockConcurrencyWhile` block. Adopt runs after `this.#store.runMigrations()`
and before `getIdentity()`. Without the fork marker, the constructor does not change.

With the marker, adopt runs one `transactionSync` (R8):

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
8. It writes the import record of schema 3 in `trimming`, with the trim cursor at the start of the `sharding` phase,
   `startSize = databaseSize`, `cutOver: false`, and `readyNotified: false`.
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
The other copied promotion rows are all terminal, because a split row blocks each new promotion. Their route overrides
are correct for each routingHash inside the slice of the target. A routingHash outside the slice is out of range
before any override applies (`#resolvePosition`). The source steps of the repartition flow do not run while the trim
cursor is in the `sharding` phase, so a copied promotion row in `completed` does not start a source cleanup.

#### 4.2.8 The ready push

The target, not the source, reports that its copy is ready (R20).

```ts
type FokosForkReadyRequest = { repartitionId: string; target: FokosPartitionRef; forkId: string };
type FokosForkReadyResult = { cutOver: boolean };
```

The trim job sends `forkReady` to the source at the start of each pass while `readyNotified` is false. The push does
not wait for the trim: the copy is complete at adopt, because the source was frozen when it took the snapshot.

- On `{ cutOver: false }`, the target writes `readyNotified: true`. It waits for `startImport`.
- On `{ cutOver: true }`, the target writes `readyNotified: true` and `cutOver: true`, as `startImport` does. This
  covers a source that cut over at `freezeHardMaxMs` before the restore landed: its `startImport` went to the old
  storage, which the restore replaced.
- On an error, the job retries the push with `importRetryBaseMs` backoff. The trim steps continue between the tries.

A status call of the source that answers `forked` has the same effect on the source as the push. Thus a lost push
costs at most `forkReadyTimeoutMs`.

The push travels from target to source. The source is not in a restore, so the push never waits in a restore queue.

#### 4.2.9 Trim and the write gate

The trim job runs while the import record has a trim cursor, in `trimming`, `imported`, and `active`. One step is one
`transactionSync` with the trim cursor (R9). The job runs one step in each pass. The pace depends on the state (see
"The pace of the trim" below).

Each delete is idempotent: a foreign row that is already gone stays gone. Thus a lost cursor costs time, not
correctness.

The trim has three phases, in this order:

1. **`sharding`.** The runtime owns this phase.
   - For a hash split, the terminal promotions whose routingHash is inside the slice of the target stay. Each step sets
     them to `cleaned`, with `initialization = 'initialized'`, `start_notified = 1`, and `acknowledged = 1`, as
     `#applyOverrides` writes them.
   - Each other copied row of `fokos_repartitions`, `fokos_repartition_targets`, and `fokos_route_overrides` goes,
     with its plan chain.
   - Each copied row of `fokos_admin_outbox` goes. The source sends its own topology events.
   - `fokos_range_hierarchy`, `__fokos/cache/hash_arena`, and `__fokos/cache/promotion_bloom` stay. They are learned
     hints about the whole shard group, and each read checks them.
2. **`fix`.** The runtime calls `hooks.migration.trimStep("fix", ...)` until it answers a null cursor. This phase
   deletes the foreign rows of each table except `items`, and fixes the values that a page copy writes. Its work is
   bounded by the locks, the outbox rows, and the stats buckets of the source, not by its items.
3. **`items`.** The runtime calls `hooks.migration.trimStep("items", ...)` until it answers a null cursor. This phase
   deletes the foreign rows of `items`. It starts before the write gate and ends in the background.

The host hook:

```ts
interface MigrationHost {
	// ... buildPage, applyPage, validatePage as today ...
	/**
	 * One bounded trim step after a fork. It runs inside the trim transaction, so it is synchronous. It deletes the
	 * foreign rows of the phase: the rows that `interval` does not hold, and the rows that `belongsToTarget` refuses.
	 * Absent: the runtime never forks this host.
	 */
	trimStep?(
		phase: "fix" | "items",
		cursor: unknown,
		input: FokosTrimInput,
	): { nextCursor: unknown | null; rowsDeleted: number };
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

The FokosDB partition trim deletes and fixes these tables:

| Phase | Table or key | Rule | How |
| --- | --- | --- | --- |
| `fix` | `item_stats` | Equal facts for each routingHash. | Delete the buckets of each routingHash that the target does not hold. For a range slice that cuts a routingHash, subtract the facts of each foreign row (`subtractRows`). When the source is a hash leaf and the target is a range leaf (a promotion), rebuild the buckets of the routingHash with `addRows` in bounded steps. |
| `fix` | `pending_transactions` | Delete the foreign rows. | Range deletes in storage order. |
| `fix` | `pending_tx_info` | Delete each row with no lock row left. | A bounded scan by `transaction_id`. |
| `fix` | `materialization_outbox` | Delete the foreign rows. | Range deletes by the unique key. |
| `fix` | `ancestor_fences`, `materialization_export_state` | As `importExportFences(sourceActorId, epoch, inherited)` writes them. | The last `fix` step reads the copied fences (the inherited fences) and the copied epoch, deletes the copied rows, sets the export state to epoch 1 with no open call, and calls `importExportFences` after the outbox rows are trimmed. The freeze raised the copied epoch. |
| `fix` | `deletion_metadata`, `item_id_counter`, `producer_fences` | Keep. | The copied values equal the values that a page copy merges, or are higher. |
| `fix` | `__fokosdb/*/sql_schema_version` | Keep. | The schema is the schema of the copied tables. |
| `items` | `items` | Delete the rows outside `interval`, then the rows inside it that `belongsToTarget` refuses. | Range deletes in storage order, below the start and from the end. For a hash child, one range delete for each terminal override routingHash. |

A range delete frees whole pages, because `items`, `pending_transactions`, and `item_stats` keep the storage order
`(routing_hash, hk, sk)`. Thus `databaseSize` falls as the trim runs. TODO: check D7.

**The write gate.** The target moves from `trimming` to `imported` in one transaction when all of these are true:

1. `cutOver` is true: `startImport` arrived, or the push answered `{ cutOver: true }`.
2. The `sharding` phase and the `fix` phase are done.
3. `startSize − databaseSize >= trimBeforeServeBytes`, or the `items` phase is done. The default of
   `trimBeforeServeBytes` is 64 MiB. TODO: measure.

The trim step checks the gate after each step. `startImport` checks it too. In the transaction that opens the gate,
the target writes `imported`. The acknowledgement follows as today.

Before cutover no write can arrive and nothing grows, so condition 3 measures the deletes only. The gate gives the
writes of the target `trimBeforeServeBytes` of room under the size rule of section 4.2.10, and it lets the trim reach
its rate before the writes start.

**The background trim.** From the gate, the `items` phase continues in `imported` and `active`. The target serves
reads and writes between the steps. When the `items` phase ends, the last step sets the trim cursor to null. Then the
target runs `PRAGMA optimize`, and the runtime signals `evaluateSplit`.

**The pace of the trim.** In `trimming`, the target must get to the write gate as soon as possible. Thus the trim has
priority over all other work of the target, and its steps are large:

| Setting | Default | Use |
| --- | --- | --- |
| `trimChunkBytes` | 64 MiB | The bytes that one step in `trimming` deletes, approximately. TODO: measure (D18). |
| `trimChunkMaxRows` | 500,000 | The most rows that one step in `trimming` deletes. It limits the CPU time of one step when the rows are small. TODO: measure (D18). |
| `trimYieldMs` | 2 ms | The delay between two steps in `trimming`. Requests that wait run in this time. |
| `trimStepRows` | 5,000 | The most rows that one step of the background trim deletes. TODO: measure (D17). |

The size of a chunk in `trimming`:

1. Adopt reads the copied `databaseSize` and the copied row count of `items` (the sum of the `item_stats` facts). The
   trim cursor holds their quotient, `avgRowBytes`.
2. Each step of the `items` phase asks the host for `min(trimChunkMaxRows, ceil(trimChunkBytes / avgRowBytes))` rows.
3. The host finds the boundary of the chunk with one read: the key at that offset in the foreign range, in storage
   order. Then it deletes the range up to the boundary with one `DELETE`. It answers the number of rows it deleted.
4. The runtime reads `databaseSize` before and after the step. It writes the new `avgRowBytes` from the freed bytes and
   the deleted rows, so that the next chunk is nearer to `trimChunkBytes`.

The `fix` phase uses the same budget of rows. Its tables are small, so it usually takes one or two steps.

With the defaults, `trimChunkBytes` equals `trimBeforeServeBytes`, so the first full chunk of the `items` phase opens
the write gate when cutover already occurred.

The order of one pass in `trimming`:

1. While `readyNotified` is false, the job starts the `forkReady` call. It does not wait for the answer yet.
2. It runs one trim step, and it checks the write gate in the same transaction.
3. It waits for the `forkReady` answer, and it applies it (section 4.2.8).
4. It answers `{ nextRunAt: now + trimYieldMs, inMemory: true }`.

The scheduler gets one change, the in-memory continuation:

```ts
export type FokosJob = {
	// ... as today ...
	/**
	 * `inMemory: true` asks for the next run from an in-memory timer of this isolate at `nextRunAt`. The alarm is the
	 * fallback only: the scheduler arms it at `nextRunAt + fallbackAlarmMs` for this job.
	 */
	runStep(): StepResult | Promise<StepResult>;
};
type StepResult = { nextRunAt: number | null; inMemory?: boolean };
```

- At the end of a pass, the scheduler arms the fast-path timer with the delay `nextRunAt − now` of the earliest
  in-memory continuation. Today the fast path has the fixed delay `fastPathDelayMs`, and it runs only for a deadline
  that is already due.
- For the alarm, the scheduler counts an in-memory continuation as `nextRunAt + fallbackAlarmMs`. Thus the alarm does
  not fire after each chunk while the isolate lives. When the isolate is evicted, the alarm starts the trim again
  after `fallbackAlarmMs`.
- A request that arrives during a step waits until the step commits. It runs in the yield, before the next step. A
  read in `trimming` waits at most one step. A write gets `partition_migrating` after the same wait.
- While the trim cursor is in `trimming`, no other job of the target can run: `canSweepLocally` is false, and the
  repartition steps do not run (section 4.2.7). Thus the trim gets each pass.

After the write gate, the pace goes down, because the target now serves writes. The background trim deletes at most
`trimStepRows` rows in a step, and it answers `{ nextRunAt: now + fastPathDelayMs, inMemory: true }`. The other jobs
of the target run in the same passes.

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
| `REPARTITION_HAS_STEP` (`sharding-store.ts`) | A `frozen` row is due by the rule of section 4.2.4. |
| `FokosLifecycle.activeRepartition.state` | Gets `frozen`. |
| `servePage`, `acceptAck`, `resolveCallerSlice` | `frozen` answers `repartition_not_cut_over`, as `planned` does. |

**The target in `trimming`.** A `trimming` target refuses writes as an importing target does, and it serves reads from
its own copy:

| Reader | Change |
| --- | --- |
| `RepartitionTarget.isImporting()` | True for `trimming`. Thus `whileMigrating: "throw"` throws `partition_migrating` (R11). |
| The request gate, `whileMigrating: "read_source"` | In `trimming`, the operation runs locally, not through the source (R10). The copy equals the frozen slice of the source, so a local read gives the answer that the source gives. |
| `target_import` job deadline (`runtime.ts`) | A deadline for `trimming` until `readyNotified` and `cutOver` are true. After that, the trim job runs with no deadline. |
| `FokosDBPartitionDO.canSweepLocally` | False for `trimming`. True for `imported` and `active`, also while the background trim runs. |
| `FokosDBMaterializationDO` sweep gate | The same change. |
| `derivedMigrationStatus` (`do-partition.ts`) | `trimming` maps to `migration_migrating`. Today its default branch maps an unknown state to `migration_completed`. |
| `FokosLifecycle.import.state`, `FokosStatusPage.importState` | The public type gets `trimming`. |
| `awaitingData` (`client.ts`) and `isAwaitingData` (`runtime.ts`) | No change. A target in `trimming` has an identity, so the fallback of `awaiting_data` does not apply. |

M1 also replaces each list of states in these readers with one function, so that a later state cannot fall into a
default branch.

**Foreign rows while the target serves (R12).** From adopt until the background trim ends, the storage of the target
holds foreign rows of `items`. Before the write gate, it also holds foreign rows of the other tables. Each reader of
the target must not see them:

| Reader | Why it does not see a foreign row |
| --- | --- |
| A point operation (get, put, update, delete, condition, transaction part) | The runtime resolves the key first. A key outside the storage interval is `out_of_range` (`#resolvePosition`). A key of a terminal override routingHash is remote. Only an owned key runs locally. |
| `apiScanItems` | The runtime gives a local visit only a part of `ownedStorageInterval()` with no promoted routingHash in it. The scan SQL reads only the visit interval. |
| `apiQueryItems` | It routes by its hash key, as a point operation does. |
| The TTL sweep, the stale-transaction sweep, the export claims | Each one filters rows by `ownerCheck()`. Before the write gate, `canSweepLocally` is false. |
| The export of the outbox | The `fix` phase deletes the foreign outbox rows before the write gate. Export starts only after it. |
| Read transactions and their second read | They read the rows and the locks of their own keys only. |
| `item_stats` | The `fix` phase deletes the foreign buckets before the write gate. A write after the gate changes only the buckets of owned keys. |
| `evaluateSplit`, the promotion candidates, `computeRangeBoundaries` | The runtime does not signal `evaluateSplit` while the trim cursor is not null. `databaseSize` still counts the foreign rows, so a split decision on it is wrong. The last trim step signals it (section 4.2.9). |
| The size rule of a write (`sizeRefusal`) | While the trim cursor is not null, the limit is `max(maxSizeMb × ADMISSION_MARGIN, startSize)`. Thus the target does not refuse writes for foreign rows, and it cannot grow past the size of the copy. |
| A repartition of the target (a split, a promotion, or an admin request) | The runtime does not plan one while the trim cursor is not null. An admin request gets the answer of a partition with an active repartition. |
| The status page | It reports `databaseSize` and the trim cursor. An operator can see that the size includes foreign rows. |

`FokosLifecycle.import` gets the field `trim: null | { startSize: number }`, so that the host can apply the size rule.
The host does not read the trim cursor itself.

#### 4.2.11 The target state machine and the import record

```text
init --> awaiting_data --(after cutover) pull, non-final page--> importing --final page--> imported --> active
              |                                                                               ^
              +--fork: schedule the restore, restart                                          |
                    |                                                                         |
                    +--restore landed: adopt --> trimming --write gate------------------------+
                    |                              push forkReady; startImport sets cutOver
                    |
                    +--restore did not land: attempts + 1 ; after forkMaxAttempts: copy = pages

imported, active: the background trim runs while the trim cursor is not null.
```

`trimming` is a new value of `FokosImportState`. In `IMPORT_ORDER`, it sits after `importing` and before `imported`.
Adopt writes a new record over the copied one, so the order check of `#putImport` does not apply to that write.

`startImport` on a `trimming` target writes `cutOver: true`, and it opens the write gate when the other two conditions
are true. For any other target, `startImport` keeps its meaning of today, and it also sets `copy: "pages"`.

A `trimming` target must not move to `imported` before cutover. Before cutover the source still owns the slice.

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
	/** The page cursor. Null for a snapshot copy. */
	cursor: FokosMigrationCursor | null;
	/** The trim cursor. Non-null from adopt until the background trim ends. */
	trim: { phase: "sharding" | "fix" | "items"; inner: unknown; startSize: number } | null;
	/** The last fork attempt, in the storage that the restore replaces. */
	fork: { id: string; attempts: number; scheduledAt: number } | null;
	/** True when the target knows that the source cut over. */
	cutOver: boolean;
	/** True when the source answered `forkReady`. */
	readyNotified: boolean;
	attempts: number;
	nextAttemptAt: number;
	updatedAt: number;
};
```

A reader of schema 2 reads `copy: "pages"`, `trim: null`, `fork: null`, `cutOver: false`, and `readyNotified: false`.
The `init` action gets the field `copy`, which sets the field of the record.

#### 4.2.12 Failure cases

| Case | What happens |
| --- | --- |
| The capability check is false at the freeze. | The plan becomes `pages`, and the source cuts over with no freeze. |
| `snapshot()` throws `unsupported` in `frozen`. | The plan becomes `pages`, and the source cuts over. The freeze cost one step. |
| `snapshot()` throws another error. | The step retries with backoff, until `freezeDeadline`. |
| The `fork` action is unknown on the target. | The target runs an older release. The source treats it as `pages`. R17 makes this case a defect of the deploy. |
| `onNextSessionRestore()` throws `unsupported`. | The target writes `copy: "pages"` and answers `pages`. |
| `onNextSessionRestore()` throws another error. | The target restarts. The next start shows whether the restore landed. |
| The target crashes after it schedules the restore and before it aborts. | Each next start applies the restore. The result is the same as the abort. |
| The wake call is lost, or the start stops when the call times out. | No push arrives. At the fork deadline, the source sends a status call. It starts the target, and the restore lands. |
| The restore never lands. | The constructor counts the attempt. The status call answers `not_landed`, and the source schedules again. After `forkMaxAttempts`, the target answers `pages`. When a restore can land at a later start than the next one, a target on the page copy can lose its writes. Check D14 must show that this cannot occur. |
| The push is lost, or the source is busy. | The target retries the push. At the fork deadline, the status call of the source answers `forked`. |
| The source crashes during the fork step. | A target with a schedule in flight stays in `none` on the source. Its push still arrives and sets `forked`. Otherwise the next step schedules again with a new snapshot. |
| Two schedule calls arrive at one instance. | The second schedule replaces the first (D6). Both snapshots are correct. |
| `freezeDeadline` passes with restores in flight. | The source sends final status calls only. Each one starts its target, and a scheduled restore lands. A target with a landed restore answers `forked`. A target with no landed restore answers `pages`. The source cuts over when each target has `forked` or `pages`. |
| The source gets `forkReady` for a target in `pages`. | D14 makes this case impossible. The source logs an error. The copy of the target is still correct: it is a snapshot of the frozen source. The target imports nothing and opens its write gate after `startImport`. |
| A target does not answer until `freezeHardMaxMs`. | The source cuts over. Requests to that target wait until its restore lands, or the target imports by pages. A late push gets `{ cutOver: true }`. The source logs an error. |
| Adopt fails a check. | `#initError` stands, and the target answers `partition_init_failed`. The source cuts over at `freezeHardMaxMs`. An operator investigates. |
| A trim step fails. | The transaction rolls back, and the step retries with `importRetryBaseMs` backoff. |
| A chunk in `trimming` exceeds the CPU limit, and the runtime resets the DO. | The chunk rolls back. Before each chunk, the job writes its row count as `trim.pendingChunkRows` in a small transaction of its own, and the chunk transaction clears it. When the next pass finds the field set, the last chunk did not commit, and the job halves the row count before it tries again. |
| The background trim is slower than the writes. | The size rule of section 4.2.10 refuses a write that grows the target past `startSize`. The target does not split until the trim ends. The runtime logs a warning when the trim cursor is older than `trimWarnMs` (default 1 h). |
| A write reaches a `trimming` target. | It fails with `partition_migrating`, and the client retries, as for an importing target. |
| A request reaches a `trimming` target before cutover. | It comes from a wrong route. A write fails with `partition_migrating`. A read runs locally and gives the answer of the frozen source. |
| `prepareDestroy` during the freeze or the trim. | The destroy fence stops the fork step and the trim job. The traversal can visit the range roots of copied promotions that the trim has not deleted yet. The traversal removes duplicates by `doName`, so a second visit has no effect. |
| A rollback to a release before M1 while a source is `frozen` or a target is `trimming`. | M1 is the reader release, and no source freezes before M2. A rollback from M2 to M1 keeps all readers. |

#### 4.2.13 Releases, versions, and stored formats

[The wire protocol RFC](2026-12-09-wire-protocol-version.md) needs "the reader first". This change has these new
formats:

- the `fork` and `forkReady` actions;
- the `frozen` value of the repartition state, in SQL and in the status answers;
- the `fork_state` column of `fokos_repartition_targets`;
- the `trimming` value of the import state, in storage and in the status answers;
- import record schema 3, and the plan head fields `planned.copy`, `planned.freezeDeadline`, and `queue.copy`.

M1 adds all the readers and never sends or stores the new formats. M2 sends them. M2 must not ship before each DO runs
M1 (R17). When the protocol level of that RFC exists, M1 and M2 each raise it by one.

A fork also copies storage between releases. The source can run release X and the target release Y. The stored-format
rule of the wire protocol RFC already covers this: Y reads the storage of X when the two releases are next to each
other. The constructor of Y runs its SQL migrations on the copied tables before adopt.

The meaning of the hook `onRepartitionCutover` does not change (R2). The new hook `onRepartitionFreeze` is optional. A
host without it gets no call at the freeze.

#### 4.2.14 Testing

The tests use the fake of the local snapshots RFC (R18). The partition table of a snapshot test uses the namespace of
`SnapshotPartitionDO`. The normal `FokosDBPartitionDO` of the suites has the flag and the throwing methods, so each
existing suite also tests the fallback to pages.

The new tests:

- The choice of section 4.2.2, as a unit test of the rule.
- A hash split, a range split, and a key promotion by snapshot: the target state after the background trim equals the
  state after a page copy of the same source, by the definition of section 4.2.1.
- The meaning of cutover: for a page plan and for a snapshot plan, `onRepartitionCutover` runs in the transaction that
  sets `cutover`, and `routerRole()` is true from that transaction.
- The ready push: the source cuts over after the last push, with no status call. A lost push ends with the status call
  at the fork deadline.
- The write gate: before cutover, before the end of `fix`, and before `trimBeforeServeBytes`, a write fails with
  `partition_migrating`. A read of the slice succeeds at each instant of the split, on the source or on the target.
- The background trim: with foreign rows left, a scan, a query, a TTL sweep, a stale-transaction sweep, and an export
  claim see no foreign row; the size rule uses `startSize`; no split starts; the last step signals `evaluateSplit`.
- The split of a hash child that inherited terminal overrides, with a promotion in `completed` whose rows are still on
  the source.
- A source that splits while its own import is `imported`.
- The source in `frozen`: reads succeed locally, writes, commits and cancels fail with `partition_migrating`, the TTL
  and stale-transaction sweeps and the export claims skip the slice, and a local operation that planned before the
  freeze plans again.
- A key promotion in `frozen`: the other keys of the source take writes.
- Every row of section 4.2.12, with the fake: `snapshot()` throws, the restore never lands, two schedules, a crash
  between the schedule and the abort, a lost wake call, a lost push, adopt with a corrupt marker, `freezeDeadline` with
  a restore in flight, `freezeHardMaxMs` with a late push, a destroy during the freeze and during the trim.
- `canSweepLocally` and `derivedMigrationStatus` in `trimming`.
- The pace of the trim: in `trimming`, the next step starts from the in-memory timer after `trimYieldMs`, and the alarm
  stays at `fallbackAlarmMs` after it. A read that arrives during a step runs before the next step. When the isolate
  is evicted, the alarm continues the trim. A chunk that did not commit halves the next chunk.
- A mixed split: some targets by snapshot, some by pages after the deadline.
- A size test with the fake for 100 MiB and 1 GiB, as `snapshot-sizes.test.ts` does.

When the DST simulator exists, it must inject these faults: a restore that lands late, a restore that never lands, a
second schedule, a lost push, a restart between each pair of steps, and a deadline that passes while a restore lands.

The P model of the transactions does not model repartitions. The snapshot copy moves the locks as the page copy moves
them, so the model does not change.

#### 4.2.15 Performance and cost

For a split of a source of size S into N targets of share `s = 1 / N`:

| Cost | Page copy | Snapshot copy |
| --- | --- | --- |
| Bytes over the network | S | N × S (each restore downloads and uploads S) |
| Rows written | the rows of S | (N − 1) × the rows of S, as trim deletes |
| Rows read on the source | the rows of S, in page scans | none |
| Source CPU | page builds and serialization | one `snapshot()` call for each fork step |
| Peak storage of each target | s × S | S, until the background trim ends |
| Writes to the slice fail | from cutover to `imported`: the page count × the page time | from the freeze to the write gate: the restore time + the adopt + one push + the trim of `trimBeforeServeBytes` |
| Reads of the slice | through the source, one more hop, from cutover to `imported` | local on the source until cutover, then local on the target |
| Load on the target after the gate | none | the background trim steps, beside the traffic |

TODO: M0 measures the page time, the trim rate in rows a second, the trim rate beside traffic, and the restore time
for 100 MB, 1 GB and 5 GB. M3 sets `snapshotMinShare`, `snapshotMinPages`, `freezeMaxMs`, `freezeHardMaxMs`,
`forkReadyTimeoutMs`, and `trimBeforeServeBytes` from these values.

With N targets, the shard group stores `(N + 1) × S` until the trims end. Cloudflare bills storage by the daily peak.
Thus a split by snapshot costs up to one day of `N × S` storage more.

### 4.3 Open questions

1. **How long does a snapshot handle stay valid?** The source takes a new one at each step, so the answer matters only
   when it is shorter than one step. Check D4.
2. **Can one snapshot restore into many DOs?** The fake allows it. Check D4.
3. **Can the target wake itself after the schedule?** An alarm that the target writes before the schedule is in the
   old storage. When the platform fires it, the start applies the restore, and the source needs no wake call. Check
   D16. M2 keeps the wake call in all cases, because it costs one request.
4. **What do the coordinators see during a long freeze?** A transaction that prepared on the slice before the freeze
   cannot commit until the write gate of the target opens. The page copy has the same wait from cutover. The bounded
   preparing hold of the coordinator must cover `freezeMaxMs` plus the restore time plus the trim of
   `trimBeforeServeBytes`. TODO: check against [the bounded preparing hold RFC](2026-09-09-bounded-preparing-hold.md).
5. **Is 64 MiB the right `trimBeforeServeBytes` and `trimChunkBytes`?** It sets the time with no writes after cutover,
   the room for writes under the size rule, and the longest wait of a read in `trimming`. M0 measures the time of one
   chunk (D18), and M3 sets the values.

## 5. Alternative options

| Option | Result | Decision |
| --- | --- | --- |
| Fork after cutover, with the source state machine of today. | Routing points at a target while its restore lands. D1 shows that each request then waits in a queue and fails with a timeout or an overloaded error, which a caller must not retry. Reads of the slice fail for 20 to 65 s. The page copy keeps them available through the source. | Rejected, 2026-12-09. |
| Replace the page copy with the snapshot copy. | The API is experimental, needs a flag for each account, and throws in local workerd. | Rejected. FokosDB keeps both (section 1.1). |
| Take the snapshot with no freeze, then pull the changes since the snapshot. | Writes stay available during the restore. The source has no change log: `deletion_metadata` holds one value for the whole partition, so a delete leaves no trace of its key. | Rejected for now. It needs a tombstone log. |
| After cutover, let the source serve the reads of a target whose restore can land, in place of a forward. | It helps only the requests that go through the source. A client that learned the route of a target sends to the target and waits. | Rejected. The freeze keeps every route off the target. |
| Restore into a scratch DO, then move it to the target. | The DO name is the address of the data, and storage cannot move between DOs except by another restore. | Rejected. |
| Put the whole identity in `kvData`. | A range identity can exceed 3,072 bytes. | Rejected. Adopt derives the identity from the copy (section 4.2.6). |
| Answer the `fork` call, then abort in a later task. | Another request can run in the doomed instance between the answer and the abort, and its writes go to storage that the restore discards. R5 forbids that window. | Rejected. The target aborts at once, and it pushes `forkReady` after adopt. |
| The source polls each target until its trim ends. | Each poll waits in the restore queue of the target, and the source holds a call for each target for up to 65 s. A poll after the restore only learns what the target already knows. | Rejected, 2026-12-10. The target pushes `forkReady` (R20). The source sends one wake call, and one status call only at the fork deadline. |
| Trim all the foreign rows before cutover. | The copy is correct, but the writes of the slice fail for the whole trim, and the trim time grows with the source. | Rejected, 2026-12-10. The target trims `trimBeforeServeBytes` before writes, and the rest in the background. |
| Take writes at once after cutover, with no write gate. | The time with no writes is shorter. The target starts with no room under the size rule, and the trim starts at full traffic. | Rejected, 2026-12-10. The write gate waits for `trimBeforeServeBytes`. |
| Run `onRepartitionCutover` at the freeze for a snapshot plan. | The hook and the state `cutover` then mean different things for the two plans. | Rejected, 2026-12-10. `cutover` keeps its meaning (R2), and the freeze has its own hook. |
| Keep the foreign rows and ignore them. | Each target stores S for ever, `databaseSize` stops matching the slice, and the target can never split by size. | Rejected. The background trim deletes them. Section 4.2.10 covers the time until it ends. |
| Decide the copy method on the target only. | The target cannot take a snapshot of its source. | Rejected. The source decides, and each target can fall back. |
| Store the copy method in a new SQL column. | It needs a migration of `fokos_repartitions`. The plan head is the place for values of one repartition. | Rejected. `planned.copy` in the plan head. The `fork_state` column is progress of one target, so it goes in the target row. |

## 6. Frequently asked questions

**Why does the target still need `init` before the freeze?** The source state machine needs every target
`initialized` before the freeze, as before cutover. The `init` action also gives the target the import record that the
`fork` action checks. When the target falls back to pages, it has its identity already.

**Why does adopt derive the identity instead of keeping the identity of `init`?** The restore replaces all the storage,
the identity of `init` included. `targetInitRequest` gives the same identity from the same inputs, because the copy
holds the plan head and the target row of the source.

**Why does the source still send a wake call?** After the schedule, the target aborts, and nothing starts it again:
the restore deletes its alarm, and no route points at it. The wake call is one request for each schedule. The source
ignores its answer. The push of the target is the answer.

**Why can a `trimming` target serve reads before its trim ends?** The source was frozen when it took the snapshot, so
the copy of each owned key is final at adopt. Each read of the target sees only its owned keys (section 4.2.10). The
foreign rows cost storage and time, not correctness.

**Why does a `trimming` target refuse writes?** Before cutover, the source owns the slice. After cutover, the write
gate waits for the `fix` phase, which makes the stats, the locks, and the export state equal to a page copy, and for
`trimBeforeServeBytes`, which gives the writes room under the size rule.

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
| D15 | When the caller of a request stops waiting while a restore lands, does the start of the DO continue? | TODO |
| D16 | Does an alarm that a DO writes before `onNextSessionRestore()` fire after the abort, and start the DO? | TODO |
| D17 | The trim rate of a target that serves traffic, and the effect of the trim on the latency of that traffic. | TODO |
| D18 | The wall time and the CPU time of one `transactionSync` that deletes 64 MiB of `items`, at 100 B and 1 KB rows. Does a limit apply to the size of one transaction? The CPU limit of one invocation is 30 s by default ([Durable Objects limits](https://developers.cloudflare.com/durable-objects/platform/limits/)). | TODO |
