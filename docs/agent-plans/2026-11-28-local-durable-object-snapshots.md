# RFC — Local simulation of the Durable Object snapshot API

**State:** Implemented
**Date:** 2026-11-28
**Author:** Lambros Petrou

**Status:** Built: a test-only fake under `packages/fokosdb/test/snapshot/`. No production code uses the snapshot API
yet. The DST simulator is not built, thus section 4.2.9 is not in use yet. Appendix B lists the work that other specs
own. The code paths in this document are relative to `packages/fokosdb/`.

## Table of contents

- [1. Overview and context](#1-overview-and-context)
  - [1.1 Platform facts](#11-platform-facts)
- [2. Goals and requirements](#2-goals-and-requirements)
- [3. Milestones](#3-milestones)
- [4. Proposed solution](#4-proposed-solution)
  - [4.1 High-level overview](#41-high-level-overview)
  - [4.2 Technical details](#42-technical-details)
- [5. Alternative options](#5-alternative-options)
- [6. Frequently asked questions](#6-frequently-asked-questions)
- [7. References](#7-references)
- [Appendix A. Measurements](#appendix-a-measurements)
- [Appendix B. Future work](#appendix-b-future-work)

## 1. Overview and context

Two planned features use the Durable Object snapshot API:

- **Split and promotion by snapshot.** A child of a split starts from a snapshot of its parent at the latest storage
  position. This replaces the page-by-page import of the repartition flow
  ([the repartition RFC](2026-09-17-unified-repartition-flow.md)).
- **Backup and restore** ([the backup RFC](../ideas/2026-11-17-consistent-backup-and-restore.md)).

The API does not operate in local development. The test suites and the deterministic simulation testing
([the DST RFC](2026-11-16-protocol-aware-deterministic-simulation-testing.md)) run locally. Thus the tests need a local
simulation of the API. The production code must call the same API locally and on Cloudflare, with no second code path.

This RFC specifies the simulation for the repartition step first. Backup and restore use the same mechanism.

### 1.1 Platform facts

Each fact comes from workerd 1.20261123.1 (the version of the lockfile) under `@cloudflare/vitest-plugin`: from its
source code, or from a scratch test.

| Fact | Source |
| --- | --- |
| `ctx.storage.snapshot({ bookmark? })` returns an opaque `DurableObjectSnapshot`. It can travel only over RPC: "DurableObjectSnapshots cannot be cloned or stored". | `src/workerd/api/snapshot.h` |
| `ctx.storage.onNextSessionRestore(snapshotOrBookmark, { kvData? })` schedules a restore for the next start. It returns an undo bookmark. The caller must restart the DO. | `src/workerd/api/actor-state.h` |
| `kvData` holds at most 20 keys and 3,072 bytes of keys and V8-serialized values. The restore writes it before the constructor runs. It works only with a snapshot target. | `actor-state.c++` |
| The compatibility flag `durable_object_snapshots` (or `experimental`) shows both methods. A facet cannot call them. | `compatibility-date.capnp`, `actor-state.c++` |
| With the flag, both methods exist locally, and both throw. `snapshot()` throws "This Durable Object's storage back-end does not implement snapshots". A restore from a bookmark throws "... does not implement point-in-time recovery". | Scratch test |
| The local back-end `ActorSqlite` does not override `captureBookmarkSnapshot` or `onNextSessionRestore`. | `src/workerd/io/actor-cache.h`, `actor-sqlite.c++` |
| `Object.defineProperty(ctx.storage, "snapshot", ...)` on the real storage object works. The DO code then calls the replacement. | Scratch test |
| `super()` of a DO class refuses a `Proxy` of `ctx`. | The DST RFC, section 4.2.2 |
| SQL cannot read the KV table `_cf_KV` (`SQLITE_AUTH`). | Scratch test |
| SQL can read and write `sqlite_sequence`. | Scratch test |
| SQL gives an INTEGER to JavaScript as a number, and workerd binds each JavaScript number as a REAL. An INTEGER in a column with no type thus comes back as a REAL, and an INTEGER above 2^53 changes its value. | Scratch test |
| A split of a string inside a surrogate pair gives two halves that SQLite stores as U+FFFD. | Scratch test |
| Inside workerd, `node:fs` writes to `/tmp` work. A later call of the same DO reads the file. Another DO does not find it, and the file is not on the disk of the host. A write outside `/tmp` fails. | Scratch test |
| Miniflare accepts a Node function as a service binding. A DO can call it with `fetch`, also with a body of 5 MB. | Scratch test |
| A row of DO SQLite holds at most 2 MB. | [Durable Objects limits](https://developers.cloudflare.com/durable-objects/platform/limits/) |
| V8 limits a string to about 512 M UTF-16 units. | V8 `String::kMaxLength` |

## 2. Goals and requirements

- G1. The production code calls `ctx.storage.snapshot()` and `ctx.storage.onNextSessionRestore()` locally, as on
  Cloudflare. `src/` gets no flag and no branch.
- G2. A restore replaces all the storage of the target DO before its constructor runs.
- G3. A snapshot handle travels over RPC from the source DO to the target DO.
- G4. The simulation operates for DOs of 1 MiB, 100 MiB and 1 GiB.
- G5. `kvData` writes its keys after the restore, and it replaces a copied key with the same name.
- G6. The DST simulator controls when a restore lands.

Requirements:

- R1. The fake must live in `test/` only. Production code must get no test hook.
- R2. A copy must keep every user table, index, trigger and view, every row with its rowid and with the storage class
  and the exact value of each cell, the `sqlite_sequence` rows, and every KV key.
- R3. The fake must refuse a value that it cannot keep. It must not change a value without an error.
- R4. A restore must apply in one `transactionSync`, before `super(ctx, env)` of the test class.
- R5. The fake must apply the `kvData` limits of workerd.
- R6. A restore must delete the alarm of the target DO.

## 3. Milestones

| Milestone | Delivers | State |
| --- | --- | --- |
| M1 | The fake, the three backends, cleanup, and the tests of section 4.2.1. | Done |

## 4. Proposed solution

### 4.1 High-level overview

A test DO class calls `installFakeSnapshots(ctx)` before `super(ctx, env)`. The fake reads its bindings from the `env` of
`cloudflare:workers`. The function does two things:

1. It applies the restore that this DO scheduled, if any. Thus the production constructor sees only the restored
   storage.
2. It replaces `snapshot` and `onNextSessionRestore` on the real `ctx.storage` with `Object.defineProperty`.

`snapshot()` copies the storage of the DO into a backend, and it returns a plain handle that travels over RPC.
`onNextSessionRestore()` reads the copy into memory and keeps it for the next start of the DO. The test, or the DST
simulator, then restarts the DO with `ctx.abort()`.

```text
source DO                         target DO (SnapshotPartitionDO)
─────────                         ───────────────────────────────
ctx.storage.snapshot()
  copy of every user table and
  every KV key -> backend
  handle { fakeSnapshotId, backend }
        ── handle over RPC ──────►  ctx.storage.onNextSessionRestore(handle, { kvData })
                                      check the kvData limits
                                      read the copy from the backend into memory
                                      return the undo bookmark
                                    ctx.abort()        (the caller restarts the DO)
                                    next start: installFakeSnapshots, before super()
                                      one transactionSync: drop all, write the copy, write kvData
                                      delete the alarm
                                    super(ctx, env)    (the production constructor)
```

The copy goes to one of three backends:

| Backend | Where a copy lives | Use |
| --- | --- | --- |
| `memory` | Module state of the test isolate | The default of `pnpm test` and of DST runs. |
| `host` | A directory on the disk of the host, through a Node service binding | Investigation, for example after a DST failure. |
| `do` | `SnapshotStoreDO`, a test DO with SQLite | A run without the vitest Node process, for example under `wrangler dev` (not tested). |

### 4.2 Technical details

#### 4.2.1 The files

| File | Contents |
| --- | --- |
| `test/snapshot/fake-snapshots.ts` | `installFakeSnapshots`, the copy and the restore, the text form, the three backends, `setFakeSnapshotBackend` and `clearFakeSnapshots`. |
| `test/snapshot/snapshot-partition-do.ts` | `SnapshotPartitionDO`: a `FokosDBPartitionDO` with the fake, and the test controls `debugSnapshot`, `debugRestoreFrom` and `debugRestart`. |
| `test/snapshot/snapshot-store-do.ts` | `SnapshotStoreDO`: the `do` backend. |
| `test/snapshot/snapshot-host.ts` | The `host` backend. It runs in the Node process of vitest. |
| `test/snapshot/cleanup-setup.ts` | A setup file that calls `clearFakeSnapshots()` after each test file. |
| `test/snapshot/helpers.ts` | The stub, restart and table helpers of the two test files. |
| `test/snapshot/fake-snapshots.test.ts` | The text form, each backend, the copy fidelity, the restore into a DO with data, cleanup, and the `kvData` limits. |
| `test/snapshot/snapshot-sizes.test.ts` | Partitions of 1 MiB, 100 MiB and 1 GiB in each backend, and the `kvData` overwrite of the identity. |

`wrangler.jsonc` adds the flag `durable_object_snapshots` and the bindings `SNAPSHOT_PARTITION_DO` and
`SNAPSHOT_STORE_DO`. `vitest.config.ts` adds the service binding `FOKOS_SNAPSHOT_HOST`. With the flag, the generated
types show the real API.

#### 4.2.2 The copy

- The schema comes from `sqlite_master`, without the `_cf_` objects of workerd and the `sqlite_` objects of SQLite.
- The KV keys come from `ctx.storage.kv.list()`, because SQL cannot read `_cf_KV`.
- Each cell with the storage class INTEGER is read as text and kept as a `bigint`. The restore binds it as text and
  inserts it with `CAST(? AS INTEGER)`. This keeps the storage class and the exact value (R2).
- A rowid table also gives its rowid as the column `_rowid_`, and the restore inserts it. A `WITHOUT ROWID` table has no
  rowid. `SELECT *` alone does not give the rowid, so the restore would number the rows again.
- The rows of `sqlite_sequence` are copied. Thus an AUTOINCREMENT table does not issue an ID of a deleted row again.
- The copy starts one microtask after the call, so it includes the writes of the synchronous block of the caller.

#### 4.2.3 The restore

In one `transactionSync`, the restore:

1. Drops every user table and view. A `DROP TABLE` also drops the indexes and the triggers of the table.
2. Deletes every KV key.
3. Creates the tables, inserts the rows, writes `sqlite_sequence`, and then creates the indexes, triggers and views. A
   trigger must not operate on the copied rows.
4. Writes the copied KV keys, and then `kvData`. Thus `kvData` replaces a copied key with the same name.

After the transaction, it deletes the alarm.

#### 4.2.4 The text form

The `do` and `host` backends keep a copy as text: a sequence of JSON pages of at most 1 M UTF-16 units, or one row when
the row alone is larger. Page 0 holds the schema, the sequences, the KV keys and the columns of each table. Each later
page holds rows of one table.

Tags keep the values that JSON cannot hold: `ArrayBuffer`, typed arrays and views (only the bytes of the view), `Map`,
`Set`, `Date` (also an invalid date), `bigint`, `undefined`, `NaN`, ±`Infinity` and `-0`. A plain object with a key that
starts with `$` is wrapped, so that no plain object reads as a tag. A value of another class throws (R3), also a subclass
of a typed array.

`SnapshotStoreDO` keeps the UTF-8 bytes of a page in parts of 1 MiB, because one row holds at most 2 MB. It splits
bytes and not the string, because a split of the string can cut a surrogate pair.

A writer writes the pages first and the number of pages last. A reader finds a copy only when the number exists, thus
it never reads a part of a copy.

#### 4.2.5 The settings

| Variable | Effect |
| --- | --- |
| `FOKOS_SNAPSHOT_BACKEND=memory\|do\|host` | The default backend of a run. `vitest.config.ts` gives it to the Workers as a binding, and the fake reads it when it takes a snapshot. A config without the binding, for example the workerd benchmarks, uses `memory`. `setFakeSnapshotBackend()` changes it in a test. The handle records its backend. |
| `FOKOS_SNAPSHOT_DIR=<path>` | The directory of the `host` backend. The default is `<os.tmpdir()>/fokosdb-snapshots`. |
| `FOKOS_KEEP_SNAPSHOTS=1` | Cleanup renames each copy of the `host` backend to `<id>.kept/` in place of a delete. The code cannot read a kept copy. |
| `FOKOS_SNAPSHOT_SIZES=all` | `snapshot-sizes.test.ts` runs each size in each backend. Without it, it runs 1 MiB in each backend and 100 MiB in `memory`. |

#### 4.2.6 Cleanup

`clearFakeSnapshots()` deletes every copy that the module made, in every backend. `cleanup-setup.ts` calls it after each
test file. A DST run can call it between iterations. A restore that is already scheduled keeps its copy.

A copy is not deleted after its first restore, because a split gives one snapshot to several children.

#### 4.2.7 The `kvData` overwrite

A copy holds the identity of the source (`__fokos/identity`), its repartition rows and its import state. A child must
not keep them. `snapshot-sizes.test.ts` shows the first part of the fix:

- `kvData` gives the copy the identity of the target, and it replaces the copied identity.
- With the new identity, the copy serves the items of the source under its own name. It refuses the context of the
  source with `partition_context_mismatch`.
- Without the overwrite, the copy refuses the context of its own name.

The spec of split by snapshot must also specify how the child removes the copied `fokos_` rows and the rows outside its
slice (Appendix B). This is the repartition form of R9 of the backup RFC.

#### 4.2.8 Where the fake differs from production

| Difference | Effect | What to do |
| --- | --- | --- |
| The copy starts one microtask after the call. Production includes the writes of the current atomic batch. | The documentation does not give the exact position. | DST can select the position, so that the code does not depend on it. |
| No `snapshot({ bookmark })`, and no restore from a bookmark. | Backup needs both. Repartition does not. | Add them with a fake `getCurrentBookmark()` that keeps a copy for each bookmark. |
| The handle is a plain object, so code can store it. | Code that stores a handle passes locally and fails on Cloudflare. | Refuse a handle that was read from storage, or use an `RpcTarget`. |
| The `kvData` byte count uses JSON. workerd uses V8 serialization. | A value near 3 KB can pass locally and fail on Cloudflare. | Keep a margin. |
| A restore lands at the next start. Production takes about 20 s at p90 and up to 65 s at p99 (the backup RFC, section 1.3). | Timing defects stay hidden. | DST holds the restart. A normal test can wait before the restart. |
| A copy lives until `clearFakeSnapshots()`. | A handle that the code uses too late still works locally. | Accept. The fake cannot see when the last holder of a handle ends. |
| A scheduled restore holds its copy in memory until the restart. | A 1 GiB restore needs about 1 GiB of memory in the isolate. | Accept. R4 needs a synchronous restore. |
| The fake does not copy alarms, and it deletes the alarm of the target. | This is the production behavior that the backup RFC states. | The deployed check of Appendix B confirms it. |

#### 4.2.9 Use in DST

- The restart step of the simulator (`__dstRestart()`, which calls `ctx.abort()`) also lands a scheduled restore. Thus
  the simulator decides when a restore lands (G6).
- The fake makes these faults simple: `snapshot()` throws, a restore is scheduled and the DO never restarts, a second
  `onNextSessionRestore` replaces the first, and a restart occurs between the schedule and the next step of the flow.
- The calls of the `do` and `host` backends go outside the gates of the simulator. They model the platform, not
  FokosDB, so the simulator must not schedule them.
- The DST rule "the tests do not read SQLite tables" stays true. The fake reads SQLite, but it is part of the platform
  model, not a checker.

## 5. Alternative options

| Option | Result | Decision |
| --- | --- | --- |
| Use the real API locally with the flag. | The methods exist, but they throw. | Rejected. The flag stays for the types. |
| Give the DO a `Proxy` of `ctx` with the fake methods. | `super()` refuses a `Proxy` of `ctx`. | Rejected. |
| Read the KV keys through SQL. | `SQLITE_AUTH` on `_cf_KV`. | Rejected. |
| Keep the copies in `/tmp` with `node:fs` inside workerd. | Each DO has its own `/tmp`, in the memory of workerd. The target DO cannot read the copy of the source. | Rejected. |
| Keep one JSON string for each copy. | A 1 GiB copy is about 1.4 G characters, above the V8 limit. | Rejected. The text form uses pages. |
| Read the default backend from a build-time `define` constant. | `test/worker-entry.ts` imports the fake. The workerd benchmark config defines no constant, so each benchmark fails at import with a `ReferenceError`. | Rejected. The default comes from a binding. |
| Copy the cells as JavaScript numbers. | An INTEGER becomes a REAL, and an INTEGER above 2^53 changes. | Rejected. An INTEGER travels as text. |
| Split a page of `SnapshotStoreDO` as a string. | An emoji at the split becomes two U+FFFD. | Rejected. The store splits UTF-8 bytes. |
| Apply the restore asynchronously in the constructor, with `blockConcurrencyWhile`. | The production constructor reads the storage synchronously, so it would see the old storage. | Rejected (R4). |
| Delete a copy after its first restore. | The second child of a split fails, with an error that only the fake has. | Rejected. |
| Copy the SQLite file of the DO on the disk of the host. | The DO must be stopped, the paths belong to Miniflare, and vitest isolates the storage of each test file. | Not tried. |
| Implement the snapshot API in a patched workerd. | We would have to build and keep our own workerd. | Not tried. It is a possible contribution to workerd. |
| Keep the page-by-page import locally, and use snapshots on Cloudflare. | It is a second code path. | Rejected (G1). |
| A storage seam in the runtime (`FokosBackupStorage` of the backup RFC). | A unit test can run the flow without a DO. | Compatible. The backup work adds it (Appendix B), and this fake is its implementation for the DO tests. |

## 6. Frequently asked questions

**Why three backends?** `memory` is the fastest. `host` keeps files that a person can read after a run. `do` needs no
Node process. Each handle records its backend, so a test can mix them.

**Why is the restore not applied when `onNextSessionRestore` returns?** Production applies it at the next start, and
the code under test must restart the DO. The fake keeps that rule, so the code cannot depend on an earlier restore.

## 7. References

- [The repartition RFC](2026-09-17-unified-repartition-flow.md)
- [The DST RFC](2026-11-16-protocol-aware-deterministic-simulation-testing.md)
- [The backup RFC](../ideas/2026-11-17-consistent-backup-and-restore.md)
- [workerd `actor-state.h`](https://github.com/cloudflare/workerd/blob/v1.20261123.1/src/workerd/api/actor-state.h)
- [workerd `snapshot.h`](https://github.com/cloudflare/workerd/blob/v1.20261123.1/src/workerd/api/snapshot.h)
- [workerd `actor-cache.h`](https://github.com/cloudflare/workerd/blob/v1.20261123.1/src/workerd/io/actor-cache.h)
- [Durable Objects SQLite storage API](https://developers.cloudflare.com/durable-objects/api/sqlite-storage-api/)
- [Durable Objects limits](https://developers.cloudflare.com/durable-objects/platform/limits/)

## Appendix A. Measurements

The orb has 2 CPUs and 3.9 GB of memory. The DOs hold 64 KiB random blobs.

One snapshot of a 1 GiB DO, in seconds:

| Backend | `snapshot()` | `onNextSessionRestore()` | Restart and apply |
| --- | --- | --- | --- |
| `memory` | 1.0 | 0.0 | 4.5 |
| `do` | 17.9 | 5.8 | 5.2 |
| `host` | 6.8 | 3.7 | 5.0 |

`snapshot-sizes.test.ts` with `FOKOS_SNAPSHOT_SIZES=all` passes its 10 tests in 93 s, with a peak resident set of
1.4 GB. Each test includes the fill and a SHA-256 of each blob of the source and the target:

| Size | `memory` | `do` | `host` |
| --- | --- | --- | --- |
| 1 MiB | 0.10 s | 0.13 s | 0.10 s |
| 100 MiB | 1.6 s | 3.9 s | 2.9 s |
| 1 GiB | 14.8 s | 41.9 s | 24.3 s |

## Appendix B. Future work

This spec does not deliver these items. Each one belongs to the spec of the feature that needs it.

- **Split and promotion by snapshot.** See `docs/agent-plans/2026-12-09-repartition-copy-by-snapshot.md`. A new spec. It specifies how a child removes the copied `fokos_` rows and the
  rows outside its slice (section 4.2.7), and the differences of section 4.2.8 that the split needs.
- **Backup and restore.** The snapshot calls behind `FokosBackupStorage` in the runtime (the backup RFC, section
  4.2.14). Backup also needs `snapshot({ bookmark })` and a restore from a bookmark (section 4.2.8).
- **A deployed check on Cloudflare with the flag.** It must confirm the position of a snapshot, the alarm delete, and
  `kvData` before the constructor.
- **The handle as an `RpcTarget`.** Then code cannot store the handle (section 4.2.8).
- **`wrangler dev` with the `do` backend.** Nobody tested it.
