# RFC — `deleteItemsByQuery`: delete the items that a query selects

**State:** Implemented
**Date:** 2026-12-25
**Author:** Lambros Petrou
**Status:** All milestones are built.

## Table of contents

1. [Overview and context](#1-overview-and-context)
2. [Goals and requirements](#2-goals-and-requirements)
3. [Milestones](#3-milestones)
4. [Proposed solution](#4-proposed-solution)
5. [Alternative options](#5-alternative-options)
6. [Frequently asked questions](#6-frequently-asked-questions)
7. [References](#7-references)

## 1. Overview and context

### 1.1 The problem

FokosDB has no operation that deletes the items that match a condition. An application needs one, for example, to:

- delete all the items of a user who closes an account;
- delete the events of a stream that are older than 30 days;
- delete each item under a sort-key prefix.

Today the application does this itself:

1. It calls `queryItems` for one page of keys.
2. It calls `batchWriteItems` with one delete for each key, and repeats the filter as the `condition` of each delete.
3. It handles the unprocessed deletes, and continues with the next page.

This works, but it has a cost:

- Each page needs two round trips, and each key crosses the network two times.
- A batch takes at most 1,000 operations.
- The partition runs one storage transaction, one condition, and one lock check for each item.
- An application that forgets the `condition` deletes an item that changed after the query.

### 1.2 Glossary

| Term | Meaning in this document |
| --- | --- |
| candidate | An item inside the sort-key interval of a query, before the filter |
| match | A candidate that the filter accepts, or each candidate when the request has no filter |
| page | The work of one `deleteItemsByQuery` call |
| visit | The part of a page that one leaf partition does |
| progress | The cursor of the page is after the position where the page started |

### 1.3 What the reader must know about the current system

- **The items of one hash key** are on one partition until the hash key is promoted. After that, a range tree holds
  them, and each range leaf has one contiguous sort-key interval.
- **`queryItems` is a `walk`.** The runtime plans the leaves of the interval, and the host visits them in order
  (`walkRangeVisits` in `packages/fokosdb/src/server/do-partition.ts`). Budgets limit each page, and a cursor continues
  it.
- **A `walk` must be read-only today.** `EXECUTION_RULES` in `packages/fokosdb/src/sharding/runtime.ts` refuses any
  other. Section 4.2.12 of `docs/agent-plans/2026-11-28-routing-by-footprint-and-execution.md` gives four conditions
  for a walk that writes.
- **The TTL sweep already deletes in chunks.** `PartitionStore.deleteExpiredItems` deletes a list of keys in one
  storage transaction. It updates the item facts, the deletion metadata, and the materialization outbox.
- **A write to a locked item is refused.** A transaction in progress holds a lock on each of its items, and a
  non-transactional write to such an item fails with `item_locked_by_transaction`.

## 2. Goals and requirements

### 2.1 In scope

- `FokosDB.deleteItemsByQuery` deletes the matches of one or more queries, one page for each call.
- `FokosDBStd.deleteAllByQuery` runs every page, with retries.
- A `walk` operation of the sharding runtime can write.
- The new parts let a later spec add `updateItemsByQuery` (section 4.2.11).

### 2.2 Out of scope

- **`updateItemsByQuery`.** Its retry rules are different. Section 4.2.11 records what it needs.
- **A delete by scan.** A later spec can add `deleteItemsByScan` over the interval of `scanItems`.
- **A delete through a GSI.** A GSI entry is a copy that is eventually consistent. A delete of the entry does not
  delete the base item.
- **Atomicity across pages or partitions.** A transaction of this size would hold locks on each item.
- **The deleted items in the result.** The method returns counts only.
- **A method of the local API of custom operations.** A handler can already use `opCtx.local.queryItems` and
  `opCtx.local.deleteItem`.

### 2.3 Requirements

- **R1.** A page must delete an item only when the committed state of the item matches at the time of the delete.
- **R2.** A page must not delete an item that a transaction holds. It must stop at such an item, so that the caller
  learns of it.
- **R3.** All the deletes of one visit must commit together, or none of them.
- **R4.** When the caller continues until the page has no cursor, each item that matched for the whole job must be
  deleted.
- **R5.** A page that returns a cursor must have made progress. Thus a loop over the pages always ends or throws.
- **R6.** A repeated page must be safe for the stored state, except for the case of section 4.2.7.
- **R7.** A partition above its size cap must accept the operation.
- **R8.** One page must not hold a partition for longer than its limits allow. A page evaluates at most 100,000
  candidates and deletes at most 100 MiB.
- **R9.** A request with an option that the method does not know must fail before any I/O.
- **R10.** The behavior of `queryItems` and `scanItems`, and the format of their cursors, must not change.

## 3. Milestones

1. **M1 — A walk that writes.** The runtime changes of section 4.2.2, and their tests on the counter host. No FokosDB
   operation uses them yet.
2. **M2 — The partition operation.** The shared delete of `PartitionStore`, `apiDeleteItemsByQuery`, its walk, the wire
   types, and the partition tests.
3. **M3 — The client.** `deleteItemsByQuery`, the cursor, `FokosDBStd.deleteAllByQuery`, the property tests, and the
   measurements of section 4.2.9.
4. **M4 — The surfaces.** The README, the package README, and the `deleteItemsByQuery` action of the HTTP example.

## 4. Proposed solution

### 4.1 High-level overview

The caller gives the same `queries` and `filter` as in `queryItems`:

```ts
const page = await db.deleteItemsByQuery({
	queries: [{ hashKey: "user#1", sortKeyCondition: { op: "begins_with", prefix: "event#" } }],
	filter: { op: "lt", args: [{ ref: "data", path: "$.createdAt" }, { val: 1764547200 }] },
	limit: 1_000,
});
// { deletedCount: 812, scannedCount: 1000, cursor: "...", meta }
```

The page visits the partitions of the query in order. Each partition finds its matches and deletes them in one storage
transaction. No item and no key goes back to the caller.

```
 Worker                     range root                leaf 1 [a, m)          leaf 2 [m, z)
 ──────                     ──────────                ─────────────          ─────────────
 deleteItemsByQuery ──────▶ plan the visits
                            visit 1 ────────────────▶ scan, delete 600
                                    ◀──────────────── 600 deleted
                            visit 2 ───────────────────────────────────────▶ scan, delete 212,
                                                                             stop at the limit
                                    ◀─────────────────────────────────────── 212 deleted, cursor
        ◀────────────────── 812 deleted, cursor
```

A page can stop before the end of the query, because it reached its limit, found a locked item, or lost a partition.
One rule covers all these cases:

- **When the page made progress, it returns its counts and a cursor.** The next page starts at the item or the
  partition that stopped this one.
- **When the page made no progress, it throws the error.** The caller still has the cursor that it sent.

The cursor is thus the only state of a job. A caller can store it in a queue or in a Workflow, and continue later.

Most callers want the complete job, and use the helper:

```ts
const { deletedCount } = await FokosDBStd.deleteAllByQuery(db, { queries, filter }, { onPage });
```

To count the items before a delete, the caller sends the same `queries` and `filter` to `queryItems`
with `select: "count"`.

### 4.2 Technical details

#### 4.2.1 Public API

```ts
export type DeleteItemsByQueryOptions = {
	/** The queries of `queryItems`. */
	queries: QueryItemsOptions["queries"];
	/** The page deletes only the candidates that the filter accepts. Without it, the page deletes each candidate. */
	filter?: ConditionExpression;
	/** The candidates of one page, not the deletes. Default and maximum: 100,000. A larger value is clamped. */
	limit?: number;
	/** The `cursor` of the previous page, sent back unchanged with the same `queries`. */
	cursor?: string;
};

export type DeleteItemsByQueryResult = {
	/** The items that the answers of this page report as deleted. Section 4.2.7 says when it is too low. */
	deletedCount: number;
	/** The candidates that this page evaluated. */
	scannedCount: number;
	/** Absent when the job is complete. */
	cursor?: string;
	/** The `meta` of each method: one entry for each visit that answered, in visit order. */
	meta: FokosMeta<AnsweredPartitionMeta>;
};

export interface QueryItemDeleter {
	deleteItemsByQuery(opts: DeleteItemsByQueryOptions): Promise<DeleteItemsByQueryResult>;
}
```

The name says what the call deletes. `deleteItems` would be one letter away from `deleteItem`, and it reads as a method
that takes a list of keys, which `batchWriteItems` already is.

**The result has counts, the cursor, and `meta`, and nothing more.** The cursor is necessary to continue. `meta` has
the billed rows and the size of each partition, as in each other method. `scannedCount` shows a filter that refuses
most of the candidates, because the caller pays for each of them.

**Limits.** A page has the budgets of `queryItems`, in `packages/fokosdb/src/shared/query/page-budget.ts`:

| Budget | Value |
| --- | --- |
| Candidates | `MAX_EVALUATED_ITEMS_PER_PAGE` (100,000). This is also the default, because a page returns no items |
| Bytes of the candidates | `MAX_EVALUATED_BYTES_PER_PAGE` (100 MiB). A page thus never deletes more than 100 MiB |
| Visits | `MAX_PARTITION_VISITS_PER_PAGE` (100) |

The budgets are for the page, over all its queries and partitions. A caller whose partitions also serve other traffic
can give a lower `limit`, so that each visit is shorter.

**Validation.** The checks of `queries`, `filter`, `limit`, and `cursor` are the checks of `queryItems`, with the same
error codes. Two checks are new (R9), because a request from JSON has no type check. Both fail with the new code
`delete_by_query_fields_invalid` of `VALIDATION_CODES`:

- **An unknown field** in the options, in an entry of `queries`, in a `sortKeyCondition`, or in a bound of a `range`.
- **A wrong type** in an entry of `queries`: a sort-key bound that is not a string or a `Uint8Array`, a bound of a
  `range` that is not an object with a boolean `inclusive`, a `scanIndexForward` that is not a boolean, or an operator
  that does not exist. In `queryItems`, a prefix that is `undefined` selects every sort key, and a bound of a `range`
  that is `null` is no bound.

Without these rules, each of these requests would delete more than the caller wants:

- `select: "count"`, from a caller who wants a dry run;
- `condition` in place of `filter`;
- a misspelled `sortKeyCondition`, or a misspelled bound of a `range`;
- `{ op: "begins_with", prefix: undefined }`;
- `{ op: "range", lower: from, upper: null }`.

A known field whose value is `undefined` is absent, as in the other methods. Thus `filter: undefined` is no filter, and
the page deletes each candidate. The documentation of `filter` must say this.

**Order.** `scanIndexForward` has its `queryItems` meaning. A caller can use it with `limit` to delete the oldest items
first.

#### 4.2.2 The sharding runtime

Four changes in `packages/fokosdb/src/sharding/runtime.ts`:

1. **`walk` accepts an operation that writes.** `needsReadOnly` is then false for each execution kind, so the field and
   its check go away. The rule that `whileMigrating: "read_source"` needs `readOnly` stays. The comments of
   `FokosOperationGates.readOnly` and of the `walk` execution change with it.
2. **`#forwardRangeVisit` gives the `readOnly` flag of the operation to `#missLadder`.** Today it gives the constant
   `true`. The flag selects the fallback after `repartition_not_cut_over`, which is a fallback for reads only.
3. **`visitsOf` and `forwardVisit` refuse a walk that is not `readOnly`,** with `sharding_operation_invalid`. The local
   function of `forwardVisit` has no epoch check, so after a cutover it could write a row that another partition owns.
   Neither method has a caller today.
4. **`#walkPlans` applies the signals of the completed local visits also when the walk throws.** A visit commits before
   the next one starts. Without this change, the error of a later visit drops the split check or the job that the
   earlier write asked for. The signals also apply before the walk waits for a remote visit, so a restart during that
   visit does not drop them.

The four conditions of section 4.2.12 of `docs/agent-plans/2026-11-28-routing-by-footprint-and-execution.md` hold:

| Condition | How it holds |
| --- | --- |
| `whileMigrating: "throw"` | Section 4.2.3 |
| A cursor that is a resume position for a write | Section 4.2.5 |
| Each visit is safe to repeat | A repeated visit finds only the items that still match |
| The epoch check before each local visit | `#walkPlans` keeps it. The check and the synchronous handler run with no `await` between them |

#### 4.2.3 The partition operation

`PartitionWireOps` gets `apiDeleteItemsByQuery`:

```ts
export type DeleteItemsByQueryRpcRequest = {
	hashKey: KeyBytes;
	interval: SkInterval;
	direction: "asc" | "desc";
	remainingEvaluatedItems: number;
	remainingEvaluatedBytes: number;
	remainingPartitionVisits: number;
	cursor: ScanCursor | null;
	filter: ConditionExpression | null;
};

export type DeleteItemsByQueryRpcResponse = {
	deletedCount: number;
	scannedCount: number;
	evaluatedBytes: number;
	nextCursor: ScanCursor | null;
	partitions: Array<WirePartitionMeta & OperationMetrics>;
};
```

Its declaration in `operations()` of `FokosDBPartitionDO`:

| Field | Value | Reason |
| --- | --- | --- |
| `footprint` | The interval of the hash key, as in `apiQueryItems` | The same routing |
| `execution` | `walk`, with the order of the request | The visits must be in cursor order |
| `whileMigrating` | `"throw"` | A partition that imports does not have all its rows |
| `readOnly` | Not set | The operation writes |
| `admissionTag` | `"delete"` | A delete brings a partition back under its size cap (R7) |

#### 4.2.4 The local handler

`deleteItemsByQueryLocal` is synchronous. It runs in one `transactionSync` (R3). It repeats these steps for each chunk
of at most 1,000 candidates, until the interval ends, a budget ends, or a locked match stops it:

1. **Scan.** It reads the candidates of the chunk with `PartitionStore.scanQueryPage` and `select: "count"`. The
   statement gives the sort key, `item_bytes`, and the result of the filter, and no item data.
2. **Check the lock.** For each match, it reads `pendingLockFor`. It skips this read when `hasAnyPendingTx` is false. A
   locked match stops the scan (section 4.2.5). A candidate that does not match needs no check.
3. **Collect.** It adds the key of each other match to a list.
4. **Delete.** After the scan of the chunk ends, it deletes the keys of the list. The next chunk starts after the last
   candidate.

The scan of a chunk ends before its first delete, because a write must not change an index that an open cursor reads.
No other request runs between the steps, so each key still matches at its delete (R1).

The chunk limits the memory. With the default limit of 512 bytes for a sort key, a chunk holds about 0.5 MB of keys.
One list for 100,000 candidates would hold about 50 MB, and the isolate has 128 MB.

**The shared delete.** `PartitionStore.deleteExpiredItems` has the loop that this operation needs. The loop moves to a
private method that both callers use. For each key, it does these steps:

1. It deletes the row by its primary key, with `RETURNING` for the facts of the row.
2. It records the delete in the outbox with `#captureDelete`, at the revision `v + 1`.
3. It collects the facts of the row.

After the last key of the list, it calls `itemStats.subtractRows` and `#raiseDeletionMetadata` one time each. The
callers differ in one value only, the transaction order timestamp of the delete:

| Caller | Timestamp of each row |
| --- | --- |
| The TTL sweep | The maximum of the expiry time of the row and its `last_read_ts`, as today |
| The query delete | The maximum of the current time (`txOrderTimestampNow`) and its `last_read_ts`, as in `deleteItem` |

#### 4.2.5 When a page stops

| Cause | The cursor continues at |
| --- | --- |
| The limit of candidates or of evaluated bytes | The next candidate |
| The limit of visits | The start of the next visit |
| A locked match | The locked item, inclusive |
| A visit that throws | The start of that visit |

The rule of progress applies at three levels. Each level throws when it has no progress of its own, and the level above
then decides:

1. **The handler.** When the first candidate of the visit is a locked match, it throws `item_locked_by_transaction`.
   When a later candidate is one, it deletes the matches before it, and returns the cursor.
2. **The walk.** When the first visit throws, the walk throws the same error. When a later visit throws, the walk
   returns the counts of the earlier visits, and `makeBoundaryCursor` gives the cursor.
3. **The client.** When the call of the first query of the page throws, the method throws. When the call of a later
   query throws, the method returns the page, with a cursor at the start of that query.

The byte limit of a page must hold one item of the maximum size. Otherwise a page can stop at an item that never fits.

A walk or a client that keeps an error logs it with `console.warn`, with its `code` and its `error_id`. The error is
not lost: the next page starts at the same place, and throws it when the cause is still there. This is different from a
`fan_out`, where a failed part must fail the operation, because a `fan_out` has no cursor to report the part.

When the walk keeps an error, the partition that raised it must not stay the raiser in the routing of the answer.
`RouteCollector.build` puts the raiser first and always keeps it, and an answer has no raiser.

`walkRangeVisits` and the new walk share the selection and the clip of the visits.

#### 4.2.6 The cursor

The cursor has the format of the `queryItems` cursor. `computeCursorFingerprint` gets the kind of the operation, and
adds one byte to its input for a delete. For a query it adds nothing, so each `queryItems` cursor stays valid (R10). A
cursor of one method fails in the other with `cursor_fingerprint_mismatch`.

The fingerprint does not cover the filter, as in `queryItems`. A new filter applies only to the items after the cursor.

#### 4.2.7 Retries and unknown outcomes

`FokosDB.deleteItemsByQuery` uses the retry policy of the other writes, `#retryPolicy(false)`. It sends a call again
only after `partition_migrating` or `protocol_version_unsupported`, because the partition gives each of them before a
handler runs.

After a fault of the runtime, the outcome of a visit is unknown: the deletes can be committed when the answer is lost.
The caller can send the same page again. Two effects are possible:

- **`deletedCount` is too low.** The second call does not find the items that the first call deleted. The documentation
  must say that the count is a lower bound after a retry or after a page that stopped early.
- **A late call deletes a new item.** The first call can still arrive after the second call answered. When the
  application creates a matching item in that time, the late call deletes it. A single `deleteItem` that the caller
  sends again has the same risk. A filter with an upper limit, for example on a creation time, prevents it.

#### 4.2.8 The helper

```ts
static async deleteAllByQuery(
	db: QueryItemDeleter & Pick<ItemBatcher, "platform" | "retry">,
	opts: DeleteItemsByQueryOptions,
	helperOpts?: {
		retry?: FokosDBRetryOptions;
		/** Gets each page before the next call. The helper waits for it. */
		onPage?: (page: DeleteItemsByQueryResult) => void | Promise<void>;
	},
): Promise<{ deletedCount: number; scannedCount: number }>;
```

1. The helper calls `deleteItemsByQuery` until a page has no cursor. It starts at `opts.cursor` when the caller gives
   one.
2. When a call throws, and the error has `retryable: true` or is a `FokosThrottledError`, the helper waits and sends
   the same page again. The wait is the backoff of the other helpers. A call to the helper accepts the effects of
   section 4.2.7.
3. Each page that answers sets the count of failed calls to zero.
4. After `retry.maxAttempts` failed calls in sequence, or on any other error, the helper throws the error.
5. An error that `onPage` throws stops the helper, and goes to the caller.

The helper throws on a job that is not complete, because a result with an error field is easy to ignore. A caller that
must continue later stores `page.cursor` in `onPage`.

The number of subrequests of one Worker invocation has a limit, and each page uses at least one. A job that can have
more pages than that limit must continue in another invocation, with the stored cursor.

#### 4.2.9 Performance and cost

- **Round trips.** One for each page from the Worker, and one more for each forward in a range tree. The solution of
  section 1.1 needs two for each page.
- **The time of a visit.** A visit holds the partition while it scans and deletes. It grows linearly with the
  candidates and the matches. The first table below has the measurements.
- **The CPU limit.** A request to a Durable Object has 30 seconds of CPU by default. A visit that goes past it deletes
  nothing, and the same page then fails again. The caller must then continue with a lower `limit`. The largest visit of
  the measurements took 3.5 seconds, which is far below this limit.
- **Billed rows.** Cloudflare bills a delete as rows written. The second table below has the rows of each case. The
  runtime does not count the index entries that a delete removes. Each visit also writes a few rows for the item facts
  and the deletion metadata, and not one for each item.
- **Rows read.** A page reads each candidate, also when the filter refuses it. A narrow `sortKeyCondition` costs less
  than a filter.
- **Space.** SQLite frees the pages that a delete makes empty, and `databaseSize` counts the active pages only. The
  number of partitions does not go down, because no operation merges partitions.

The time of one visit that deletes each candidate, in local `workerd` on a machine with 4 cores. For 1,000 deletes, the
value is the median of 5 visits. For 100,000 deletes, it is the slower of 2 visits. The times of a deployed Durable
Object can be different.

| Deletes | Size of `data` | No change capture | With change capture |
| --- | --- | --- | --- |
| 1,000 | 100 bytes | 16 ms | 48 ms |
| 1,000 | 1 KB | 33 ms | 65 ms |
| 100,000 | 100 bytes | 1.0 s | 3.3 s |
| 100,000 | 1 KB | 1.7 s | 3.5 s |

The rows written for each deleted item, from `rowsWritten` of the SQL cursors in local `workerd`:

| Case | Rows of `items` | Rows of the outbox |
| --- | --- | --- |
| No change capture, with or without a TTL | 1 | 0 |
| With change capture, with or without a TTL | 1 | 3 |

The three outbox rows are the row and its two index entries. The later export of the change writes more rows, as for
each other write.

#### 4.2.10 Effects on the other features

- **Transactions.** The delete raises `max_delete_tx_order_ts` and `max_deleted_v` of the partition, as each delete
  does. During a long job, a transaction on an absent item of the same partition can fail with `timestamp_conflict` or
  `read_conflict` more often. `docs/ideas/2026-10-03-delete-buckets.md` proposes a smaller unit for these values.
- **GSIs and push targets.** Each delete goes through the outbox, so a GSI removes its entries later. A job can make
  outbox rows faster than the export sends them, and the delay of the GSI then grows.
- **Repartition.** Before a cutover, the source accepts the deletes. After it, a child that imports answers
  `partition_migrating`, and the page stops there or the client waits.
- **TTL.** An expired item that the sweep did not delete yet is a normal candidate.

**Deployment.** The operation adds an RPC and changes no stored data, so a rollback needs no migration. A partition of
an older release does not have the method, and a call to it fails before any effect. When this change ships before the
first stable release, the protocol level stays 1. When it ships later, the change raises the level, and the rule "the
reader comes first" of `docs/agent-plans/2026-12-09-wire-protocol-version.md` (section 4.2.6) applies: one release adds
the partition operation, and the next release adds the client method.

#### 4.2.11 Planned extension: `updateItemsByQuery`

**This spec does not build it.** The walk that writes, the visit selection, the cursor, and the order "collect, then
write" are the same for an update. A bulk change of `ttlAt` and a backfill of a field are the main uses.

It needs its own public method and its own RPC, because an update differs from a delete:

| Topic | Delete | Update |
| --- | --- | --- |
| A visit that runs two times | The second run finds nothing | The second run applies again, for example `count + 1` |
| Size | Always admitted | The admission tag must be `"write"`, and the page must report the growth |
| Failures of one item | A lock | Also `update_not_applicable`, `update_value_is_bytes`, `update_ttl_invalid`, and `item_too_large` |

Its spec must decide these points:

1. **An unknown outcome after progress.** The rule of section 4.2.5 is not enough. A page that stops at a visit with an
   unknown outcome returns a normal cursor, and the next page can then update the same items again. The caller must get
   a signal, and also the cursor of the completed visits.
2. **An item that can never take the update.** When such an item stops the page as a lock does, the job never ends.
3. **Retries in the helper.** They are safe only when the update gives the same result two times, or when an updated
   item no longer matches the filter. Only the caller knows this.

#### 4.2.12 Invariants

| Invariant | Mechanism |
| --- | --- |
| No delete of an item that does not match | The filter and the delete run in one synchronous handler |
| No delete of a locked item | The lock check of each match, in the same handler |
| No delete of a row that another partition owns | The visit plan, and the epoch check of `#walkPlans` before each local visit |
| The cursor never passes a match that stays | The cursor passes a match only after the page deleted it |
| Each cursor is progress | Each level throws when it has no progress |
| The item facts and the outbox agree with `items` | The shared delete updates them in the same transaction |

#### 4.2.13 Testing

- **Runtime.** On the counter host: a walk that writes is accepted. Its signals apply when a later visit fails.
  `visitsOf` and `forwardVisit` refuse it. A `read_source` operation that writes is still refused. A cutover between
  the plan and a local visit sends the write to the new owner.
- **Partition.**
  - The filter, both directions, each limit, and an item with no sort key.
  - A visit of more than one chunk, with a lock, a limit, and a throw in a later chunk.
  - A locked first match throws. A locked later match stops the page. A locked item that does not match does not stop
    it.
  - A handler that throws deletes nothing.
  - A partition above its cap accepts the operation.
  - `fokosInspect` with `selfCheck` finds no violation after the deletes.
  - The outbox has a tombstone for each exported item, and no row for an item that was local only.
- **Walk.** The second of three leaves fails: the page returns the deletes of the first leaf, and the next page
  continues at the second.
- **Client.** Each unknown field is refused. A cursor of `queryItems` is refused, and the reverse. The cursors of
  `queryItems` keep their bytes.
- **Helper.** The backoff after a lock and after a fault, the reset of the count, the end of the attempts, and
  `onPage`.
- **Properties.** With the model of `test/property-based/query-harness.ts`: after `deleteAllByQuery`, the table holds
  exactly the items that did not match. One suite runs on a settled range tree. One suite runs while a split or a
  promotion is active. One suite runs with concurrent transactions, and no committed write of a transaction is lost.

## 5. Alternative options

**Refuse `filter: undefined`.** A caller that computes the filter can give `undefined` by mistake, and the refusal
would stop that delete before any I/O. But `undefined` means absent in each other method, and one method with a
different rule is a surprise.

**A helper over `queryItems` and `batchWriteItems`, with no new RPC.** It needs no protocol change, and it is correct
when it repeats the filter as the condition of each delete. It keeps the costs of section 1.1. It stays the solution
for a delete through a GSI.

**A custom operation of the application.** It runs next to the data today. But one call runs on one partition, so each
application must write the clip to the range partition, the cursor, and the loop again.

**One generic method, `writeItemsByQuery({ action })`.** A delete and an update differ in admission, retries, and
failures (section 4.2.11). The meaning of an error would then depend on a field of the request.

**Skip each locked item, and return its key.** The page deletes more in one call. But the caller must then store a list
of keys with the cursor, and lose no part of it. A lock is normally held for the few round trips of a two-phase commit,
so a wait costs less.

**Throw after progress.** The error would need the counts and the cursor. Each caller would then have to read them from
an error to continue its job.

**Automatic retries after a fault in the client.** The late call of section 4.2.7 would then occur with no decision of
the caller. The other writes of the client follow the same rule.

**One `DELETE` statement for the whole interval.** The partition needs the revision, the facts, and the outbox row of
each item, and it must stop at a lock and at a limit. A later change can add this path for a visit with no lock and no
change capture, when the measurements show that it is necessary.

**A range tombstone, or a job in the partition.** One small write would hide the interval, and a background job would
delete the rows. Each read, each transaction, each migration, and the GSI export would then have to check the
tombstones.

## 6. Frequently asked questions

**Does `limit` limit the deletes?** No. It limits the candidates, as in `queryItems`. A page can delete zero items and
return a cursor.

**Is the job a snapshot?** No. A page sees the state at its own time. The job can delete a matching item that the
application creates after the cursor. It does not find one that the application creates before the cursor.

**Can a page with a cursor be the last one?** Yes. The next page then deletes nothing and has no cursor.

**What happens when a lock stays for a long time?** The page stops at the locked item, and the next page throws. The
stale transaction job of the partition resolves the lock. The caller then continues with the same cursor.

**Does it conflict with `graphGetItems`?** No. `docs/agent-plans/2026-11-27-graph-get-items.md` reads a small set of
dependent items, and has no cursor. This operation works on one interval of any size. It takes no key that comes from
another item.

**Why does the result not have the deleted keys?** They would bring back the response limit and the network cost that
this operation removes. A caller that needs the keys uses `queryItems` and `batchWriteItems`.

## 7. References

- `docs/adr/001-query-items-operation.md`
- `docs/agent-plans/2026-08-30-item-ttl-expiration.md`
- `docs/agent-plans/2026-10-03-max-deleted-version.md`
- `docs/agent-plans/2026-10-17-batch-get-and-write-items.md`
- `docs/agent-plans/2026-10-17-coalesced-materialization-and-gsis.md`
- `docs/agent-plans/2026-11-27-graph-get-items.md`
- `docs/agent-plans/2026-11-28-routing-by-footprint-and-execution.md`
- `docs/agent-plans/2026-12-09-wire-protocol-version.md`
- `docs/agent-plans/2026-12-10-custom-partition-operations.md`
- `docs/ideas/2026-10-03-delete-buckets.md`
- `docs/ideas/2026-10-19-exploration-sqlite-space-reclamation.md`
- [Durable Objects limits](https://developers.cloudflare.com/durable-objects/platform/limits/)
- [Durable Objects pricing](https://developers.cloudflare.com/durable-objects/platform/pricing/)
- [Workers limits](https://developers.cloudflare.com/workers/platform/limits/)
