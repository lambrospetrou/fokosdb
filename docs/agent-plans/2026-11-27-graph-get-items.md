# RFC — `graphGetItems`: a read-only graph of dependent reads

**State:** Draft
**Date:** 2026-11-27
**Author:** Lambros Petrou
**Status:** Milestones 1 to 5 are built.
**Change:** The public error codes and the public error unions are open. Refer to [the open error codes RFC](2026-11-27-open-error-codes.md).

References:

- `docs/agent-plans/2026-10-17-batch-get-and-write-items.md`
- `docs/agent-plans/2026-11-01-routing-hash.md`
- `docs/agent-plans/2026-11-28-routing-by-footprint-and-execution.md`, sections 4.2.2, 4.2.4, and 4.2.5
- `docs/agent-plans/2026-12-09-wire-protocol-version.md`, sections 4.2.6, 4.2.7, and 4.2.15
- `docs/agent-plans/2026-12-10-custom-partition-operations.md`
- `src/client/db.ts`: `#readTransaction`, `#readSnapshotFastPath`, `#retryPolicy`, `withMetaSoFar`
- `src/server/do-partition.ts`: `apiBatchGetItems`, `txReadSnapshot`, `txReadForTransaction`
- `src/server/custom-operations.ts`: `#assertOwnsInterval`
- `src/server/owned-interval.ts`: `ownsInterval`
- `src/sharding/runtime-types.ts`: `FokosLocalCall.owns`, `FokosLocalCall.ownedSliceEnd`
- `src/sharding/client.ts`: `FokosShardingClient.plan`, `FokosShardingClient.fanOut`, `itemSpan`
- `src/sharding/storage-position.ts`: `sortKeysOf`
- `src/shared/query/sort-key-interval.ts`: `normalizeSkInterval`, `sortKeyStorageInterval`
- `src/shared/gsi/query.ts`: `gsiSkInterval`
- `src/shared/gsi/sort-key.ts`: the stored sort key of a GSI entry
- `src/shared/transaction-limits.ts`: `MAX_PAYLOAD_BYTES_PER_BATCH`
- `src/shared/batch-api-types.ts`: `BatchGetItemResult`
- `src/protocol/fokosdb/items.ts`: `BatchUnprocessedCode`
- `src/protocol/fokosdb/operations.ts`: `PartitionWireOps`
- `src/shared/types.ts`: `QueryItemsPage`, `GsiReadItem`
- `docs/agent-plans/2026-11-26-read-result-shape.md`

## Table of Contents

- [1. Overview and Context](#1-overview-and-context)
  - [1.1 The problem](#11-the-problem)
  - [1.2 Facts of the current system](#12-facts-of-the-current-system)
  - [1.3 Glossary](#13-glossary)
- [2. Goals and Requirements](#2-goals-and-requirements)
  - [2.1 In scope](#21-in-scope)
  - [2.2 Requirements](#22-requirements)
  - [2.3 Out of scope](#23-out-of-scope)
- [3. Milestones](#3-milestones)
- [4. Proposed Solution](#4-proposed-solution)
  - [4.1 High-level overview](#41-high-level-overview)
  - [4.2 Technical details](#42-technical-details)
    - [4.2.1 Public API](#421-public-api)
    - [4.2.2 Derived values](#422-derived-values)
    - [4.2.3 `forEach`](#423-foreach)
    - [4.2.4 `includeInResult`](#424-includeinresult)
    - [4.2.5 Skip rules and validation](#425-skip-rules-and-validation)
    - [4.2.6 Consistency](#426-consistency)
    - [4.2.7 Queries](#427-queries)
    - [4.2.8 `transactGet`](#428-transactget)
    - [4.2.9 GSIs](#429-gsis)
    - [4.2.10 The graph module](#4210-the-graph-module)
    - [4.2.11 Milestone 1: `apiGraphGetStep` and waves](#4211-milestone-1-apigraphgetstep-and-waves)
    - [4.2.12 Milestone 2: local continuation](#4212-milestone-2-local-continuation)
    - [4.2.13 Errors in milestones 1 and 2](#4213-errors-in-milestones-1-and-2)
    - [4.2.14 Milestone 3: an outcome for each operation, and resume](#4214-milestone-3-an-outcome-for-each-operation-and-resume)
    - [4.2.15 Limits](#4215-limits)
    - [4.2.16 Performance](#4216-performance)
    - [4.2.17 Invariants](#4217-invariants)
    - [4.2.18 Testing](#4218-testing)
    - [4.2.19 The wire format](#4219-the-wire-format)
- [5. Alternative Options](#5-alternative-options)
- [6. Frequently Asked Questions](#6-frequently-asked-questions)
- [Appendix A. Future designs](#appendix-a-future-designs)

## 1. Overview and Context

### 1.1 The problem

A common read pattern needs more than one round:

- Render a blog post from its URL slug. Read the slug, then the post. Then read its author, its last 20 comments,
  its related posts, and the latest posts of each of its tags.
- Show the details of an order. Read the order, then its lines. Then read the product of each line.
- Query a GSI for keys. Then read the base items of those keys.

Today the caller does each round itself. It calls `getItem`, extracts the keys, and then calls `batchGetItems` or
`queryItems` with them. Each round costs one round trip from the Worker to the partitions. Each application writes
the grouping, the dedup, and the failure handling again.

FokosDB needs one read-only operation that takes a graph of dependent reads. The operation must run the graph with
the fewest round trips and the fewest RPCs that the topology allows. Each partition must do as much of the graph as
it can before the graph makes another hop.

### 1.2 Facts of the current system

1. **All items of one hash key are in one partition**, until the routingHash of the hash key is promoted. After a
   promotion, a range tree holds the hash key. Each range partition holds one contiguous sort-key interval. Thus the
   strongest locality is "same hash key", and then "same sort-key interval".
2. **Different hash keys can share a leaf partition.** The topology cache of the client knows this.
   `FokosShardingClient.plan` already groups spans by the partition that it knows.
3. **A local handler is synchronous.** All the reads of one handler call see one committed state of the partition.
   No other request runs between them.
4. **A handler knows exactly which keys its call can serve.** `call.owns(key)` answers synchronously. It reads the
   topology and the route overrides, and no cache. The scope of the call is the owned interval of the partition. In a
   read-through, the scope is the slice of the partition that imports. `call.ownedSliceEnd(pos)` gives the end of the
   slice of the scope that holds `pos`.
5. **A partition serves only its own subtree.** A key outside it fails with `partition_misrouted`.
6. **The Worker can be far from the partitions.** A round trip from the Worker to a Durable Object (`L_w`) can be
   tens of milliseconds or more. A round trip between two Durable Objects near the data (`L_d`) is smaller.
   TODO: measure both. The number of `L_w` round trips is the main latency cost. The number of RPCs is the main
   billing cost.
7. **Only a partition evaluates expressions.** Expressions travel as trees, and a partition compiles them to SQL. The
   Worker has no expression evaluator.
8. **A read-only `fan_out` operation can read through to its source during an import.** `apiBatchGetItems` uses
   `whileMigrating: "read_source"`.
9. **A GSI key does not identify one GSI entry.** Many base items can have the same GSI keys. The stored sort key of a
   GSI entry holds the GSI sort key, the base hash key, and the base sort key. The client reads a GSI with `queryItems`
   and `scanItems` only.
10. **The read methods retry.** `getItem`, `queryItems`, and `transactGetItems` send a call again after
    `partition_migrating`, `protocol_version_unsupported`, and a transient fault of the runtime (`#retryPolicy(true)`).
11. **A custom operation can run dependent reads in one partition.** `db.callPartition` runs a synchronous handler of
    the application on the partition that owns the route key. A key outside the scope of the call fails with
    `custom_operation_key_not_owned`.

### 1.3 Glossary

| Term | Meaning in this document |
| --- | --- |
| graph | The operations of one `graphGetItems` call. |
| operation | One named entry of `ops`: a `get`, a `query`, a `transactGet`, or a `forEach`. |
| read | One unit of work in a step: one get, one query, or one element of a `forEach`. |
| derived value | A value of an operation that the partition computes from the item of another operation (section 4.2.2). |
| element | One entry of the array that a `forEach` iterates over. |
| level | The depth of an operation in the dependency order of the graph. |
| step | One `apiGraphGetStep` RPC to one partition. |
| wave | In milestone 1, the set of steps that the Worker sends together and waits for together. |
| ready set | The reads whose derived values are all known. |
| frontier | The dependent reads that a partition did not run, for example because the scope of its call does not hold them. The Worker sends them. |
| scope of the call | The keys that one handler call can serve (fact 4 of section 1.2). |
| local continuation | A partition runs a dependent read in the scope of its call in the same handler call (milestone 2). |
| `L_w`, `L_d` | A round trip from the Worker to a Durable Object, and between two Durable Objects. |

## 2. Goals and Requirements

### 2.1 In scope

1. `FokosDB.graphGetItems` reads a graph of `get`, `query`, `transactGet`, and `forEach` operations, and returns one
   result for each operation.
2. An operation can use derived values from the item of another operation for its keys and its sort-key operands.
3. A `forEach` runs one `get` or one `query` for each element of an array, or for each item of an earlier result.
4. An operation can be skipped by a condition, and a `forEach` element can be skipped by its own condition.
5. A `query` can read a GSI.
6. The partition that reads an item computes every derived value from it in SQL.
7. Milestone 1 sends at most one step to each partition in each wave.
8. From milestone 2, a partition runs each dependent read in the scope of its call in the same handler call.
9. From milestone 3, a failed read fails only its own branch, and the caller can resume the graph.

### 2.2 Requirements

- The operation must be read-only. It takes no lock and needs no idempotency token.
- Each item read must be strongly consistent at the time of its read, as `getItem` is.
- The Worker must not evaluate an expression.
- A partition must continue only the reads of its own shard group.
- A partition must run only the reads in the scope of its call. For a query, the scope must hold the whole interval.
- A query must be complete before its dependents run. The graph returns no cursor.
- From milestone 5, a query with a `limit` must not depend on a range partition that it does not need.
- A transient fault of a step must not fail the graph before the retries of the client run out.
- In milestones 1 and 2, the first failed read must fail the whole graph. The error must name the operation.
- A read that does not fit in the step answer must have an outcome. It must not be dropped.
- Milestone 3 must not break the callers of milestones 1 and 2.
- One step answer must stay under the RPC limit.
- The graph module must do no I/O.

### 2.3 Out of scope

- **Writes.** A later write variant can run the graph, and then send `transactWriteItems` with conditions on the
  `version` of each item that it read.
- **Snapshot consistency across the whole graph.** It costs too much. Section 5 gives the reasons.
- **A `get` on a GSI.** A GSI key does not identify one entry (fact 9 of section 1.2). A `query` with `limit: 1` reads
  the first entry of a GSI key.
- **Pagination across a graph.** A query in a result is complete (section 4.2.7).
- **A callback synchronization point**, **a partition as a hub**, **values from two operations**, **values in a query
  filter**, **nested `forEach`**, **a snapshot of keys from an array**, and **batching optimizations.** Appendix A
  records each design.
- **A read coordinator Durable Object** and **answers sent directly to the Worker.** Section 5 gives the reasons.

## 3. Milestones

1. **The API and `apiGraphGetStep`, in waves (section 4.2.11).** The runtime change first: `fan_out` plans `interval`
   spans inside one routingHash. Then the public types, the validation, and the acyclic check. The graph module in
   `shared/`. The planner and the executor in the Worker. `apiGraphGetStep` runs mixed gets, `forEach` elements, and
   queries in one RPC for each partition. The Worker runs each `transactGet` on the path of `transactGetItems`. The
   Worker retries a step as `getItem` retries. The partition compiles the derived values, `{ ref: "element" }`,
   `skipIf`, and `skipElementIf` to SQL. The result has `stats`. A read that does not fit in the step answer is
   `unprocessed` (section 4.2.15). A failure fails the whole graph (section 4.2.13). The budget of the client bundle
   goes up (section 4.2.10). This milestone delivers the full API with one `L_w` for each level.
2. **Local continuation (section 4.2.12).** The downstream graph in the step, the scope check for keys and intervals,
   and the fixpoint. Eager scheduling in the Worker. `stats.localReads`. The `graphLocalContinuation` option and its
   property test. This milestone removes the `L_w` of each level inside one partition.
3. **Failure handling and resume (section 4.2.14).** `onFailure: "collect"`, the outcomes and their propagation,
   `complete` and `failures`, the `retry` graph with literal keys, and `FokosDBStd.graphGetItemsWithRetry`. This
   milestone keeps the results of the branches that did not fail.
4. **Limits (section 4.2.15).** One limit on the items and the bytes that a partition reads in one call. The Worker
   sends a read again when it did not fit only because of other reads. A read that is too large alone is `rejected`
   with `response_too_large`, and `retry` never has it.
5. **A query with a `limit` reads one range partition at a time (section 4.2.7).** The runtime change first: an
   interval span that goes only to its first owner. Then `next` in the step answer, and the rest of the query in the
   next step of the Worker. This milestone removes the cut at `limit` from the `merge`.

## 4. Proposed Solution

### 4.1 High-level overview

The caller gives a map of named operations. Each operation is a member of a discriminated union on `op`. A key or a
sort-key operand can be a literal, or a derived value: `{ from: "<operation>", path | key | expr }`.

The graph is data, so it travels over RPC. The Worker plans it:

1. The Worker validates the graph and finds the dependencies.
2. The Worker finds the ready set, and groups the reads by partition with `FokosShardingClient.plan`.
3. The Worker sends one step RPC to each partition. Each step carries the reads, and the expressions of their direct
   dependents.
4. The partition runs the reads in one synchronous handler call. In the same SQL statement, it computes the derived
   values of the dependents.
5. The partition returns the results and the derived values. The Worker binds the values as literals, and goes to
   step 2.

```
 Worker                     partition A (slug#hello-world)   partition B (post#42)        partition C (user#ada)
 ──────                     ──────────────────────────────   ─────────────────────        ──────────────────────
 validate, plan
 wave 1: step ────────────▶ get slug
                            compute: the post key
         ◀──────────────── derived values
 wave 2: step ─────────────────────────────────────────────▶ get post
                                                             compute: authorId, the keys
                                                             of the related posts, the tags
         ◀───────────────────────────────────────────────── results + derived values
 wave 3: step ─────────────────────────────────────────────▶ query comments
                                                             (same hash key as the post)
         step ──────────────────────────────────────────────────────────────────────────▶ get author
         ◀───────────────────────────────────────────────── results
         ◀────────────────────────────────────────────────────────────────────────────── results
 results, stats
```

From milestone 2, the partition does more. When the scope of its call holds a dependent read, it runs that read in the
same handler call, and repeats until no such read is ready. It returns the results of all these reads. In the diagram, partition
B queries the comments in wave 2, in the same handler call as the post, so the graph needs one `L_w` less.

The partition computes each derived value. Thus the Worker never evaluates an expression, and an item used only to
find other keys does not cross the network. Each part of the graph that one partition completes in one handler call
is one consistent snapshot.

In milestones 1 and 2, the first failed read fails the whole graph. The error names the operation. A read that does
not fit in the step answer is `unprocessed`. Milestone 3 adds an outcome for each failed operation and a resume.

### 4.2 Technical details

#### 4.2.1 Public API

```ts
const data = (path: string) => ({ ref: "data", path }) as const;
const element = (path?: string) => ({ ref: "element", path }) as const;
const lit = (val: string) => ({ val }) as const;
const concat = (...args: ExpressionValue[]) => ({ fn: "sqlite.concat", args }) as const;

const { results, stats } = await db.graphGetItems({
	ops: {
		// The URL gives the slug. The slug item gives the key of the post, for example "post#42".
		slug: {
			op: "get",
			hashKey: "slug#hello-world",
			onNotFound: "fail", // the page is a 404 without it
			includeInResult: false, // the page needs the post, not the slug item
		},
		post: { op: "get", hashKey: { from: "slug", path: "$.postKey" }, sortKey: "meta" },
		// The same hash key as the post, so the same partition.
		comments: {
			op: "query",
			hashKey: { from: "post", key: "hashKey" },
			sortKeyCondition: { op: "begins_with", prefix: "comment#" },
			scanIndexForward: false,
			limit: 20,
		},
		// The author is under another hash key, so the graph makes one hop.
		author: { op: "get", hashKey: { from: "post", path: "$.authorId" }, sortKey: "profile" },
		// $.related is [{ "id": "17" }, { "id": "33", "draft": true }, ...]: one get for each related post.
		related: {
			op: "forEach",
			from: "post",
			path: "$.related",
			skipElementIf: { op: "eq", args: [element("$.draft"), { val: true }] },
			do: {
				op: "get",
				hashKey: { expr: concat(lit("post#"), element("$.id")) },
				sortKey: "meta",
				projection: [{ expr: data("$.title"), as: "title" }],
			},
		},
		// $.tags is ["cloudflare", "databases"]: the latest 3 posts of each tag, a query for each element.
		moreFromTags: {
			op: "forEach",
			from: "post",
			path: "$.tags",
			do: { op: "query", hashKey: { expr: concat(lit("tag#"), element()) }, scanIndexForward: false, limit: 3 },
		},
		// The next part of the series of the post: a derived sort-key operand, and a conditional read.
		nextInSeries: {
			op: "query",
			hashKey: { from: "post", path: "$.seriesId" },
			sortKeyCondition: { op: "gt", value: { from: "post", expr: concat(lit("part#"), data("$.seriesPart")) } },
			limit: 1,
			skipIf: { from: "post", condition: { op: "not_exists", args: [data("$.seriesId")] } },
		},
	},
});

results.slug; //         { outcome: "ok", count: 1 }  (no item: includeInResult is false)
results.post; //         { outcome: "ok", count: 1, partitionIndex: 1, item: { ... } }
results.comments; //     { outcome: "ok", count: 20, scannedCount: 20, items: [...] }
results.author; //       { outcome: "ok", count: 1, partitionIndex: 2, item: { ... } }
results.related; //      { outcome: "ok", count: 3, elements: [GraphGetResult, ...] }, element i of $.related
results.moreFromTags; // { outcome: "ok", count: 6, elements: [GraphQueryResult, ...] }, element i of $.tags
results.nextInSeries; // { outcome: "skipped", reason: "skip_if" } when the post is in no series
stats; //                { waves: 3, stepRpcs: 7, itemsRead: 32, localReads: 1, bytesRead: 41250 }
```

The operation types:

```ts
/** A value from the item of another operation. The partition that reads `from` computes it in SQLite. */
type FromValue =
	| { from: string; key: "hashKey" | "sortKey" }
	| { from: string; path: string }
	| { from: string; expr: ExpressionValue };

/**
 * A value inside `forEach.do`: an expression over the current element (`{ ref: "element", path? }`) and the
 * item of `forEach.from` (`data`, `hashKey`, `sortKey`, `version`, `ttlAt`).
 */
type ElementValue = { expr: ExpressionValue };

/** `SortKeyCondition`, with each sort-key operand of kind `V`. */
type GraphSortKeyCondition<V> =
	| { op: "eq" | "lt" | "lte" | "gt" | "gte"; value: V }
	| { op: "between"; lower: V; upper: V }
	| { op: "begins_with"; prefix: V }
	| { op: "range"; lower?: { value: V; inclusive: boolean }; upper?: { value: V; inclusive: boolean } };

type GetOp<V> = {
	op: "get";
	hashKey: HashKey | V;
	sortKey?: SortKey | V;
	projection?: readonly ProjectionExpression[];
	onNotFound?: "skip" | "fail"; // the default is "skip": the dependents are skipped with "from_not_found"
};

type QueryOp<V> = {
	op: "query";
	hashKey: HashKey | V;
	sortKeyCondition?: GraphSortKeyCondition<SortKey | V>;
	scanIndexForward?: boolean;
	index?: string; // a GSI. Without it, the base table.
	filter?: ConditionExpression;
	projection?: readonly ProjectionExpression[];
	limit?: number; // the most items in the result: the items that match `filter` (section 4.2.7)
};

type TransactGetOp = {
	op: "transactGet";
	items: readonly { hashKey: HashKey | FromValue; sortKey?: SortKey | FromValue; projection?: readonly ProjectionExpression[] }[];
};

type ForEachOp = {
	op: "forEach";
	from: string;
	path?: string; // the array in the item of `from`. Absent when `from` is a query or a forEach (section 4.2.3).
	skipElementIf?: ConditionExpression; // over the element and the item of `from`
	do: GetOp<ElementValue> | QueryOp<ElementValue>;
};

/** The properties of every operation. */
type GraphOpCommon = {
	skipIf?: { from: string; condition: ConditionExpression };
	includeInResult?: boolean; // the default is true (section 4.2.4)
	onMissing?: "skip" | "fail"; // a `path` that is absent. The default is "skip".
};

type GraphOp = (GetOp<FromValue> | QueryOp<FromValue> | TransactGetOp | ForEachOp) & GraphOpCommon;

type GraphGetItemsOptions = {
	ops: Record<string, GraphOp>;
	onFailure?: "throw" | "collect"; // milestone 3 (section 4.2.14). The default is "throw".
};
```

The result types:

```ts
/** Every operation that ran. `count` is the number of items that the operation found. */
type GraphOk = { outcome: "ok"; count: number };

// `item` and `items` have the shapes of the other read methods: `ReadResultItem` is the full `ReadItem`, or
// `{ kind: "projected", data }` with a projection. An absent `item` means "not found".
type GraphGetOk<T> = GraphOk & { partitionIndex: number; item?: ReadResultItem<T> }; // count is 0 or 1
type GraphQueryOk<T> = GraphOk & { items: ReadResultItem<T>[]; scannedCount: number }; // as QueryItemsPage, no cursor.
// With `index`, a complete item is a `GsiReadItem`, which also has `baseHashKey` and `baseSortKey`.
type GraphTransactGetOk<T> = GraphOk & { items: TransactGetItemResult<T>[] };
type GraphForEachOk<R> = GraphOk & { elements: R[] }; // R is the result of `do`. count is the sum of their counts.

/** An operation with `includeInResult: false`. It ran, and only its count comes back. */
type GraphOmittedOk = GraphOk & { item?: never; items?: never; elements?: never };

type GraphNotRunFields = { item?: never; items?: never; elements?: never };
/** The graph decided not to run the operation. It is not a failure. */
type GraphSkipped = GraphNotRunFields & {
	outcome: "skipped";
	reason: "skip_if" | "from_not_found" | "from_skipped" | "missing_path" | "null_key";
};
/** The operation did not run, or did not fit in the step answer (section 4.2.15). Milestone 3 adds more codes. */
type GraphUnprocessed = GraphNotRunFields & {
	outcome: "unprocessed";
	code: BatchUnprocessedCode | "dependency_unprocessed";
	error_id?: string;
};
/** Milestone 3 (section 4.2.14). */
type GraphRejected = GraphNotRunFields & { outcome: "rejected"; code: string; error_id?: string };
type GraphNotRun = GraphSkipped | GraphUnprocessed | GraphRejected;

type GraphGetResult<T> = GraphGetOk<T> | GraphNotRun;
type GraphQueryResult<T> = GraphQueryOk<T> | GraphNotRun;

/**
 * The result of one operation. When the type of `Op` shows `includeInResult: false`, the result is
 * `GraphOmittedOk`. When the type does not show it, the result is the union of both.
 * `OkOf` selects the `Ok` type from `Op["op"]`.
 */
type ResultOf<Op> = (Op extends { includeInResult: false } ? GraphOmittedOk : OkOf<Op>) | GraphNotRun;

type GraphGetItemsResult<Ops> = {
	results: { [K in keyof Ops]: ResultOf<Ops[K]> };
	stats: {
		waves: number; // milestone 1. From milestone 2, the longest chain of steps.
		stepRpcs: number; // a retry of a step is one more RPC
		itemsRead: number;
		bytesRead: number;
		localReads: number; // milestone 2: the reads that a partition ran without a return to the Worker
	};
	meta: FokosMeta;
};

// db.graphGetItems<Ops extends Record<string, GraphOp>>(opts: GraphGetItemsOptions & { ops: Ops }): Promise<GraphGetItemsResult<Ops>>
```

The result follows the rules of the other read methods (`docs/agent-plans/2026-11-26-read-result-shape.md`):

- `outcome` says whether the operation ran. `"ok"` is the same value as in `BatchGetItemResult`. `if (r.outcome ===
  "ok")` and `r.count` work for every kind of operation.
- An absent `item` means "not found". No result has `found`, and no result echoes the keys of the request.
- `partitionIndex` points into `meta.partitions`, as in `batchGetItems` and `transactGetItems`. A query can visit
  more than one partition, so its result has no `partitionIndex`, as a query page has none.
- `count` and `scannedCount` have the meaning of `QueryItemsPage`.
- `count` always says how many items an operation found, also with `includeInResult: false`. Thus the result is
  never ambiguous, and it never holds a fake item.
- The types force a check: `results.related.elements` exists only after a check of `outcome === "ok"`.

#### 4.2.2 Derived values

A value of an operation is a literal, or a derived value:

- `{ from, key: "hashKey" | "sortKey" }`: a key of the item of `from`.
- `{ from, path }`: one JSON path of the item of `from`.
- `{ from, expr }`: one expression tree over the item of `from`, of the same kind as a projection. For example,
  `{ fn: "sqlite.concat", args: [{ val: "author#" }, data("$.authorId")] }`.

A derived value can be a key or a sort-key operand. The dependencies of the graph are the `from` of its derived
values, of `skipIf`, and of `forEach`.

The partition that reads the item of `from` computes the derived value. It computes it as an extra projection column
of the same statement, and returns it. The Worker binds the value as a literal in the step of the dependent.

This rule gives three properties:

- The Worker never evaluates an expression (fact 7 of section 1.2).
- No item data crosses the network only to compute a value.
- From milestone 2, the partition knows the next keys at once, and it can continue the graph.

One derived value has one `from`. Appendix A.2 gives the design for a value from two operations.

#### 4.2.3 `forEach`

A `forEach` runs its `do` operation one time for each element. The partition that reads the item of `from` computes
the values of `do` one time for each element.

**The elements:**

- With `path`, the elements are the array at `path` in the item of `from`.
- When `from` is a `query`, or a `forEach` of `get`, `path` is absent. The elements are the items of that result, in
  their order. Then `{ ref: "element", path }` reads the data of the current item.

**The values of `do`** are `{ expr }` trees. They can use one new reference, `{ ref: "element", path? }`: the current
element, or one JSON path of it. The other references (`data`, `hashKey`, `sortKey`, `version`, `ttlAt`) refer to
the item of `from`. When the elements are the keys themselves, the value is `{ expr: { ref: "element" } }`.

**The order of evaluation for each element:**

1. When `skipElementIf` is present, the partition evaluates it. When it is true, the element is `skipped` with the
   reason `skip_if`, and the values do not run.
2. The partition computes the values. When a key is NULL, the element is `skipped` with the reason `null_key`. An
   absent path gives NULL, so an element without `$.id` gives `null_key`. A path of an element that is not an object
   or an array is also absent. Thus `element("$.id")` over the element `"cloudflare"` gives `null_key`. This applies to
   a path alone. `sqlite.concat` reads an absent argument as empty text, so
   `concat(lit("post#"), element("$.id"))` gives the key `"post#"`. Use `skipElementIf` to skip such an element.
3. When a key is not text or bytes, the read fails with `read_graph_key_type_invalid`. When the key breaks another key
   rule, it fails with the code of that rule, for example `hash_key_empty` or `hash_key_too_large`. The error names
   the element.
4. Otherwise, `do` runs.

**The other rules:**

- The result is positional. `elements[i]` is the result of element `i`, also when the element was skipped. The caller
  can match the results to its array. The reason on each skip shows a wrong path: every element shows `null_key`.
- Each get of a `forEach` is strongly consistent on its own, as in `batchGetItems`. The elements that one
  partition reads in one handler call are one snapshot. From milestone 2, a partition can read some elements in the
  step of their parent and the other ones in a later step, so one partition can also give two snapshots.
- When `path` is absent, or the data of the item is not JSON, the operation is `skipped` with `missing_path`. With
  `onMissing: "fail"`, it fails.
- When the value at `path` is not an array, the operation fails with `for_each_not_array`.
- `do` must not be a `forEach`. A `forEach` can have another `forEach` as its `from`.

The read of the item of `from` also gives `json_type(i.data, ?path)`. The partition uses it to find an absent path
and a value that is not an array, because `json_each` does not fail for them. For an array, the partition computes the
`forEach` with one statement over `json_each`. The statement runs in the same handler call as the read of the item:

```sql
SELECT e.key AS position, <skipElementIf> AS skip, <hashKey value> AS hk, <sortKey value> AS sk
FROM items i, json_each(i.data, ?path) e
WHERE i.routing_hash = ? AND i.hk = ? AND i.sk = ?
ORDER BY e.key
```

The compiler gives each reference a value and a type:

| Reference | Value | Type |
| --- | --- | --- |
| `{ ref: "element" }` | `e.value` | from `e.type` |
| `{ ref: "element", path }` | `CASE WHEN e.type IN ('object', 'array') THEN json_extract(e.value, ?path) END` | from `json_type(e.value, ?path)`, with the same guard |

- **The guard is necessary.** For a text element, `e.value` is the plain text. `json_extract` over `cloudflare` fails
  with `malformed JSON`, and the whole statement fails. A text element that holds JSON text must also stay a text.
- **The type is necessary.** `json_each` and `json_extract` give a JSON boolean as `1` or `0`. A comparison with
  `{ val: true }` reads the type, as it does for a `data` path.
- When `from` is a `query` or a `forEach`, there is no `json_each`. The compiler gives `{ ref: "element", path }` as a
  `data` path of the current item.

The validation accepts `{ ref: "element" }` only in `forEach.do` and in `skipElementIf`. Anywhere else, it
fails before any I/O.

#### 4.2.4 `includeInResult`

With `includeInResult: false`, the graph reads the items of the operation and computes values from them, but the
result does not hold the items. The result is `GraphOmittedOk`: `{ outcome: "ok", count }`. `count` is the number of
items that the operation found. The option applies to every kind of operation, also to an operation that reads many
items. The use is an operation for navigation only. For example, the page needs the post, and not the slug item that
gives the key of the post.

The option also removes bytes from the network. The partition that reads the slug item computes the key of the post,
and returns only that key. From milestone 2, when the dependents are in the same partition, the item does not leave
the partition. An item that only gives keys costs only those keys on the network.

#### 4.2.5 Skip rules and validation

- `skipIf` is a condition expression over the item of `from`. When it is true, the operation is `skipped` with
  `skip_if`.
- When the item of `from` is absent, the dependent is `skipped` with `from_not_found`. When `from` was skipped, the
  dependent is `skipped` with `from_skipped`.
- When a `path` of a derived value is absent, the operation is `skipped` with `missing_path`. With
  `onMissing: "fail"`, the operation fails with `read_graph_missing_path`.
- With `onNotFound: "fail"` on a `get`, an absent item fails the operation with `read_graph_item_not_found`.
- The first value that has no key, or whose key is not valid, gives the outcome of the operation.
- `skipped` is a decision of the graph, not a failure. The graph continues.
- `index` names a GSI (section 4.2.9). Only a `query` has it. A `get` and a `transactGet` read only the base table.

The client checks these rules before any I/O:

- The graph is acyclic.
- Each `from` names an operation of the graph.
- The `from` of a `FromValue` or of a `skipIf` is a `get`, because the value needs one item.
- The `from` of a `forEach` is a `get` (with `path`), a `query`, or a `forEach` of `get` (without `path`).
- Any other `from` fails the validation.

#### 4.2.6 Consistency

- **One item.** Each item read is strongly consistent at the time of its read, as `getItem` is.
- **One handler call.** All items that one partition reads in one handler call are from one committed state (fact 3
  of section 1.2). Thus each part of the graph that one partition completes in one handler call is one consistent
  snapshot. From milestone 2, when one partition completes the whole graph in one handler call, the whole result is
  one snapshot, at no extra cost.
- **Different steps.** Items that different steps read can be from different committed states. When two operations
  read one item in two different steps, the two results can show two different versions. The executor does not
  reuse an item from an earlier step.
- **`transactGet`** gives one snapshot over the items of that one operation, as `transactGetItems` does. It gives no
  isolation with the other operations of the graph.
- **Retries.** The Worker retries a step (section 4.2.13). An attempt that failed gave no result to the graph, so each
  result comes from one attempt. The method does not retry the whole graph. The graph is read-only, so the caller can
  always send it again.

#### 4.2.7 Queries

A graph has no cursors. A query reads until `limit` or the end of its sort-key range. Then the query is complete, and
its dependents run.

`limit` counts the items in the result, after the `filter`. This is not the `limit` of `queryItems`, which counts the
items that the query scans and then gives a cursor. A graph has no cursor, so a `limit` on the scanned items could
hide matches. With a `filter` that few items match, a query can scan its whole range in one handler call. No other
request runs on the partition during that call. Milestone 4 sets a limit on the scan (section 4.2.15).

- The partition reads a query in the same synchronous handler call as the other reads of the step. Every operation
  of a step is local and synchronous in its partition.
- A query is one `interval` span: `sortKeyStorageInterval(routingHash, hashKey, interval)`, with the sort-key
  interval of the query (section 4.2.11). The runtime plans it as it plans every span of the step. When the hash key
  is not promoted, the hash owner of the key reads the query. When the hash key is promoted, the runtime plans the
  range tree of the key, and sends one sub-request to each range partition that the query needs in the step. No
  partition sends a second request of its own, and no partition reads keys that it does not own.
- A query with no `limit` needs each range partition of its interval. The range partitions read in parallel, and the
  `merge` of the step puts the parts of the query in the order of the query.
- A query with a `limit` reads its range partitions one at a time, in the order of the query. It stops when it has
  `limit` items.
- A query never returns a part of its items. When one part of a query is too large (section 4.2.15) or fails, the
  whole query has that outcome.

**A query with a `limit` (milestone 5).** Milestones 1 to 4 read each range partition of such a query in parallel, and
the `merge` cuts the items at `limit`. With `limit: 1` over 20 range partitions, 19 range partitions read for nothing.
The query is as slow as the slowest of them, and it fails when one of them does not answer. In milestone 5:

1. The Worker sends the query in a step with the other reads of the partition, as before. The runtime sends the query
   only to the first range partition in the order of the query. For `scanIndexForward: false`, that is the last one of
   the interval.
2. The range partition reads up to `limit` items of its part. When it has fewer items and the interval continues after
   its part, its answer has `next`: the sort key where its part ends.
3. The Worker keeps the items. It sends the rest of the interval in its next step, with the number of items that the
   query still needs. This read is an ordinary read of the step, with the other reads that are ready.
4. The Worker repeats 3 until an answer has no `next`. Then the query is complete, and its dependents run.
   `scannedCount` is the sum over the answers.

Example: a query for the last 20 comments of a post, over 20 range partitions. When the last range partition has 20
comments or more, the query reads one range partition in one step. When it has 5 comments, the query reads two range
partitions in two steps.

**The runtime change.** The `interval` span gets the optional field `first: "asc" | "desc"`, for a `fan_out` only. The
interval planner already gives the visits of the span in order. With `first`, it plans in that order and keeps only the
first visit.

- Each router applies the rule to the interval that it gets. Thus one range partition runs the query at each depth of
  the range tree.
- A clipped span keeps `first`. The fallback after a stale route plans the clipped span again, and that plan must also
  have one visit.
- During an import, the source plans the span inside the caller slice with the same planner. The rule needs no other
  code.

**The step.** The changes to the types in `protocol/fokosdb/graph.ts`:

- A query answer gets the optional field `next`. It is the end of the part for an ascending query, and the start of the
  part for a descending query. The rest of the query is on the other side of it. `next` is a key, so a split between
  two steps loses no item and repeats no item.
- `split` sets `part` on a query with a `limit` when the interval continues after the part. The range partition gives
  `next` only for such a read.
- A read gets the optional field `limit`: the number of items that a query still needs. It replaces the `limit` of the
  operation for this read.
- The `merge` never joins two parts of a query with a `limit`. The cut at `limit`, the fields `start` and `before` of an
  answer that failed, and the field `scanned` of an item are removed.

**The dependents.** A partition continues from a query with a `limit` when the first range partition completes it: the
read has no `limit` of its own, and the answer has no `next`. After a second step, the Worker sends the dependents,
because the last range partition does not have all the items.

**Failures.** When a later step of the query fails, the query has the outcome of that failure, and the Worker drops the
items that it has. A `retry` reads the query from its start. The items of two steps can be from two committed states,
as the items of two range partitions are today (section 4.2.6).

**The cost.** The query makes one `L_w` for each range partition that it reads. A `filter` that few items match can thus
need one step for each range partition of the interval. The caller makes the sort-key range smaller, or uses
`queryItems`, which gives pages.

#### 4.2.8 `transactGet`

A `transactGet` operation is the same as a `transactGetItems` call. When all its derived values are known, the
Worker runs it on the path of `transactGetItems`: `#readSnapshotFastPath`, or the two-phase read of
`#readTransaction`. It runs in parallel with the steps of the graph.

- It is never part of an `apiGraphGetStep` step, and a partition never continues into it.
- It has the errors of `transactGetItems`: for example `read_conflict`, `pending_write`, and `partition_migrating`
  during an import.

The order details page shows the use. The payment and its refunds must agree, so they are one snapshot:

```ts
await db.graphGetItems({
	ops: {
		order: { op: "get", hashKey: "user#7", sortKey: "order#123", onNotFound: "fail" },
		// The same hash key as the order, so the same partition.
		lines: {
			op: "query",
			hashKey: { from: "order", key: "hashKey" },
			sortKeyCondition: { op: "begins_with", prefix: "order#123#line#" },
		},
		// A forEach from a query: one get for each line, in other partitions.
		products: {
			op: "forEach",
			from: "lines",
			do: { op: "get", hashKey: { expr: concat(lit("product#"), element("$.productId")) }, sortKey: "meta" },
		},
		payment: {
			op: "transactGet",
			items: [
				{ hashKey: { from: "order", path: "$.paymentId" }, sortKey: "payment" },
				{ hashKey: { from: "order", path: "$.paymentId" }, sortKey: "refunds" },
			],
		},
	},
});
```

#### 4.2.9 GSIs

A `query` with `index: "byAuthor"` reads the GSI `byAuthor`. A `get` cannot read a GSI, because many entries can have
the same GSI keys (fact 9 of section 1.2). A GSI is a shard group of its own, and the `FokosDBPartitionDO` class serves
its partitions. The Worker plans the reads of each shard group with the sharding client of that group. Thus a GSI
partition runs `apiGraphGetStep`. From milestone 2, it continues the graph as a base partition does.

```ts
await db.graphGetItems({
	ops: {
		posts: {
			op: "query",
			index: "byAuthor",
			hashKey: "author#ada",
			sortKeyCondition: { op: "begins_with", prefix: "2026-" },
			limit: 10,
		},
		// The GSI projection of byAuthor keeps $.postKey, so the GSI item has the key of the base item.
		bodies: { op: "forEach", from: "posts", do: { op: "get", hashKey: { expr: element("$.postKey") } } },
	},
});
```

- **The sort-key operands apply to the GSI sort key.** `gsiSkInterval` gives the interval over the stored sort keys, in
  place of `normalizeSkInterval`. In an expression over a GSI item, `{ ref: "sortKey" }` is the GSI sort key.
- **Base keys are attributes.** The graph has no special reference to `baseHashKey` and `baseSortKey`. When a caller
  needs the base item, the projection of the GSI must keep the key of the base item as an attribute.
- **A partition continues only the reads of its own shard group.** A GSI partition owns no key of the base table. A
  base partition owns no key of a GSI. Such a read always goes to the frontier.
- **A GSI is eventually consistent.** A GSI item can name a base item that a later write deleted. Then the base read
  gives no item. The base item can also have changed, so that it no longer matches the query. The graph does not
  check the query of the GSI again on the base item. A caller that needs this check adds a `skipIf` on the base read.

#### 4.2.10 The graph module

The graph logic is one pure, synchronous module in `shared/`. It does the validation, the dependencies, the ready
set, and the binding of derived values. It does no I/O.

- The Worker uses the module with `FokosShardingClient.plan` and `fanOut`.
- From milestone 2, the partition uses the module with `call.owns` and `call.ownedSliceEnd`.

**The client bundle.** The module is part of the client bundle. On 2026-12-25 the bundle is 143.6 kB, and its budget is
144 kB (`CLIENT_MAX_BYTES` in `packages/fokosdb/tsdown.config.ts`). `pnpm build` fails above the budget. Thus
each milestone raises the budget by the measured size of its client code. The check that the bundle holds no
server code does not change.

#### 4.2.11 Milestone 1: `apiGraphGetStep` and waves

`apiGraphGetStep` is a new `fan_out` operation in `PartitionOps`:

| Field | Value |
| --- | --- |
| `footprint` | one span for each read of the step, in the order of the reads |
| `execution.kind` | `"fan_out"` |
| `execution.failurePolicy` | `"fail_fast"` |
| `readOnly` | `true` |
| `whileMigrating` | `"read_source"` |
| `admissionTag` | `"read"` |

**The spans.** A get and a `forEach` element are an `item` span: `itemSpan(key)`. A query is an `interval` span of
its hash key: `sortKeyStorageInterval(routingHash, hashKey, interval)`, as `queryItems` makes it. One owner gets one
sub-request with all its spans, gets and queries together. `split` reads the reads of a sub-request by their
footprint indexes. For a query, `split` reads the sort-key bounds of the clipped interval with `sortKeysOf`. `merge`
joins the parts of the step answer, and joins the parts of one query as section 4.2.7 gives.

**The runtime change.** This milestone starts with it. Before it, `fan_out` plans the point span kinds only
(`EXECUTION_RULES` in `sharding/runtime.ts`). The change:

1. `EXECUTION_RULES` gives `fan_out` the `interval` span kind. `#spansOf` refuses an interval across routingHashes in
   a `fan_out` with `sharding_operation_invalid`. A query is always inside one hash key, so the step never sends one.
   The plan limit of the routing RFC (section 4.2.4) applies only to an interval across routingHashes, so it gets no
   code in this change.
2. The plan of a `fan_out` plans an interval span with the interval planner (`#planInterval`), and the point spans as
   before. The visits of one target merge into one sub-request (G6 of the routing RFC).
3. In a sub-request, an interval span has the interval of its visit, clipped to the scope of the target.
4. A read-through plans each interval span inside the caller slice. A promoted routingHash of a `hash_child` caller
   slice goes to its range tree, as for a point span.
5. The miss ladder and the learning work on the visit, so they need no change.

Tests of the runtime change:

- A step with gets and queries of one hash key gets one sub-request on the hash owner.
- A query of a promoted hash key reaches each range partition that its interval touches, and the merged answer holds
  the items of the query in order, up to `limit`.
- A query of a promoted hash key during an import of its hash partition reads through, and gives the same answer.
- A `fan_out` with an interval across routingHashes fails with `sharding_operation_invalid`.

The Worker runs the graph in waves:

1. The Worker finds the ready set. The first wave holds each operation with literal values, also when the operation
   is on a later level.
2. The Worker sends the ready reads with `FokosShardingClient.fanOut`: one span for each read, and one step for each
   entry of `plan(spans)`. It gives `fanOut` the retry policy of a read (section 4.2.13). Each partition gets one step
   with all its ready reads of the wave: gets, `forEach` elements, and queries. Each ready `transactGet` runs on its own
   path in parallel (section 4.2.8).
3. Each step carries the derived values and the `skipIf` conditions of the direct dependents of its reads. The
   partition computes them in SQL and returns them with its results. The partition does not run a dependent, also
   when the scope of its call holds the key.
4. The Worker waits for all the steps of the wave. It binds the returned values, and goes to 1.

A wave sends at most one step to each partition. A retry sends the same step again. A dependent that the same partition
owns waits for the next wave.

The step answer holds the results and the derived values, up to the byte limit of section 4.2.15. Each part of a
step stays inside the limit, but the parts together can go above it when a router joins them. The join applies the
limit again.

#### 4.2.12 Milestone 2: local continuation

The step request also carries the downstream part of the graph. A value that another partition already returned is a
literal in it. The partition does these steps in one synchronous handler call:

1. The partition runs each read. In the same statement, it computes the derived values of the dependents.
2. For each dependent read of its own shard group, the partition checks the scope of the call. A read of another shard
   group is never local. The partition runs each dependent read that the scope holds. It repeats until no such read is
   ready (a fixpoint), or until the step answer is full (section 4.2.15).
3. The partition answers with the results of its local reads. The frontier is each read that has no local answer. The
   Worker binds the keys of each operation from the returned values with the same function as the partition, uses the
   local answers, and sends the frontier.

**The graph in the step.** The Worker adds an operation when it is in the shard group of the step, when it is not a
`transactGet`, and when it depends on a read of the step or on an operation that the Worker already added. Each other
dependency must be a `get` that completed. The Worker writes the value from its item into the operation as a literal,
so the step does not carry the item. The Worker does not add the operation when that value skips the operation or is
not a valid key, or when the elements of a `forEach` come from that item. The operation then waits for the answer of
the step.

**A part of a `forEach`.** The elements of one `forEach` can be in more than one partition. Each partition continues
from the elements that it has. The partition does not know the position of an element in the whole list, so a local
answer names its read by the operation and the keys. The Worker takes a local answer only when the same partition gave
the item of the read in the same step. A local answer of another partition, or of another step, can be older than that
item. Elements of one partition with the same keys share one local answer.

**A part of a query.** A query that a router divides over range partitions is not complete in any one of them. The
partitions do not continue from it. From milestone 5, the first range partition can complete a query with a `limit`,
and then continues from it (section 4.2.7).

**Errors and full answers.** A partition stops the continuation at the first local read that fails or that does not
fit. The results of the step and the local answers before that point stay valid. The Worker then sends the read
itself. A failure thus gives the same error as with no continuation, with the position of the element. The reads of the
step have priority: a local read never takes the space of one of them.

**The scope check:**

- **A get or a `forEach` element** is local when `call.owns(key)` is true.
- **A query** is local only when the scope holds its whole interval. A check of one key is not sufficient, because a
  range partition can hold only a part of the sort keys of a promoted hash key. The partition checks that `call.owns`
  is true for the start of the interval, and that the interval ends at or before `call.ownedSliceEnd(start)`. This is
  the check of `#assertOwnsInterval` in `server/custom-operations.ts`. The two features share one function,
  `ownsInterval` in `server/owned-interval.ts`.
- **A query that the scope holds only in part** goes whole to the frontier. The partition does not read its part of
  the query. The next step plans the query over the range partitions of the interval (section 4.2.7).

The handler is synchronous, so no answer of the scope check is kept across an `await`.

**During an import,** the runtime runs the step on the source (`whileMigrating: "read_source"`). The handler never runs
on the partition that imports. The scope of the call is then the slice of the partition that imports. The source holds
every row of that slice, so it continues each dependent read inside the slice. A read outside the slice goes to the
frontier. A key of a promoted routingHash is outside the slice of a hash child, because its range tree owns it.

**Scheduling in the Worker.** The Worker does not use waves. When a step answer arrives, the Worker sends its
frontier at once, grouped by partition. It coalesces for one microtask, so that answers that arrive together share
RPCs. A slow partition then delays only its own dependents. A partition can get more than one step at the same time.

**The option `graphLocalContinuation: false`** of the client is internal. It turns the continuation off. It is a kill
switch, and the property test of section 4.2.18 uses it.

#### 4.2.13 Errors in milestones 1 and 2

The first read that fails makes the whole graph fail. The method throws, and returns no partial result.

- **The error is the error of the read.** It keeps the class and the code that the partition or the client raised.
  Examples: `read_conflict`, `read_graph_item_not_found`, a projection error, and `partition_migrating` after the
  retries. The caller handles the same codes as for the other methods.
- **The error names the operation.** It gets the attribute `graphGet: { op, index? }`. `op` is the name of the
  operation. `index` is the position of the element in a `forEach`.
- **The error carries `meta`** with the partitions that answered so far, as the errors of `transactGetItems` do
  (`withMetaSoFar`).
- **One error.** When more than one read fails, the Worker throws the first failure that it sees. Then it sends no
  new step, and it ignores the answers of the steps in flight.
- **The Worker retries a step** with the retry policy of `getItem` (`#retryPolicy(true)`). It sends the step again
  after `partition_migrating` and `protocol_version_unsupported`, until `partitionMigratingRetryDeadlineMs`. It also
  sends the step again after a transient fault of the runtime, up to `retry.maxAttempts`. Every other error fails the
  graph at once. A `transactGet` has the retries of `transactGetItems`, which do not cover `read_conflict` and
  `pending_write`.
- **`failurePolicy: "fail_fast"`** is a policy that the runtime already has. The step answer has no failure parts.
- **A retry is the whole graph again.** It is always safe, because the graph is read-only. The caller decides from
  the code if a retry can succeed.

The result types of milestones 1 and 2 hold only these outcomes: `ok`, `skipped`, and `unprocessed` with
`response_too_large` or `dependency_unprocessed` (section 4.2.15).

#### 4.2.14 Milestone 3: an outcome for each operation, and resume

Milestone 3 adds the option `onFailure: "collect"`. The default stays `"throw"` (section 4.2.13), so milestone 3 does
not break the callers of milestones 1 and 2.

With `"collect"`, a failed read fails only its own branch. The method does not throw after I/O starts. Each
operation, and each element of a `forEach`, has one outcome:

| Outcome | Meaning | Can a retry succeed? |
| --- | --- | --- |
| `ok`, with `count` | It ran. | — |
| `skipped`, with a reason | The graph decided not to run it. It is a success. | — |
| `unprocessed`, with a `code` | It did not run, or a transient error stopped it: a transport error, `partition_migrating`, `read_conflict`, `response_too_large`, `dependency_unprocessed`. | Yes |
| `rejected`, with a `code`, and an `error_id` except for `dependency_rejected` | The same request fails the same way again: a projection that is not valid, `read_graph_item_not_found`, `read_graph_key_type_invalid`, `dependency_rejected`. | No |

In milestone 4, `response_too_large` moves from `unprocessed` to `rejected` (section 4.2.15).

`classifyBatchFailure` in `shared/batch-failure.ts` gives the outcome of an error, as for a read of `batchGetItems`.
A `forEach` that ran is `ok`, also when some of its elements failed.

The result gets three fields:

```ts
complete: boolean; // no operation, and no element of a forEach, is unprocessed or rejected
failures: { op: string; index?: number; outcome: "unprocessed" | "rejected"; code: string }[];
retry?: GraphGetItemsOptions; // a graph that reads what is unprocessed. Absent when nothing is unprocessed.
```

**The outcome of a dependent.** The Worker binds the values of the parents that completed, also when another parent
failed. It then applies the first rule that matches:

1. A parent that completed skips the operation: it is `skipped`, with the reason of section 4.2.5.
2. A parent is `rejected`: the operation is `rejected` with `dependency_rejected`. When a value of a parent that
   completed gives an error, the operation is `rejected` with the code of that error. Examples are a value that is not
   a valid key, and an absent `path` with `onMissing: "fail"`.
3. A parent is `unprocessed`: the operation is `unprocessed` with `dependency_unprocessed`.

The rules have four effects:

- With `"throw"`, an error of rule 2 makes the graph throw.
- Rule 2 comes before a `skipIf` over the parent that failed. The operation is then `rejected`, also when that
  `skipIf` is true. A value that is not valid thus needs a `skipIf` over the item that has the value.
- The outcome uses only the parents that the Worker knows at that time. When more than one rule applies, the `reason`
  of a skip, or `dependency_rejected` in place of a skip, can thus differ from a call with no fault.
- The Worker reads the array of a `forEach` only after all the parents completed. An absent array, or a value that is
  not an array, has an effect only then.

Thus `skipped` always means a decision of the graph, and `complete` is one check. A partial input never feeds a
dependent. When an element of a `forEach` is `unprocessed` or `rejected`, an operation with that `forEach` as its
`from` gets the same class of outcome. `rejected` wins when both are present.

**The `retry` graph.** `retry` is an ordinary graph that the caller can send, store, or change. It has each operation
that is `unprocessed`, and each `forEach` with an `unprocessed` element. A value from an operation that `retry` does not
have is a literal, as in the graph of a step (section 4.2.12). A `skipIf` over the item of such an operation was false,
so the Worker removes it. The retry thus reads no parent again only to find a key.

| What failed | What `retry` reads |
| --- | --- |
| A `get`, a `query`, or a `transactGet` | That operation, and its dependents. |
| A `forEach`, or one of its elements | The `from` of the `forEach`, all the elements, and each other `forEach` over that `from`. |

- **A `forEach` and its `from` are always in `retry` together.** No operation takes its elements from a literal. Also,
  the results of a `forEach` have the positions of the items of one read of `from`. When only `from` runs again, the
  positions of the old results can be wrong. The rule applies along a chain of lists.
- **`retry` has no `rejected` operation,** and no dependent of one. A `rejected` element of a `forEach` that is in
  `retry` runs again with the other elements.
- **`retry` can be the whole graph.** For example, two `forEach` operations over one `from` run again together, also
  when only one of them failed.
- **`retry` keeps the names and the options** of the operations, for example `projection` and `includeInResult`. It
  also keeps `onFailure: "collect"`.
- **Example.** In `slug → post → author`, the read of `author` fails. `retry` has one operation:

```ts
{ ops: { author: { op: "get", hashKey: "user#42", sortKey: "profile" } } }
```

**The results of a retry.** The result has only the operations of `retry`. The caller joins them with the results of
the first call by their names. The join has two rules:

- A new result replaces the old one, but a new result that is `unprocessed` as a whole does not replace an `ok`. This
  can occur for the `from` of a `forEach`, which was `ok` before. When the new result of `from` replaces the old one,
  the new result of the `forEach` also does.
- `partitionIndex` refers to the `meta` of its own call. The join must move it to the joined `meta`.

**Consistency.** A literal in `retry` can be older than the items that the retry reads. When `authorId` of the post
changes between the two calls, the retry reads the first author. The graph is not one snapshot (section 4.2.6), so its
guarantee does not change. A caller that needs the new keys sends the whole graph again.

**`FokosDBStd.graphGetItemsWithRetry`** sends the graph with `"collect"`, then sends each `retry` with backoff, and
joins the results with the two rules. It stops when one of these conditions is true:

- Nothing in the joined results is `unprocessed`. The result then has no `retry`.
- The attempts run out.

**The step.** The request of `apiGraphGetStep` gets the field `collect?: true`. The Worker sets it only for a graph with
`"collect"`. The handler of the partition reads it:

- **Without `collect`,** the handler throws at the first read that fails, as in milestones 1 and 2. A graph that fails
  does not wait for the reads that are left.
- **With `collect`,** the handler puts the outcome, the `code`, and the `error_id` of the read in its answer, and
  continues with the other reads of the step. The Worker does not send this read again. A transient error, for example
  `partition_migrating`, stops the call before the handler runs, and the retries of section 4.2.13 apply to the call.

A query over range partitions can have a part with an error. That error fails the whole query. A query with a `limit`
does not read the range partitions after its last item, so an error there has no effect (section 4.2.7).

The operation keeps `failurePolicy: "fail_fast"`, and the runtime does not change. A partition that cannot run its
handler at all, for example after a network fault, still fails the call. The Worker sends the call again, and after
the last attempt each read of the call is `unprocessed`. When the call went through a router, these reads can include
reads of a partition that answered. This is rare, because the Worker sends most steps directly to their owner. The
result stays correct, and `retry` reads them again.

The tests of milestone 3 send `retry` after a failure of each kind of operation, and compare the joined results with
the results of a graph that did not fail. A test with `"throw"` makes one read fail while another partition does not
answer, and the graph must throw at once.

#### 4.2.15 Limits

Milestones 1 to 3 have one limit of their own: the bytes of one step answer, `MAX_PAYLOAD_BYTES_PER_BATCH` (24 MiB).
The limits of the expression engine also apply to each read. Its result columns and the distinct values that its
dependents take from it are at most 48 together (`EXPRESSION_LIMITS.projectionEntries`).

- A partition adds each read to its answer while the answer stays inside the limit.
- A read that does not fit is `unprocessed` with `response_too_large`. Its dependents are `unprocessed` with
  `dependency_unprocessed`.
- The caller sends the graph again, or a smaller graph, for the `unprocessed` reads. From milestone 3, `retry` is that
  graph.

This rule has a defect. A read that is too large alone is `unprocessed` each time, so a caller that sends `retry` in a
loop never ends. Also, no limit applies to the items that a query scans or to the elements that a partition reads in
one call.

**Milestone 4 has one rule: a size limit gives `rejected`, and only a transient fault gives `unprocessed`.** Thus
`retry` never has an operation that its size stopped.

**The limit of one partition call.** The limit applies to all the reads of one handler call together, with the reads of
the local continuation. It has no separate number for a `forEach`: each element counts as the read that it makes.

| Number | Value | What counts |
| --- | --- | --- |
| Answer bytes | 24 MiB (`MAX_PAYLOAD_BYTES_PER_BATCH`) | The values of the answer, and an estimate of the other fields of each read. |
| Scanned items | 100,000 (`MAX_EVALUATED_ITEMS_PER_PAGE`) | One for a `get`. For a query, each item that it scans, also when the `filter` does not match. |
| Scanned bytes | 100 MiB (`MAX_EVALUATED_BYTES_PER_PAGE`) | The stored bytes of these items. |

- A partition runs its reads in the order of `readIndex`, and stops at the first read that goes above the limit. The
  reads after it do not run.
- When the read that stops the call is the first read, it had the whole limit, so it is too large alone. Its answer has
  the kind `too_large`, with the limit. Otherwise the read and each read after it have no answer in the step answer.
- The `merge` of a router uses the same rule for the answer bytes: a query whose joined answer is above the limit is
  `too_large`, and a read that does not fit after the others has no answer. When a part of a query has no answer, the
  whole query has no answer. From milestone 5, a `merge` joins only a query with no `limit`.
- **The Worker sends each read with no answer again,** in the next step to its partition. The caller sees only more
  steps in `stats`. Each step makes progress, because its read with the lowest `readIndex` always has an answer. For
  example, a `forEach` with 50 MiB of items in one partition needs three steps.
- When a read of the step has no answer, the step answer has no answer of the local continuation. The read runs again
  and can find a newer item, with other keys for the reads after it.
- The limit protects one handler call, so it applies to each range partition of a query. A query that is `rejected` can
  thus succeed after its range partition splits. From milestone 5, each step of a query with a `limit` has the whole
  limit of a call, and no limit applies to the items of all its steps together.
- The local continuation stops at the limit with no outcome. The Worker sends the reads that are left
  (section 4.2.12).

**The whole graph has no limit.** The results of a graph are in the memory of the Worker, which has 128 MB for all its
work. The other work of the Worker uses the same memory, so a limit of the graph cannot prevent an out-of-memory
error. The caller keeps the graph small with `limit`, `projection`, and `includeInResult: false`. A limit is a
follow-up (Appendix A.2).

**What the caller gets.** Each case has the code that FokosDB already uses for a read that is too large, and the limit
that stopped it:

```ts
{ outcome: "rejected", code: "response_too_large", error_id, limitBytes: 25_165_824 }
{ outcome: "rejected", code: "response_too_large", error_id, limitItems: 100_000 }
```

- `GraphRejected` and the entries of `failures` get the optional fields `limitBytes` and `limitItems`. `limitBytes` is
  the name in the error `transact_response_too_large`. An operation has one of the two fields.
- The dependents are `rejected` with `dependency_rejected`.
- With `"throw"`, the graph throws a `FokosValidationError` with this code. Its attributes have the same field, and
  `graphGet` with the name of the operation. Its message tells the caller to use a smaller key range, a `limit`, a
  projection, or `queryItems`. With `"throw"`, no result is `unprocessed` after this milestone.
- A `transactGet` keeps its own limit and its own error, `transact_response_too_large`.
- `response_too_large` keeps its meaning in `batchGetItems`: there it is `unprocessed`, and the next page has the item.
  In both methods, `outcome` tells the caller if a new call can succeed.

**`FokosDBStd.graphGetItemsWithRetry`** no longer examines `response_too_large`. It ends when nothing is `unprocessed`
or when the attempts run out.

#### 4.2.16 Performance

`D` is the number of levels that cross a partition boundary. The figures use `L_w = 80 ms` and `L_d = 5 ms` as
examples. TODO: measure both.

| Design | Latency | `D = 1` | `D = 3` |
| --- | --- | --- | --- |
| Milestone 1, waves | `(levels) × L_w` | 160 ms or more | 320 ms or more |
| Milestone 2, local continuation | `(D + 1) × L_w` | 160 ms | 320 ms |
| Milestone 2, all in one partition | `1 × L_w` | 80 ms | 80 ms |
| A partition as a hub (Appendix A.1), best case | `L_w + D × L_d` | 85 ms | 95 ms |

- **The main gain of milestone 2:** a chain inside one hash key completes in one `L_w`, at any depth. Examples are the
  order and its lines, or the post and its comments. The data model gets this when it puts related items under one
  hash key.
- **Other local reads:** hash keys that share a leaf continue locally, because the scope check is exact. A promoted hash
  key continues locally while the sort keys stay in the interval of the range partition. The option
  `boundaryRestriction` of a table keeps related sort keys in one range partition more often.
- **RPC count:** the Worker sends at most one step to each partition for the reads that are ready at the same time,
  without the retries.
- **A query with a `limit`:** from milestone 5, it makes one `L_w` for each range partition that it reads. It usually
  reads one, because a range partition holds many more items than a `limit`.
- **Bytes:** a derived value replaces the item that it comes from on the network (section 4.2.4).
- **Learned routes:** each step answer carries the routing metadata of today. The topology cache then improves the
  grouping of the next step.

#### 4.2.17 Invariants

| Invariant | Mechanism |
| --- | --- |
| The Worker evaluates no expression. | The partition of `from` computes each derived value (section 4.2.2). |
| A partition continues only the reads in the scope of its call. | `call.owns` for a key, and also `call.ownedSliceEnd` for a query, for its own shard group only. |
| A step during an import reads only rows that the source holds. | `read_source` runs the step on the source, and the scope is the slice of the partition that imports. |
| The reads of one shard group that are ready at the same time make at most one step for each partition. | The Worker groups them with `FokosShardingClient.plan`. |
| When each read fits alone in one call, the result is the same with and without the continuation. | One function binds the keys in the partition and in the Worker. The Worker uses a local answer only for a read that it binds itself, and sends each read again that did not fit (section 4.2.15). |
| One step answer stays under the RPC limit. | A read that does not fit is not in the answer (section 4.2.15). |
| From milestone 4, a retry cannot fail only because of a size. | A size limit gives `rejected`, and `retry` has only `unprocessed` operations (section 4.2.15). |
| A query in a result is complete. | A query that does not fit gives no items, and an answer with `next` completes no query (section 4.2.7). |
| From milestone 5, a query with a `limit` reads no range partition after the one that has its last item. | The runtime sends the query to one range partition for each step (section 4.2.7). |
| The graph is read-only. | `apiGraphGetStep` is `readOnly: true` with the `read` admission tag. |

#### 4.2.18 Testing

- A property test compares the results with `graphLocalContinuation: false` and with the continuation on. The results
  must be the same.
- Each milestone writes its own tests with its implementation. The tests cover the graph during a split, a
  promotion, and an import.
- The tests of `forEach` have arrays of objects, of text, of text that holds JSON, of numbers, of booleans, and of
  null. They also have an absent path and a value that is not an array.
- The tests of milestone 2 have a query of a promoted hash key whose interval crosses a range boundary. The results
  must hold the items of both range partitions.
- A test makes a step fail one time with a transient fault. The graph must succeed.
- The tests of milestone 4 have, for each number of the call limit, a read that is too large alone and reads that are
  too large only together. The first one is `rejected`. The other ones give the results of a graph with no limit.
- A property test with small limits compares the results with the results of a graph with the usual limits, with and
  without the continuation. The test replaces the constants of the limits. No result is `unprocessed` when no call
  fails.
- The tests of milestone 5 read a promoted hash key over three or more range partitions, in the two directions:
  - A `limit` that the first range partition fills makes one step. The other range partitions get no call, and a fault
    or a part that is too large in them has no effect.
  - A `limit` that crosses one or more range boundaries, also with a `filter`, gives the items and the `scannedCount`
    of one range partition with the same items.
  - The results are the same after a stale route, during the import of a range partition, and after a split between two
    steps.
  - A fault in a later step gives one outcome to the query, with no items.
  - The dependents of a query that the first range partition completes run in the same call.
- The property test of the continuation also compares each random graph with the same graph over a table with one
  partition, before and during the splits. The graphs have queries with a random `limit`.

#### 4.2.19 The wire format

The step crosses an RPC boundary, so the rules of `docs/agent-plans/2026-12-09-wire-protocol-version.md` apply:

- The request type and the answer type of the step are in `protocol/fokosdb/`. `{ ref: "element" }` is a new member of
  the expression trees in `protocol/fokosdb/expressions.ts`. The public graph types stay in `shared/`.
- `PartitionWireOps` gets the entry `apiGraphGetStep`.
- **Before the first stable release,** each milestone can change the step with no new protocol level.
- **After the first stable release,** each milestone that changes the step raises the level, and the reader comes
  first. For milestone 1, a release adds `apiGraphGetStep` to the partition, and the next release adds
  `graphGetItems` to the client. Milestone 2 adds the downstream graph to the request. Milestone 3 adds the
  field `collect` to the request, and the errors of the reads to the answer. Milestone 4 adds the kind `too_large` to
  the answer, and lets a read have no answer. Milestone 5 adds `limit` to a read and `next` to a query answer. Each
  needs the same two releases.

## 5. Alternative Options

- **Snapshot consistency across the whole graph** (`consistency: "snapshot"`). It costs too much, so the graph does
  not offer it. Each part of the graph that one partition completes in one handler call is already one snapshot. The
  design uses the method of `#readTransaction`: two reads, then a compare.
  1. Phase 1 is the graph itself. Each step reports `hasPendingWrite`, `version`, and `maxDeletedV`, as
     `txReadForTransaction` does. A pending write aborts the graph with `pending_write`.
  2. Phase 2 is one parallel round to each partition that phase 1 touched. It reads each item again with a key-only
     projection, and runs each query again with a key-only projection.
  3. The Worker compares each item as `#readTransaction` does. Each query compares its list of keys and versions.
  4. A difference aborts the graph with `read_conflict`.

  The costs: one more `L_w` round for each graph, a second read of each query range, and more aborts when the graph
  is large and its steps take a long time. A `retry` graph cannot give a snapshot, because a snapshot needs both phases
  over every item. When one partition completed the whole graph in one handler call, phase 2 is not necessary.

- **A retry that takes the results of the first call** (`given: { post: <a result> }`). A result often does not have the
  values that a dependent needs. A projection can omit them, and `includeInResult: false` returns only a count. The
  Worker cannot compute them, because it evaluates no expression. A retry that also carries the internal state of the
  graph solves this, but it is large and opaque. The literal keys of section 4.2.14 are small and visible.

- **A rule to continue a query or a `forEach` that stopped at a limit.** It needs a cursor for each query, and a rule
  for the dependents of a part of a list. `queryItems` already gives pages. Section 4.2.15 rejects the operation.

- **Other ways to read a query with a `limit` over range partitions** (section 4.2.7):
  - **All the range partitions in parallel,** as in milestones 1 to 4. The query reads up to `n × limit` items, and it
    needs an answer from each range partition.
  - **The first range partition, and then all the others in parallel.** The query never makes more than two steps. But a
    query that needs one more item reads each range partition that is left, and the `merge` keeps its cut at `limit`.
  - **A router that visits the range partitions in order,** as the `walk` of `queryItems` does. A `walk` has one
    interval for each request, and a step has many reads. The other reads of the step also wait for the visits.

- **A callback API with automatic batching** (`db.readFlow(async (r) => { ... })`, a DataLoader). The executor groups
  the reads that the callback starts in one microtask. A closure cannot travel over RPC. Thus each level costs one
  `L_w`, and no partition can continue the graph. The callback synchronization point (Appendix A.3) gives the same
  flexibility only where the caller needs it.
- **A `batchGet` operation whose keys are one expression that returns an array.** The expression engine has no
  function that builds an array. A `forEach` with `do: { op: "get" }` gives the same reads.
- **String references,** for example `$steps.post.item.authorId`. They need a parser, and they overload `ref`.
  `{ from, ... }` and the typed references of the expression engine replace them.
- **A read coordinator Durable Object** that drives the whole graph near the data. The Worker drives the graph, and
  a partition can drive a part of it as a hub (Appendix A.1).
- **Answers sent directly to the Worker** through an RPC stub in the request, while only control data goes along a
  chain of hubs. It is not necessary without hubs.

## 6. Frequently Asked Questions

### Why is `graphGetItems` a separate read-only operation, and not one operation for reads and writes?

A read-only operation has no locks, no idempotency token, and no unknown outcome. A retry of any part is always safe.
It can use `read_source` during a migration, and the `read` admission tag. It can run on any node, in any order, any
number of times. This lets a partition continue the graph without a correctness argument for each hop. The split
follows `transactGetItems` and `transactWriteItems`.

### Does a custom operation replace local continuation?

No. A custom operation (`db.callPartition`) also runs a chain of reads in one partition, but the application must design
it. The application writes the handler, deploys it in the partition, and selects the route key. The handler fails with
`custom_operation_key_not_owned` when a key is in another partition, for example after a promotion.

Local continuation needs no design by the caller. The caller gives the graph, and each partition finds the reads that it
can run from the graph and from the keys in the scope of its call. The same graph stays correct after a split or a
promotion: a read that is not local any more goes to the frontier. A graph that is only partly local also gets the gain
for its local part.

### Why does the partition compute the derived values, and not the Worker?

Only a partition evaluates expressions (fact 7 of section 1.2). The partition computes the values in the statement
that reads the item, so no extra read is necessary. The item does not cross the network to give a key. The partition
also knows the next keys at once, which local continuation needs.

### Why does an item read in two steps give two versions?

The executor does not reuse an item from an earlier step. Each read is strongly consistent at the time of its read.
Two steps run at different times, so a write between them is visible to the second step.

### Why does milestone 1 fail the whole graph on one failure?

It keeps milestone 1 small. The step uses `fail_fast`, which the runtime already has. Milestone 3 adds the outcomes
and the resume, and keeps `"throw"` as the default.

## Appendix A. Future designs

### A.1 A partition as the hub of a part of the graph

A partition with a frontier can drive a part of the remaining graph itself, in place of a return to the Worker. It
sends the frontier to the owners with an internal `FokosShardingClient`, as the coordinator and the materialization
Durable Object do. It waits for the answers, and continues locally with them. The partition decides this locally.

Good cases:

- **The graph comes back.** The dependents of the frontier have keys that this partition owns. For example, the post
  in partition A names a list in partition B, and the list names comments under the hash key of the post. Without a
  hub, the path is A, Worker, B, Worker, A: three `L_w`. With A as the hub, the cost is one `L_w` and one `L_d`.
- **A small frontier with many levels after it.** One hop to one partition, followed by more levels.

The partition can find these cases in the graph. A derived value that refers only to keys of its own operations
(`{ from, key: "hashKey" }`) resolves to it. A literal key that it owns resolves to it.

The limits:

- The step request carries a hop budget and a deadline, so that the chain of hubs has a bound.
- A hot partition, for example a popular post, must not aggregate every graph that starts there. The partition
  can decline to be a hub when it is busy. Then it returns the frontier to the Worker.
- The answer bytes cross one more hop through the hub.
- A callback operation (Appendix A.3) stops the hub. Only the Worker can run it.

### A.2 Other extensions

- **A value from two operations,** for example `concat(a.x, b.y)`. The Worker binds the value that one parent returned
  as a literal. The partition of the other parent computes the expression.
- **Derived values in a query `filter`.** A leaf `{ from, path | key | expr }` in the condition tree. The Worker
  replaces it with `{ val }` before the step.
- **Nested `forEach`.**
- **A snapshot of keys from an array**, when the elements are in more than one partition. It is a separate
  operation, for example `{ op: "transactGetEach", from, path, hashKey, sortKey }`. `transactGet` keeps a fixed list
  of keys.
- **Batching in the Worker.** The Worker can hold a ready read for partition A when an answer from partition B can
  give more reads for A. Then A gets one step, not two.
- **A limit on the items and the bytes of a whole graph** (section 4.2.15). TODO: a follow-up.
- **Dedup of keys inside a step.** TODO: a follow-up.
- **Topology in the partition.** A partition can get the topology from the topology cache, as the Worker does, and
  route a frontier read deeper. It is an optimization: the forwarding of today is already correct.
- **Fused reads in one partition.** The gets of one hash key can be one `WHERE (routing_hash, hk, sk) IN (...)`
  statement.

### A.3 A callback synchronization point

An operation `{ op: "callback", after: [...], run: (results) => GraphGetItemsOptions }` runs in the caller Worker when
its inputs are known. It gets the results so far, and returns more operations, which join the graph. It is for a
decision that expressions cannot make. The callback costs one `L_w`. The operations that do not depend on it continue
at the same time. A partition cannot continue the graph past a callback, and cannot act as a hub past it.
