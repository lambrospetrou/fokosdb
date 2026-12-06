# RFC — FokosShardingClient: one caller layer that resolves, sends, and retries for the sharding runtime

**State:** Implemented
**Date:** 2026-09-26
**Author:** Lambros Petrou

**Status:** M1, M2, M3, and M4 are built. The text of each milestone describes the code before that milestone as
"now".
**Change:** The public error codes and the public error unions are open. Refer to [the open error codes RFC](2026-11-27-open-error-codes.md).

## Table of contents

- [1. Overview and context](#1-overview-and-context)
- [2. Goals and requirements](#2-goals-and-requirements)
- [3. Milestones](#3-milestones)
- [4. Proposed solution](#4-proposed-solution)
  - [4.1 High-level overview](#41-high-level-overview)
  - [4.2 Technical details](#42-technical-details)
  - [4.3 Future extensions](#43-future-extensions)
- [5. Alternative options](#5-alternative-options)
- [6. Frequently asked questions](#6-frequently-asked-questions)
- [7. References](#7-references)

## 1. Overview and context

`FokosShardingRuntime` (`docs/agent-plans/2026-09-19-fokos-sharding-runtime.md`) moved all routing inside a
Durable Object into `src/sharding/`. A partition resolves the owner of each key, forwards, and learns deeper
routes from the response envelope. The runtime is usable without FokosDB. `examples/http-api/src/demo2/` has two
hosts: a counter and a full-text search index.

The caller side has no equivalent layer. A Worker that calls a partition repeats five steps at each call site:

```ts
const ctx = router.rootContext(hashKey);                     // 1. always the root partition
const stub = partitionStubByName(env, ctx, ctx.doName);      // 2. the caller makes the stub
const envelope = await stub.apiGetItem(ctx, req);            // 3. the method name is the operation name
const { value, routing } = router.unwrap(envelope);          // 4. drops the internal route hints
// 5. retry and error handling, different at each call site
```

### 1.1 The current flows

| Flow | Call site | What it does |
| --- | --- | --- |
| Point operation | `FokosDB` `#putItem`, `#getItem`, `#deleteItem`; demo `increment` and `addDoc` | Root context, one RPC, unwrap. `FokosDB` does not retry. The demos retry when the error text contains `"partition_migrating"`. |
| Range operation | `FokosDB` `#queryItems`; demo `search` | Root context. The partitions plan the range frontier. |
| Write transaction | `FokosDB` `#transactWriteItems` | Each item carries its root context. `singlePartitionTarget` compares the root `doName`s to select the fast path. The coordinator call retries `partition_migrating` with `tryWhile` until a deadline. The coordinators send to their participants with their own `tryWhile` retries. |
| Read transaction | `FokosDB` `#readTransaction`, `#readSnapshotFastPath` | Groups the items by root `doName`, then runs two phases. Each phase retries any error up to 5 times. The fast path retries a retryable error up to 3 times. |
| Tree inspection | demo `collectTree`; `test/sharding/counter-table.ts` `tree` | Each one reads its host statistics and follows the children by hand. |
| Destroy | `FokosRouter.walk` | Used by `FokosDB.destroy` and by the demo `resetTree`. |
| Errors | `withFokosErrors` in `db.ts` | Turns the routing that a partition attaches to an error into the public `meta`. |

### 1.2 The problems

1. **The caller learns nothing.** `FokosRouter.unwrap` removes `_rangeAncestors`. Every request enters at a
   root. A key under a hash tree of depth D, or under a range tree, pays every router hop on every request.
2. **No single place makes stubs.** `FokosDB` uses `partitionStubByName`, which applies the jurisdiction and the
   location hint. The demos use `idFromName`, which ignores the jurisdiction. The runtime already takes a
   `stub(ctx, doName)` callback from its host. The caller side has no such callback.
3. **Each call site has its own retry.** The rules differ, and no single place names them.
4. **The fast-path hint is coarse.** Two keys under one root but in two different leaves pass the client check.
   The partition then answers `not_applicable`, and the transaction pays one extra round trip.
5. **The caller must remember the entry partition.** A router does not list itself in `servedBy`. So the demo
   `traceOf` needs the entry reference from the caller.
6. **`walk` means destroy.** `FokosRouter.walk` fences each partition with `fokosPrepareDestroy`. The fence stops
   the partition for good. A caller that only reads the tree cannot use it. So the demos and the tests write
   their own traversal.
7. **A write can wait for as long as a promotion is held.** The problem has four steps:
   1. A hash partition resolves key `k`. Its promotion Bloom filter gives a false positive for `k`, while the
      promotion of `k` itself is `queued` or `planned`.
   2. The partition forwards the write to the range root of `k`. The promotion is held before its cutover, so that
      range root exists and is a target in `awaiting_data`.
   3. The target answers `partition_migrating`. `#fallbackAfterMiss` does not fall back on that code, so the hash
      partition returns the error.
   4. Every retry takes the same path until the source cuts over. A promotion does not cut over while a
      transaction lock is on its key (`beforeCutover` in `do-partition.ts`). A lock in quarantine holds it until
      `debugForceResolveTransaction`.

   This case is rare. Section 4.2.10 lists every path that sends a request to a target before its first page, and
   shows that this is the only one now. The wait is long only because a promotion waits for the locks of its key.
   `docs/ideas/2026-09-26-promotion-moves-its-locks.md` records that cause.
   UPDATE: see `docs/agent-plans/2026-09-29-promotion-moves-its-locks.md` section 1.1 for changes.

This document solves problems 2, 3, 6, and 7. It also adds the caller layer where a caller-side route cache
connects later. That cache solves problems 1 and 4. Section 4.3.1 gives an optional solution to problem 5. The cache is separate work (section 4.3.1), and it depends on
the fix of problem 7.

### Glossary

| Term | Meaning in this document |
| --- | --- |
| client | One `FokosShardingClient` instance. It serves one shard group. |
| caller | The code that uses a client: a Worker, `FokosDB`, or a Durable Object that calls another shard group. |
| entry | The partition that receives the first RPC of a request. Every resolve in this document returns a root. |
| retry | Send the same request to the same entry again, after a delay, when the retry policy of the caller allows it. |
| group | A set of route keys that resolve to one entry. |
| owner, router | As in the runtime spec: a partition that serves its keys locally, or one that forwards every key after a split cutover. |
| source, target | As in the runtime spec: the partition that repartitions, and a partition that receives a slice of it. |

## 2. Goals and requirements

### 2.1 In scope

- `FokosShardingClient<TPolicy, Ops>`: resolve an entry, make the stub, send the operation, retry by the policy
  of the caller, unwrap, and report the cost of the call.
- `resolveAll(keys)`: groups unrelated route keys by entry, for batch operations and for transactions.
- `walk()`: a read-only traversal of the partitions, separate from destroy.
- `destroy()`: the fenced destroy traversal, with a name that says what it does.
- `FokosDB`, the demos, and the tests use the client. Their own routing, retry, and traversal code goes. Their
  retry rules move into retry policies without change.
- The runtime counts every outbound RPC in `forwardCount`, and also an RPC that failed without routing.
- The request to the coordinator carries the table topology once, and each item carries its keys only.
- A partition that followed its Bloom filter to a target without data resolves the key again without the filter.
- `fokosdb/sharding` exports every error category and every code that the sharding runtime raises. From M4,
  `fokosdb/sharding/client` exports them.
- The sharding library has a client entry and a server entry, as FokosDB has.

### 2.2 Out of scope

- **The caller-side route cache, and the fallback after a stale cache entry.** Section 4.3.1 records the rules
  that the cache work must keep. The client of this document has the place where the cache connects: every entry
  comes from `resolve`, `resolveRange`, or `resolveAll`.
- **Batch item operations.** `resolveAll` supports them. The operations themselves are separate work.
- **A shared route spec.** Each call passes its route key explicitly. A spec that both the host `operations()`
  and the caller import, so that the key extractor exists once, is a later change.

### 2.3 Requirements

- **The client must never import a Durable Object class as a value.** The rule of `AGENTS.md` applies. The client
  goes into the client bundle of `FokosDB`.
- **The stub callback has the runtime's contract.** It is `FokosRuntimeOptions.stub`: the host applies the
  binding, the jurisdiction, and the location hint.
- **The client must send the same RPCs as now.** It sends each request to the root that the current code
  selects. It retries by the same rules as the current call site.
- **The client must not retry by itself.** It retries only when the caller gives a retry policy. The client cannot
  know if an operation is idempotent (section 4.2.4).
- **`walk` must not change partition state.** It makes no fence. It creates no identity, so it bootstraps no root.
  It can start a cold Durable Object, and the start writes the schema of that object (section 4.2.6).
- **The internal hints stop at the client.** A result or an error that leaves the client carries
  `FokosPublicRouting`, without `_rangeAncestors`.

## 3. Milestones

Each milestone ships and is useful alone.

### M1 — The client, the retry policy, and the walk and destroy split

- Add `FokosShardingClient` with `resolve`, `resolveRange`, `resolveAll`, `point`, `range`, `send`, `walk`, and
  `destroy`. Every resolve returns a root context.
- Add `FokosRetryPolicy`. Move the retry rules of `FokosDB` and of the demos into policies.
- Count every outbound RPC in `forwardCount` (section 4.2.4).
- Add `role` to `FokosStatusPage`, so that `walk` reads the role and does not derive it from repartition states.
- Move the codes that the sharding runtime raises into tables of the sharding library, and export them and the
  error classes from `fokosdb/sharding` (section 4.2.1).
- Remove `FokosRouter.walk`. `FokosRouter` keeps `rootContext`, `allRoots`, and `unwrap`.
- Move `FokosDB`, the demos, and `test/sharding/counter-table.ts` to the client. `FokosDB.destroy` calls
  `destroy()` on its coordinator client, then on its partition client.
- Delivers: one place for stubs and retries, a read-only walk, the cost of each call, and the same RPCs as now.

### M2 — The coordinator request carries the table topology once

- `initiateWrite` takes the table topology once, and items without `partitionContext`. This is a breaking change
  of the coordinator request (section 4.2.9).
- The coordinator resolves and groups the participants with its own `FokosShardingClient`. It sends to them with
  `send`.
- This milestone is separate because it changes the coordinator protocol code in
  `do-transaction-coordinator.ts`.

### M3 — A Bloom hit that names a target without data resolves again

- A target in `awaiting_data` adds `attributes.importState: "awaiting_data"` to the `partition_migrating` of its
  lifecycle gate (section 4.2.10). The code does not change.
- `#fallbackAfterMiss` and `#forwardRangeVisit` resolve again without the Bloom filter when a forward that the
  Bloom filter selected gets that error.
- The fallback removes the node of the target from the routing of the request, because the target ran no handler.
- This milestone comes after M1 and M2 because it changes the runtime and not the client.
- Delivers: the fix of problem 7. The caller-side route cache uses the same marker for its fallback
  (section 4.3.1).

### M4 — The sharding library has a client entry and a server entry

- Replace `fokosdb/sharding` with `fokosdb/sharding/client` and `fokosdb/sharding/server` (section 4.2.11). This is
  a breaking change of the package entries.
- A build check makes sure that the sharding client entry never reaches the runtime, the store, or the repartition
  flow.
- This milestone comes last because it moves only exports and changes no behavior.
- Delivers: a Worker that only calls partitions bundles the client part of the sharding library only.

## 4. Proposed solution

### 4.1 High-level overview

A caller makes one `FokosShardingClient` for each shard group. The client has the topology, the range config,
the policy, and a stub callback. It can also have a retry policy. The caller names the operation, the route key,
and the request. The client does the rest:

1. It resolves the entry. In this document, the entry is the root of the hash key.
2. It gets the stub from the callback. It calls the method that has the name of the operation.
3. On an error, it asks the retry policy. When the policy allows it, the client sends again to the same entry.
4. It removes the internal hints from the routing.
5. It returns the value, the public routing, and the cost of the call.

```
 Worker isolate                                         Durable Objects
 ┌──────────────────────────────────────┐
 │ caller ─► FokosShardingClient        │
 │             │ resolve: root of the hash key
 │             │ stub(ctx, doName)      │
 │             └─ send ────────────────────────► entry partition ─► ... ─► owner
 │                 unwrap ◄─ envelope ◄──────────────────────────────────┘
 │                 retry: by the policy of the caller, to the same entry
 └──────────────────────────────────────┘
```

A batch or a transaction calls `resolveAll`. The client groups the route keys by entry and keeps the item
positions. The caller sends one request for each group.

`walk` reads the tree and changes nothing. `destroy` fences and deletes every partition.

A partition that follows its Bloom filter to a target without data resolves the key again without the filter.
The exact resolution names the partition that owns the key now.

### 4.2 Technical details

#### 4.2.1 Placement

- `src/sharding/client.ts` holds `FokosShardingClient` and `FokosRetryPolicy`.
- `fokosdb/sharding` exports them. `fokosdb/client` re-exports them, as it re-exports `FokosRouter` now. From M4,
  `fokosdb/sharding/client` exports them (section 4.2.11).
- `db.ts` imports them by path. The `check-client-bundle` plugin and the size budget in `tsdown.config.ts` apply.
- The module does not import `runtime.ts`, `repartition-flow.ts`, or `sharding-store.ts` as a value. It uses
  `tryWhile` from `durable-utils/retries`. Both entries can import that package.

**The errors of the sharding runtime.** A caller of the runtime must check an error by its code with
`FokosError.isCode`, and not by its text. `FokosError.isCode` reads own properties only, so it works after an RPC
hop. Now, `fokosdb/sharding` exports only the `SHARDING_*` code tables. It does not export `FokosError` or the
category classes. The runtime also raises codes that are in the FokosDB tables of `shared/errors.ts`.

In M1, the sharding library owns every code that it raises:

| Code | Now | After M1 |
| --- | --- | --- |
| `partition_migrating` | `UNAVAILABLE_CODES` | `SHARDING_UNAVAILABLE_CODES` |
| `key_encode_empty`, `key_not_well_formed_utf`, `partition_context_options_invalid` | `VALIDATION_CODES` | A new `SHARDING_VALIDATION_CODES` table in `sharding/errors.ts` |
| `invariant_failed`, `foreign_error` | `INTERNAL_CODES` | A new `CORE_INTERNAL_CODES` table in `shared/errors.ts` |

- **The code value, the category, and the segment of each code do not change.** So `FokosError.isCode` gives the
  same result, the `error_id` values do not change, and the public codes of FokosDB do not change.
- **`invariant_failed` and `foreign_error` stay in `shared/errors.ts`.** They are codes of the error system itself:
  `FokosError.wrap` raises `foreign_error`, and `shared/invariant.ts` and `shared/sql-cursor.ts` raise
  `invariant_failed`. `shared/errors.ts` imports nothing, and `sharding/errors.ts` imports it. So a move into
  `sharding/errors.ts` makes an import cycle. `CORE_INTERNAL_CODES` holds only these two codes, and
  `FOKOS_CODE_TABLES` includes it.
- **Each code is in one table only.** The move deletes the code from its old table. The segment uniqueness test in
  `errors-operations.test.ts` fails when a code is in two tables.
- **FokosDB checks the moved codes as now.** `client/db.ts`, `server/do-transaction-coordinator.ts`,
  `shared/partition-context.ts`, and `shared/transaction-limits.ts` import the definitions from their new tables.
  `FokosAnyError` already includes `FokosShardingError`, and `FOKOS_LIBRARY_CODE_TABLES` already includes
  `FOKOS_SHARDING_CODE_TABLES`. So `FokosErrorCode`, `isFokosAnyError`, and a `switch` on the code still cover
  every moved code. `FokosAnyError` also gets `FokosInternalError<FokosCodesOf<typeof CORE_INTERNAL_CODES>>`.
- **`FokosShardingError` covers every code that the runtime raises.** It includes the new
  `SHARDING_VALIDATION_CODES` and `CORE_INTERNAL_CODES`. `FOKOS_SHARDING_CODE_TABLES` includes
  `SHARDING_VALIDATION_CODES`.
- The comment at the top of `sharding/errors.ts` changes. The current comment says that the codes a client
  handles stay in `shared/errors.ts`, and that stops being true.

`fokosdb/sharding` then also exports:

- `FokosError`, and the categories that the runtime raises: `FokosValidationError`, `FokosUnavailableError`,
  `FokosRoutingError`, and `FokosInternalError`.
- `isRuntimeRetryableError`.
- The types `FokosErrorOrigin` and `FokosErrorWire`.
- `SHARDING_VALIDATION_CODES` and `CORE_INTERNAL_CODES`, next to the `SHARDING_*` tables that it exports now.

It exports no FokosDB code table. `shared/errors.ts` is already on the allow list of the sharding bundle, so the
build check does not change.

#### 4.2.2 The client API

```ts
export type FokosRetryPolicy = {
	/** Called after each failed attempt. `nextAttempt` is 2 for the first retry. */
	shouldRetry(this: void, err: unknown, nextAttempt: number): boolean;
	/** Default 100. Must be less than `maxDelayMs`, as `tryWhile` requires. */
	baseDelayMs?: number;
	/** Default 2_000. */
	maxDelayMs?: number;
};

export type FokosCallOptions = {
	/** Replaces the retry policy of the client for this call. */
	retry?: FokosRetryPolicy;
};

export type FokosShardingClientOptions<TPolicy> = {
	topology: FokosTopology;
	rangeConfig: FokosRangeConfig;
	policy: TPolicy;
	/** The contract of `FokosRuntimeOptions.stub`. The stub must also have the `FokosShardingRpc` methods. */
	stub(this: void, ctx: FokosRouteContext<TPolicy>, doName: string): DurableObjectStub;
	/** Absent: no retry, as for the current point operations of `FokosDB`. */
	retry?: FokosRetryPolicy;
};

/** The cost of one client call over every attempt. */
export type FokosCallCost = {
	/** The RPCs that the client sent: the first send and each retry. */
	clientRpcs: number;
	/** The sum of `forwardCount` over every attempt, the failed attempts included. */
	totalForwardCount: number;
};

export type FokosCallResult<T> = FokosCallCost & { value: T; routing: FokosPublicRouting };

export type FokosResolvedGroup<TPolicy> = { ctx: FokosRouteContext<TPolicy>; indexes: number[] };

export class FokosShardingClient<TPolicy, Ops extends FokosOperationSpec> {
	constructor(opts: FokosShardingClientOptions<TPolicy>);

	// Resolve only. No I/O.
	resolve(key: RouteKey): FokosRouteContext<TPolicy>;
	resolveRange(input: FokosRangeInput): FokosRouteContext<TPolicy>;
	resolveAll(keys: readonly RouteKey[]): FokosResolvedGroup<TPolicy>[];

	// Resolve, send, retry, unwrap.
	point<K extends keyof Ops & string>(
		op: K,
		key: RouteKey,
		req: Ops[K]["req"],
		opts?: FokosCallOptions,
	): Promise<FokosCallResult<Ops[K]["res"]>>;
	range<K extends keyof Ops & string>(
		op: K,
		input: FokosRangeInput,
		req: Ops[K]["req"],
		opts?: FokosCallOptions,
	): Promise<FokosCallResult<Ops[K]["res"]>>;
	/** Sends to an entry that the caller selected. `keys` are the route keys of the request. */
	send<K extends keyof Ops & string>(
		op: K,
		entry: FokosRouteContext<TPolicy>,
		req: Ops[K]["req"],
		keys: readonly RouteKey[],
		opts?: FokosCallOptions,
	): Promise<FokosCallResult<Ops[K]["res"]>>;

	walk(opts?: { scope?: "all" | "owners" }): AsyncGenerator<FokosWalkNode<TPolicy>>;
	destroy(opts?: { onDestroyed?(ref: FokosPartitionRef): void }): Promise<void>;
}
```

- The client calls the stub method that has the name of the operation. The runtime already needs this rule,
  because it forwards by that name. The typed `Ops` spec is the one that the host gives the runtime.
- The constructor validates the topology and the range config, as `FokosRouter` does.
- A client is cheap to make. A caller can make one for each request.
- `range` sends a `FokosRangeInput` for routing. The request itself is the host type, and the client does not
  read it.
- `send` takes the route keys of the request. This document does not read them. The route cache uses them to
  learn (section 4.3.1). So the signature does not change when the cache arrives.

A call from a Worker to the search demo host:

```ts
const search = new FokosShardingClient<SearchPolicy, SearchOps>({
	topology: { shardGroup: "search_demo", rootTreesN: 1, hashSplitN: 2 },
	rangeConfig: { rangeSplitN: 2, rangeAncestors: { fromRoot: 0, fromLeaf: 3 } },
	policy: { promoteAtDocs: 5, rangeSplitAtDocs: 8 },
	stub: (_ctx, doName) => env.SEARCH_PARTITION_DO.getByName(doName),
});

const deadline = Date.now() + 15_000;
const migrating: FokosRetryPolicy = {
	shouldRetry: (err) => FokosError.isCode(err, SHARDING_UNAVAILABLE_CODES.partition_migrating) && Date.now() < deadline,
};
const { value, routing } = await search.point("addDoc", { hashKey, sortKey }, req, { retry: migrating });
const hits = await search.range("search", { hashKey, interval, descending: true }, req);
```

#### 4.2.3 Resolution

- `resolve(key)` returns `FokosRouter.rootContext(key.hashKey)`.
- `resolveRange(input)` returns the root context of `input.hashKey`. The entry partition plans the frontier, as
  now.
- `resolveAll(keys)` resolves each key as `resolve` does. It groups the keys by the `doName` of the entry. It keeps
  the input order inside each group. `indexes` gives the input positions of the keys of each group.

A group is a hint. A group whose entry is a root can hold keys in different leaves. So the operation on the
partition must be a `group` or a `single_owner` shape, and the runtime fans the request out below the entry.
`resolveAll` does not apply to range requests. A request that spans the sort-key axis uses `resolveRange`.

The route cache changes only these three methods. The rest of the client does not change when the cache arrives.

#### 4.2.4 The send pipeline

For `point`, `range`, and `send`:

1. Get the stub with `stub(entry, entry.doName)`. Call `stub[op](entry, req)`.
2. On an error, call `shouldRetry(err, nextAttempt)` of the call policy, or else of the client policy. When it
   returns true, wait with a jittered backoff between `baseDelayMs` and `maxDelayMs`, then go back to step 1.
   `tryWhile` has this behavior.
3. Unwrap the result with `FokosRouter.unwrap`. On an error, replace `routing` with the public form, then throw
   the same error object.
4. Return `{ value, routing }` and the cost fields.

**The caller decides the retry, because a refusal does not prove that nothing applied:**

- A `fail_fast` group runs its local part before it awaits the remote groups. When a remote group refuses, the
  local part has applied. The error has the code of the remote refusal.
- `initiateWrite` runs the whole transaction in its local handler. A state transition throws
  `partition_migrating` after a split moved the token. That can happen after the prepares were sent.

The runtime cannot tell a refusal in the lifecycle gate from a handler that threw part of the way through. The
caller knows if its operation is idempotent. So the caller gives a policy only for an operation that is safe to
send again, and the client has no default policy. The `FokosDB` operations that retry now are idempotent: the
reads, `txPrepare`, `txCommit`, `txCancel`, and `initiateWrite` with its idempotency token.

**The call cost.** `routing.forwardCount` comes from the final envelope only. It counts the
partition-to-partition RPCs of the response tree below the entry. It does not count the RPCs of the client.
Example: the first attempt fails with `partition_migrating`, and the retry succeeds at the root, which serves the
request locally. The call made 2 RPCs, and `forwardCount` is 0.

- `clientRpcs` counts every RPC that the client sent: the first send and each retry. The example gives 2.
- `totalForwardCount` is the sum of `forwardCount` over every attempt. A failed attempt adds the `forwardCount` of
  the routing on its error. An error without routing adds 0. The example gives 0.
- When the call throws, the client attaches the two fields to the error as own data properties, as the runtime
  attaches `routing`. `FokosDB` removes the two fields from a public error, as it removes `routing`.

**The runtime counts every outbound RPC.** Now, `RouteCollector.mergeForwarded` adds `forwardCount + 1` only when
the answer carries routing. So a forward that fails without routing is not counted. Example: a router forwards to
a hinted child without an identity, then falls back and succeeds. M1 changes the count:

- The runtime adds 1 to `forwardCount` when it sends an outbound RPC that carries the request. Two calls do this:
  `#forwardTo`, and the read-through call of the lifecycle gate.
- When the answer or the error carries routing, the runtime adds the `forwardCount` of that routing.
- A failed RPC without routing therefore counts 1.
- The read-through call handles an error as `#forwardTo` does. It merges the routing of the error, then it puts
  the routing of its own collector on the error.

`clientRpcs + totalForwardCount` is then the number of RPCs of the call, with two exceptions:

- When a `fail_fast` group throws, the count excludes the RPCs below the remote groups that did not answer yet.
  The RPC to each such group is in the count.
- When an attempt fails without routing, for example because its reply was lost, the count excludes the RPCs that
  the entry sent for that attempt.

The routing has three levels:

| Level | What it holds | Who reads it |
| --- | --- | --- |
| `envelope.routing` (`FokosRouting`) | Every partition that served a scope: `executed`, `merged`, or `read_through`. Each node has `hashDepth` and `rangeDepth`, and a range node also has `_rangeAncestors`. The routing also has `forwardCount` and `servedByTruncated`. | The client, before step 3. The route cache learns from it later. |
| `FokosPublicRouting` | The same list without `_rangeAncestors`. | The caller, in the result of `point`, `range`, and `send`. |
| `PartitionInfo` in the `FokosDB` `meta` | The executor node (`partitionInfoOf`), and the leaf nodes of `partitionMetas` (`leafPartitionInfo`). | The public `FokosDB` result. |

The runtime mapping in `withFokosErrors` stays in `FokosDB`. It is public error vocabulary, not routing.

#### 4.2.5 The retry policies of FokosDB and the demos

Each call site keeps its current rule and its current delays:

| Call site | Policy |
| --- | --- |
| `#putItem`, `#getItem`, `#deleteItem`, `#queryItems`, `#writeSingleShotFastPath` | None. |
| `#readSnapshotFastPath` | `isRuntimeRetryableError(err) && nextAttempt <= 3`, with `maxDelayMs: 3_000`. That is the `tryWhile` default that it uses now. |
| `#readTransaction`, both phases | `nextAttempt <= 5`. |
| coordinator call (`initiateWrite`) | `partition_migrating`, while `Date.now()` is before the deadline of `TX_COORDINATOR_MIGRATING_RETRY_MS`. |
| coordinator `txPrepare` | Every code except `partition_over_size`, and `nextAttempt <= 3`, as now. |
| coordinator `txCommit`, `txCancel` | The current rules of `runCommit` and `runCancel`. |
| demo writes | `partition_migrating`, for `RETRY_FOR_MS` (15 s). The check becomes `FokosError.isCode(err, SHARDING_UNAVAILABLE_CODES.partition_migrating)` in place of the text match. |

#### 4.2.6 walk

```ts
export type FokosWalkNode<TPolicy> = {
	ctx: FokosRouteContext<TPolicy>;
	kind: "hash" | "range";
	role: "owner" | "router";
	/** How the walk reached this partition. Null for a root. */
	parent: { ref: FokosPartitionRef; via: RepartitionKind } | null;
	importState: FokosImportState | null;
};
```

- `walk` is an async generator. It yields a parent before its children. A caller can stop early.
- It calls `fokosStatus` without `rootContext`, so it never creates an identity for an empty root. It skips a
  partition that has no identity.
- **The cost of a cold object.** A status call starts the Durable Object. The runtime constructor runs the sharding
  store migrations, and the host constructor runs its own migrations, for example in `PartitionDO`. So a walk
  writes the schema of every cold root it reaches. A walk always calls every root. On an unused table of
  `rootTreesN` roots, it starts `rootTreesN` objects, up to `FOKOS_HASH_PARTITIONS_MAX` (65,000). `destroy` has
  the same cost now. Section 4.3.6 gives an improvement.
- It removes duplicates by `doName`. One range root can be the promotion target of more than one hash partition.
- It makes no fence. The result is a best-effort snapshot. A split that runs during the walk can add a target that
  the walk does not see.
- `scope: "all"` (the default) yields every partition that has an identity: routers, owners, and targets before
  their cutover.
- `scope: "owners"` yields only the partitions that own a slice now. It excludes routers. It also excludes targets
  whose repartition has not cut over. The walk reads the repartition state from the status page of the parent.
- An owner can have children. A hash owner that promoted a key still owns its other keys.

**A walk is a topology snapshot, and never a source of row totals.** A caller must not sum the rows that the walked
partitions store, with either scope. The stored rows do not match ownership while a repartition runs:

- A split source keeps its item rows after the cutover. Its cleanup deletes nothing.
- A promotion source stays an owner of its other keys. It keeps the rows of the promoted key until its cleanup
  deletes them. Its target owns the same key after the cutover. A sum over the owners counts those rows twice.
- A target that imports after its cutover holds only part of its rows, and its source reads for it. A sum over the
  owners misses the rows that the target has not imported.

A caller that needs a total reads it through the host operations, which route by ownership. The demo `reconcile`
and the check of `settle` in `test/sharding/counter-table.ts` keep their own rules over the stored rows. The move
to `walk` in M1 does not change those rules.

`FokosStatusPage` gets a `role: "owner" | "router"` field, from `FokosLifecycle.role`.

#### 4.2.7 destroy

`destroy` is the current `FokosRouter.walk` traversal with one fixed visit:

1. For every root, and then for every target in post-order, call `fokosPrepareDestroy`. Pass the root context on a
   root only.
2. Read every `fokosStatus` page after the fence is set, and visit each target.
3. Call `fokosDestroy` on the partition. Ignore the error that `isDestroyAbortError` matches.
4. Call `onDestroyed(ref)` when the caller gave it.

`destroy` includes every partition that exists: routers, owners, and targets before their cutover. It removes
duplicates by `doName` over the whole traversal. A destroy that stops halfway can run again, because each parent
that remains still knows its children.

`FokosDB.destroy` calls `destroy()` on the coordinator client first, then on the partition client. A coordinator
drives each transaction in flight, so this order stops the drivers before the data goes.

#### 4.2.8 FokosDB on the client

| `FokosDB` method | After the change |
| --- | --- |
| `#putItem`, `#getItem`, `#deleteItem` | `this.#partitions.point("apiPutItem", { hashKey, sortKey }, req)`, and the same for the other two. |
| `#queryItems` | `this.#partitions.range("apiQueryItems", { hashKey, interval, descending }, req)` for each sub-query. |
| `#transactWriteItems` | The fast path applies when `resolveAll(keys).length === 1`. From M2, the coordinator request carries the table topology once, and the items carry no `partitionContext` (section 4.2.9). Before M2, `partitionContext` comes from `resolve(key)`. |
| `#readSnapshotFastPath` | The same `resolveAll` check, and the policy of section 4.2.5. |
| `#readTransaction` | Groups the items with `resolveAll`. Then it calls `send("txReadForTransaction", ctx, req, keys, { retry })` for each group, in both phases, with the policy of section 4.2.5. |
| coordinator call | `this.#coordinators.point("initiateWrite", tokenKey, req, { retry })`. `tokenKey` is the route key of the idempotency token. It replaces `tryWhile`. |
| `#destroy` | `this.#coordinators.destroy()`, then `this.#partitions.destroy()`. |

`FokosDB` takes the stub callbacks from `partitionStubByName` and `txCoordinatorStubByName`. `partitionInfoOf` and
`leafPartitionInfo` do not change, because they read `FokosPublicRouting`.

`resolveAll` groups by the root `doName`. That is the grouping of `singlePartitionTarget` and of
`#readTransaction` now. Both phases of a read transaction send the same groups.

#### 4.2.9 The coordinator request (M2)

**Now.** The Worker resolves every participant to a root:

- Each item of `initiateWrite` carries the full route context of the root of its hash key: `topology`,
  `rangeConfig`, the whole `FokosDbPolicy`, `partitionId`, and `doName`.
- The coordinator groups the participants by `op.partitionContext.doName`.
- It stores `tc_items.partition_do_name` for each item and `tc_participants.partition_context_json` for each
  participant. `txPrepare`, `txCommit`, `txCancel`, and recovery send to those stored roots.

**After M2:**

- **The request.** `initiateWrite` carries the table topology (`FokosTopology`) once. Each item carries its keys
  and its operation only. The range config and the policy come from the coordinator route context of the same
  request. `FokosDB` builds the coordinator client from the same table config, with the same `rangeConfig` and
  `policy`.
- **The resolution.** The coordinator makes a `FokosShardingClient` of the table topology, with the stub callback
  `partitionStubByName`. In `initiateWrite`, before the transition that writes `CREATED`, it groups the items
  with `resolveAll`. Every group is a root, as now.
- **The stored rows.** The coordinator writes `tc_items.partition_do_name` and
  `tc_participants.partition_context_json` from its own resolution. The columns do not change. `txPrepare`,
  `txCommit`, `txCancel`, recovery, and the migration of a coordinator split read the stored rows, as now. So the
  grouping stays the same for the whole protocol.
- **The sends.** The coordinator calls its participants with `send(op, storedCtx, req, keys, { retry })`, with
  the policies of section 4.2.5.
- **The idempotency hash.** `hashTransactionOperations` covers the keys and the operations, and not the contexts.
  The change does not affect it.

The reasons:

- The request is smaller. An item context holds the topology, the range config, the policy, and two identifiers.
  One root context with a jurisdiction and a location hint is 362 to 410 bytes in `v8.serialize`, for shard group
  names of 5 to 29 characters. At `MAX_ITEMS_PER_TX` (100) items, that is about 36 KB to 41 KB of repeated
  contexts in one request.
- The coordinator resolves its participants itself. When the route cache arrives, the coordinator connects its
  own cache in the same place (section 4.3.2).

The stale-transaction recovery of a partition calls a coordinator with `txCoordinatorStubForParticipant`. That
path does not change.

#### 4.2.10 A Bloom hit that names a target without data (M3)

**The lifecycle gate before M3.** A target in `awaiting_data` or `importing` runs `#whileImporting`:

- A `read_source` operation reads through its source with `fokosExecuteLocal`. While the source repartition is
  `queued` or `planned`, `resolveCallerSlice` in the source answers `repartition_not_cut_over`.
- Every other operation answers `partition_migrating`.

A target in `awaiting_data` has no page yet. It cannot know if its source has cut over, because the start
notification can be lost. Before the cutover, only the source can apply a write for the slice.

**The paths that send a request to a target before its first page.** A request gets to a partition by one of
these paths. Only one of them gets to a target before its cutover:

| Path | Can it name a target before its cutover? |
| --- | --- |
| The topology of a parent: a hash split or a range split. | No. A parent sends requests to its children only after its own cutover. |
| The route override of a promotion source. | No. The override names the range root only after the cutover. Before it, the key resolves to the source. |
| The hash arena and the learned range slices. | No. They learn a partition only from a response in which that partition served the request. A target before its cutover serves nothing. |
| The Bloom filter, for a key that no promotion moves. | No. The range root of that key does not exist. It answers `range_partition_not_initialized` without routing, and `#fallbackAfterMiss` already resolves again without the filter. |
| The Bloom filter, for a key whose own promotion is `queued` or `planned`. | Yes. The filter learns a key only from a response of a range partition, and that response comes only after the cutover. So a "yes" before the cutover is a false positive (1% by default), and it names a range root that exists. This is problem 7. |
| The caller-side route cache (section 4.3.1). | Not in normal use: it learns only from responses too. A cache that outlives a destroy can name a partition of a new table with the same name. That case has other costs (section 4.3.1), and it is not a reason for this change. |
| After the cutover, the topology or the override of the source. | Yes, and it is correct. The target owns the slice. `partition_migrating` is the right answer until the first page, and a retry to the same entry succeeds later. |

So the change must fix only the Bloom path, and must not change the answer after the cutover.

**The change.** The gate of a target in `awaiting_data` answers `partition_migrating`, as before, with
`attributes.importState: "awaiting_data"`. A target in `importing` answers without it.

- **`#fallbackAfterMiss`**: when the resolution came from the Bloom filter and the error is
  `partition_migrating` with `importState: "awaiting_data"`, the partition resolves the key again without the
  filter. `#forwardRangeVisit` does the same for a speculative visit.
- **The exact resolution knows the cutover.** It reads the topology and the route overrides:
  - Before the cutover, the route override of the key has a state that is not terminal, so the key resolves to
    the source. The source applies the write.
  - After the cutover, the key resolves to the target. The target answers the same error. This resolution did not
    come from the Bloom filter, so there is no second fallback, and the caller gets `partition_migrating`. That is
    correct, because the target owns the key now.
- **The fallback is safe for a write.** The gate raises the error before any handler runs, and a target in
  `awaiting_data` has no children, so the error comes from the partition that the sender called. Nothing applied.
  A plain `partition_migrating` does not prove this: a handler can raise it after part of the request applied
  (section 4.2.4). So the fallback reads the marker, and not the code alone.
- **The routing.** The sender removes the node of the target from its routing, with `RouteCollector.forget`,
  because the target ran no handler. The failed forward still counts in `forwardCount`.
- **The public codes do not change.** Every caller still gets `partition_migrating`. The marker is a detail in
  `attributes`.
- **The existing read fallback stays.** A `read_source` read in `awaiting_data` still reads through the source.
  Before the cutover, the source answers `repartition_not_cut_over`, and the `readOnly && notCutOver` fallback
  resolves again.
- **A lost start notification** ends as now: each refused request wakes the import of the target, and the
  fallback alarm pulls a page. The first pull after the cutover succeeds.

The cost: a request that the Bloom filter sends to a target before its first page pays one more RPC. This is the
same cost as the `range_partition_not_initialized` fallback.

#### 4.2.11 The sharding client and server entries (M4)

**Now.** `fokosdb/sharding` is one entry. It exports the runtime, the store, the repartition flow, and the
routing helpers together. A Worker that only calls partitions imports the same entry as a host Durable Object.
`fokosdb/client` re-exports `FokosRouter` from it.

**After M4.** The package has two sharding entries, as FokosDB has `fokosdb/client` and `fokosdb/server`:

| Entry | What it exports |
| --- | --- |
| `fokosdb/sharding/client` | `FokosShardingClient`, `FokosRetryPolicy`, `FokosRouter`, the route context types and validators, `PartitionIdHelper` and the context resolvers, `KeyCodec`, the hash primitives, the envelope and routing types (`FokosPublicRouting`, `FokosOperationSpec`, `FokosRangeInput`, `RouteKey`), the status types that `walk` yields, the sort-key interval helpers, and the errors of section 4.2.1. |
| `fokosdb/sharding/server` | `FokosShardingRuntime`, `FokosScheduler`, `FokosShardingStore`, `RepartitionSource`, `RepartitionTarget`, `RouteCollector`, `HashTopology`, `PartialRangeTopology`, `BloomFilter`, `collectBatch`, the host option and hook types, and every other export of `fokosdb/sharding` now. It also re-exports the client entry, so a host imports one entry. |

- `fokosdb/sharding` goes. The package is not released, so no compatibility period applies.
- `fokosdb/client` re-exports from `fokosdb/sharding/client`, and never from the server entry.
- The `check-client-bundle` plugin gets one more rule. The sharding client entry must never reach `runtime.ts`,
  `repartition-flow.ts`, `sharding-store.ts`, `scheduler.ts`, or `batch-scan.ts`. The rule of the current sharding
  entry, that it never reaches FokosDB modules, applies to both sharding entries.
- The sharding client entry gets a size budget, as the client entry of FokosDB has.
- A type-only import of a server type into a client module stays allowed, as now.

The code of `src/sharding/` does not move. Only the entry files and the build checks change. The exact export
list of each entry comes from the import graph: a module goes into the client entry when the client, `FokosRouter`,
or the public types need it.

#### 4.2.12 Performance

- The client sends the same RPCs as now, with the same retries.
- `resolve` and `resolveAll` run in memory, with no I/O.
- M2 removes the repeated route contexts from the coordinator request (section 4.2.9).
- M3 adds one RPC to a request that the Bloom filter sends to a target before its first page. It removes the
  retries that such a write pays now, which last until the cutover.

#### 4.2.13 Deployment and rollback

- M1 changes no RPC and no stored state. A rollback is a code revert.
- M1 adds `role` to `FokosStatusPage`. An older caller ignores the field.
- M1 changes the count of `forwardCount`: a failed forward without routing now counts 1. The public `meta` shows
  a larger `forwardCount` only for a request whose route had such a failure.
- M2 is a breaking change of the `initiateWrite` request. A coordinator of the new version does not accept the old
  request form. A Worker and its coordinators must run the same version. The package is not released, so no
  compatibility period applies.
- M2 does not change the coordinator tables. A transaction in flight keeps its stored root contexts.
- M3 adds one attribute to an error, and one fallback condition. The target and the sender are instances of one
  class, so they run the same version after a deploy. A rollback returns the Bloom path to `partition_migrating`
  for a write.
- M4 changes the package entries only. A rollback is a code revert.

#### 4.2.14 Testing

- **M1 equivalence.** The `FokosDB` suites and `examples/http-api/test/demo2.test.ts` pass with no change to their
  expectations.
- **Retry policy.** A client without a policy does not retry. A call policy replaces the client policy.
  `shouldRetry` gets `nextAttempt` 2 on the first retry. A read-transaction phase fails twice with a transport
  error, then succeeds, and the read transaction returns the result.
- **walk.** `scope: "owners"` during a split yields no router and no target before its cutover. `walk` on a table
  that was never used creates no identity.
- **destroy.** The current destroy tests pass.
- **Call cost.**
  - A call fails with `partition_migrating` once, then succeeds at a root that serves locally: `clientRpcs` 2,
    `totalForwardCount` 0, `forwardCount` 0.
  - A call fails once after one forward, then succeeds after two forwards: `clientRpcs` 2, `totalForwardCount` 3.
  - A call that fails reports the same fields on its error.
- **Forward count without routing.** A router forwards to a hinted child without an identity, then falls back and
  succeeds. `forwardCount` includes the failed forward.
- **Coordinator request.** `initiateWrite` items carry no `partitionContext`. The coordinator stores the root
  contexts that the current code stores, and the transaction commits.
- **A Bloom hit that names a target without data.**
  - A runtime test drives a Bloom false positive for a read and a write into the range root of a promotion that is
    held before its cutover. The Bloom filter of the source also says that the key is promoted. The source serves
    both, and the public meta names the source.
  - A write sent directly to a target in `awaiting_data` answers `partition_migrating` with
    `importState: "awaiting_data"`, and nothing applies.
  - After the cutover, a target without a page gets a write from the source through its route override. The
    source does not resolve the key to itself again, and the caller gets the same error.
  - `RouteCollector.forget` removes a node and keeps the forward count.
- **resolveAll.** Keys under two roots give two groups, and the positions map the results back to the input.
- **The errors.** A test imports `FokosError` and `SHARDING_UNAVAILABLE_CODES` from `fokosdb/sharding` (from M4,
  `fokosdb/sharding/client`), and a policy that uses `FokosError.isCode` retries a `partition_migrating` error that crossed an RPC hop. The current
  FokosDB error tests pass with no change to their expectations.
- **The bundle.** `pnpm build` passes the client bundle check and the size budget. After M4, the build fails when
  the sharding client entry reaches a server module.

### 4.3 Future extensions

#### 4.3.1 The caller-side route cache

A later document adds a route cache to the client. The cache changes only `resolve`, `resolveRange`, and
`resolveAll`. It learns from the internal routing before `unwrap`. It uses the marker of M3. That work must keep
these rules:

- **A cache hint never changes a result.** A miss, an old entry, a full cache, or no cache changes latency only.
  Partitions only split and never merge, so a partition that exists is a correct entry for the keys of its scope.
  A target before its first page is the one exception: it cannot apply a write. It answers `partition_migrating`
  with `importState: "awaiting_data"`, and the fallback test below treats that answer from the entry as a miss.
- **The fallback test.** A `hash_partition_not_initialized` or `range_partition_not_initialized` error without
  routing comes from the entry itself. A partition without an identity attaches no routing, and it refuses before
  it forwards. Nothing applied anywhere, so a fallback is safe for every operation. The same code with routing
  comes from below the entry. The entry hint is then still valid, and the client must not remove it. A
  `partition_migrating` with `importState: "awaiting_data"` whose raiser is the entry is also safe: the gate
  raises it before any handler runs. The client removes that hint and falls back, as `#fallbackAfterMiss` does
  for the Bloom filter.
- **The fallback removes one hint, and never a whole cache or a whole key.** A bulk removal sends every request of
  the removed keys to the roots, and overloads them.
- **The client classifies an entry from its `partitionId`, not from a record of how it resolved the entry.** A hash
  `partitionId` gives the root index and the depth. A range `partitionId` gives the hash key and the interval. So
  a fallback works for an entry that the caller selected with `send`, after a restart, and for a context that a
  coordinator stored.
- **The range entry rule.** A range request enters only at a partition whose interval contains the whole
  requested interval. It never enters by one key. `docs/ideas/2026-09-20-query-entry-point-into-a-range-tree.md`
  records the incomplete pages that the other rule causes.
- **The cache learns only from nodes of its own shard group.** An error can carry the routing of another shard
  group. A host handler that calls a different group, and lets the error escape, keeps that routing, because
  `#guard` does not replace routing that is already there. A `partitionId` does not contain the shard group, but
  the node `ref.doName` does, and `FokosPublicRouting` keeps `ref`. The cache learns a node only when
  `PartitionIdHelper.doName(topology.shardGroup, Uint8Array.fromHex(node.ref.partitionId))` equals
  `node.ref.doName`. The routing needs no new field.
- **The representation allocates what it uses, and can evict.** `HashTopology` reserves its whole budget when it is
  created, 1 MiB by default, and it never frees a block. One instance for each root index does not fit the 128 MB
  memory limit of a Worker isolate
  ([Workers limits](https://developers.cloudflare.com/workers/platform/limits/)).
- **One default cache for each isolate.** tsdown puts a module that more than one entry imports into a shared
  chunk. Now, `dist/client/index.js`, `dist/sharding/client/index.js`, and `dist/sharding/server/index.js` all
  import the one chunk that holds `router.ts` (`dist/sk-interval-*.js`). So a module-scope default
  instance in `route-cache.ts` is one instance for the isolate. A build check asserts that `route-cache.ts` is in
  a shared chunk, as `check-client-bundle` asserts the client imports.
- **A stale hint can create an empty object.** After a destroy, a cache in another isolate still names the deep
  partitions of the old table. A send to one of them starts the object, and its constructor writes the schema.
  The object has no identity, so no `walk` and no `destroy` reaches it. Its storage stays until a later split
  creates the same name. Section 4.3.6 removes this cost.

**An optional entry node in the routing, for traces.** With the cache, the entry can be a deeper partition, and
the caller cannot know which one the client selected. A router does not list itself in `servedBy`, so the routing
does not show the entry when the entry forwarded the whole request (problem 5). The cache work can add this:

- `FokosCallOptions.includeEntry?: boolean`. Default false. Only a caller that shows a trace or writes a debug log
  sets it.
- The client marks the first RPC of each attempt. The runtime does not copy the mark when it forwards.
- An entry that receives the mark adds its own node to `servedBy` with the role `entry`. `entry` has the lowest
  rank of the roles. So an entry that also served a scope keeps its `executed`, `merged`, or `read_through` node.
- `FokosPublicRouting` keeps the `entry` node. The `FokosDB` `meta` ignores it.

Until then, a caller that needs the entry calls `resolve(key)`, which gives the same root that the client sends to.

#### 4.3.2 The coordinator reaches the participant leaves

With the route cache, the coordinator resolves each participant to its leaf, stores the deep context, and learns
from each participant envelope. The cache lives at module scope in the coordinator isolate, and its key includes
the table topology. A coordinator serves one table, so one hot table in a Worker cannot evict the entries of
another table. A later resolver can back the cache with the storage of the coordinator. It can also load an
encoded topology through an `import` method.

#### 4.3.3 One resolver for the runtime and the client

The runtime and the cached client apply the same rules: the resolution order, the learn rules, and the fallback.
A later change moves `#resolve`, `#learn`, and `#fallbackAfterMiss` into one pure class with a cache interface.
The runtime backs it with `FokosShardingStore`. The client backs it with its route cache.

#### 4.3.4 Other extensions

- **Batch item operations.** A batch operation is a `group` shape on the host. The caller uses `resolveAll`,
  builds one request for each group, and calls `send` for each group in parallel. The positions in each
  `FokosResolvedGroup` map the results back to the input. A retry policy on a batch is correct only when the batch
  operation is idempotent (section 4.2.4).
- **The call cost in the public `FokosDB` `meta`.** `FokosDB` can add `clientRpcs` and `totalForwardCount` to
  `meta`. This spec keeps `meta` as it is now.
- **A shared route spec.** For example, `defineRoutes<SearchOps>({ addDoc: { shape: "point", key: (r) => ... } })`.
  The host spreads it into `operations()`, and the client reads the key from it. Then `point("addDoc", req)` needs
  no explicit key. The spec can also mark an operation as idempotent, and give its default retry policy.
- **Range entries for many intervals.** A `resolveRanges` helper with the range entry rule, for a scan over many
  intervals.
- **Resume a range query deeper.** A query that resumes from a cursor still routes by its full interval. A host
  that narrows its request to the cursor can route by the narrower interval, and enter deeper.

#### 4.3.5 A refusal that proves that nothing applied

The runtime can mark an error that it raised before any handler ran on the path of the request. The destroy
fence, the identity check, the admission, and the lifecycle gate raise such errors. A router that ran a local part
clears the mark. The client can then retry a marked error for every operation without a policy. This spec does
not add the mark, because the caller policies cover every current call site.

#### 4.3.6 Schema migrations on the first real request

The runtime and the host run their schema migrations in the constructor. So a status call, or a send to a
partition that does not exist, writes a schema into an object that holds no data. The migrations can run on the
first request that gives or finds an identity. Then a cold object without an identity keeps no storage. This is
out of scope now.

## 5. Alternative options

- **The target sends every request to its source before its first page.** The source runs the request as its
  owner before the cutover, and answers a new internal code after it. This fixes the Bloom path too, but it adds a
  second way into the source dispatch, only for a rare case. The sender already knows the cutover from its route
  overrides, so the fallback of M3 is enough. An earlier version of M3 built this, and it was replaced.
- **A new public code, for example `partition_awaiting_data`, in place of the marker.** A target in
  `awaiting_data` also gets every forward that comes after the cutover, which is the normal path until its first
  page. The new code would then reach every caller in place of `partition_migrating`: the retry policies, and the
  reasons of a cancelled transaction. The marker keeps the code.
- **Fall back on every `partition_migrating` after a Bloom forward.** A handler can raise that code after part of
  the request applied (section 4.2.4), so a fallback could apply a write twice. The marker comes only from the
  gate, before any handler.
- **The target asks its source in the background if the cutover happened.** This helps only a lost start
  notification, which the import wake and the fallback alarm already cover. A write before the cutover still
  fails on every retry.
- **A table generation in `FokosTopology`, against a cache that outlives a destroy.** The generation is part of
  every partition name, so an entry of the old table names no partition of the new table. It changes the
  identity of every partition, and each caller must get the new generation before it uses the new table. This
  spec does not address that case.
- **A default retry of `partition_migrating` in the client.** A `fail_fast` group and `initiateWrite` can raise
  that code after part of the request applied. A default retry applies a non-idempotent operation twice.
- **Callers group keys themselves for a batch.** Each caller needs the positions of its items in each group.
  `resolveAll` does it once.
- **Keep one `walk` with a fence option.** The fence stops the partition for good, and the two traversals visit
  in a different order. With two methods of two names, a caller cannot start a destroy by mistake.
- **Split a range request into visits on the caller.** The partitions already plan the frontier, and the merge
  logic belongs to the host. The caller selects one entry, and the partition plans from there.

## 6. Frequently asked questions

**Why is there no route cache in this document?** The cache needs a representation that fits a Worker isolate.
It also needs the fallback rules of section 4.3.1, and the marker of M3. This document builds the client that
the cache connects to, and it fixes the runtime first.

**Why does the client not retry by default?** A refusal does not prove that nothing applied (section 4.2.4). The
caller knows if its operation is idempotent. `FokosDB` and the demos pass their current rules as policies.

**Why does a target without data not send a write to its source?** The sender can fix it with less. Only a Bloom
false positive sends a request to a target before its cutover (section 4.2.10). The sender resolves the key again
without the filter, and its route overrides name the owner: the source before the cutover, the target after it.

**Why can a promotion wait for a long time before its cutover?** The FokosDB host holds a promotion while a
transaction lock is on its key (`beforeCutover`). A split does not wait: it copies its locks to its children in the
`pending_tx` stream, and that stream already copies the locks of a promoted key too.
`docs/ideas/2026-09-26-promotion-moves-its-locks.md` records the change that removes the wait, and what to check
first. UPDATE: see `docs/agent-plans/2026-09-29-promotion-moves-its-locks.md` for changes.

**Does the client change the public `meta` of `FokosDB`?** Only the count of `forwardCount`: a failed forward
without routing now counts 1. `meta` comes from `FokosPublicRouting`, which the client returns as
`FokosRouter.unwrap` does now.

## 7. References

References:

- `docs/agent-plans/2026-09-19-fokos-sharding-runtime.md`
- `docs/agent-plans/2026-09-19-durable-object-jurisdictions.md`
- `docs/ideas/2026-09-20-query-entry-point-into-a-range-tree.md`
- `docs/ideas/range-partition-id-hierarchy-encoding.md`
- `docs/ideas/topology-propagation-via-piggyback.md`
- `docs/ideas/2026-09-26-promotion-moves-its-locks.md` — UPDATE: see
  `docs/agent-plans/2026-09-29-promotion-moves-its-locks.md` for changes.
- `packages/fokosdb/src/sharding/router.ts`
- `packages/fokosdb/src/sharding/runtime.ts`
- `packages/fokosdb/src/sharding/repartition-flow.ts`
- `packages/fokosdb/src/sharding/envelope.ts`
- `packages/fokosdb/src/sharding/hash-topology.ts`
- `packages/fokosdb/src/client/db.ts`
- `packages/fokosdb/src/server/do-transaction-coordinator.ts`
- `examples/http-api/src/demo2/`
- [Workers limits](https://developers.cloudflare.com/workers/platform/limits/)
