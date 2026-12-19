# RFC — Custom partition operations

**State:** Implemented on 2026-12-10
**Date:** 2026-12-10
**Author:** Lambros
**Status:** All milestones are built.

## Table of contents

1. [Overview and context](#1-overview-and-context)
2. [Goals and requirements](#2-goals-and-requirements)
3. [Milestones](#3-milestones)
4. [Proposed solution](#4-proposed-solution)
5. [Alternative options](#5-alternative-options)
6. [Frequently asked questions](#6-frequently-asked-questions)
7. [References](#7-references)
8. [Appendix A. Later extensions](#appendix-a-later-extensions)

## 1. Overview and context

### 1.1 The problem

A FokosDB user can run only the operations that FokosDB defines: `putItem`, `getItem`, `queryItems`, and the others.
Each operation does one fixed action on the partitions that own its keys. A user who needs custom logic next to the
data must run the logic in the Worker. Examples of such logic:

- A read-modify-write of a counter.
- A check across some items of one hash key, and then a write.
- An aggregate over the sort keys of one hash key.

In the Worker, a read-modify-write is a `getItem` and a `putItem` with a condition. That is two round trips, and one
more pair each time that the condition fails because another writer changed the item.

A custom operation moves the logic into the partition. The user declares a named handler in their subclass of
`FokosDBPartitionDO`. The client routes the request to the partition that owns a key, and the handler runs there in
one synchronous step. That is one round trip, and no other request runs on the partition during the handler.

This is an API for users who know their data model. The handler is not limited to the key that routed the request.
It can read and write each item that the partition owns, and it must handle the case that a hash key is only partly
in the partition.

### 1.2 Facts of the current system

- Each public RPC method of `FokosDBPartitionDO` is one `this.fokos.dispatch(op, ctx, req)` call. `PartitionOps`
  declares each operation, and `operations()` gives its footprint, its execution, and its gates.
- The gates are static for each operation: `whileMigrating`, `readOnly`, `admissionTag`, and `localMode`
  (`FokosOperationGates` in `sharding/runtime-types.ts`).
- A `local` handler with `localMode: "sync"` runs in the same synchronous turn as the ownership check of the runtime.
  A handler that returns a thenable fails with `sharding_local_must_be_sync` (`#runLocal` in `sharding/runtime.ts`).
- Users already subclass `FokosDBPartitionDO` (`examples/http-api/src/index.ts`). The class has protected methods for
  a subclass, for example `fokosConfig()` and `fokosRuntimeConfig()`.
- A split or a promotion moves only the rows of the items table to the children. A row of any other table stays on
  the source, which becomes a router.
- A non-transactional write in `do-partition.ts` does these steps: `assertNotLocked`, then the condition, then
  `upsertNow` or `deleteNow`. `PartitionStore.upsertItem` and `PartitionStore.deleteItem` also write the change
  capture rows. The handler of a put checks `sizeRefusal` and reports growth with `signalGrowth`.
- `conditionalWrite` runs the steps of one item in its own `transactionSync`.
- The Durable Objects documentation states: "If `callback()` throws an exception, the transaction will be rolled
  back." The documentation does not describe a `transactionSync` call inside another `transactionSync` callback.
- In workerd, `transactionSync` is a SQLite savepoint (`DurableObjectStorage::transactionSync` in
  `src/workerd/api/actor-state.c++`): `SAVEPOINT _cf_sync_savepoint`, then `RELEASE`, or `ROLLBACK TO` and `RELEASE`
  on a throw. Its comment states that the constant name "works at any nesting depth". So a nested `transactionSync`
  that throws rolls back only its own writes, and the outer callback can catch the error and go on. After a critical
  SQL error, each level refuses to commit.
- The `admit` hook of the partition checks the size of the partition only for the admission tag `"write"`. The batch
  write uses the tag `"batch_write"`, and its handler checks the size for each put. So an over-size partition still
  applies a delete.
- `FokosShardingClient.call(op, span, req)` calls the stub method with the name `op`. `client/db.ts` encodes the
  keys, validates the options, and decodes the result inside each public method, for example `#getItem`.
- `FokosDBAPI` (`shared/transaction-api-types.ts`) is the public contract of the client. It joins `ItemPutter`,
  `ItemGetter`, `ItemDeleter`, `ItemQuerier`, `ItemScanner`, `GsiReader`, `ItemTransactor`, and `ItemBatcher`.

### 1.3 Ownership functions of the runtime

The storage order of the rows is `(routingHash, hashKey, sortKey)`. `routingHash` is the seeded hash of the hash key.
So rows are in the order of the hash of the key, and two hash keys that are next to each other have no relation.

- A **hash partition** owns an interval of `routingHash` values. It holds each of its hash keys with all sort keys,
  except a promoted hash key. A promoted hash key has a range tree of its own.
- A **range partition** owns an interval of `(hashKey, sortKey)` inside one promoted `routingHash`. It can hold a part
  of the sort keys of that hash key.

`owns(key)` on `FokosShardingRuntime` answers "does this partition own this key now". It reads only the topology and
the route overrides, never a cache. It does these steps:

1. It calculates the position `(routingHash(hk), hk, sk)` of the key.
2. When the position is outside the interval of the partition, it answers `false`.
3. On a hash partition: when the `routingHash` has a route override that cut over, the key is promoted and it answers
   `false`. Else, when the partition is a router, it answers `false`. Else it answers `true`.
4. On a range partition: it answers `false` on a router, and `true` on an owner.

`ownerCheck()` gives the same answer for many keys. It reads the router state one time.

`call.ownedSliceEnd(pos)` on `FokosLocalCall` gives the first position after `pos` that the call does not serve, or
`null` for the end of the table. It uses the scope of the call:

- In a normal call, the scope is the interval of the partition.
- In a read-through, the scope is the caller slice of the child that sent the request to its source.

In a hash scope, the end is the end of the hash interval or the first promoted `routingHash` after `pos`, whichever
comes first. In a range scope, the end is the end boundary of the range. The function does not check that the
partition owns `pos`. It fails on a router outside a read-through, and on a position of a promoted `routingHash` in a
hash scope.

Example. Hash partition P owns the `routingHash` values `[0x40, 0x80)`. `user#1` has the `routingHash` 0x52,
`user#2` has 0x61 and is promoted, and `user#3` has 0x77.

- `owns({ user#1, "a" })` is `true`. P holds all of `user#1`.
- `owns({ user#2, "a" })` is `false`, because `user#2` is promoted.
- `ownedSliceEnd({ 0x52, ... })` is `{ routingHash: 0x61 }`, and `ownedSliceEnd({ 0x70, ... })` is
  `{ routingHash: 0x80 }`.

Range partition R owns `user#2` from the sort key `"m"` to the sort key `"t"`, without `"t"`:

- `owns({ user#2, "p" })` is `true`, and `owns({ user#2, "a" })` is `false`.
- `ownedSliceEnd({ 0x61, user#2, "n" })` is `(0x61, user#2, "t")`.

Read-through example. P splits into C0 `[0x40, 0x60)` and C1 `[0x60, 0x80)`, and C0 still imports. A read for
`user#1` arrives at C0, and C0 sends it to P with the caller slice of C0. P is a router, so `owns()` answers `false`
for each key. In that call, `ownedSliceEnd({ 0x52, ... })` is `{ routingHash: 0x60 }`, the end of C0.

### 1.4 Glossary

- **Custom operation** — an operation that a user declares, with a name, a request type, a response type, and a
  handler.
- **Handler** — the synchronous function of a custom operation that runs on the partition.
- **Route key** — the `{ hashKey, sortKey? }` that the client routes a custom operation by.
- **Scope of the call** — the owned interval of the partition in a normal call, or the caller slice in a
  read-through.
- **Local API** — the synchronous item operations that a handler gets in its context. Each operation checks its keys
  against the scope of the call.

## 2. Goals and requirements

### 2.1 In scope

- A user declares named custom operations in a subclass of `FokosDBPartitionDO`. Each operation has its own request
  type, response type, handler, and `readOnly` flag.
- One RPC method, `apiCustom`, carries every custom operation. Each custom operation is its own operation in the
  runtime registry, with its own gates.
- The client calls a custom operation with one method, typed by a type-only declaration of the operations.
- The runtime routes a custom operation with `one_owner` on its route key.
- The handler gets the request and a `FokosCustomOperationContext`. The context has the local API and the ownership
  functions of the call.
- The local API is a synchronous subset of `FokosDBAPI`. Each key of each call must be in the scope of the call.
- One handler call applies all its writes or none of them.
- A read-only custom operation serves reads while its partition imports, through a read-through to the source.

### 2.2 Out of scope

- **Other footprints.** A route by a whole hash key, by many keys, or by an interval, and a `fan_out` over many
  owners. A later RFC can add them (appendix A). The handler is not limited to the route key, so step one does not
  need them.
- **An async handler, and a FokosDB client inside the handler.** After the first `await`, the ownership of a key can
  change. A later RFC adds them.
- **GSI reads and transactions in the local API.** A GSI is in other Durable Objects, so a read of it is async. A
  handler call is already one transaction (section 4.2.6).
- **A local `scanItems`.** The client `scanItems` reads the whole table, with `segment` and `totalSegments`. A local
  scan can read only the scope of the call. On a hash partition, the hash keys in the scope depend on the hash and on
  the splits, and each promoted hash key is a gap in the scope. A later RFC can add a scan of the whole scope that
  jumps over the gaps. A handler reads one hash key with the local `queryItems`.
- **Custom SQL tables, and direct access to `ctx.storage`.** A split does not move them (section 4.2.14).
- **Custom operations on the coordinator or the materialization Durable Object.**
- **Versions of the user payload.** The user owns the format of their requests and responses (section 4.2.13).

### 2.3 Requirements

- A custom operation must keep every invariant of the items: the items table holds committed state only, a write to
  a locked item is refused, the change capture records each write, and the size checks and TTL apply.
- A write must not land on a partition outside the scope of the call that holds its key.
- A read must not return a row outside the scope of the call. In a read-through, the source can hold a stale copy of
  a key of another child.
- One handler call must apply all its writes or none of them.
- The client must import no Durable Object class and no server runtime module as a value.
- The sharding layer must import no FokosDB module. Its change must be additive.
- A custom operation that is not valid must fail at construction with `sharding_operation_invalid`.
- The client must not retry a custom operation automatically, except for `partition_migrating`, which proves that the
  handler did not run.

## 3. Milestones

1. **`call.owns(key)` in the sharding runtime.** An ownership check in the scope of the call, in a normal call and in a
   read-through (section 4.2.11). It is an additive change of `FokosLocalCall`.
2. **One conversion layer.** Move the key encoding, the option validation, and the result decoding of each item
   operation from `client/db.ts` to `shared/` (section 4.2.12). The behavior does not change, and the existing tests
   pass with no change.
3. **The server side.** `fokosCustomOperations()`, `apiCustom`, the registry entries, the context, the local API, and
   the errors (sections 4.2.1 to 4.2.9).
4. **The client side.** `db.callPartition(...)`, the retry policy, an example in `examples/http-api`, and a section in
   `README.md` (section 4.2.10).

## 4. Proposed solution

### 4.1 High-level overview

The user writes one type that lists their custom operations, with the request type and the response type of each
one. The server and the client both import this type, as a type only.

On the server, the subclass of `FokosDBPartitionDO` returns a handler for each operation from `fokosCustomOperations()`.
The partition reads this method one time in its constructor, and registers each operation in the runtime registry
as `custom.<name>`. Each registered operation has the gates that its `readOnly` flag gives.

On the client, `db.callPartition({ operation, hashKey, sortKey, request })` sends the request to the one partition
that owns the route key. The client calls one RPC method, `apiCustom`, for every custom operation. The partition finds
the operation by its name and dispatches it. So the gates of the operation apply on the partition, and the client
needs only its name.

The handler runs in one `transactionSync` on the owner. It reads and writes items through the local API of its
context. Each local API call checks that each of its keys is in the scope of the call, and fails when a key is
outside. Each write goes through the same steps as `putItem` and `deleteItem`: the lock check, the condition, the
size check, the write, and the change capture.

```
Worker                                    Partition Durable Object (user subclass)
──────                                    ────────────────────────────────────────
db.callPartition({ operation:
  "incrementCounter", hashKey,
  sortKey, request })
   │  route like getItem
   │  apiCustom(ctx, { name, route: { kind: "key", hashKey, sortKey }, req })
   └────────────────────────────────────▶ dispatch("custom.incrementCounter")
                                            gates: protocol, admission, import, fence
                                            one_owner on the route key
                                            transactionSync {
                                              handler(req, opCtx)
                                                opCtx.local.getItem(...)   ─┐ each key:
                                                opCtx.local.putItem(...)   ─┘ call.owns(key)
                                            }  a throw rolls back every write
   ◀──────────────────────────────────── { value, partitions }
```

### 4.2 Technical details

#### 4.2.1 The declaration

The shared type lists the operations. The request and the response must be values that Workers RPC can serialize.

```ts
// shared module of the application: import it as a type only
export type AppOps = {
	incrementCounter: { req: { by: number }; res: { value: number } };
	readCounter: { req: null; res: { value: number } };
};
```

The server declares a handler for each operation:

```ts
type Counter = { value: number };

export class AppPartitionDO extends FokosDBPartitionDO {
	protected fokosCustomOperations(): FokosCustomOperations<AppOps> {
		return {
			incrementCounter: {
				readOnly: false,
				handle: (req, opCtx) => {
					const key = { hashKey: opCtx.routeKey.hashKey, sortKey: "counter" };
					const { item } = opCtx.local.getItem<Counter>(key);
					const value = (item?.kind === "json" ? item.data.value : 0) + req.by;
					opCtx.local.putItem({ ...key, data: { value } });
					return { value };
				},
			},
			readCounter: {
				readOnly: true,
				handle: (_req, opCtx) => {
					const { item } = opCtx.local.getItem<Counter>({ hashKey: opCtx.routeKey.hashKey, sortKey: "counter" });
					return { value: item?.kind === "json" ? item.data.value : 0 };
				},
			},
		};
	}
}
```

The types:

```ts
export type FokosCustomOperationSpec = Record<string, { req: unknown; res: unknown }>;

export type FokosCustomOperation<Req, Res> =
	| { readOnly: true; handle(req: Req, opCtx: FokosCustomOperationContext<FokosLocalItemsReader>): Res }
	| { readOnly: false; handle(req: Req, opCtx: FokosCustomOperationContext<FokosLocalItemsAPI>): Res };

export type FokosCustomOperations<Ops extends FokosCustomOperationSpec> = {
	[K in keyof Ops & string]: FokosCustomOperation<Ops[K]["req"], Ops[K]["res"]>;
};
```

`readOnly` is required, so each declaration states its migration behavior.

The rules of `fokosCustomOperations()`:

- The default implementation returns `{}`.
- The base constructor calls it one time and freezes the copy that it keeps. The base constructor runs before the
  field initializers of the subclass, so the method must not read a field of the subclass. A handler runs later, so it
  can read the fields of the subclass.
- Each name must be a non-empty string. The registry key is `custom.<name>`, so it cannot collide with a FokosDB
  operation.
- A declaration has only the fields `readOnly` and `handle`. The base constructor refuses each other field with
  `sharding_operation_invalid`. So a typo, or a declaration for a later version with a field such as `footprint`, fails
  at construction. It does not run with the default route.

#### 4.2.2 The RPC method and the registry

`PartitionOps` gets one entry for the client: `apiCustom: { req: CustomOperationRpcRequest; res:
CustomOperationRpcResponse }`.

```ts
type CustomOperationRoute = { kind: "key"; hashKey: KeyBytes; sortKey: KeyBytes };
type CustomOperationRpcRequest = { name: string; route: CustomOperationRoute; req: unknown };
type CustomOperationRpcResponse = { value: unknown; partitions: ItemRpcPartitions };
```

`route` is a tagged union with one kind, `"key"`. A later version can add a kind, for example a route that the partition
takes from `req` (appendix A). That change adds a value to the union, so it raises the protocol level, but it changes no
existing field.

`apiCustom(ctx, req)` does these steps:

1. It runs the checks of `#api`: the initialization check, and the TTL arm.
2. When the registry has no `custom.<req.name>`, it throws `custom_operation_unknown`.
3. It returns `this.fokos.dispatch("custom." + req.name, ctx, req)`.

Each registry entry `custom.<name>` has these fields:

| Field            | Value                                                                       |
| ---------------- | --------------------------------------------------------------------------- |
| `footprint`      | `[{ kind: "item", key: { hashKey: req.route.hashKey, sortKey: req.route.sortKey } }]` |
| `execution`      | `{ kind: "one_owner" }`                                                     |
| `whileMigrating` | `"read_source"` when `readOnly` is true, else `"throw"`                     |
| `readOnly`       | the `readOnly` flag of the declaration                                      |
| `admissionTag`   | `"custom"` (section 4.2.7)                                                  |
| `localMode`      | `"sync"`                                                                    |
| `local`          | runs the handler (section 4.2.6)                                            |
| `forward`        | calls `stub.apiCustom(target, req)`, because no method `custom.<name>` exists |

The runtime validates the entries at construction, as it validates each FokosDB operation.

#### 4.2.3 Routing

The route key is `{ hashKey, sortKey? }`. The client encodes it as `getItem` does. An absent `sortKey` encodes as the
empty key, so the request routes to the first position of the hash key.

- On a hash partition, the owner of the route key holds every sort key of the hash key, when the key is not
  promoted.
- For a promoted hash key, the route key selects one range partition. The handler can ask which sort keys it owns
  (section 4.2.4).

#### 4.2.4 The context

```ts
export type FokosCustomOperationContext<L> = {
	/** The name of the custom operation. */
	readonly name: string;
	/** The route key as the client gave it. */
	readonly routeKey: { hashKey: HashKey; sortKey?: SortKey };
	/** The local API. Read-only operations get `FokosLocalItemsReader`. */
	readonly local: L;
	/** True when the key is in the scope of the call. */
	owns(key: { hashKey: HashKey; sortKey?: SortKey }): boolean;
	/**
	 * The first sort key of `hashKey`, after `sortKey`, that the call does not serve. `null` when the call serves each
	 * sort key of `hashKey` from `sortKey` to the end. Throws `custom_operation_key_not_owned` when the call does not
	 * serve `{ hashKey, sortKey }`.
	 */
	ownedSortKeyEnd(key: { hashKey: HashKey; sortKey?: SortKey }): { sortKey: SortKey } | null;
};
```

`owns` uses `call.owns` (section 4.2.11). `ownedSortKeyEnd` uses `call.ownedSliceEnd` on the position of the key:

- When the end is `null`, or the end has a different `routingHash` or a different hash key, the answer is `null`.
- When the end has the same hash key, the answer is the sort key of the end.

The context does not give the raw `ownedSliceEnd`, because its positions have an opaque `routingHash` that a user
cannot compare with their keys.

The handler must not keep the context or the local API after it returns. Each method of both fails after the handler
returns.

#### 4.2.5 The local API

The local API has the methods below. Each method has the same options and the same result as the client method, with
these differences:

- It is synchronous.
- Its result has no `meta`.
- Each key must be in the scope of the call, else it throws `custom_operation_key_not_owned`. The check runs before
  the method reads or writes a row.

| Method           | Reader | Writer | Ownership check before the method reads or writes                           |
| ---------------- | ------ | ------ | ---------------------------------------------------------------------------- |
| `getItem`        | yes    | yes    | `owns` of the key                                                            |
| `batchGetItems`  | yes    | yes    | `owns` of each key                                                           |
| `queryItems`     | yes    | yes    | for each query: `owns` of the start, and the end is at most `ownedSliceEnd` |
| `putItem`        | no     | yes    | `owns` of the key                                                            |
| `deleteItem`     | no     | yes    | `owns` of the key                                                            |
| `batchWriteItems`| no     | yes    | `owns` of each key, before the first write                                   |

The start and the end of a query are the bounds of `sortKeyStorageInterval` for its hash key and its sort key
condition. A query that goes past the end of the scope throws. It does not return the owned part only, because a page
that looks complete would hide rows on another partition. The handler clips its query with `ownedSortKeyEnd`.

`queryItems` returns one page with the page limits of the client method. The handler can read the next page with the
`cursor` of the result, in the same handler call.

`FokosLocalItemsReader` has the reader methods. `FokosLocalItemsAPI` has all methods. When a read-only operation calls a
write method at run time, for example from JavaScript with no types, the method throws `custom_operation_read_only`.

A write method calls the local handler of the RPC of the same name: `putItemLocal`, `deleteItemLocal`, or
`batchWriteLocal`. So it uses the same steps: `assertNotLocked`, the condition, then `upsertNow` or `deleteNow` in
`conditionalWrite`, and `signalGrowth` with the `call` of the dispatch. A put checks `sizeRefusal` before it calls the
handler. `PartitionStore` writes the change capture rows, so the materialization and the GSIs get each change.

An error of a write method keeps its FokosDB code. Examples: `item_locked_by_transaction`, a condition failure, and
`partition_over_size`. The handler can catch it.

#### 4.2.6 Atomicity

The `local` entry of the registry runs the handler inside one `ctx.storage.transactionSync`:

1. It creates the context with the `call` of the dispatch.
2. Inside `transactionSync`, it calls `handle(req, opCtx)`.
3. When the result is a thenable, it throws `sharding_local_must_be_sync` inside the callback. The writes roll back.
4. When the handler throws an error, the writes roll back. A `FokosError` passes through with its code. Each other
   error becomes `custom_operation_failed`.
5. When the handler returns, the writes commit together. The entry returns `{ value, partitions }`. `partitions` has
   the rows that the local API read and wrote.

`conditionalWrite` writes each item in its own `transactionSync`, as for an RPC. Inside the transaction of the call,
that `transactionSync` is a savepoint (section 1.2). So a write method that throws writes nothing: a failed check and an
error of a write statement both roll back only that item. The handler can catch the error and go on, and its other
writes commit at step 5. To roll back the whole call, the handler throws. `PartitionStore.transactionSync` also restores
its block of item ids when a nested callback throws, so the rollback of a reservation gives no id two times.

A synchronous handler holds the Durable Object for its whole run. No other request runs between two local API calls,
and the ownership of a key cannot change during the call.

#### 4.2.7 Limits and the size of the partition

A handler call has no limit on the number or the size of its reads and writes. The user decides how much one call
does. The limits of the platform still apply:

- The CPU limit of the Durable Object request applies to the handler.
- All writes of one call are one storage transaction. A large transaction blocks the output gate of the Durable Object
  until it is replicated, so the other requests of the partition wait (section 4.2.14).

The admission tag is `"custom"`, which `admit` allows. As in the batch write, each put of the local API checks
`sizeRefusal`, and a refused put signals `evaluateSplit`. So a handler on an over-size partition can still delete
items.

The response of the handler crosses Workers RPC, so it must be below `WORKERS_RPC_MAX_BYTES` (32 MiB). The partition
does not measure the response. When the response is too large, the RPC fails after the writes committed, and the
client gets an error for a call that applied.

#### 4.2.8 Imports, read-through, and the destroy fence

- **A write operation while its partition imports.** The gate throws `partition_migrating`, and the client retries
  until `partitionMigratingRetryDeadlineMs`.
- **A read-only operation while its partition imports.** The gate sends it to the source with the caller slice. The
  handler runs on the source, and `call.owns` checks each key against the caller slice. A key outside the caller slice
  throws `custom_operation_key_not_owned`, because the source can hold a stale copy of a key that another child already
  owns.
- **The destroy fence.** The dispatch gate applies, as for each routed operation.

#### 4.2.9 Errors

Each new code is in an existing category. No new code is retryable.

| Code                                     | Category                  | When                                          |
| ---------------------------------------- | ------------------------- | --------------------------------------------- |
| `custom_operation_unknown`               | `FokosValidationError`    | The partition has no operation with the name. |
| `custom_operation_key_not_owned`         | `FokosUnprocessableError` | A local API key is outside the call scope.    |
| `custom_operation_read_only`             | `FokosValidationError`    | A read-only operation calls a write method.   |
| `custom_operation_failed`                | `FokosUnprocessableError` | The handler threw a non-`FokosError` error.   |

`custom_operation_key_not_owned` must not be `partition_misrouted`. The request routed correctly, and the handler asked
for a key elsewhere. The client handles `partition_misrouted` with a route fallback and a retry, which cannot help
here.

Each new code is a caller error, and a retry of the same request cannot succeed:

- `custom_operation_key_not_owned`: a split can make a call fail that worked before. But the only kinds of repartition
  are `hash_split`, `range_split`, and `key_promotion` (`RepartitionKind` in `sharding/sharding-store.ts`). No
  partition merges, so the scope of a partition only gets smaller. A key that is outside the scope now stays outside
  it.
- `custom_operation_unknown`: during a gradual deploy, a Durable Object stays on its version until the next
  deployment. A retry reaches the same code.

`custom_operation_failed` has the attributes `{ operation, message }`. It does not carry the stack.

The existing errors of the gates and of the write steps keep their codes: `partition_migrating`,
`item_locked_by_transaction`, the condition failure, `partition_over_size`, and the others.

#### 4.2.10 The client

```ts
const db = new FokosDB<AppOps>(options);
const { value, meta } = await db.callPartition({
	operation: "incrementCounter",
	hashKey: "user#1",
	sortKey: "counter", // optional
	request: { by: 1 },
});
```

The method name says that the call runs on one partition. `FokosDB` gets a type parameter for the custom operations:
`FokosDB<Ops extends FokosCustomOperationSpec = Record<never, never>>`. A `FokosDB` instance serves one table, and the
table has one partition class, so the operations belong to the instance. With the default, `callPartition` accepts no
name. The parameter has a default, so the change does not break existing code. A private field of the type only, with no
value at run time, makes the parameter checked: a `FokosDB` with no operations, or with other request types, is not
assignable to a `FokosDB<Ops>`.

```ts
type CallPartitionOptions<Ops extends FokosCustomOperationSpec, K extends keyof Ops & string> = {
	/** The name of the custom operation. */
	operation: K;
	/** The route key. The client routes it as `getItem` routes its key. */
	hashKey: HashKey;
	sortKey?: SortKey;
	/** The value that the handler gets as `req`. */
	request: Ops[K]["req"];
};

callPartition<K extends keyof Ops & string>(
	opts: CallPartitionOptions<Ops, K>,
): Promise<{ value: Ops[K]["res"]; meta: SinglePartitionMeta }>;
```

The method takes one options object, as each other `FokosDB` method does. TypeScript infers `K` from `operation`, and
checks `request` and `value` against the types of that operation. A later option is a new field of the object.
`callPartition` always has exactly one route key, because an operation on many partitions gets its own method
(appendix A). So `hashKey` and `sortKey` are top-level fields with the names that `getItem` uses.

`callPartition` does these steps:

1. It validates and encodes the route key as `getItem` does.
2. It calls `#partitions.call("apiCustom", { kind: "item", key }, { name, route: { kind: "key", ...key }, req })`, with
   `name` from `operation` and `req` from `request`.
3. It uses `#retryPolicy(false)`. The client retries `partition_migrating` until the deadline, and no other error.
4. It returns the value and the meta of the partition that answered.

The client does not know `readOnly`. The partition applies the gates of the name. So the retry policy is the policy of
a write for every custom operation.

#### 4.2.11 `call.owns(key)` in the sharding runtime

`FokosLocalCall` gets one method:

```ts
/**
 * True when the scope of this call holds the key: the owned interval of this partition, or the caller slice during a
 * read-through. Do not keep the answer across an `await`.
 */
owns(key: RouteKey): boolean;
```

- In a normal call, it is the result of `ownerCheck()` for the key. `#localCall` calls `ownerCheck()` when the handler
  first calls `owns`, and keeps the checker for that call.
- In a read-through, it is true when the position of the key is in the caller slice, and the `routingHash` of the key
  has no route override that cut over in a hash scope.
- In `beforeForward`, it throws, because `beforeForward` serves no scope.

The change is additive: no existing operation calls it.

#### 4.2.12 One conversion layer

The local API and the client must convert keys, options, and results in the same way. Two copies of this code would
drift apart. Milestone 2 moves each conversion step of `client/db.ts` to a function in `shared/`:

- the validation and the encoding of the keys, for example `validateItemKeys`, `encodeHashKey`, and
  `encodeSortKey`;
- the validation of the options, for example `validateProjectionExpression` and the return value options;
- the decoding of the results, for example `decodeItemData` and `projectedItemFromWireRow`.

The client and the local API call the same functions. The client keeps the routing, the retries, and the meta.

#### 4.2.13 The wire protocol and deploys

- `apiCustom` is a routed method. When the protocol level of `docs/agent-plans/2026-12-09-wire-protocol-version.md` is
  built, `apiCustom` carries `protocol` in its route context, as each routed method does.
- The release that adds `apiCustom` changes the wire code, so it raises the protocol level (section 4.2.1 of that
  RFC).
- The new error codes are in existing categories, so they need no new level (section 4.2.7 of that RFC).
- The user owns the format of the request and the response of each custom operation. During a gradual deploy, a new
  Worker can call an old partition, and the opposite. A name that the partition does not know answers
  `custom_operation_unknown`. A change of the request shape of an existing name needs a version field that the user
  adds and reads.

#### 4.2.14 Rules for users

The documentation of `fokosCustomOperations()` and `README.md` must state these rules:

- The handler must be synchronous.
- The handler must read and write items only through the local API. A subclass can reach `this.ctx.storage`, and the
  class cannot stop it. A direct write to the items table skips the lock check, the change capture, the size checks,
  and the TTL. A row in a custom table stays on the source after a split, so the data is lost for the children.
- A key outside the scope of the call throws. The handler can check a key first with `opCtx.owns`, and can clip a query
  with `opCtx.ownedSortKeyEnd`.
- A handler call has no limit on its reads and writes. All writes of one call are one storage transaction, and a large
  transaction blocks the other requests of the partition until it is replicated. The user keeps each call small
  enough for their latency needs.
- A custom operation is not retried automatically. A handler that must be safe to repeat must store its own
  idempotency key in an item.

#### 4.2.15 Performance

- A call is one RPC from the Worker to the owner, as `getItem` is. A read-modify-write in the Worker today is two RPCs,
  and two more for each failed condition.
- The ownership check reads the router state one time for each handler call. On a hash partition, each key then reads
  its route override, which is one SQLite lookup. On a range partition, the check reads no row for each key.
- A handler call opens one `transactionSync`. Each item write in it is a savepoint: one `SAVEPOINT` and one
  `RELEASE` statement, which read and write no rows. A `batchWriteItems` RPC opens one `transactionSync` for each item.

#### 4.2.16 Testing

Use `makeStub` for an ordinary test. Use `TestPartition` for a test that drives a split, a migration, or a promotion.

Milestone 1:

- `call.owns` on an owner, on a router, for a promoted key on a hash partition, and on a range partition.
- `call.owns` in a read-through: a key in the caller slice is true, and a key of another child is false.

Milestone 3:

- A handler that writes and then throws applies nothing.
- A handler that catches a failed condition, or a lock refusal, goes on, and its other writes commit.
- A write statement that throws rolls back only its item, and the handler can catch the error and go on.
- `PartitionStore`: a nested `transactionSync` that throws rolls back only its own writes and its reservation of item
  ids, and gives no id two times.
- A handler that returns a thenable applies nothing.
- A put to a locked item throws `item_locked_by_transaction`.
- A write of a handler reaches a GSI through the change capture.
- On an over-size partition, a put throws `partition_over_size` and a delete applies.
- A key outside the range of a range partition throws `custom_operation_key_not_owned`. A query that goes past the end
  of the range throws, and a query clipped with `ownedSortKeyEnd` returns the owned rows.
- A read-only operation during an import reads from the source. A key of another child throws.
- A write operation during an import gets `partition_migrating`, and the client retry succeeds after the import.
- An unknown name gets `custom_operation_unknown`.
- A declaration that is not valid fails at construction with `sharding_operation_invalid`.

Milestone 4:

- `callPartition` routes to the owner of the route key after a split and after a promotion.
- The example in `examples/http-api` runs a custom operation.

## 5. Alternative options

### 5.1 One generic handler

The user declares one handler for all requests, and selects the action with a `switch` on the request. It has one set
of gates, so a read cannot use the read-through while a write must throw during an import. The chosen design covers
this case: a user can declare one name.

### 5.2 One public RPC method for each custom operation

The subclass adds one RPC method for each operation. Each method must call `dispatch` and the protocol check, and the
client must call a stub method with a user name, which the sharding client does not type. One method, `apiCustom`,
keeps the public surface of the partition fixed.

### 5.3 A handler that gets the route key only

The handler gets a `get`, `put`, and `delete` for the route key only. It is safe, but a handler cannot read or write
the other items of the partition, which is the purpose of the feature.

### 5.4 A handler that gets `ctx.storage`

The handler writes SQL directly. A custom table does not move in a split, and a write to the items table skips the
lock check, the change capture, the size checks, and the TTL.

### 5.5 A local query that returns the owned part

A query that goes past the scope returns the rows inside the scope. A page that looks complete then hides the rows on
another partition. The chosen design throws, and gives `ownedSortKeyEnd` to clip the query.

### 5.6 An async handler with a FokosDB client

After the first `await`, a cutover can move a key to another partition, and a write after it lands on a partition that
no longer owns the key. A later RFC can add an async part after the synchronous part.

### 5.7 A write limit for each handler call

A handler call gets the write limits of `transactWriteItems`. The custom operation is an API for users who know their
data, so the user decides how much one call does. The platform limits of section 4.2.7 still apply.

### 5.8 A typed view of the client

`db.operations<Ops>()` returns a view with `callPartition`, and `FokosDB` has no type parameter. TypeScript accepts
`db.operations<B>()` for any `B`, so each caller can choose a type that disagrees with the partition. With the type
parameter on `FokosDB`, TypeScript rejects a client with a different request type for a name. A function can still
take a subset: a `FokosDB<AppOps>` is assignable to `FokosDB<Pick<AppOps, "readCounter">>` and to `FokosDB`, with no
new client.

### 5.9 Positional arguments for `callPartition`

`callPartition(name, routeKey, req)`, or `callPartition({ name, routeKey }, req)`. Each later option needs one more
argument, or a rule about which argument holds it. Each other `FokosDB` method takes one options object, so one object
keeps the API the same everywhere.

### 5.10 The `FokosOperation` type of the runtime as the public declaration

The user declares the footprint, the execution, and the gates with the type that the FokosDB operations use. This
makes the host contract of the sharding runtime a public API. Its spans hold storage positions with the opaque
`routingHash`. A wrong `split` breaks the rule that each owner gets exactly one call for its spans. Appendix A gives a
restricted form instead.

## 6. Frequently asked questions

### Why must the handler be synchronous?

The runtime checks the ownership of the route key and runs the handler in the same turn. When the handler does not
await, no cutover can run between the check and the writes. An `await` opens a gap where a split can move the key, and
a write after the gap can be lost.

### Why does the local API not have `transactWriteItems`?

The handler call is already one transaction: all its writes commit together or roll back together. A handler checks a
condition with a conditional write, or with a read and a `throw`.

### Why does a key outside the scope throw, and not go to its owner?

A call to another partition is async, and the handler is synchronous. A key outside the scope is also a fact that the
handler must handle in its own logic, for example on a range partition.

### Why does the client not retry a custom write?

A custom operation is not idempotent in general. A retry after an unknown outcome can apply the operation two times.
`partition_migrating` proves that the handler did not run, so the client retries it.

### Why does the design nest `transactionSync`?

Each item write keeps its own `transactionSync`, as on the RPC path, so a write that throws never leaves a part of an
item. Without nesting, a write statement that throws after another statement of the same item leaves that part in the
transaction of the call, and the whole call must fail to remove it. The public documentation does not describe
nesting, but workerd implements `transactionSync` as a savepoint that works at any depth (section 1.2). The
`PartitionStore` test of milestone 3 checks the rollback of a nested block in workerd.

## 7. References

- `docs/agent-plans/2026-11-28-routing-by-footprint-and-execution.md`
- `docs/agent-plans/2026-12-09-wire-protocol-version.md`
- `docs/agent-plans/2026-11-27-graph-get-items.md`
- `packages/fokosdb/src/server/do-partition.ts`: `PartitionOps`, `operations()`, `conditionalWrite`,
  `batchWriteLocal`, `admit`
- `packages/fokosdb/src/sharding/runtime.ts`: `owns`, `ownerCheck`, `#localCall`, `#ownedSliceEnd`, `#runLocal`
- `packages/fokosdb/src/sharding/runtime-types.ts`: `FokosOperationGates`, `FokosLocalCall`
- `packages/fokosdb/src/sharding/client.ts`: `FokosShardingClient.call`
- `packages/fokosdb/src/client/db.ts`: `#getItem`, `#retryPolicy`
- `packages/fokosdb/src/shared/transaction-api-types.ts`: `FokosDBAPI`
- [Durable Objects SQLite storage API](https://developers.cloudflare.com/durable-objects/api/sqlite-storage-api/)
- [Rules of Durable Objects](https://developers.cloudflare.com/durable-objects/best-practices/rules-of-durable-objects/)

## Appendix A. Later extensions

This appendix records a direction, not a decision. A later RFC decides it.

### A.1 A custom footprint and execution

A later operation can route by its request, for example by `req.userId`, or by one span for each tenant in
`req.tenants`. The client must then run the same footprint function as the partition, or it cannot find the owners.
The client must not import the Durable Object class. So the footprint goes into a definition module with no server
imports, and the client and the server both import it as a value:

```ts
// shared module: no server imports
export const appOps = defineFokosOperations<AppOps>({
	purgeTenants: {
		readOnly: false,
		footprint: (req) => req.tenants.map((tenant) => ({ kind: "hash_key", hashKey: tenant })),
		execution: {
			kind: "fan_out",
			failurePolicy: "fail_fast",
			split: (req, spans) => ({ tenants: spans.map((span) => span.hashKey) }),
			merge: (parts) => ({ purged: parts.reduce((sum, part) => sum + part.result.purged, 0) }),
		},
	},
});

// server: adds the handlers to the definition
protected fokosCustomOperations() {
	return implementFokosOperations(appOps, { purgeTenants: { handle: (req, opCtx) => ({ purged: 1 }) } });
}

// client: routes with the same definition
await db.callPartitions({ definition: appOps, operation: "purgeTenants", request: { tenants: ["a", "b"] } });
```

The direction keeps these rules:

- A declaration without `footprint` and `execution` keeps the behavior of this RFC: `one_owner` on the route key.
- `callPartition` stays the method for one partition. An operation with a footprint gets a separate client method.
- The wire request gets a new `route` kind, where the partition takes the spans from `req`.
- The spans have the kinds `item` and `hash_key`, with user key types. The user never sees a storage position.
- The executions are `one_owner` and `fan_out`. The `merge` of a `fan_out` runs on the partition that received the
  request.
- Each owner runs the handler for its own part, in its own `transactionSync`. A `fan_out` is not atomic across owners.
- `opCtx` gets the spans of the part that the call serves.
- The runtime calls the footprint at each hop, so the footprint must be pure and deterministic.
- `split` builds the request of one part. The footprint of that request must give exactly the spans of the part, as
  `split` of the runtime requires today.
