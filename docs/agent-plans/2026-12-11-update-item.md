# RFC — `updateItem`: a single-item update with an update expression

**State:** Implemented on 2026-12-13
**Date:** 2026-12-11
**Author:** Lambros
**Status:** M1 and M2 are built. The measurement in the TODO of section 4.2.11 is not done.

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

FokosDB has no single-item update method. An update expression is available only as the `update` operation of
`transactWriteItems`. A caller that updates one item must send a transaction with one operation:

```ts
await db.transactWriteItems({
	items: [{ operation: "update", hashKey: "u1", update: [{ action: "set", target: data("$.n"), value: { val: 2 } }] }],
});
```

This has four problems:

- The result has no `version`. A caller that needs the new version must read the item in a second request.
- The result cannot return the item. A caller that needs the old or the new item must read it in a second request,
  and the item can change between the two requests.
- A failure is a `FokosTransactionCancelledError` with a list of operation results. A single-item write fails with a
  single-item error, for example `FokosConditionCheckError`.
- The request goes through the transaction participant. Without a `clientRequestToken`, the client sends it on the
  single-partition fast path (`txExecuteSingleShot`). With a token, a coordinator drives it with two-phase commit.

DynamoDB has `UpdateItem` for this. Its `ReturnValues` option can return the old item or the new item.

Item 6 of `docs/ideas/2026-11-24-public-api-and-wire-protocol-audit.md` records the gap. The return values
`"all_new"`, `"updated_old"`, and `"updated_new"` were kept for this method in
`docs/agent-plans/2026-11-26-write-return-values.md`.

### 1.2 What the reader must know about the current system

- **Update expressions.** `docs/agent-plans/2026-09-02-update-expressions.md` defines `UpdateExpression`: a list of
  `set` and `remove` actions on JSON paths of `data`. An update runs in SQLite. The partition never loads the JSON
  document into JavaScript.
- **An update of an absent item creates the item.** The empty document is the pre-image.
  `docs/agent-plans/2026-09-11-update-creates-the-absent-item.md` gives the rule.
- **An update can set the TTL.** The `ttlAt` field of the operation sets it to a literal. An action on
  `{ ref: "ttlAt" }` sets it with an expression or removes it. An operation with both is refused.
  `docs/agent-plans/2026-11-20-update-sets-ttl.md` gives the rule.
- **The probe.** `PartitionStore.probeUpdate` evaluates the update against the stored row and writes nothing. It
  tells whether the update applies, and it measures the size of the new document. The transaction participant calls
  it in `#precheckWrite`, after the condition and before any write.
- **The write.** `PartitionStore.updateItemSingleShot` writes the new document in one statement. The statement
  checks only the size of the result. It expects that the probe already found the update applicable.
- **The non-transactional write path.** `putItem` and `deleteItem` share `FokosDBPartitionDO.conditionalWrite`. It
  runs one `transactionSync` block: the lock check, the condition, the read of the old image, and the write.

## 2. Goals and requirements

### 2.1 In scope

- `FokosDB` has the method `updateItem`. The new interface `ItemUpdater` declares it, and `FokosDBAPI` extends
  `ItemUpdater`.
- `updateItem` takes `hashKey`, `sortKey`, `update`, `ttlAt`, `condition`, `returnValuesOnConditionCheckFailure`,
  and `returnValues`.
- `returnValues` is `"none"`, `"all_old"`, or `"all_new"`. The default is `"none"`.
- The result has `version`, the version of the item after the write.
- With `"all_old"`, the result has the old item in `item`, when an old item existed.
- With `"all_new"`, the result has the new item in `item`.
- An update of an absent item creates the item, as the `update` operation of `transactWriteItems` does.
- `updateItem` is not transactional. It writes the item in one `transactionSync` block on the partition that owns
  the item.
- A failure raises a single-item error, not `FokosTransactionCancelledError`.
- The local API of a custom operation has `updateItem`.
- The HTTP example has an `updateItem` route.
- With `"none"`, `updateItem` reads no item image and returns no image bytes.

### 2.2 Out of scope

- **`update` in `batchWriteItems`.** `FokosDBStd.batchWriteItemsWithRetry` resends an `unknown` result. A resend of
  an update that is not idempotent, for example a counter, applies it two times. A later RFC must define a safe resend
  rule first.
- **`returnValues` `"updated_old"` and `"updated_new"`.** They return only the paths that the update wrote. Section 2.2
  of `2026-09-02-update-expressions.md` keeps a per-path return value out of scope.
- **A projection on the returned item.** A projection can fail at run time. On a write, the failure either rolls back
  a valid write or hides a committed write. Section 5.3 gives the reason.
- **Array and object literals, `list_append`, and `merge`.** Section 5 of `2026-09-02-update-expressions.md`.
- **Sets, and the `ADD` and `DELETE` actions on sets.** The expression engine has no set type.
- **One statement for the probe and the write.** Section 5.2 gives the reason.
- **A non-transactional write that proceeds past a transaction lock.** `FokosDBPartitionDO.assertNotLocked` refuses
  the write, as for `putItem` and `deleteItem`.
- **An idempotency token on `updateItem`.** `putItem` and `deleteItem` have none either. Section 6 gives the safe
  resend.

### 2.3 Requirements that constrain the solution

- The update must have the same semantics as the `update` operation of `transactWriteItems`. One update against one
  stored row must give the same document, the same TTL, and the same rejection code on both paths.
- The partition must check every rule that can refuse the update before the write. Nothing must throw after the
  write commits.
- A write to an item that a transaction holds must be refused with `item_locked_by_transaction`. It must not wait.
- The partition must not load the JSON document into JavaScript. With `"all_old"` and `"all_new"`, the partition
  reads the image as JSON text, as `getItemImage` does for `putItem`.
- The partition must refuse the update when it is above 1.1 times its size cap, as it refuses `putItem`. An update can
  make an item larger.
- The complete statement limits of `EXPRESSION_LIMITS` and `STATEMENT_LIMITS` stay as they are.

## 3. Milestones

1. **M1 — The method.** The public types, the client, the wire, the partition handler, the errors, and the tests of
   section 4.2.13. After M1, a caller can use `updateItem`.
2. **M2 — The surfaces.** The local API of a custom operation, the HTTP example with its hurl requests, the README,
   and item 6 of the audit idea set to DONE.

## 4. Proposed solution

### 4.1 High-level overview

`updateItem` is a fourth single-item method, next to `getItem`, `putItem`, and `deleteItem`. It uses the update
expressions of `transactWriteItems` and the write path of `putItem`.

The client checks the options, encodes the keys, and sends one RPC, `apiUpdateItem`, to the partition that owns the
item. The partition runs these steps in one `transactionSync` block:

1. It refuses the update when a transaction holds the item.
2. It evaluates the condition. When the condition fails, it answers `rejected` and writes nothing.
3. With `"all_old"`, it reads the old image.
4. It probes the update. When the update does not apply, or when the new item is too large, it throws, and the
   block writes nothing.
5. It writes the new document with `updateItemSingleShot`. The version of the item goes up by 1.
6. With `"all_new"`, it reads the new image.

The client returns `{ version, item?, meta }`. A condition failure raises `FokosConditionCheckError`. A probe failure
raises `FokosUnprocessableError` with the code of the cause.

```
client                             partition (one transactionSync block)
──────                             ─────────────────────────────────────
updateItemRequest(opts)
  check, encode keys
apiUpdateItem ──────────────────▶  assertNotLocked ── locked ──▶ throw item_locked_by_transaction
                                   condition ─────── fails ───▶ answer rejected (old image if asked)
                                   [all_old] getItemImage
                                   probeUpdate ───── fails ───▶ throw update_* / item_too_large
                                   updateItemSingleShot  (v + 1, captureWrite, itemStats)
                                   [all_new] getItemImage
                ◀────────────────  { ok, version, old?, new? }
{ version, item?, meta }
```

The steps after the write only read. They cannot refuse the update, so nothing throws after the write commits.

### 4.2 Technical details

#### 4.2.1 Examples

Example item: `u1`, `data: { n: 1 }`, `version: 7`. The examples use a partition that has deleted no item.

```ts
const n = { ref: "data", path: "$.n" } as const;
const inc = [{ action: "set", target: n, value: { fn: "+", args: [n, { val: 1 }] } }] as const;

updateItem({ hashKey: "u1", update: inc })
  → { version: 8, meta }
updateItem({ hashKey: "u1", update: inc, returnValues: "all_old" })
  → { item: { hashKey: "u1", kind: "json", data: { n: 1 }, version: 7 }, version: 8, meta }
updateItem({ hashKey: "u1", update: inc, returnValues: "all_new" })
  → { item: { hashKey: "u1", kind: "json", data: { n: 2 }, version: 8 }, version: 8, meta }

// An absent item: the update creates it. The pre-image is the empty document. The version of a created item is
// `max_deleted_v + 1` of the partition, so it is 1 only on a partition that has deleted no item.
const setOne = [{ action: "set", target: n, value: { val: 1 } }] as const;
updateItem({ hashKey: "new", update: setOne, returnValues: "all_old" })
  → { version: 1, meta }
updateItem({ hashKey: "new2", update: setOne, returnValues: "all_new" })
  → { item: { hashKey: "new2", kind: "json", data: { n: 1 }, version: 1 }, version: 1, meta }

// `inc` on an absent item: `$.n` is missing, so `+` has no operand.
updateItem({ hashKey: "absent", update: inc })
  → throws FokosUnprocessableError update_not_applicable

// A caller that needs the item to exist adds a condition.
updateItem({ hashKey: "absent", update: inc, condition: { op: "exists", args: [{ ref: "hashKey" }] } })
  → throws FokosConditionCheckError condition_failed
```

A caller that wants a counter that starts at 0 writes `+` over `if_not_exists($.n, 0)`.

#### 4.2.2 Public types

The types are in `shared/types.ts`.

```ts
/** What an `updateItem` that succeeds returns in `item`: nothing, the old item, or the new item. */
type UpdateReturnValues = "none" | "all_old" | "all_new";

type UpdateItemOptions = {
	hashKey: HashKey;
	sortKey?: SortKey;
	update: UpdateExpression;
	/** Epoch UTC seconds. An action on `{ ref: "ttlAt" }` in `update` and this field together are refused. */
	ttlAt?: number;
	condition?: ConditionExpression;
	returnValuesOnConditionCheckFailure?: ReturnValuesOnConditionCheckFailure;
	/** Defaults to "none". */
	returnValues?: UpdateReturnValues;
};

/**
 * `item` is the old item with "all_old", when one existed, and the new item with "all_new". `T` is the
 * caller's own type of the json value, as in `getItem`.
 */
type UpdateItemResult<T = never> = { item?: ReadItem<T>; version: number; meta: SinglePartitionMeta };

interface ItemUpdater {
	updateItem<T = never>(
		opts: UpdateItemOptions & { returnValues: "all_new" },
	): Promise<UpdateItemResult<T> & { item: ReadItem<T> }>;
	updateItem<T = never>(opts: UpdateItemOptions): Promise<UpdateItemResult<T>>;
}

interface FokosDBAPI extends ItemPutter, ItemGetter, ItemDeleter, ItemUpdater, /* the others, unchanged */ {}
```

- `ReturnValues` of `putItem` and `deleteItem` stays `"none" | "all_old"`. `"all_new"` on a put gives the caller
  only data that it sent. A put of an absent item has no old item, so `"all_old"` on a put stays as it is.
- With `"all_new"`, `item` is always present, because a committed update always leaves an item. The first overload
  of `updateItem` states this in the type.
- The new item is always `kind: "json"`, because an update writes a JSON document.
- `version` of the new item and `version` of the result are the same value. The result keeps `version` also with
  `"all_new"`, so the shape of the result does not depend on `returnValues`.

#### 4.2.3 Client

`shared/item-api.ts` gets `updateItemRequest(opts, limits)`, with the same pattern as `putItemRequest`:

1. `validateItemKeys`, then encode the keys with `encodeHashKey` and `encodeSortKey`.
2. `validateTtlAt(opts.ttlAt, "updateItem")`.
3. `validateCondition(opts.condition)`.
4. `withExpressionErrors(() => validateUpdateExpression(opts.update))`.
5. The TTL-source check of section 4.2.6.
6. `validateReturnValuesOnConditionCheckFailure`, and a check of `returnValues` against `UpdateReturnValues`.

`client/db.ts` gets `updateItem` and `#updateItem`. `#updateItem` calls `"apiUpdateItem"` with
`{ kind: "item", key: { hashKey, sortKey } }` and `retry: this.#retryPolicy(false)`, as `#putItem` does. The client
sends the request again only after a refusal that the partition answers before it writes, for example
`partition_migrating`. A fault can come after the write commits, so no other error sends it again.

The answer:

- `rejected` raises `conditionCheckError(opts, res, meta)`.
- `ok` returns `{ ...oldItem(opts, res.old ?? res.new), version: res.version, meta }`. `oldItem` builds a `ReadItem`
  from a `WriteOldItem` and the keys of the caller. The name of the helper changes to `writeImageItem`, because it
  now also builds the new item.

An update tree has no payload check of its own. `EXPRESSION_LIMITS.canonicalPayloadBytes` (512 KiB) bounds the
literals of one expression, and the other values of `EXPRESSION_LIMITS` bound its size.

#### 4.2.4 Wire

`server/do-partition.ts` gets the request and the response:

```ts
export type UpdateItemRpcRequest = ItemRpcKeys & {
	update: UpdateExpression;
	ttlAt?: number;
	condition?: ConditionExpression;
	returnValuesOnConditionCheckFailure?: ReturnValuesOnConditionCheckFailure;
	returnValues?: UpdateReturnValues;
};

export type UpdateItemRpcResponse =
	| { outcome: "ok"; version: number; old?: WriteOldItem; new?: WriteOldItem; partitions: ItemRpcPartitions }
	| { outcome: "rejected"; reason: RejectionReasonEncoded; partitions: ItemRpcPartitions };
```

- `PartitionOps` gets `apiUpdateItem: { req: UpdateItemRpcRequest; res: UpdateItemRpcResponse }`.
- `WriteOldItem` changes its name to `WriteImageItem`, because it now holds the old row or the new row. Its shape stays
  the shape of the row that `PartitionStore.getItemImage` returns.
- At most one of `old` and `new` is present. The request tells the client which one it asked for.
- The response has two named fields, not one `item` field, so that a later mode that returns both images adds no
  rename to the wire. The `old` field also has the same name as in `PutItemRpcResponse` and `DeleteItemRpcResponse`.

#### 4.2.5 Partition

`FokosDBPartitionDO` gets the public RPC method `apiUpdateItem(ctx, req)`. Its body is one `this.#api(...)` call, as
for every other public RPC method.

The registry entry in `operations()`:

```ts
apiUpdateItem: {
	footprint: (req) => [{ kind: "item", key: { hashKey: req.hashKey, sortKey: req.sortKey } }],
	execution: { kind: "one_owner" },
	whileMigrating: "throw",
	admissionTag: "write",
	local: (req, call) => this.updateItemLocal(req, call),
},
```

- `admissionTag: "write"` makes `admit` refuse the update when the partition is above 1.1 times its size cap, as it
  refuses `apiPutItem`.
- `whileMigrating: "throw"` makes the partition answer `partition_migrating` during an import. The client sends the
  update again. The image of `"all_old"` and `"all_new"` is thus always the row of the partition that owns it.

`updateItemLocal(req, call)` calls `conditionalWrite` with a new write step, `updateNow`:

```ts
private updateNow(routingHash: RoutingHash, req: UpdateItemRpcRequest) {
	const { hashKey: hk, sortKey: sk } = req;
	const probe = this.#store.probeUpdate(req.update, routingHash, hk, sk);
	// The same rejection codes as `TransactionParticipant.#precheckWrite`, raised as single-item errors.
	if (!probe.applicable) {
		const code = !probe.valueTypeOk
			? "update_value_is_bytes"
			: !probe.ttlOk
				? "update_ttl_invalid"
				: "update_not_applicable";
		throw updateRefusal(code, hk, sk);
	}
	invariant(probe.newSize !== null, "fokos/partition.updateItem: applicable update reported no size");
	if (probe.newSize > MAX_ITEM_BYTES) {
		throw updateRefusal("item_too_large", hk, sk);
	}
	const txOrderTs = txOrderTimestampNow(this.#platform.now());
	const write = this.#store.updateItemSingleShot({ routingHash, hk, sk, plan: req.update, ttlAt: req.ttlAt, txOrderTs });
	return { ...write, probe };
}
```

- The order of the checks is the order of the transaction participant: the condition first, then the probe. One
  update against one stored row thus gives the same rejection on both paths.
- `updateRefusal` raises `FokosUnprocessableError` with the code from `UNPROCESSABLE_CODES` and the decoded keys in
  `attributes`, as `throwItemTooLarge` does.
- A throw inside `transactionSync` rolls back the whole block. The probe throws before the write, so the block has
  nothing to roll back.
- `conditionalWrite` gets one more option, `readNew`. With `readNew`, it reads the row with
  `PartitionStore.getItemImage` after `write()`, in the same block. The existing `readOld` reads the old row before
  `write()`. `"all_old"` sets `readOld`, and `"all_new"` sets `readNew`.
- `txOrderTimestampNow` stamps the write, as `upsertNow` does. `updateItemSingleShot` never lowers the timestamps of
  the item.
- After the block commits, `updateItemLocal` calls `this.signalGrowth(call, [{ hashKey, keyEstBytes }])` with the
  `keyEstBytes` that `updateItemSingleShot` returns, as `putItemLocal` does.
- `partitions` counts the rows of each statement: the condition, the old image, the probe, the write, and the new
  image. `sumSqlMetrics` adds them.

#### 4.2.6 The TTL-source check

`validateUpdateTtlSources` in `shared/transaction-limits.ts` refuses an update that sets the TTL in the `ttlAt` field
and in an action on `ttlAt`. Today it throws `transact_operation_fields_invalid`, which names a transaction.

The change adds one validation code, `update_ttl_sources_invalid`, to `VALIDATION_CODES`. `updateItem` and the
`update` operation of `transactWriteItems` both throw it:

- `attributes` has `hashKey` and `sortKey`.
- In `transactWriteItems`, `attributes` also has `opIndex` and `operation`, as before.

This changes the error code of `transactWriteItems` for this one case. The package is not released, so the change
needs no compatibility layer. The test of `test/transactions/tx-update-ttl.test.ts` that expects
`transact_operation_fields_invalid` changes to `update_ttl_sources_invalid`.

The client and the partition both run the check, as on the transaction path. The partition thus refuses such a
request also from a caller that skips the client checks.

#### 4.2.7 Errors

| When | Error | Code | Retry |
| --- | --- | --- | --- |
| An option is not valid | `FokosValidationError` | for example `ttl_at_invalid` | No |
| The update tree is not valid | `FokosValidationError` | `expression_invalid` | No |
| A transaction holds the item | `FokosConflictError` | `item_locked_by_transaction` | The caller can try again later |
| The condition fails | `FokosConditionCheckError` | `condition_failed` | No |
| The update does not apply to the stored item | `FokosUnprocessableError` | `update_not_applicable` | No |
| A `set` value is bytes | `FokosUnprocessableError` | `update_value_is_bytes` | No |
| A `set` value of `ttlAt` is not a whole number above 0 | `FokosUnprocessableError` | `update_ttl_invalid` | No |
| The new item is above `MAX_ITEM_BYTES` | `FokosUnprocessableError` | `item_too_large` | No |
| SQLite cannot evaluate the expression | `FokosUnprocessableError` | `expression_evaluation_failed` | No |
| The partition is above its size cap | `FokosUnavailableError` | `partition_over_size` | Later, after the split |
| The partition imports its data | the sharding error | `partition_migrating` | The client sends the update again |

- The option codes are `validateItemKeys` codes, `ttl_at_invalid`, `return_values_option_invalid`, and
  `update_ttl_sources_invalid`.
- With `returnValuesOnConditionCheckFailure: "all_old"`, `reason.item` of `condition_failed` holds the old image.
- Every code in this table is already in `FOKOS_DB_CODES`, except `update_ttl_sources_invalid`.

`update_not_applicable` covers every other cause: a stored item of kind `text` or `bytes`, a missing parent path of a
target, and a missing operand. This is the same rule as on the transaction path.

#### 4.2.8 Concurrency, locks, and repartition

- The local handler is synchronous. All the steps of section 4.1 run in one `transactionSync` block, before the first
  `await` of `dispatch`. No other request runs between the condition and the write.
- `assertNotLocked` refuses the update when `pending_transactions` holds a row for the key. A prepared transaction
  thus never sees its item change before its commit.
- The update is a non-transactional write. It does not take part in two-phase commit, and it writes no
  `pending_transactions` row. The coordinator, its states, and the P model of `packages/fokosdb/formal/p/` do not
  change.
- `one_owner` routes the update to the one partition that owns the key, also after a split or a promotion.
- A write that commits and then loses its answer gives the caller an error. The client does not send the update
  again. Section 6 gives the safe resend for the caller.

#### 4.2.9 Materialization, GSIs, and item facts

`updateItemSingleShot` already does the work that follows a write:

- `#captureWrite` records the change for the export to the materialization DO, as for a transactional update. GSIs
  and push targets thus get the new image, eventually consistent, as after a put.
- `itemStats.change` updates the item facts of the bucket. The split decision and the promotion candidates use them.

Nothing in `server/materialization/` changes.

#### 4.2.10 The local API of a custom operation

`shared/custom-operation-types.ts`: `FokosLocalItemsAPI` gets `updateItem`, with the same two overloads as the
client method of section 4.2.2. Each local method returns the client result without `meta` (`Local<R>`):

```ts
updateItem<T = never>(
	opts: UpdateItemOptions & { returnValues: "all_new" },
): Local<UpdateItemResult<T> & { item: ReadItem<T> }>;
updateItem<T = never>(opts: UpdateItemOptions): Local<UpdateItemResult<T>>;
```

`server/custom-operations.ts`:

- The `local` object of `#context` gets `updateItem: (opts) => this.#api(() => this.#updateItem(opts))`.
- The host interface gets `update(req: UpdateItemRpcRequest, call: FokosLocalCall): UpdateItemRpcResponse`.
  `FokosDBPartitionDO` gives `updateItemLocal` there.
- `#updateItem` follows `#putItem`:
  1. `#enter(true)`. A read-only custom operation refuses the call with `custom_operation_read_only`.
  2. `updateItemRequest(opts, this.#limits)`.
  3. `#assertOwns(hashKey, sortKey)`.
  4. `host.sizeRefusal(...)`. A refusal requests a split evaluation and throws, as for a put.
  5. `host.update(request, call)`, then `#count(res.partitions)`.
  6. `rejected` raises `conditionCheckError(opts, res, NO_META)`.
  7. `ok` returns `{ ...writeImageItem(opts, res.old ?? res.new), version: res.version }`.
- Inside a custom operation, the block of `conditionalWrite` is a savepoint. A probe failure thus rolls back this
  update only, and the handler can catch the error.

#### 4.2.11 Performance

The cost on the partition with `"none"`, and with no condition:

| Statement | `putItem` | `updateItem` |
| --- | --- | --- |
| The lock check (`pendingLockFor`) | 1 | 1 |
| The probe (`probeUpdate`) | — | 1 |
| The old facts and the write | 2 | 2 |
| Total | 3 | 4 |

- Each statement reads one row by its primary key.
- The probe and the write each evaluate the document expression once. Thus an update evaluates it two times. The
  single-shot path of `transactWriteItems` has the same cost today.
- A condition adds 1 statement. `"all_old"` and `"all_new"` each add 1 statement, and the bytes of one image, at most
  `MAX_ITEM_BYTES` (1 MiB).
- The RPC from the client to the partition is one network round trip. A single-row SQLite statement runs inside the
  Durable Object with no network. TODO: measure the cost of the probe against the round trip on a 4 KiB and a
  1 MiB document.

Compared with a one-operation `transactWriteItems`, `updateItem` skips the transaction participant: the sequence
plan, the timestamp checks, and the answer list of the operations. It sends the same one RPC.

#### 4.2.12 Deployment, rollback, and compatibility

- The change adds one RPC method and new public types. It changes no existing request or response shape. The renames
  of `WriteOldItem` and `oldItem` are internal.
- The change alters one existing error: `transactWriteItems` throws `update_ttl_sources_invalid` in place of
  `transact_operation_fields_invalid` for the case of section 4.2.6. A caller that matches the old code for this case
  stops to match it. Every other case of `transact_operation_fields_invalid` stays as it is.
- The change adds no table, no column, and no stored format. A rollback leaves no data that the older code cannot
  read.
- The package is not released, so the change needs no compatibility layer.
- `docs/agent-plans/2026-12-09-wire-protocol-version.md` is a draft. When it is built, a new RPC method follows its
  rule "the reader comes first": the partitions must serve `apiUpdateItem` before a client sends it.

#### 4.2.13 Testing

Partition DO tests with `makeStub` (`test/partition-do/helpers.ts`):

- An update of a present item: the version goes up by 1. An update of an absent item creates it: the version is
  `max_deleted_v + 1` of the partition. A test of a created item deletes another item first, so it does not depend
  on a version of 1.
- `returnValues` `"none"`, `"all_old"`, and `"all_new"`, each with a present and an absent item.
- An `"all_new"` image is the stored row: a later `getItem` returns the same data, TTL, and version.
- A condition that passes and a condition that fails, with and without
  `returnValuesOnConditionCheckFailure: "all_old"`.
- Each probe failure: `update_not_applicable` (a `text` item, a `bytes` item, a missing parent path),
  `update_value_is_bytes`, `update_ttl_invalid`, and `item_too_large`. Each failure writes nothing: the version and
  the data stay the same.
- A condition that fails and an update that does not apply: the error is `condition_failed`.
- The TTL from the `ttlAt` field, from an action on `ttlAt`, and from the pre-image. Both sources together give
  `update_ttl_sources_invalid`, from the client and from the partition, in `updateItem` and in
  `transactWriteItems`.
- An item that a prepared transaction holds: `item_locked_by_transaction`, and the item stays the same.
- A partition above 1.1 times its size cap refuses the update.
- The same update and the same stored row give the same document and the same rejection code through `updateItem` and
  through a one-operation `transactWriteItems`.
- The change reaches the materialization export.

Client and type tests:

- The validation errors of section 4.2.7, thrown before any RPC.
- The type of `item` with each `returnValues`, and the first overload for `"all_new"`.

Custom operation tests:

- `opCtx.local.updateItem` in a write operation, with a condition failure and a probe failure that the handler
  catches.
- `opCtx.local.updateItem` in a read-only operation: `custom_operation_read_only`.

HTTP example: hurl requests in `examples/http-api/test/hurl/sanity.hurl` for a create, an increment with
`"all_new"`, and a failed condition.

## 5. Alternative options

### 5.1 A one-operation transaction behind `updateItem`

The client sends `updateItem` as a one-operation `transactWriteItems` on the single-partition fast path. It needs no
new RPC method and no partition handler. It was not chosen. The participant answers with an operation list, not a
version and not an image, so the method still cannot return `version` or `"all_new"`. It also keeps the cost of the
transaction participant for a single-item write.

### 5.2 One statement for the probe and the write

The write statement computes the applicability, the size, and the new document, and writes only when all hold. It
saves one statement and one evaluation of the document expression. It was not chosen for this RFC.
`updateItemSingleShot` serves the transaction path too, and a change to its statement changes both paths. The probe
is also the only place that separates the causes of a refusal. A later RFC can merge the two statements for both paths
together.

### 5.3 A projection on the returned item

A projection makes the image smaller. It was not chosen. A projection runs SQLite functions, which can fail at run
time with `expression_evaluation_failed`. Inside the block of the write, the failure rolls back a valid write.
After the commit, the caller gets an error for a write that applied, and a resend applies an update two times. The
projection also takes bindings from the same statement limits as the condition and the update. `"updated_new"` is the
way to a smaller image, and it is future work.

### 5.4 `RETURNING` for the image of `"all_new"`

The write statement returns `json(data)` with `RETURNING`, and saves the read after the write. It was not chosen.
Every update then returns the document, also with `"none"`, or the statement gets a second form. `getItemImage` after
the write costs one single-row read, and only with `"all_new"`.

### 5.5 Fail an update of an absent item

DynamoDB `UpdateItem` creates an absent item, and so does the `update` operation of `transactWriteItems`. A different
rule for `updateItem` gives two answers for one update. A caller that needs the item to exist adds a condition.

## 6. Frequently asked questions

**Is `updateItem` idempotent?**
No. A counter update applies again on each send. When the client gets an error after the write committed, a caller
that sends the update again can apply it two times. For a safe resend, read the item, then send the update with a
condition on its version: `{ op: "eq", args: [{ ref: "version" }, { val: 7 }] }`. A resend after a commit then fails
with `condition_failed`. A caller that needs exactly-once without a read uses `transactWriteItems` with a
`clientRequestToken`.

**Why does `putItem` not get `"all_new"`?**
The caller sent the data of the put, and the result has `version`. `"all_new"` on a put returns only what the caller
already has.

**Does `updateItem` replace the counter custom operation of the HTTP example?**
`examples/http-api/src/counters/operations.ts` can use `updateItem` for a plain increment. A custom operation is still
the tool for logic that an update expression cannot express. This RFC does not change the example.

**What does `updateItem` do on a `text` or `bytes` item?**
It fails with `update_not_applicable`, as the transaction path does. A change of the kind of an item is a `putItem`.

**Can a client shrink items with `updateItem` on a partition above its size cap?**
No. Above 1.1 times the cap, `admit` refuses every operation with `admissionTag: "write"`, also an update that only
removes fields. On such a partition, `deleteItem` is the only single-item write that applies. The split brings the
partition back under its cap, and then the update applies.

**Why is `update` in `batchWriteItems` out of scope?**
`FokosDBStd.batchWriteItemsWithRetry` resends `unknown` results. A resend of a counter update applies it two times.
A later RFC must give the resend rule for an update that is not idempotent, before a batch can carry updates.

## 7. References

- `docs/agent-plans/2026-09-02-update-expressions.md`
- `docs/agent-plans/2026-09-11-update-creates-the-absent-item.md`
- `docs/agent-plans/2026-11-20-update-sets-ttl.md`
- `docs/agent-plans/2026-11-26-write-return-values.md`
- `docs/agent-plans/2026-12-10-custom-partition-operations.md`
- `docs/agent-plans/2026-12-09-wire-protocol-version.md`
- `docs/ideas/2026-11-24-public-api-and-wire-protocol-audit.md`, item 6
- [DynamoDB UpdateItem][ddb-update]

[ddb-update]: https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_UpdateItem.html
