# Audit — Public API and Client-Server Wire Protocol

**State:** Open
**Date:** 2026-11-24

Paths below are relative to `packages/fokosdb/src/`.

## 1. Public API and Wire Inventory

### 1.1 Package Entry Points

- `fokosdb/client` (`client/index.ts`) — `FokosDB`, `FokosDBStd`, item, query, scan, batch, transaction, and expression types, `DATA_KINDS`, `DEFAULT_LIMITS`, `EXPRESSION_LIMITS`, `EXPRESSION_NATIVE_TYPES`, `ExpressionError`, and `FokosError` classes.
- `fokosdb/server` (`server/index.ts`) — `FokosDBPartitionDO`, `FokosDBTransactionCoordinatorDO`, `FokosDBMaterializationDO`, `FokosDBAutoAdminDO`, `FokosDBTopologyCache`, target types, and RPC types.
- `fokosdb/sharding/client` (`sharding/exports-client.ts`) — `FokosShardingClient`, `FokosRouter`, `KeyCodec`, hash primitives, partition ID helpers, topology readers, sort-key interval helpers, and sharding errors.
- `fokosdb/sharding/server` (`sharding/index-server.ts`) — `FokosShardingRuntime`, `FokosShardingStore`, `FokosScheduler`, `RepartitionSource`, `RepartitionTarget`, `FokosTopologyKeeper`, caches, and all `fokosdb/sharding/client` exports.

### 1.2 `FokosDB` and `FokosDBStd` Methods

- `FokosDB` (`client/db.ts`): `constructor(options)`, `options()`, `putItem`, `getItem`, `deleteItem`, `transactWriteItems`, `transactGetItems`, `queryItems`, `scanItems`, `batchGetItems`, `batchWriteItems`, `gsi(indexName)` (`queryItems`, `scanItems`), and `destroy()`.
- `FokosDBStd` (`client/fokos-std.ts`): `batchGetItemsWithRetry`, `batchWriteItemsWithRetry`, `sortKeySuccessor`, and `notBeginsWith`.

### 1.3 Wire Interactions

Every routed Durable Object method takes `(ctx: FokosDBRouteContext, req)` and returns `Promise<FokosEnvelope<Res>>`. A thrown `FokosError` carries `routing` as an own property.

- **Worker to `FokosDBPartitionDO`**: `apiPutItem`, `apiGetItem`, `apiDeleteItem`, `apiQueryItems`, `apiScanItems`, `apiBatchGetItems`, `apiBatchWriteItems`, `txExecuteSingleShot`, `txReadSnapshot`, `txReadForTransaction`, and the destroy control RPCs.
- **Worker to `FokosDBTransactionCoordinatorDO`**: `initiateWrite`, and the destroy control RPCs.
- **`FokosDBTransactionCoordinatorDO` to `FokosDBPartitionDO`**: `txPrepare`, `txCommit`, `txCancel`.
- **`FokosDBPartitionDO` to `FokosDBTransactionCoordinatorDO`**: `recoverTransactionForParticipant(req)` (unrouted entry; calls routed `recoverTransaction`).
- **`FokosDBPartitionDO` to `FokosDBMaterializationDO`**: `applyLatestImages`, and `fokosGsiTargetIds()` during `destroy()`.
- **`FokosDBMaterializationDO` to `FokosDBPartitionDO` and Push Sinks**: `gsiWriteEntries`, and `stub[target.method](batch)`.
- **Peer-to-peer Sharding Control (`FokosShardingRpc`)**: `[op](targetCtx, subReq)` forwards, plus `fokosInit`, `fokosStartImport`, `fokosMigrationPull`, `fokosMigrationAck`, `fokosExecuteLocal`, `fokosRequestPromotion`, `fokosStatus`, `fokosPromotions`, `fokosPrepareDestroy`, and `fokosDestroy`.
- **Topology Cache and Admin Plane**: `FokosDBTopologyCache.fetch` (`/internal/v1/topology.Get`, `/internal/v1/topology.GetForRange`), and `FokosDBAutoAdminDO` (`registerRepartition`, `resetShardGroup`, `getTopology`, `getRangeTopology`).

---

## 2. Findings

### 2.1 Correctness and Contract Defects

1. (DONE) **Fast-path `transactWriteItems` returns a non-idempotent `idempotencyToken`** (`client/db.ts`).
   When `clientRequestToken` is absent, `#writeSingleShotFastPath` mints a UUID in the Worker and returns it as `idempotencyToken` on the result and on `FokosTransactionCancelledError`. No partition and no coordinator stores that token. A replay with `clientRequestToken: result.idempotencyToken` goes to a coordinator and runs the write transaction a second time. Also, a lost reply on `txExecuteSingleShot` raises `foreign_error` instead of `transaction_undecided`.
   `idempotencyToken` is now optional. The fast path leaves it out of the result and of its errors, because nothing stores that transaction. A runtime fault on `txExecuteSingleShot` raises `transaction_undecided` with no token, and the caller reads the items to learn the outcome. A caller that must send the write again sends a `clientRequestToken`, which uses the coordinator path.

2. (DONE) **Coordinator pending errors omit `idempotencyToken`** (`server/do-transaction-coordinator.ts`, `client/db.ts`).
   When the caller omits `clientRequestToken`, `db.ts` generates `idempotencyToken` internally. When `loadFinalResponse` raises `transaction_commit_pending` or `transaction_undecided`, `attributes` holds `{ transactionId, state }` and omits `idempotencyToken`. The caller never gets the generated token and cannot replay the transaction.
   `coordinatorError` in `client/db.ts` now adds `idempotencyToken` to each `transaction_commit_pending` and `transaction_undecided` error of the coordinator path.

3. (DONE) **`FokosDBPartitionDO` and `FokosDBMaterializationDO` cache pre-init `fokosConfig()` forever** (`server/do-partition.ts`, `server/materialization/do-materialization.ts`).
   In `FokosDBPartitionDO.#api`, `this.#ttl.arm()` reads `this.config()` before `this.fokos.dispatch` writes the identity of a new root partition. `config()` caches the pre-init fallback result in `this.__cachedConfig` for the life of the isolate. A subclass override that checks `this.fokos?.initialized()` never runs with the initialized identity or policy.

4. (FUTURE-TODO) **Coordinator `txPrepare` has no fallback when a cached topology hint misses** (`server/do-transaction-coordinator.ts`).
   `initiateWriteLocal` resolves participant addresses from the topology cache and stores them in `tc_participants`. `drivePrepare` sends `txPrepare` through a new `FokosShardingClient` that holds no fallback map. After `destroy()` and table recreation within the 600-second cache window, `txPrepare` hits uninitialized child partitions and cancels valid transactions.

5. (WONTFIX) **Projected `queryItems` and `scanItems` drop item envelopes and GSI base keys, and expressions cannot read GSI base keys** (`shared/types.ts`, `client/db.ts`, `shared/expression/types.ts`).
   `getItem`, `batchGetItems`, and `transactGetItems` return projected rows inside `ReadItem` with keys and `version`. `queryItems` and `scanItems` with `projection` return bare `ProjectedItem[]` records with no keys, no `version`, and on a GSI no `baseHashKey` or `baseSortKey`. `ExpressionReference` also has no `baseHashKey` or `baseSortKey` reference, so a projected GSI query or filter cannot read the base item keys.
   A projected item is intentionally minimal: it holds only what the projection names, as in DynamoDB. A GSI target that projects `{ ref: "hashKey" }` and `{ ref: "sortKey" }` of the base item puts the base keys in the entry data, where a query projection or a filter can read them. `docs/agent-plans/2026-11-26-read-result-shape.md` gives every projected read, the query and scan pages too, the item `{ kind: "projected", data: record }`, with no keys and no `version`.

### 2.2 Public `fokosdb/client` API Gaps and Inconsistencies

6. (DONE) **No single-item `updateItem` method** (`client/db.ts`).
   `UpdateExpression` exists only in `transactWriteItems`. A single-item update must use a one-item transaction, returns no `version`, and raises `FokosTransactionCancelledError` instead of single-item errors.
   `docs/agent-plans/2026-12-11-update-item.md` adds `updateItem` with `returnValues?: "none" | "all_old" | "all_new"`, and the local API of a custom operation gets it too.

7. (DONE) **No `returnValues` option on successful writes** (`shared/types.ts`, `shared/transaction-api-types.ts`).
   Write operations support `returnValuesOnConditionCheckFailure?: "none" | "all_old"`, and have no option to return `all_old` or `all_new` when a write commits.
   `docs/agent-plans/2026-11-26-write-return-values.md` adds `returnValues?: "none" | "all_old"` to `putItem` and `deleteItem`, and the write results no longer echo the keys. `batchWriteItems` and `transactWriteItems` do not get the option, as in DynamoDB. `all_new` belongs to a future `updateItem` (item 6).

8. (DONE) **Asymmetric result envelopes and outcome tags across read and batch methods** (`shared/types.ts`, `shared/transaction-api-types.ts`, `shared/batch-api-types.ts`).
   `getItem` nests keys and data under `res.item`, `transactGetItems` flattens them onto `res.items[i]`, and `batchGetItems` uses `outcome: "found" | "not_found"` instead of `found: boolean`. `batchGetItems` returns `{ items, unprocessedKeys }`, while `batchWriteItems` returns `{ results, unprocessedItems }`. Success outcomes use four different literals across public types: `"ok"` (while its doc comment says `applied`), `"passed"`, `"found"`, and `"applied"`.
   `docs/agent-plans/2026-11-26-read-result-shape.md` gives every read the same item shape and removes `"found"`. `"applied"` was only a wrong word in the doc comment of `BatchWriteItemResult`, and the comment now says `ok`.
   The other names stay. `"passed"` is in the error of a cancelled transaction, where nothing was written, so `"ok"` would be misleading. DynamoDB also gives `Code: "None"` there. `unprocessedKeys` and `unprocessedItems` follow DynamoDB `BatchGetItem` and `BatchWriteItem`: a read sends keys again, and a write sends items again. `results[i]` of a write is the result of an operation, not an item.

9. (DONE) **Split pagination rules between `queryItems` and `scanItems`, and single-version cursors** (`shared/query/cursor.ts`, `shared/query/scan-cursor.ts`).
   `queryItems` takes only `cursor` and fingerprints `filter` and `projection`, so neither can change between pages. `scanItems` takes `exclusiveStartKey` or `cursor` (with no `lastEvaluatedKey`) and fingerprints only `shardGroup` and `segment`, so `filter` and `projection` can change between pages. Both decoders accept only version `1`, so a format bump breaks in-flight pagination during a gradual deploy.

   **Resolution:**
   - The fingerprint of the `queryItems` cursor covers only the queries now, as the `scanItems` cursor covers only the shard group and the segment. Each cursor holds a position. A filter never changes which rows are candidates, and a rejected row still moves the position, so a position is valid with each filter and projection. Thus `filter` and `projection` can change between pages of both calls.
   - The ways to start a page stay different. A query starts after a key with its sort-key condition (`gt`, or `range` with an exclusive bound), and one start key cannot name one of its sub-queries. A scan has no sort-key condition, so it takes `exclusiveStartKey`. A scan gives no `lastEvaluatedKey`, because a page can stop at a hash partition boundary, which no key has. `docs/agent-plans/2026-11-20-scan-items.md` gives the reasons.
   - (UPDATE 2026-12-26) Each sub-query of `queryItems` takes its own `exclusiveStartKey` now, because a sort-key condition cannot start between two GSI entries with the same GSI keys. `docs/agent-plans/2026-12-26-query-items-start-key.md` specifies it. A page still gives no `lastEvaluatedKey`.
   - (FUTURE-TODO) The single cursor version. The first change of a cursor format must first deploy a decoder that accepts the old and the new version, and only then an encoder that writes the new version. This is future work, as the version check of item 24 is.

10. (DONE) **`FokosDBAPI` omits `scanItems` and `gsi`** (`shared/transaction-api-types.ts`).
    `FokosDBAPI` includes put, get, delete, query, transaction, and batch interfaces, and omits `scanItems` and `gsi(indexName)`.
    `FokosDBAPI` now also extends the new `ItemScanner` and `GsiReader` interfaces, and `FokosDB` declares `implements FokosDBAPI`, so the compiler checks that the class and the interface match.

11. (DONE) **`FokosDBStd` ignores `db.options().retry` and backs off on `response_too_large`** (`client/fokos-std.ts`).
    `batchGetItemsWithRetry` and `batchWriteItemsWithRetry` take `db: ItemBatcher` and default to `DEFAULT_RETRY` instead of `db.options().retry`. `batchGetItemsWithRetry` also treats `code: "response_too_large"` as an error: it sleeps backoff delays between pages and stops after `maxAttempts` (default 5) even when zero errors occurred. `FokosDBStd` also has an implicit public constructor.
    `ItemBatcher` now has an optional `retry`, and `FokosDB` gives its resolved `retry` option there. A helper uses it when its call gives no `retry`. A call with only `response_too_large` keys sends the next page at once, with no wait, and does not count as an attempt. A call with an error, or a call that answers no key, counts. `FokosDBStd` has a private constructor. A partition stops to read a batch at the first found item that does not fit in `maxResponseBytes`, and does not read the keys after it. After a page with no error, the next call of the helper sends at most two times the keys that the page answered, so the partitions do not read the remaining keys again on each page.

12. (FUTURE-TODO) **`db.destroy()` has no confirmation guard and misses detached GSIs** (`client/db.ts`).
    `destroy()` sits on `FokosDB` with zero arguments. It discovers GSI shard groups only through `fokosGsiTargetIds()` on `FokosDBMaterializationDO` when `nsMat` is set, so removed GSI targets or unset `nsMat` leave orphaned GSI objects behind.

13. (DONE) **Missing `db.gsi(indexName)` validation, `clientRequestToken` surrogate order, and shallow `db.options()`** (`client/db.ts`, `shared/partition-context.ts`, `shared/transaction-limits.ts`).
    `db.gsi("").queryItems(...)` fails in `gsiIndexNameStart` with `FokosInternalError` (`invariant_failed`, 500) instead of `FokosValidationError` (400). A `clientRequestToken` with a lone surrogate passes `validateClientRequestToken` and fails in `encodeHashKey` with `key_not_well_formed_utf16`. `db.options()` returns a shallow copy that shares nested `table` and `retry` objects and locks default formulas (`coordinatorRootsN`) into the public type.
    `db.gsi(indexName)` now throws `gsi_index_name_invalid` at once for an empty name or a name with `~`. The server uses the same rule for a `targetId`. `validateClientRequestToken` now rejects a NUL and a lone surrogate with `client_request_token_invalid`. `db.options()` and `db.retry` now return the resolved options, which the constructor freezes with their `table` and `retry`. Before, a change to `db.options().retry` changed the retries of the client.
    `coordinatorRootsN` stays in the resolved options. It is part of the table identity, so an operator must be able to read the resolved value and set it. The default formula must never change, and a comment on `TX_COORDINATORS_PER_ROOT_TREE` says so.
    A name with no GSI target, such as `db.gsi("nope")`, still gives an empty result and no error. The client does not know the target list, because the list is in the code of `FokosDBMaterializationDO`. A check needs one RPC for each new index name.

### 2.3 Encapsulation Leaks in Public Types and Exports

14. (FUTURE-TODO) **Physical partition names, neighbour item keys, depths, and database sizes in `FokosMeta`** (`shared/types.ts`, `shared/partition-meta.ts`).
    `PartitionMeta` exposes `servedByActorId`, `servedByActorName`, `hashDepth`, `rangeDepth`, and `databaseSize` on every result and error. A range `servedByActorName` embeds encoded `hashKey` and `sortKey` boundary values from items in the table, and becomes `undefined` whenever the 10 KiB routing cap drops nodes.

15. (DONE) **Closed `FokosErrorCode` union exposes internal codes, `ExpressionError` is exported, and `retryable` is absent** (`shared/errors-operations.ts`, `shared/errors.ts`, `client/index.ts`).
    `FokosErrorCode` is a closed union that includes internal sharding and coordinator codes (`repartition_*`, `sharding_*`, `*_not_initialized`, `commit_keyset_mismatch`, `partition_fanout_failed`), so adding an internal code breaks exhaustive caller switches. `FokosError` has three category fields (`name`, `_tag`, `type`) and no `retryable` property or helper in `fokosdb/client`. `client/index.ts` also exports the internal `ExpressionError` class.
    `FokosError` no longer has the `type` field. No code read it, and `name` and `_tag` already hold the category. `client/index.ts` no longer exports `ExpressionError`. A caller never catches it, because `FokosExpressionError` wraps it, and after an RPC hop its `cause` is a plain `Error`, so `instanceof` fails. `client/index.ts` exports the type `ExpressionErrorCode` instead. In `FokosAnyError`, `attributes.expressionCode` of `FokosExpressionError` has that type.
    `FokosDBError` and `FokosShardingError` now have open `string` codes, and their guards check the category only. `fokosdb/client` exports `FOKOS_DB_CODES` and no longer exports `FokosErrorCode`. `FokosError` has the `retryable` field. `docs/agent-plans/2026-11-27-open-error-codes.md` specifies both.
    The category is not sufficient to tell if a retry can succeed, because one code can be retryable in one case and not in another. So the code that raises the error must set the value.

16. (DONE) **SQLite limits in `EXPRESSION_LIMITS` and `{ ref: "v" }` naming mismatch** (`shared/expression/limits.ts`, `shared/expression/types.ts`).
    `EXPRESSION_LIMITS` exports SQLite implementation keys (`sqliteFunctionArguments`, `sqlitePatternBytes`, `compiledSqlBytes`, `completeStatementBindings`). `ExpressionReference` uses `{ ref: "v" }` (the SQLite column name) while `ReadItem` names the field `version`.
    The reference is now `{ ref: "version" }`, so a projection entry with no `as` returns the key `version`. `sqliteFunctionArguments` is now `functionArguments`, and `sqlitePatternBytes` is now `patternBytes`. `compiledSqlBytes` and `completeStatementBindings` moved to `STATEMENT_LIMITS`, which the package does not export, because a caller cannot measure the compiled statement.

17. (DONE) **Unmarked `fokosdb/sharding/*` exports and `ScanCursor` leak** (`sharding/exports-client.ts`, `sharding/index-server.ts`, `sharding/runtime-types.ts`, `sharding/sk-interval.ts`).
    Both sharding entry points export internal stores, KV keys, schedulers, Bloom filters, and codecs without an `@experimental` marker. `FokosRangeInput.cursor` imports `ScanCursor` from `shared/partition/partition-store.ts` into the sharding type surface. `sharding/sk-interval.ts` also imports `ScanCursor`, and its exported `normalizeSkInterval` takes the FokosDB type `SortKeyCondition`. The bundle check in `tsdown.config.ts` sees only runtime imports, so these type imports got into the published sharding types.
    `sharding/` now defines `FokosRangeCursor`, and `ScanCursor` is an alias of it. `normalizeSkInterval` moved to `shared/query/sort-key-interval.ts`. An oxlint `no-restricted-imports` rule rejects a FokosDB import in `src/sharding/`, also `import type`. Both entries are marked experimental. The export trim (RFC 2026-10-10, 4.2.13) waits for the host base class (4.2.14).

### 2.4 Client-Server Wire Protocol and Configuration Issues

18. (DONE) **Caller `env` binding names on the wire and module-global `cloudflare:workers` imports** (`client/db.ts`, `shared/partition-context.ts`, `shared/do-stubs.ts`, `server/admin-outbox.ts`, `shared/topology-hooks.ts`).
    `new FokosDB(options)` reads module-global `env`, `exports`, and `waitUntil`. `FokosDBPolicy` carries caller `env` property names (`ns`, `nsTx`, `nsMat`, `nsAdmin`) on every RPC and persists them in storage. Server Durable Objects look up those exact names on their own `env`, which fails across separate Worker scripts with different binding names or `ctx.exports`-only Workers. `admin-outbox.ts` and `topology-hooks.ts` also read module-global `env` instead of `this.env`.

    M1 of [the runtime namespace resolution RFC](2026-11-21-runtime-namespace-resolution.md) fixes it. `new FokosDB(options)` takes the namespace objects in `options.namespaces`, and the policy carries their fingerprints (`nsFp`, `nsTxFp`, `nsMatFp`, `nsAdminFp`). Each Durable Object and the `FokosDBTopologyCache` entrypoint find the namespace with that fingerprint in their own `env` and `ctx.exports`, and `admin-outbox.ts` and `topology-hooks.ts` get that resolver. No code reads the module-global `env`. The client still reads the module-global `exports`, for the `topologyEntrypoint` export name, and `waitUntil`: both are the same in each Worker script.

19. (DONE) **Equal `policyVersion` overwrites stored policy on the request path** (`sharding/runtime.ts`).
    When `routeCtx.policyVersion === stored.policyVersion` and the policy differs, `#ensureIdentity` overwrites `__fokos/policy` synchronously. Two Workers at the same `policyVersion` (default `0`) with different options rewrite SQLite on alternating requests and can turn `captureChanges` off.

    `#ensureIdentity` now ignores the values of a request with an equal version, as it does for a lower version, and logs a warning once for each stored version. Peers (the coordinator, `GsiWriter`) send their stored values with the same version, so "last writer wins" also changed the values without a second Worker version. A change of the options now needs a higher `policyVersion`.

20. (DONE) **Redundant wire contexts, `StoredItem` columns on the wire, four direction encodings, and two binary-in-JSON codecs** (`client/db.ts`, `server/do-partition.ts`, `server/do-transaction-coordinator.ts`, `shared/errors.ts`).
    Every RPC carries the full `FokosRouteContext`, `initiateWrite` sends the policy and range config twice (`ctx` and `req.table`), and `tc_participants` stores the full JSON context per participant. `apiQueryItems` and `apiScanItems` send `StoredItem` on the wire, including unused `last_read_ts` and `last_write_ts` columns. Query direction uses four representations (`scanIndexForward`, `"asc" | "desc"`, `descending`, `"fwd" | "rev"`). `RejectionReasonEncoded` decodes `KeyBytes` on the server, causing `do-transaction-coordinator.ts` (`stringifyTagged`) and `errors.ts` (`encodeBytes`) to maintain two different `Uint8Array`-in-JSON codecs.

    The full route context on each RPC is NOT-ISSUE. A Durable Object gets no arguments when it starts, so a root partition writes its identity from the first request, and a higher `policyVersion` gets to each partition only in a request. The context is 390 to 590 bytes after V8 serialization. A smaller context needs a new error code and one more round trip to a new root.
    The `table` field of `InitiateWriteRequest` is NOT-ISSUE. Now it holds the same `rangeConfig`, `policy`, and `policyVersion` as `ctx`, because each coordinator group serves one table. A coordinator of a transaction across tables needs the configuration of each table in the request, and `ctx` then holds only the configuration of the coordinator group.
    `tc_participants` no longer stores the JSON context. It stores `partition_id` and `group_idx`, and `participantContext` builds the route context of each participant.
    `apiQueryItems` and `apiScanItems` now send `QueryWireItem`, which has no `last_read_ts` and no `last_write_ts`. `StoredItem` adds the two timestamps to it, and only the migration reads and copies them.
    The public option `scanIndexForward` stays, as in DynamoDB. The query cursor, `planRangeFrontier`, and the walk planner of the runtime use `"asc" | "desc"`, so `descending` and `"fwd" | "rev"` are gone.
    `shared/json-bytes.ts` is the one `Uint8Array`-in-JSON codec. `FokosError.toWire` and the coordinator results and prepare answers use it, and the `$b64` tagged codec is gone.

21. (WONTFIX) **Client-supplied server budgets and client-only key limits** (`server/do-partition.ts`, `shared/transaction-limits.ts`, `server/host-config.ts`).
    `FokosDBPartitionDO` trusts client-computed query, scan, and batch budgets without clamping `remainingEvaluatedItems` on the server, and does not check `maxHashKeyBytes` or `maxSortKeyBytes` on writes. Coupled timeout pairs (`partitionMigratingRetryDeadlineMs` vs `fallbackAlarmMs`, and `staleTransactionMs` vs `fanoutRequestBudgetMs`) have no protocol check across nodes.
    Only trusted code holds the Durable Object bindings, so the server does not check again the limits that the `FokosDB` client applies.
    The operator keeps each timeout pair in agreement. The default values agree, and a pair that does not agree causes extra work or `partition_migrating` errors, but no incorrect data.

22. (DONE) **Asymmetric client retry policies** (`client/db.ts`).
    `getItem`, `queryItems`, and `scanItems` do 0 retries on transient faults (aborting up to 99 completed visits in `scanItems`). `#readSnapshotFastPath` does not retry `partition_migrating`. `#readTransaction` uses `() => true` and retries deterministic errors (`sql_limit`, `partition_context_mismatch`) 5 times. `initiateWrite` does not retry transient runtime faults on the hop to the coordinator even though every call carries `idempotencyToken`.

    `#retryPolicy` in `client/db.ts` now gives the retry policy of each call:
    - A partition and a coordinator refuse a call with `partition_migrating` before a handler runs, so every call sends again until `partitionMigratingRetryDeadlineMs`. Before, only `initiateWrite` and `#readTransaction` did, and the fast write path changed the refusal to `FokosTransactionCancelledError` at once. Now also `putItem`, `deleteItem`, `txExecuteSingleShot`, and `txReadSnapshot` do.
    - A read sends again after a transient fault of the runtime (`retryable` and not `overloaded`), up to `retry.maxAttempts` faults: `getItem`, each call of `queryItems` and `scanItems`, `txReadSnapshot`, and `txReadForTransaction`. A fault on one call of a page sends only that call again. `txReadForTransaction` no longer sends an error with no runtime marker again, or an `overloaded` fault.
    - `initiateWrite` also sends again after a transient fault. The coordinator finds the stored transaction by its token and continues it. More than one drive of one transaction can run at the same time, and only the stored state decides what a drive sends. The P model `tcWriteRetry` and `tcConcurrentDrives` cases check the replay of a token after a lost answer and a restart.
    - A write to a partition (`putItem`, `deleteItem`, `txExecuteSingleShot`) does not send again after a transient fault, because the fault can come after the write applied, and nothing stores a token for it. `batchGetItems` and `batchWriteItems` do not retry, and give the keys and items to send again in their result.

23. (DONE) **GSI reads, GSI writes, and Materialization DOs omit the topology cache** (`client/db.ts`, `server/materialization/gsi-writer.ts`, `server/materialization/do-materialization.ts`).
    GSI partitions send split and promotion events to `FokosDBAutoAdminDO`, which builds GSI topology bodies, yet `FokosDB.#gsiClient` and `GsiWriter.#client` configure no `topologyCache` and always enter at a GSI root. Conversely, `FokosDBMaterializationDO` configures no `adminOutbox` and no `topologyCache`, while `db.destroy()` still calls `resetShardGroup` on materialization admin objects.

    Each client and each Durable Object now reads the topology of the shard group that it calls:
    - `FokosDB.#gsiClient` and `GsiWriter.#client` read the topology of the GSI shard group, from its `nsFp` admin.
    - `FokosDBMaterializationDO` reports its splits through an admin outbox, and its runtime reads the topology of the materialization shard group, from its `nsMatFp` admin. `MaterializationDOConfig` has `topologyRefreshMs` and `topologyRefreshTimeoutMs`.
    - The export client of `FokosDBPartitionDO` reads the topology of the materialization shard group.
    - `FokosDB` and the Durable Objects use one scope for each admin, so the clients and the Durable Objects of one isolate share one cache entry.

24. (FUTURE-TODO) **RPC and HTTP surfaces without `FokosRouteContext` for protocol versioning** (`server/do-transaction-coordinator.ts`, `sharding/repartition-types.ts`, `server/materialization/do-materialization.ts`, `sharding/topology-keeper.ts`).
    `recoverTransactionForParticipant`, eight actions of `fokosRpc` (`startImport`, `migrationPull`, `migrationAck`, `executeLocal`, `requestPromotion`, `promotions`, `destroy`, and `status`/`prepareDestroy` when `rootContext` is absent), `fokosGsiTargetIds`, `FokosDBAutoAdminDO` methods, and `FokosDBTopologyCache.fetch` do not carry `FokosRouteContext`.

    A route context does not give a protocol version. No receiver reads its `schema` field. `#ensureIdentity` checks only the jurisdiction, the identity, and the topology, and `policyVersion` orders the changes of `rangeConfig` and `policy`. Thus a route context on these calls adds 390 to 590 bytes and no version check.
    Each call has its own checks now:
    - `init` carries the full route context of the target.
    - `startImport`, `migrationPull`, `migrationAck`, and `executeLocal` carry a `repartitionId` and a partition ref, and the receiver finds both in its storage.
    - `requestPromotion` compares its `target` ref with the stored identity.
    - `status` and `prepareDestroy` carry `rootContext` for a root only, so a child call never creates an empty partition.
    - `promotions` and `fokosGsiTargetIds` only read, and a partition with no identity gives an empty answer.
    - `destroy` has no check. `FokosDB.destroy()` gets each stub from `node.ctx.doName`, so the object always has that name.
    - `recoverTransactionForParticipant` routes with the stored route context of the coordinator, because the lock stores only the name of the coordinator and the token.
    - `registerRepartition` rejects an event without `schema: 1`, the topology body has its own `schema`, and the topology path starts with `/internal/v1/`.
    - `fokosRpc` rejects an unknown action with `sharding_operation_invalid`.

    The future work is a wire protocol version check on all RPCs, not only on these calls. Each request carries a protocol version, from the `schema` of the route context or from a new field. Each receiver checks it and rejects an unknown version with a typed error that the caller can retry, so two versions of the code can run during a gradual deploy.

25. (DONE) **Exact workerd error string match in `classifyBatchFailure`** (`shared/batch-failure.ts`).
    `isRpcTooLarge` matches the English prefix `"Serialized RPC arguments or return values are limited to "`. The prefix stops before the limit value (for example `32MiB`), so a change of the limit in `workerd` does not break the match. A wording change in `workerd` still turns oversized batch writes into `"unknown"` instead of `"rejected"`.

### 2.5 Public `fokosdb/server` Surface and Lifecycle Issues

26. (DONE) **Public `fokos` property, public override hooks, and test/debug RPCs on Durable Object classes** (`server/do-partition.ts`, `server/do-transaction-coordinator.ts`, `server/materialization/do-materialization.ts`).
    `readonly fokos` is `public` on all three Durable Object classes, and `fokosGetColoInfo()` (which also reads undocumented `env.FOKOS_SHOULD_FETCH_COLO_INFO`) is `public` on `FokosDBPartitionDO`. Test methods `status` and `promotedKeyStatus` and `debugForcePromoteKey` are public RPCs on production `FokosDBPartitionDO`, while the production operator tool `debugForceResolveTransaction` has a `debug*` prefix.
    **Resolution:**
    - `fokos` is `protected` on the three classes. Tests read it through `fokosOf()` (`test/fokos-of.ts`).
    - `fokosGetColoInfo()` is `protected` and stays overridable. `env.FOKOS_SHOULD_FETCH_COLO_INFO` stays.
    - `status`, `promotedKeyStatus`, and `debugForcePromoteKey` refuse with `test_rpc_disabled` unless `env.FOKOS_ENABLE_TEST_RPCS` is true. Only the vitest config sets it.
    - `debugForceResolveTransaction` is renamed to `adminForceResolveTransaction` (no alias).
    - Note: TypeScript `protected` is compile-time only. A `protected` method is still callable over RPC by code that holds the binding.
    - Open (FUTURE-TODO): `debugForcePromoteKey` becomes the admin tool `adminForcePromoteKey`. Before that, it must return `queued: false, reason: "split_in_progress"` instead of `partition_over_size`, return `owner` and `reason`, and get its own response type instead of the test-view `PromotedKeyStatus`.

27. (DONE) **Missing override option types and leaked wire types in `fokosdb/server`** (`server/index.ts`).
    `fokosdb/server` exports internal wire types (`PartitionOps`, `PartitionRpc`, `MaterializationOps`, `ApplyLatestImagesRequest`, `ApplyLatestImagesResponse`, `LatestImage`), and omits the return types for subclass overrides (`PartitionDOConfigOverrides`, `TransactionCoordinatorDOConfigOverrides`, `MaterializationDOConfigOverrides`, `FokosRuntimeConfigOverrides`, `FokosTopologyKeeperOptions`, `ColoInfo`).
    **Resolution:**
    - `fokosdb/server` exports `PartitionDOConfigOverrides`, `TransactionCoordinatorDOConfigOverrides`, `MaterializationDOConfigOverrides`, and `ColoInfo`. It also re-exports `FokosRuntimeConfigOverrides` and `FokosTopologyKeeperOptions`, which `fokosdb/sharding/server` already exported.
    - `fokosdb/server` does not export `PartitionOps`, `PartitionRpc`, `MaterializationOps`, `ApplyLatestImagesRequest`, `ApplyLatestImagesResponse`, and `LatestImage`. Internal code imports them from their source modules.

28. (FUTURE-TODO) **`fokosTargets()` freezes the target list on the first request** (`server/materialization/do-materialization.ts`).
    `#targets()` stores `this.fokosTargets()` on the first request to a materialization partition and ignores all later code changes. An existing table cannot add, change, or remove a GSI or push target, and roots initialized before and after a deploy can store different target lists.
