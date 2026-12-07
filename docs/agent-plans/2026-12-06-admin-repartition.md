# RFC — Admin repartition trigger and repartition status

**State:** Draft
**Date:** 2026-12-06
**Author:** Lambros

## Table of contents

1. [Overview and context](#1-overview-and-context)
2. [Goals and requirements](#2-goals-and-requirements)
3. [Milestones](#3-milestones)
4. [Proposed solution](#4-proposed-solution)
5. [Alternative options](#5-alternative-options)
6. [Frequently asked questions](#6-frequently-asked-questions)
7. [References](#7-references)

## 1. Overview and context

A partition repartitions only when the split decision of its host says so.
On `FokosDBPartitionDO`, `SplitPlanner.evaluateSplit` (`shared/partition/split-planner.ts`) decides.
It compares the SQLite file size of the partition with `hashSplitConditions.maxSizeMb` or
`rangeSplitConditions.maxSizeMb`.
Three kinds of repartition exist (`RepartitionKind` in `sharding/sharding-store.ts`):

- `hash_split`: a hash leaf splits into `hashSplitN` children, one for each hash child interval.
- `key_promotion`: a hash leaf moves one routingHash, with every hash key of it, to a range tree of its own.
- `range_split`: a range leaf splits into `rangeSplitN` children at `rangeSplitN - 1` composite key boundaries.

An operator cannot start a repartition today. These cases need one:

- A known load spike is near. A split under load has an import window, and the children answer
  `partition_migrating` to writes during the import.
- One hash key is hot, but its routingHash is under the promotion threshold.
- A partition is under its size cap, but its request rate is too high for one Durable Object.

The test-only RPC `debugForcePromoteKey` can queue a promotion. It needs `env.FOKOS_ENABLE_TEST_RPCS`, so a
production deploy cannot use it. No production RPC can read the repartition state of a partition: `status` and
`promotedKeyStatus` are test-only too.

The current system has these facts that the proposal uses:

- `RepartitionSource.queue` (`sharding/repartition-flow.ts`) writes a repartition row in one transaction. A split
  row in any state blocks every later repartition on that partition. An unfinished promotion blocks a hash split.
- `#requestPromotion` (`sharding/runtime.ts`) forwards through routers to the partition that owns the key now, and
  queues the promotion there. It answers `already_promoted` when the routingHash has a route override.
- `#plan` (`sharding/repartition-flow.ts`) computes the children. For a hash leaf at `maxHashDepth`, the child
  contexts fail the depth check. For a range leaf with fewer than `rangeSplitN` items,
  `computeRangeBoundaries` returns null and the plan step defers with backoff until a write arrives.
- `#ensureIdentity` (`sharding/runtime.ts`) bootstraps an empty hash root. For a non-root hash partition or a range
  partition with no identity, it throws `hash_partition_not_initialized` or `range_partition_not_initialized`, and
  writes no identity.
- A partition ID is opaque. A hash ID is hex (`00`, the root index, the depth, the child indexes). A range ID is
  `01` and two base64url parts that hold the routingHash and the boundaries. The DO name of a hash partition ends in
  `h.<root>.<child>...`, for example `h.3.1.0`.

### Glossary

- **Origin**: who queued a repartition row. `admin` for a row that `requestRepartition` queued, `auto` for a row that
  the split decision or a promotion candidate queued. The row stores it in its `debug_info` column (4.2.6).
- **Hash leaf of a key**: the hash partition whose hash interval holds the routingHash of the key, and that has no
  split. A promotion does not change the hash leaf of a key.
- **Item owner of a key**: the partition that holds the item. It is the range leaf when the routingHash of the key is
  promoted, and the hash leaf otherwise.
- **Pre-split**: a hash split or a promotion of a partition that holds no items, or few items, before load arrives.

## 2. Goals and requirements

### In scope

- `db.admin.repartition(req)` queues one repartition. `req.kind` selects `hash_split`, `key_promotion`, or
  `range_split`.
- `db.admin.repartitionStatus(target)` returns the identity, the size, the import state, the split, and the
  promotion state of one partition.
- A target can be an opaque `partitionId` (hash or range), a `partitionLogicalName` `h.<root>.<child>...`, or a key.
- The trigger does not check the split criteria: the size cap and the promotion threshold. It checks only the
  structural floor of each kind (4.2.4).
- A hash split of an empty partition and a promotion of a key with no items are allowed (pre-split).
- A hash split of a root with no identity bootstraps the root first.
- A retry of a trigger is idempotent when it names a partition ID, or when it gives `expectedPartitionId`.
- `repartitionStatus` reads no item rows. It reads the identity, `databaseSize`, and repartition metadata rows only.
- The admin trigger replaces `debugForcePromoteKey`. The admin status replaces the test views `status` and
  `promotedKeyStatus`. The tests use the admin API.
- The control-plane action `requestRepartition` replaces `requestPromotion`.

### Out of scope

- Coordinator, materialization, and GSI shard groups. The admin API addresses the data shard group of the table
  only. The coordinators split by their own rules, and a GSI is a separate concern.
- Range splits at boundaries that the caller gives. The planner computes the boundaries. A later RFC can add a
  `boundaries` field to the `range_split` request without a change to the method.
- A merge or a demotion. Each admin repartition is permanent, the same as an automatic one. Each split adds
  partitions for good, and each partition adds fan-out to scans and to queries across routingHashes. Each promotion
  adds an entry to the promoted list or to the Bloom filter of the topology for good.
- A bulk pre-split helper, for example `preSplit({ depth })`. The caller loops over `repartition` and
  `repartitionStatus`.
- A replacement of the runtime `status` action. `FokosShardingClient.destroy` sends `status` to each partition
  directly, also to a partition behind its own destroy fence and to a target with no identity. `repartitionStatus`
  walks from a known partition, so it does not fit that use now. A later change decides whether one action can
  serve both.
- An opt-in flag or an access check. The Durable Object binding is the trust boundary. Each Worker with the binding
  can call the admin API, the same as it can write data.

### Requirements

- Backward compatibility: none. This change can break the control-plane protocol, the test RPCs, and the schema of
  the sharding store (4.2.13).
- A trigger must never leave a repartition row that cannot plan. Each precondition that `#plan` depends on must be
  checked before the queue transaction.
- An admin request must reach only partitions that exist. It must not create a non-root partition, and it must not
  start the Durable Object of a partition that does not exist.
- A trigger and an automatic repartition use the same queue transaction. Neither can bypass the mutual exclusion
  of `RepartitionSource.queue`.
- The client bundle stays inside the budget of `tsdown.config.ts`.

## 3. Milestones

1. **Runtime.** The control-plane actions `requestRepartition` and `repartitionStatus` in `sharding/runtime.ts`. The
   `debug_info` column in the first migration. The host hook `canRepartition`. The walk to an explicit target. The
   removal of the `requestPromotion` action. Tests drive the actions through `fokosRpc`. This part is usable on its own
   by each host of the runtime.
2. **Sharding client.** `FokosShardingClient` sends the two actions to a key target with the hint fallback of
   `send`, and to the deepest known ancestor of an explicit target without a fallback. Both use `speculative: false`.
3. **FokosDB client.** `db.admin` with `repartition` and `repartitionStatus`, the target parser, and the size cap.
4. **Test migration.** Remove `debugForcePromoteKey`, `promotedKeyStatus`, and the `status` test view from
   `FokosDBPartitionDO`, and move each test to `db.admin` or to the runtime actions. About 100 lines in `test/` use
   the three test RPCs now. Update `test/partition-do/test-rpcs-gate.test.ts`.
5. **Documentation.** The `README.md` section for operators, with the warning that a repartition is permanent.

## 4. Proposed solution

### 4.1 High-level overview

The client gets one admin namespace with two methods:

```ts
db.admin.repartition(req: RepartitionRequest): Promise<RepartitionResult>;
db.admin.repartitionStatus(target: StatusTarget): Promise<RepartitionStatus>;
```

`repartition` sends one request to the partition that the target names. That partition checks the structural
floor, then queues the repartition in the same queue as an automatic repartition. The call returns when the row is
queued. The repartition continues in the background with the usual flow: plan, initialize the targets, cutover,
import, acknowledge, and cleanup.

The caller then polls `repartitionStatus` with the `partitionId` of the result. The status reads only metadata, so a
poll is one Durable Object request with no item reads.

```
 operator Worker                 hash leaf h.3.1                      children h.3.1.0 ... h.3.1.N-1
       |                               |                                          |
       |-- repartition(hash_split) --->|  check floor, queue row (origin=admin)   |
       |<-- queued, partitionId, r7 ---|                                          |
       |                               |--- plan, init, cutover, start import --->|
       |-- repartitionStatus(id) ----->|                                          |
       |<-- split r7: cutover ---------|<----------- pull pages, ack -------------|
       |-- repartitionStatus(id) ----->|                                          |
       |<-- split r7: cleaned ---------|                                          |
```

A key target goes to the partition that the topology cache names, and the runtime forwards it through routers. A
partition target goes to the deepest partition on its path that the topology cache knows, and the runtime walks down
from there to the target. Thus each request reaches only partitions that exist. The result always carries the
`partitionId` that the request reached. A retry with that ID, or with `expectedPartitionId`, cannot split one level
deeper by mistake.

### 4.2 Technical details

#### 4.2.1 Client API

```ts
/** An explicit partition. `partitionLogicalName` is the readable name of a hash partition, for example "h.3.1.0". */
type PartitionTarget = { partitionId: string } | { partitionLogicalName: string };

type KeyTarget = { hashKey: HashKey; expectedPartitionId?: string };

type RepartitionRequest =
	| { kind: "hash_split"; target: PartitionTarget | KeyTarget }
	| { kind: "key_promotion"; hashKey: HashKey }
	| { kind: "range_split"; target: { partitionId: string } | (KeyTarget & { sortKey?: SortKey }) };

type RepartitionRefusal =
	| "already_split"
	| "already_promoted"
	| "not_promoted"
	| "split_in_progress"
	| "promotion_in_progress"
	| "max_depth"
	| "fewer_items"
	| "expected_partition_mismatch"
	| "partition_not_found";

type RepartitionResult =
	| { queued: true; kind: RepartitionKind; partitionId: string; repartitionId: string; state: RepartitionState }
	| {
			queued: false;
			kind: RepartitionKind;
			partitionId: string;
			reason: RepartitionRefusal;
			/** The row that refused the request, when one exists. */
			repartitionId?: string;
			state?: RepartitionState;
	  };

type StatusTarget = PartitionTarget | { hashKey: HashKey; sortKey?: SortKey };
```

`db.admin` is a getter. It creates one `FokosDBAdmin` object on the first read, and returns the same object after
that. `FokosDBAdmin` uses the partitions client, the key limits, the routingHash seed, and the policy of its
`FokosDB`. It has no options of its own.

Each future kind is one more case of `RepartitionRequest`. Each future option is one more optional field. The two
method signatures do not change.

#### 4.2.2 Target resolution in the client

| Target | Kinds | Entry |
| --- | --- | --- |
| `{ partitionId }` of a hash ID | `hash_split`, status | the deepest known partition on the path to the ID |
| `{ partitionId }` of a range ID | `range_split`, status | the deepest known partition on the path to the ID |
| `{ partitionLogicalName: "h.<root>.<i>..." }` | `hash_split`, status | the deepest known partition on the path |
| `{ hashKey }` | `hash_split`, `key_promotion`, status | `entryOf` of the hash key, in the hash tree only |
| `{ hashKey, sortKey? }` | `range_split`, status | `entryOf` of the item |

A known partition is a partition that the topology cache gives with `speculative: false`. The topology holds only
partitions that a repartition initialized, so a known partition exists. The one exception is the cache lifetime after
`db.destroy()`: the cache can still name a deleted partition, as the documentation of `destroy()` says. An admin request
in that window starts the deleted Durable Object again, the same as an ordinary request does. The client never sends an
admin request to a speculative entry: a false positive of the promoted-key Bloom filter can name a range root that does
not exist.

A key target keeps the hint fallback of `send`. An explicit target has no fallback. The runtime walks down from the
entry to the target (4.2.3).

A `{ hashKey }` target gets its entry from the hash tree only. The topology cache can know that the routingHash is
promoted, and `entryOf` then gives the range root. `FokosResolveOptions` gets the field `hashTree: true`, and
`entryOf` with it ignores the promoted list and the range entries.

The client checks each explicit target before it sends a request:

- `partitionLogicalName` matches `h.<root>(.<index>)*`, with decimal numbers only. `root < rootTreesN`, each
  `index < hashSplitN`, and the depth is at most `maxHashDepth(rootTreesN, hashSplitN)`. The client builds the
  reference of the target with `resolveDescendantHashPartitionContext` from the root context.
- A hash `partitionId` decodes with `PartitionIdHelper` under the same checks.
- A range `partitionId` decodes with `PartitionIdHelper.decode` to its routingHash and its boundaries. The client
  builds the reference of the target with `resolveRangePartitionContext`.
- `hash_split` accepts a hash ID only, and `range_split` a range ID only.

The client then selects the entry of an explicit target:

- Hash target: the client asks the topology cache for the known hash partition of the first routingHash of the target
  interval. When the known partition is at the depth of the target or deeper, the target is its ancestor, so the
  target exists, and the entry is the target. Else the entry is the known partition.
- Range target: the entry is the deepest known range partition whose interval holds the target interval. When the
  cache knows no range partition of the routingHash, the entry is the known hash partition of the routingHash.

A failed check throws `FokosValidationError` with the new code `admin_repartition_invalid`, and sends no request.
An unknown `kind` throws the same error.

The shard group of the target is always the data shard group of the table. The ID does not hold a shard group.

When the entry is a root, the request carries `rootContext`, as the `status` action does now. The root then
bootstraps when it has no identity. A root is part of the table, so a bootstrap creates no partition outside it.

When the walk finds that the target does not exist, `repartition` answers `{ queued: false, reason:
"partition_not_found" }`, and `repartitionStatus` returns `{ exists: false, partitionId }`.

#### 4.2.3 Control-plane actions

Two actions replace `requestPromotion` in `FokosShardingActions` (`sharding/repartition-types.ts`):

```ts
requestRepartition: { req: FokosRequestRepartitionRequest; res: FokosRequestRepartitionResult };
repartitionStatus: { req: FokosRepartitionStatusRequest; res: FokosRepartitionStatus };

type FokosAdminTarget =
	/** The partition `ref`. The request walks down to it from the entry. */
	| { kind: "partition"; ref: FokosPartitionRef }
	| { kind: "hash_leaf"; hashKey: KeyBytes; expectedPartitionId?: string }
	| { kind: "item_owner"; hashKey: KeyBytes; sortKey: KeyBytes; expectedPartitionId?: string };

type FokosRequestRepartitionRequest = {
	/** The partition that receives this request: the entry, or the next partition of a forward. */
	target: FokosPartitionRef;
	rootContext?: FokosRouteContext<unknown>;
	repartition: RepartitionKind;
	at: FokosAdminTarget;
	/** Who queued the request (4.2.6). Each forward keeps the value. */
	origin: "admin" | "auto";
	/** Opaque host data, as `requestPromotion` carried it. */
	data?: unknown;
};

type FokosRepartitionStatusRequest = {
	target: FokosPartitionRef;
	rootContext?: FokosRouteContext<unknown>;
	at: FokosAdminTarget;
};
```

The client maps each request kind to one `at`:

- `hash_split` with a key, `key_promotion`, and a status with `{ hashKey }` use `hash_leaf`.
- `range_split` with a key and a status with `{ hashKey, sortKey }` use `item_owner`. A missing `sortKey` is the empty
  sort key.
- Each explicit target uses `partition`.

The runtime handles `at` in this order:

1. `partition`: the runtime walks down from this partition to `at.ref`. Each partition does one of these, in order:
   - It is `at.ref`: it is the answer.
   - It is a hash router, and `at.ref` is a hash partition whose path continues its path: it forwards to the child at
     the next index of that path.
   - It is a hash router, and `at.ref` is a range partition: it forwards to the hash child that holds the routingHash
     of `at.ref`. A range tree is below the hash leaf of its routingHash, so the walk continues in the hash tree.
   - It is a range router, and the interval of one child holds the interval of `at.ref`: it forwards to that child.
   - It is a hash owner, `at.ref` is a range partition, and the route override of its routingHash is in `cutover`,
     `completed`, or `cleaned`: it forwards to the range root of the routingHash.
   - It has a split or a promotion before `cutover`, and `at.ref` is a target of that repartition or is below one: it
     throws `partition_migrating`. The target can exist, but it does not serve requests before the cutover.
   - Else `at.ref` does not exist, and the partition answers `partition_not_found`.

   A router forwards only to a child whose `initialization` is `initialized`. For a child that is still pending, the
   router throws `partition_migrating`. A forward never goes to a partition that does not exist. When `at.ref` is not
   below this partition, the runtime throws `partition_misrouted`, because the client selects an ancestor as the
   entry.
2. `hash_leaf`: the runtime resolves the routingHash of the key in the hash tree only. It ignores the route overrides.
   A router forwards to the hash child that holds the routingHash, with the same `at`. A hash owner whose interval
   holds the routingHash is the answer. A range partition throws `partition_misrouted`, because the client sends a
   `hash_leaf` request into the hash tree only (4.2.2).
3. `item_owner`: the runtime resolves `(hashKey, sortKey)` with the same resolution as a point read. It forwards
   through routers and route overrides with the same `at`.

After the resolution, when `expectedPartitionId` is present and differs from the partition ID of the answer, the
runtime answers `expected_partition_mismatch`. It queues nothing.

When the owner of the key is another partition, `#requestPromotion` sends `requestRepartition` with
`repartition: "key_promotion"`, `at: { kind: "hash_leaf" }`, and `origin: "auto"`. Thus a forwarded automatic promotion
keeps its origin.

The forward uses the same peer call as `#requestPromotion` now. Each hop is one Durable Object request. With a
current topology cache the client enters at the leaf, so the common path has zero hops.

#### 4.2.4 The structural floor of each kind

The runtime checks the floor on the partition that the resolution answered, in this order. The first failed check is
the answer.

| Kind | Check | Answer |
| --- | --- | --- |
| all | the partition imports, or it is behind the destroy fence | throws `partition_migrating` |
| `hash_split` | a split row exists, in any state | `already_split`, with the row |
| `hash_split` | depth is at least `maxHashDepth` | `max_depth` |
| `hash_split` | a promotion is unfinished (`hasUnfinishedPromotion`) | `promotion_in_progress` |
| `key_promotion` | a route override exists for the routingHash | `already_promoted`, with the row |
| `key_promotion` | a split row exists, in any state | `split_in_progress`, with the row |
| `range_split` | a hash identity, and an override of the routingHash before `cutover` | `promotion_in_progress` |
| `range_split` | the identity is a hash partition | `not_promoted` |
| `range_split` | a split row exists, in any state | `already_split`, with the row |
| all | `canRepartition` returns `{ refuse }` | the reason of the host, for example `fewer_items` |

A `hash_split` or a `key_promotion` never reaches the floor checks on a range partition. With a key, the request uses
`hash_leaf`, and a range partition throws `partition_misrouted` (4.2.3). With an explicit target, the client accepts a
hash ID only for `hash_split` (4.2.2), and `key_promotion` has no explicit target.

When the answer is `already_split` or `already_promoted`, and the row of the answer is in `queued`, `planned`, or
`cutover`, the runtime first moves the fallback alarm earlier and wakes the scheduler. `#requestPromotion` does this
now for a promotion in flight. A repeated request is the one signal that a partition gets when an eviction lost its
alarm, so a retry of the admin request also repairs a stuck repartition.

When every check passes, the runtime moves the fallback alarm earlier, calls `RepartitionSource.queue`, and wakes the
scheduler, the same as `#evaluateSplit` and `#requestPromotion` do now. When `queue` refuses the request, a
concurrent request won. The runtime reads the rows again and answers with the matching refusal from the table.

`max_depth` comes before the queue because `#plan` cannot compute children below the depth limit. Without the
check, the row stays `queued` and blocks every later repartition of the partition.

`fewer_items` comes before the queue for the same reason. `FokosDBPartitionDO` gives it through `canRepartition`
(4.2.5). Each range child needs at least one item, because the planner puts each boundary at a gap between two
items. With fewer than `rangeSplitN` items, no data-derived boundary exists. A delete between the check and the
plan step can still make the plan step defer. That case is the same as for an automatic range split, and a later
write ends it.

A hash split has no item floor: its child intervals come from the routingHash, not from the data. Thus a split of an
empty partition gives the same layout as a split under load, with no import cost. A promotion has no item floor: it
moves the routingHash to its own range root, and the range root takes the load of the key.

#### 4.2.5 The `canRepartition` hook

`FokosShardingHooks` gets one optional hook for the floors of the host. It covers each kind, so a new kind adds a case
to its input and no new hook.

```ts
canRepartition?(
	input:
		| { kind: "hash_split"; identity: FokosPartitionIdentity; policy: TPolicy }
		| { kind: "key_promotion"; identity: FokosPartitionIdentity; policy: TPolicy; routingHash: RoutingHash }
		| {
				kind: "range_split";
				identity: FokosPartitionIdentity;
				policy: TPolicy;
				routingHash: RoutingHash;
				start: FokosCompositeKey | null;
				end: FokosCompositeKey | null;
				childCount: number;
		  },
): true | { refuse: string };
```

The runtime calls the hook after its own checks of 4.2.4 pass, and before the queue. Thus the host adds its floors,
and it does not repeat the checks of the runtime. A `{ refuse }` answer is the `reason` of the result. The runtime
types the reason as `string`. The FokosDB client types it as `RepartitionRefusal`, because it knows the reasons of
`FokosDBPartitionDO`.

`FokosDBPartitionDO` implements the hook:

- `range_split`: `SplitSource.countItems(routingHash, start, end, childCount) >= childCount`, else
  `{ refuse: "fewer_items" }`. The count reads at most `childCount` index rows (4 with the default `rangeSplitN`). It
  reads no item data.
- `hash_split` and `key_promotion`: `true` (4.2.4).

When a host does not give the hook, the runtime checks only its own rules. For a `range_split`, the plan step then
defers as it does now when the slice holds too few items.

#### 4.2.6 The debug info of a repartition

`fokos_repartitions` gets one generic column for facts that the runtime only reads back, for example the origin. A
new fact of this kind is a new field, not a new column.

The `CREATE TABLE` of the first migration of the sharding store (`idMonotonicInc: 1`) declares it as the last column,
after `routing_hash`:

```sql
debug_info BLOB,
```

The value is SQLite JSONB, or NULL. The library already stores item data as JSONB. The insert writes it with
`jsonb(?)`, and the status reads it with `json(debug_info)`.

The shape of the value is a type, not a free object:

```ts
/** Each field is optional. An absent field has its default. NULL is the empty object. */
type RepartitionDebugInfo = {
	/** Absent means `auto`. */
	origin?: "admin";
};
```

These rules apply to the column:

- One decoder reads the column. It ignores an unknown field, and it uses the default for an absent field. Thus a row
  stays valid when a later version adds or removes a field.
- The queue insert writes the column one time. No later transition changes it. The state machine and each query,
  index, and transition that reads `state` stay the same.
- An automatic repartition with no fact writes NULL. Most rows are automatic, so most rows store nothing.
- `REPARTITION_SELECT` does not read the column. That statement runs on each request of a range partition, and the
  comment of the table keeps wide columns out of the hot reads. Only the status reads the column, with its own
  statement by the primary key of the row.
- No query filters, sorts, or indexes by a field of the column. When a later change needs that for a field, that
  field moves to a column of its own.

`RepartitionSource.queue` takes `origin` from the request and writes it into `debug_info` in the insert of the row.
`#evaluateSplit` and `#requestPromotion` write `auto`, so the column is NULL. `requestRepartition` writes the `origin`
of its request (4.2.3). The log line of the queue gets the field `origin`.

A repartition row is permanent, so the debug info stays after `cleaned`.

#### 4.2.7 The status

The runtime answers `repartitionStatus` after the resolution of 4.2.3, with no forward after the answer:

```ts
type FokosRepartitionStatus = {
	ref: FokosPartitionRef;
	interval:
		| { kind: "hash"; rootIndex: number; path: number[] }
		| { kind: "range"; routingHash: RoutingHash; start: FokosCompositeKey | null; end: FokosCompositeKey | null };
	/** The stored policy of the partition: the policy that the partition enforces now. */
	policy: TPolicy;
	policyVersion: number;
	depth: number;
	role: "owner" | "router";
	destroying: boolean;
	/** `ctx.storage.sql.databaseSize`. */
	databaseSizeBytes: number;
	import: null | { state: FokosImportState; source: FokosPartitionRef };
	split: null | {
		repartitionId: string;
		kind: "hash_split" | "range_split";
		state: RepartitionState;
		origin: "admin" | "auto";
		queuedAt: number;
		children: Array<{
			index: number;
			ref: FokosPartitionRef;
			initialization: TargetInitialization;
			acknowledged: boolean;
		}>;
	};
	/** The count of key promotions in `queued`, `planned`, or `cutover`. */
	unfinishedPromotions: number;
	/** Only for a `hash_leaf` target: the promotion of the routingHash of the key, or null when it has none. */
	promotion?: null | {
		repartitionId: string;
		state: RepartitionState;
		origin: "admin" | "auto";
		rangeRoot: FokosPartitionRef;
	};
};
```

The status reads these rows, and no item row:

- The identity, the stored policy, and the lifecycle, from memory.
- `databaseSize`, a property of the SQLite storage.
- The split row and its target rows: at most `hashSplitN` or `rangeSplitN` rows, so at most 255.
- `debug_info` of the split row and of the promotion row of a `hash_leaf` target: at most two reads by primary key.
- One `COUNT` over `fokos_repartitions` for the unfinished promotions.
- For a `hash_leaf` target, the route override of one routingHash.

The status runs during an import and behind the destroy fence. It writes nothing, except the root bootstrap of
4.2.2.

A status for a key target is complete only when `import` is null. A target imports its route overrides before its
items. Until then, it does not know each promoted routingHash of its slice. Thus a `{ hashKey }` status can answer
`promotion: null`, and a `{ hashKey, sortKey }` status can answer the importing partition in place of the range leaf.
The caller reads `import.state` to know this. A trigger is not affected, because it answers `partition_migrating`
on an importing partition (4.2.4).

`db.admin.repartitionStatus` returns the public form of the status:

```ts
type RepartitionStatus =
	| {
			/** The explicit target has no identity (4.2.2). */
			exists: false;
			partitionId: string;
	  }
	| {
			exists: true;
			partitionId: string;
			doName: string;
			/** The readable name of a hash partition, for example "h.3.1.0". Absent for a range partition. */
			partitionLogicalName?: string;
			interval: { kind: "hash"; rootIndex: number; path: number[] } | RangeInterval;
			depth: number;
			role: "owner" | "router";
			destroying: boolean;
			databaseSizeBytes: number;
			/** The size cap of the stored policy, or 0 when the policy has no limit. */
			maxSizeBytes: number;
			import: null | { state: FokosImportState; sourcePartitionId: string };
			split: null | {
				repartitionId: string;
				kind: "hash_split" | "range_split";
				state: RepartitionState;
				origin: "admin" | "auto";
				queuedAt: number;
				children: Array<{
					index: number;
					partitionId: string;
					initialization: TargetInitialization;
					acknowledged: boolean;
				}>;
			};
			unfinishedPromotions: number;
			/** Only for a `{ hashKey }` target. */
			promotion?: null | {
				repartitionId: string;
				state: RepartitionState;
				origin: "admin" | "auto";
				rangeRootPartitionId: string;
			};
	  };
```

Each reference to a partition in the public status is its `partitionId`. The client can make each `doName` from it,
and a `partitionId` is the only form that the admin API accepts as a target.

The public status does not contain the stored policy. The client uses the stored policy only to compute
`maxSizeBytes`. Thus the shape of the policy does not become a public contract.

The client computes these fields from the status of the runtime:

- `partitionLogicalName`: the readable name `h.<root>.<index>...` of a hash partition. A range partition has none.
- `maxSizeBytes`: `maxSplitBytes` for the kind of the partition and its stored policy, or 0 when the policy has no
  limit. This is the cap that the partition enforces, also when the client has a newer or an older policy version. The
  client must not import `shared/partition/split-planner.ts` for it, because that module imports the size model.
  `maxSplitBytes` moves to a module that has no value import of the server, for example
  `shared/partition-context.ts`, and the split planner imports it from there.
- `interval` of a range partition has text values in place of bytes:

```ts
type RangeInterval = {
	kind: "range";
	/** Hex, the same form as the DO name and the logs. */
	routingHash: string;
	/** null is the unbounded edge (`~min` in the DO name). */
	start: RangeBoundary | null;
	/** null is the unbounded edge (`~max` in the DO name). */
	end: RangeBoundary | null;
};

type RangeBoundary = {
	/** `encodeRangeComponent` of the encoded key: the form of the DO name. A person can read it. */
	hk: string;
	sk: string;
	/** The base64url text of the encoded `KeyBytes`. A program decodes it with standard tools. */
	hkBytes: string;
	skBytes: string;
};
```

The readable form comes from `encodeRangeComponent` (`sharding/partition-id.ts`), the encoding of the DO name. It is
deterministic and injective, so it identifies the exact bytes. It must never change, because it is the address of the
data. A string key gives its text, with `%XX` for each byte of the escape set and of a cut UTF-8 character at the end.
For example, the sort key `2026.01` gives `2026%2E01`. A binary key gives `~b` and its base64url.

The library has no decoder for the readable form. The readable form is for output only. An input target names a range
partition with its `partitionId`. The base64url form is for a program that needs the bytes.

#### 4.2.8 Concurrency

An admin request and an automatic request for one partition both write through `RepartitionSource.queue`. Its
transaction reads every row that the decision depends on. One request wins, and the other gets a refusal from 4.2.4.
While an admin split row exists, the partition queues no other repartition, the same as for an automatic split row.

#### 4.2.9 Idempotency

| Request | Retry after a lost answer |
| --- | --- |
| `hash_split` or `range_split` with a partition target | `already_split`, with the same `repartitionId` |
| a split with `expectedPartitionId` | `already_split`, or `expected_partition_mismatch` after the cutover |
| `hash_split` or `range_split` with a key only | can split a child of the first partition |
| `key_promotion` | `already_promoted`, with the same `repartitionId` |

A partition can split between the resolution of a key request and its arrival. The partition is then a router, and
it forwards the request one level deeper. With `expectedPartitionId`, the answer is `expected_partition_mismatch`.
Without it, the deeper partition splits. Thus the documentation of `repartition` must say: for a split by key, give
`expectedPartitionId`, or read the `partitionId` of the first answer and retry with it.

#### 4.2.10 Removal of the test RPCs

- `debugForcePromoteKey` is removed. A test calls `db.admin.repartition({ kind: "key_promotion", hashKey })`, or the
  `requestRepartition` action on `TestPartition`. The old RPC threw `errExceededDatabaseSize` for a refused promotion.
  A test that checks that error checks `split_in_progress` now.
- `promotedKeyStatus` is removed. A test reads `promotion` of a `hash_leaf` status.
- The `status` test view and `PartitionStatusView` are removed. A test reads the admin status.
- `#requireTestRpcs` and `test_rpc_disabled` stay only when another test RPC still uses them.

#### 4.2.11 Errors

| Error | When | Retry |
| --- | --- | --- |
| `admin_repartition_invalid` (validation) | bad kind, bad target, kind and target do not match | no |
| `partition_migrating` (unavailable) | an import, the destroy fence, a target before cutover | yes, `FokosDBStd` |
| `partition_context_mismatch` | the identity differs from the `target` of the request | no |
| `partition_misrouted` | a `hash_leaf` request reached a range partition, or the entry is no ancestor | no, defect |

A refusal of 4.2.4 is a result value, not an error. Each refusal describes a valid state of the table.

`admin_repartition_invalid` is a new code in `SHARDING_VALIDATION_CODES` or `VALIDATION_CODES`, defined with
`defineCodes` as `docs/agent-plans/2026-11-27-open-error-codes.md` describes.

#### 4.2.12 Performance

- A trigger with a current topology cache is one client RPC and zero forwards. Each level that the cache does not
  know adds one forward, at most the depth of the hash tree plus the depth of the range tree. An explicit target with
  a cache that knows the target is also one client RPC.
- The floor checks (4.2.4, 4.2.5) and the status (4.2.7) read no item data, so their cost does not grow with the data
  of the partition.
- An admin hash split of an empty partition imports zero rows. The children leave `partition_migrating` after one
  import page and one acknowledgement.

#### 4.2.13 Deployment and rollback

The change removes the `requestPromotion` action and three test RPCs. A deploy with old and new code at the same time
can fail an automatic promotion that a router forwards to a partition with the other version. The next write or the
fallback alarm repeats the promotion. A rollback has the same window in the other direction.

The `debug_info` column is a change to the first migration, not a new migration. The migration runner records each
migration that it ran, and it does not run a recorded migration again. Thus a partition that ran the first migration
before this change has no `debug_info` column, and its first statement that names `debug_info` fails. This change
supports only tables that are created after it. A table from before this change must be destroyed and created again.
This is acceptable, because this change can break compatibility (section 2).

A rollback to a version before this change is safe for a table that this change created. The old version names its
columns in each `SELECT` and `INSERT` (`REPARTITION_SELECT`, `insertRepartition`), so it does not read `debug_info`. An
insert of the old version writes NULL, which reads as `origin: "auto"`.

#### 4.2.14 Testing

Each test uses `TestPartition` when it drives a split or a promotion, and `makeStub` otherwise.

- An admin `hash_split` of an empty root with no identity: the root bootstraps, splits, and each child is an owner.
- An admin `key_promotion` that the hash leaf forwards to the owner: the row stores `{"origin":"admin"}`, and the
  status answers `origin: "admin"` after `cleaned`. An automatic split writes NULL to `debug_info`.
- `key_promotion` of a key with no items: the range root exists, and a write of the key goes to it.
- `hash_split` while an automatic split is queued answers `already_split` with the automatic row. `key_promotion`
  on the same partition answers `split_in_progress`.
- `hash_split` at `maxHashDepth` answers `max_depth`, and writes no row.
- `hash_split` with an unfinished promotion answers `promotion_in_progress`.
- `key_promotion` twice: the second answer is `already_promoted` with the first `repartitionId`.
- `range_split` of a key that is not promoted answers `not_promoted`. During its promotion, `promotion_in_progress`.
- `range_split` with fewer than `rangeSplitN` items answers `fewer_items`, and writes no row.
- A retry with a partition target answers `already_split`. A retry with `expectedPartitionId` after the cutover
  answers `expected_partition_mismatch`.
- An explicit target deeper than the leaf: `repartition` answers `partition_not_found`, `repartitionStatus` returns
  `exists: false`, and the client and the runtime send no request to the Durable Object of the target.
- A range target on a table with no `topologyEntrypoint`, after the root hash-split, with a topology cache that
  does not know the target: the request walks from the root through the hash routers and reaches the target.
- A target below a router whose child is still pending, a target of a split in `planned`, and the range root of a
  promotion in `planned`: each answer is `partition_migrating`, not `partition_not_found`.
- A key target with a Bloom-filter hit for a routingHash that is not promoted: the client sends no request to the
  range root of the routingHash.
- A `hash_split` with a range ID, and a `range_split` with a hash ID, throw `admin_repartition_invalid`.
- `repartitionStatus` during an import and behind the destroy fence.
- `maxSizeBytes` of the status comes from the stored policy: a client with a higher `maxSizeMb` and the same
  `policyVersion` reads the stored cap.
- A range status with a string boundary and a binary boundary: `hk` and `sk` equal `encodeRangeComponent` of the
  bytes, and `hkBytes` and `skBytes` decode to the bytes.
- `repartitionStatus` with `{ hashKey }` of a promoted key answers the hash leaf with `promotion`. With
  `{ hashKey, sortKey }` it answers the range leaf.

## 5. Alternative options

- **One method for each kind** (`hashSplit`, `promote`, `rangeSplit`). Rejected: each new kind or option changes the
  API surface. One method with a `kind` field changes only its request union.
- **Keep the trigger as a test RPC.** Rejected: operators need it in production.
- **An opt-in flag on the client.** Rejected: the server cannot tell an admin caller from other code. The binding is
  the trust boundary, and a flag adds no protection.
- **Range split with no item floor.** Rejected: the planner has no gap for a boundary when the slice holds fewer
  than `rangeSplitN` items. Invented boundaries do not give a deterministic result either, because the planner
  computes the boundaries at plan time from the data of that time.
- **Boundaries from the caller.** Deferred to a later RFC. It is the only way to pre-split a range tree, but it needs
  knowledge of the key distribution, and a wrong boundary is permanent.
- **Key targets only.** Rejected: a retry of a split by key can split a child. Partition targets and
  `expectedPartitionId` make a retry idempotent.
- **A status that takes the `RepartitionRequest`.** Rejected: it ties a read to a `kind`. The rule of 4.2.3 (a sort
  key selects the item owner) gives the same answer with a simpler target.
- **A `one_owner` partition operation for the trigger.** Rejected: a `one_owner` operation for a promoted key goes to
  the range tree, but `hash_split` and `key_promotion` must reach the hash leaf.
- **One host hook for each kind** (for example `canRangeSplit`). Rejected: each new kind adds a hook. One
  `canRepartition` hook with an input for each kind changes only its input union.
- **The size cap from the policy of the client.** Rejected: the partition enforces its stored policy, and the client
  can have another policy version. The status returns the stored policy, and the client computes the cap from it.
- **Decoded keys for the range boundaries in the status.** Rejected: a boundary is cut at a byte, so it is not always
  a valid `HashKey` or `SortKey`. The readable form of the DO name shows each boundary exactly.
- **Only base64url for the range boundaries.** Rejected: a person cannot read it. The status returns the readable
  form and the base64url form.
- **Send an explicit target straight to its Durable Object.** Rejected: a mistyped or deeper target starts a Durable
  Object that does not exist, and its schema migrations write storage that no destroy visits.
- **Walk every explicit target from the root.** Rejected: it adds one forward for each level, and it is not safer
  than a walk from a known partition, because a known partition exists.
- **A new migration that adds the `debug_info` column.** Rejected: this change can break compatibility, and one
  `CREATE TABLE` keeps the schema of the table in one place.
- **A column for each fact, for example `origin TEXT NOT NULL DEFAULT 'auto'`.** Rejected: each new fact needs a
  schema change. The runtime only reads these facts back, so it does not need a column for each one.
- **The origin in the plan head.** Rejected: the final cleanup deletes the plan chain, so the origin of each cleaned
  row would read as `auto`.
- **The origin as more values of `state`.** Rejected: the origin is independent of the lifecycle. Each value of
  `state` would need an admin copy, and each query and transition that reads `state` would change.
- **Keep `requestPromotion` for one release.** Rejected: breaking changes are acceptable at this stage.

## 6. Frequently asked questions

**Can an admin hash split move a large routingHash into a child?**
Yes. The split decision promotes large routingHashes before it splits, and the admin trigger does not. The child
then gets the whole routingHash and promotes it later, with a second copy of its data.

**How does an operator pre-split a new table?**
Call `repartition({ kind: "hash_split", target: { partitionLogicalName: "h.<root>" } })` for each root. Wait until
`repartitionStatus` shows the split as `cleaned`, then repeat for the children.

## 7. References

- `docs/agent-plans/2026-09-17-unified-repartition-flow.md`
- `docs/agent-plans/2026-09-19-fokos-sharding-runtime.md`
- `docs/agent-plans/2026-09-20-over-size-partition-split-deadlock.md`
- `docs/agent-plans/2026-09-27-over-size-split-trigger.md`
- `docs/agent-plans/2026-10-31-item-size-facts-and-range-split.md`
- `docs/agent-plans/2026-11-01-routing-hash.md`
- `docs/agent-plans/2026-11-27-open-error-codes.md`
- `docs/agent-plans/range-partition-splits-v2.md`
