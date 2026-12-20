# RFC — Admin repartition trigger and repartition status

**State:** Implemented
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
Three kinds of repartition exist (`RepartitionKind` in `protocol/sharding/control.ts`):

- `hash_split`: a hash leaf splits into `hashSplitN` children, one for each hash child interval.
- `key_promotion`: a hash leaf moves one routingHash, with every hash key of it, to a range tree of its own.
- `range_split`: a range leaf splits into `rangeSplitN` children at `rangeSplitN - 1` composite key boundaries.

An operator needs to start a repartition in these cases:

- A known load spike is near. A split under load has an import window, and the children answer
  `partition_migrating` to writes during the import.
- One hash key is hot, but its routingHash is under the promotion threshold.
- A partition is under its size cap, but its request rate is too high for one Durable Object.

Only the test RPC `debugForcePromoteKey` can queue a promotion from outside the runtime. It needs
`env.FOKOS_ENABLE_TEST_RPCS`, so a production deploy cannot use it. The test views `status` and `promotedKeyStatus`
need the same variable.

Three production reads give a part of the repartition state of one partition: the `repartition` section of
`fokosInspect`, and the control actions `status` and `promotions`. Each one goes to one Durable Object by its name.
These limits apply to all three:

- A caller cannot ask by key. The caller must know the partition that holds the key.
- A call to a partition that does not exist starts its Durable Object, and the schema migrations of that object write
  storage.
- None of them gives the origin of a repartition, the size of the partition, or the promotion of one key.

The proposal uses these facts of the system:

- `RepartitionSource.queue` (`sharding/repartition-flow.ts`) writes a repartition row in one transaction. A split
  row in any state blocks every later repartition on that partition. An unfinished promotion blocks a hash split.
- `#plan` (`sharding/repartition-flow.ts`) computes the children. For a hash leaf at `maxHashDepth`, the child
  contexts fail the depth check (`checkHashDepth` in `sharding/partition-id.ts`). For a range leaf with fewer than
  `rangeSplitN` items, `computeRangeBoundaries` returns null and the plan step defers with backoff. For a host with
  no `computeRangeBoundaries` hook, for example `FokosDBTransactionCoordinatorDO`, a `range_split` row defers in the
  same way, with no end.
- `#ensureIdentity` (`sharding/runtime.ts`) bootstraps an empty hash root. For a non-root hash partition or a range
  partition with no identity, it throws `hash_partition_not_initialized` or `range_partition_not_initialized`, and
  writes no identity.
- A partition ID is opaque. A hash ID is hex (`00`, the root index, the depth, the child indexes). A range ID is
  `01` and two base64url parts that hold the routingHash and the boundaries. The DO name of a hash partition ends in
  `h.<root>.<child>...`, for example `h.3.1.0`. `partitionRefOf` (`sharding/partition-id.ts`) makes the DO name from
  the shard group and the partition ID.
- Each RPC carries the protocol level of its sender in the field `protocol` (`protocol/sharding/level.ts`). The
  `#guard` step of the runtime checks the level first. It then refuses each control action behind the destroy fence,
  except `status`, `promotions`, `repartitionStatus`, `prepareDestroy`, and `destroy`. Each type that crosses an RPC
  boundary is in `src/protocol/` (`docs/agent-plans/2026-12-09-wire-protocol-version.md`, section 4.2.15).
- `FokosShardingClient.send` (`sharding/client.ts`) calls only a routed operation, as `stub[op](ctx, req)`. After a
  miss at an entry that the topology cache gave, it sends the request again to a shallower partition.
- The topology keeper records only completed repartitions. The transaction that completes a repartition writes the
  row of the admin outbox.

### Glossary

- **Origin**: who queued a repartition row. `admin` for a row that an operator requested, `auto` for a row that the
  split decision or a promotion candidate queued. The row stores it in its `debug_info` column (4.2.6).
- **Hash leaf of a key**: the hash partition whose hash interval holds the routingHash of the key, and that has no
  split. A promotion does not change the hash leaf of a key.
- **Item owner of a key**: the partition that holds the item. It is the range leaf when the routingHash of the key is
  promoted, and the hash leaf otherwise.
- **Known partition**: a partition that the topology cache or the hash arena of a partition gives as a durable fact,
  with no speculative entry and no Bloom filter. A known partition exists.
- **Pre-split**: a hash split or a promotion of a partition that holds no items, or few items, before load arrives.

## 2. Goals and requirements

### In scope

- `db.admin.repartition(req)` queues one repartition. `req.kind` selects `hash_split`, `key_promotion`, or
  `range_split`.
- `db.admin.repartitionStatus(target)` returns the identity, the size, the import state, the split, and the
  promotion state of one partition.
- A target can be an opaque `partitionId` (hash or range), a `partitionLogicalName` `h.<root>.<child>...`, or a key.
- The admin API addresses two shard groups of the table: the data shard group (the default), and the coordinator
  shard group. A coordinator accepts `hash_split` and the status, with an explicit target only. A coordinator refuses
  each `key_promotion`, from an admin and from a peer (4.2.5).
- `fokosInspect` and the `status` action give the origin of each repartition and the size of the partition (4.2.6).
- The trigger does not check the split criteria: the size cap and the promotion threshold. It checks only the
  structural floor of each kind (4.2.4).
- A hash split of an empty partition and a promotion of a key with no items are allowed (pre-split).
- A hash split of a root with no identity bootstraps the root first.
- A retry of a trigger is idempotent when it names a partition ID, or when it gives `expectedPartitionId`.
- `repartitionStatus` reads no item rows. It reads the identity, `databaseSize`, and repartition metadata rows only.
- The admin trigger replaces `debugForcePromoteKey`. The admin status replaces the test views `status` and
  `promotedKeyStatus`. The tests use the admin API, or `fokosInspect` for a state that the admin status does not
  give.
- The control-plane action `requestRepartition` replaces `requestPromotion`.
- The runtime refuses a `range_split` on a host that has no `computeRangeBoundaries` hook (4.2.4).

### Out of scope

- The materialization and GSI shard groups. A GSI is a separate concern. The materialization partitions still get
  the `canRepartition` hook (4.2.5), because each host of the runtime receives the new actions.
- A key target in the coordinator shard group. The hash key of a coordinator is an idempotency token, and an operator
  does not address a coordinator by a token.
- Range splits at boundaries that the caller gives. The planner computes the boundaries. A later RFC can add a
  `boundaries` field to the `range_split` request without a change to the method.
- A merge or a demotion. Each admin repartition is permanent, the same as an automatic one. Each split adds
  partitions for good, and each partition adds fan-out to scans and to queries across routingHashes. Each promotion
  adds an entry to the promoted list or to the Bloom filter of the topology for good.
- A bulk pre-split helper, for example `preSplit({ depth })`. The caller loops over `repartition` and
  `repartitionStatus`.
- A replacement of the runtime `status` action. `FokosShardingClient.walk` and `FokosShardingClient.destroy` send
  `status` to each partition directly, also to a partition behind its own destroy fence and to a target with no
  identity. `repartitionStatus` answers null for a target with no identity, and it does not pass a failed
  initialization, so it does not fit that use. A later change decides whether one action can serve both.
- An opt-in flag or an access check. The Durable Object binding is the trust boundary. Each Worker with the binding
  can call the admin API, the same as it can write data.

### Requirements

- Backward compatibility: none. This change can break the control-plane protocol, the test RPCs, and the schema of
  the sharding store (4.2.13).
- This change must ship before release 1.0, so the protocol level stays 1 (4.2.13).
- A trigger must never leave a repartition row that cannot plan. Each precondition that `#plan` depends on must be
  checked before the queue transaction. This applies to each host of FokosDB: `FokosDBPartitionDO`,
  `FokosDBTransactionCoordinatorDO`, and `FokosDBMaterializationDO`.
- An admin request must reach only partitions that exist. It must not create a non-root partition, and it must not
  start the Durable Object of a partition that does not exist.
- A trigger and an automatic repartition use the same queue transaction. Neither can bypass the mutual exclusion
  of `RepartitionSource.queue`.
- The client bundle stays inside the budget of `tsdown.config.ts`.

## 3. Milestones

1. **Runtime.**
   - The wire types of the two actions in `protocol/sharding/control.ts` (4.2.3).
   - The control-plane actions `requestRepartition` and `repartitionStatus` in `sharding/runtime.ts`, with their
     entries in `RPC_OPERATION_NAMES` and `CONTROL_LEVEL_STEPS`, and `repartitionStatus` in the destroy fence of
     `#guard`.
   - `decodeTargetRef` in `sharding/partition-id.ts` (4.2.2).
   - The forward of each admin target (4.2.3).
   - The `debug_info` column in the first migration (4.2.6).
   - The host hooks `canRepartition` and `maxSizeBytes`, and their implementations in `FokosDBPartitionDO`,
     `FokosDBTransactionCoordinatorDO`, and `FokosDBMaterializationDO` (4.2.5).
   - The refusal `not_supported` for a `range_split` on a host with no `computeRangeBoundaries` hook.
   - The fields `origin` and `databaseSizeBytes` in `FokosStatusPage`, so in the `status` action and in
     `fokosInspect` (4.2.6).
   - The removal of the `requestPromotion` action and of the runtime method `requestPromotion()`. The runtime
     method `promotionState()` stays until milestone 4, because the test view `promotedKeyStatus` uses it.

   Tests drive the actions through `fokosRpc`. This part is usable on its own by each host of the runtime.
2. **Sharding client.** `FokosShardingClient.sendAdmin` sends each admin action to the entry of its target (4.2.2),
   with the fallback of `send`. It retries only by the policy of the call.
3. **FokosDB client.** `db.admin` with `repartition` and `repartitionStatus` for the data shard group and the
   coordinator shard group, the target parser `adminTargetRef` in the sharding library (4.2.2), and the
   retry policy of each method (4.2.11).
4. **Test migration.** Remove `debugForcePromoteKey`, `promotedKeyStatus`, the `status` test view, and the runtime
   method `promotionState()`, and move each test to `db.admin`, to the runtime actions, or to `fokosInspect`. About 100
   lines in `test/` use the three test RPCs. 4.2.10 gives the full list of removals and test changes.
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

The client sends each admin request to a known partition (4.2.2). Each partition that receives the request forwards
it to the next known partition toward the target (4.2.3). A request goes to an explicit target only after a known
partition shows that the target exists. Thus no request starts a Durable Object that does not exist.

The result always carries the `partitionId` that the request reached. A retry with that ID, or with
`expectedPartitionId`, cannot split one level deeper by mistake.

### 4.2 Technical details

#### 4.2.1 Client API

```ts
/**
 * An explicit partition. `partitionLogicalName` is the readable name of a hash partition, for example "h.3.1.0".
 * `group` is the shard group of the partition.
 */
type PartitionTarget = ({ partitionId: string } | { partitionLogicalName: string }) & { group?: AdminShardGroup };

type KeyTarget = { hashKey: HashKey; expectedPartitionId?: string };

/** The shard group of the target. Absent means "data". */
type AdminShardGroup = "data" | "coordinators";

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
	| "not_supported"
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
that. `FokosDBAdmin` uses the partitions client, the coordinators client, the key limits, the routingHash seed, and
the policy of its `FokosDB`. It has no options of its own.

`group` is a field of an explicit target in both methods. It selects the sharding client: `data` uses the partitions client, and `coordinators` uses the coordinators
client. The topology of the coordinator shard group has `coordinatorRootsN` roots, and its own topology cache. Thus
each rule of 4.2.2 applies to a coordinator target with the topology of the coordinator shard group.

Each future kind is one more case of `RepartitionRequest`. Each future option is one more optional field. The two
method signatures do not change.

#### 4.2.2 Target resolution in the client

The FokosDB client maps each request to one `at` of 4.2.3:

| Target | Kinds | `at` |
| --- | --- | --- |
| `{ partitionId }` of a hash ID | `hash_split`, status | `partition` |
| `{ partitionId }` of a range ID | `range_split`, status | `partition` |
| `{ partitionLogicalName: "h.<root>.<i>..." }` | `hash_split`, status | `partition` |
| `{ hashKey }` | `hash_split`, `key_promotion`, status | `hash_leaf` |
| `{ hashKey, sortKey? }` | `range_split`, status | `item_owner`; a missing `sortKey` is the empty sort key |
| `{ group: "coordinators", partitionId }` of a hash ID | `hash_split`, status | `partition`, in the coordinator tree |
| `{ group: "coordinators", partitionLogicalName }` | `hash_split`, status | `partition`, in the coordinator tree |

The FokosDB client makes the reference of each explicit target with `adminTargetRef` (`sharding/partition-id.ts`),
next to `decodeTargetRef`. The sharding library parses the name, because the name is a form of a hash partition ID of
any shard group.

- A `partitionId` gives the reference with `partitionRefOf`.
- A `partitionLogicalName` matches `h.<root>(.<index>)*`, with decimal numbers and no leading zeros. The name is the
  DO name of the partition after `<shardGroup>~`. Thus the reference is the hash partition ID of the root and the
  indexes, with the DO name `<shardGroup>~<name>`.
- An ID that does not decode, or a name with the wrong syntax, throws `admin_repartition_invalid`.

`sendAdmin` then checks the reference against the topology of the shard group with `decodeTargetRef` (below). Thus
`root < rootTreesN` (`root < coordinatorRootsN` in the coordinator shard group), each `index < hashSplitN`, and the
depth is at most `maxHashDepth`. A number of the name that does not fit its byte gives an ID whose DO name is not the
name, so `decodeTargetRef` refuses it.

The client does not check that the kind takes its target, for example a hash ID for `hash_split`. The runtime
refuses such a request with `admin_repartition_invalid` before it reads the partition (4.2.3), and the entry of the
request is a partition that exists. The client refuses an unknown `kind` with the same error, because it cannot map
it to an `at`. Each of these errors is a `FokosValidationError`.

The ID does not hold a shard group. `group` gives it, and a key target is always in the data shard group. The client
refuses an unknown `group`, and a key target with `group: "coordinators"`, with `admin_repartition_invalid`. Else such
a request would go to a partition that the caller does not want, for example a data partition for a misspelled group.
A range ID in the coordinator shard group names no partition: the status answers `exists: false`.

`send` calls only routed operations, so `FokosShardingClient` has the method `sendAdmin`. It sends a control action
through `fokosRpc` with the fallback loop of `send`.

- `sendAdmin` takes each action of the list `FokosAdminAction` (4.2.3), with its request less `protocol`, `target`,
  and `rootContext`. The client adds those three fields.
- `sendAdmin` retries only by `opts.retry`, and never by the retry policy of the client, which is for data
  operations. A retry is safe only for an action that gives the same result a second time: a retry of a
  `requestRepartition` to a key target can split a child of the first split. Thus each method of `db.admin` gives its
  own policy (4.2.11).

`sendAdmin` checks the reference of a `partition` target with `decodeTargetRef` (`sharding/partition-id.ts`). The
runtime uses the same function. It throws `admin_repartition_invalid` when:

- the partition ID does not decode;
- the partition ID is not in its canonical form, for example hex in upper case;
- the DO name is not the DO name of the partition ID in the shard group;
- a hash ID is outside the topology: its root, a child index, or its depth is too large.

A root stores the context of the request as its identity, so an ID that is not canonical must not get to a root.

`decodeTargetRef` gives the position of the target: for a hash ID, the depth and the first routingHash of its
interval; for a range ID, the routingHash, the boundaries, and the first key (the start boundary, or the empty key for
an open start).

`sendAdmin` sends the request to the entry of `at`. Each entry is a known partition, from the topology cache with
`speculative: false`:

- `hash_leaf`: the deepest known hash partition of the routingHash of the key. The client ignores the promoted list
  and the range entries of the cache, because a promoted key has its hash leaf in the hash tree.
- `item_owner`: the deepest known partition of the item, with `entryOf`.
- `partition` with a hash ID: the deepest known hash partition of the first routingHash of the target. Each ancestor
  of a hash partition exists, so an entry at the depth of the target or deeper shows that the target exists. Then
  the client sends the request to the target. Else it sends the request to the entry.
- `partition` with a range ID: the deepest known partition that holds the whole target, with the range entries of
  the cache. The boundaries of a range split come from the data, so a range partition below an interval does not
  show that the interval is a partition. The client sends the request to the target only when the entry is the
  target. Else it sends the request to the entry.

The client never sends an admin request to a speculative entry: a false positive of the promoted-key Bloom filter can
name a range root that does not exist. The topology holds only the partitions of completed repartitions, so a known
partition exists. The one exception is the cache lifetime after `db.destroy()`: the cache can still name a deleted
partition, as the documentation of `destroy()` says. An admin request in that window starts the deleted Durable
Object again, the same as an ordinary request does.

When the entry is a depth-0 hash partition, the request carries `rootContext`. The root then bootstraps when it has
no identity. A root is part of the table, so a bootstrap creates no partition outside it.

The fallback of `send` reads the error `hash_partition_not_initialized` or `range_partition_not_initialized` with the
DO name of the entry, and moves to a shallower partition. Thus a receiver with no identity throws that error, unless
it is the partition of a `partition` target. A miss there is a stale cache.

When the partition of an explicit target has no identity, the target does not exist. Then `repartition` answers
`{ queued: false, reason: "partition_not_found" }`. The `repartitionStatus` action answers null, and
`db.admin.repartitionStatus` returns `{ exists: false, partitionId }`.

#### 4.2.3 Control-plane actions

`FokosShardingActionShapes` (`protocol/sharding/control.ts`) has two admin actions. Each type of this section goes in
that file. `FokosShardingActions` adds the field `protocol` to each request.

```ts
requestRepartition: { req: FokosRequestRepartitionRequest; res: FokosRequestRepartitionResult };
/** Null when the `partition` target does not exist. */
repartitionStatus: { req: FokosRepartitionStatusRequest; res: FokosRepartitionStatus | null };

type FokosAdminTarget =
	| { kind: "partition"; ref: FokosPartitionRef }
	| { kind: "hash_leaf"; hashKey: KeyBytes; expectedPartitionId?: string }
	| { kind: "item_owner"; hashKey: KeyBytes; sortKey: KeyBytes; expectedPartitionId?: string };

/** The fields of a request that addresses one partition by an admin target. */
type FokosAdminRequest = {
	/** The partition that receives this request: the entry, or the next partition of a forward. */
	target: FokosPartitionRef;
	/** The route context of a root entry. A root with no identity stores it as its identity. */
	rootContext?: FokosRouteContext<unknown>;
	at: FokosAdminTarget;
};

/** The admin actions. Only an action in this list is an admin action. */
type FokosAdminAction = "requestRepartition" | "repartitionStatus";

/** The request of the admin action `A`. The type check fails when that request is not a `FokosAdminRequest`. */
type FokosAdminActionRequest<A extends FokosAdminAction> = AdminRequest<FokosShardingActions[A]["req"]>;
type AdminRequest<T extends FokosAdminRequest> = T;

type FokosRepartitionOrigin = "admin" | "auto";

type FokosRequestRepartitionRequest = FokosAdminRequest & {
	repartition: RepartitionKind;
	/** A forward does not change it. */
	origin: FokosRepartitionOrigin;
	/** Data of the host. The runtime does not read it. It stores it in the plan for the hooks of the repartition. */
	data?: unknown;
};

/** `expectedPartitionId` of `at` has no effect here: the status names the partition that it answers. */
type FokosRepartitionStatusRequest = FokosAdminRequest;

/** `ref` is the partition that the request got to. `reason` is a refusal of 4.2.4 or of the host. */
type FokosRequestRepartitionResult =
	| { queued: true; ref: FokosPartitionRef; repartitionId: string; state: RepartitionState }
	| {
			queued: false;
			ref: FokosPartitionRef;
			reason: string;
			/** The row that refused the request, when one exists. */
			repartitionId?: string;
			state?: RepartitionState;
	  };
```

The list `FokosAdminAction` is explicit. An action is an admin action because the protocol lists it, not because its
request has the fields of `FokosAdminRequest`. The client sends only a listed action with `sendAdmin`, and the runtime
handler of each listed action gets to `at` with `#enterAdmin` and `#adminHop`. A new admin action needs one line in
the list and such a handler, and no change in the client.

Each action goes through `fokosRpc`, so `#guard` checks the level of the request first. `RPC_OPERATION_NAMES` has
`fokosRpc.requestRepartition` and `fokosRpc.repartitionStatus`. `CONTROL_LEVEL_STEPS` has no step for them.

`repartitionStatus` passes the destroy fence of `#guard`, as `status` and `promotions` do. It does not pass a failed
initialization: it reads the tables of the sharding store, so it answers `partition_init_failed`, as `fokosInspect`
does. `requestRepartition` passes neither gate.

`requestRepartition` refuses a request whose kind does not take its `at` with `admin_repartition_invalid`, before it
reads the partition (`checkAdminKind`):

- `hash_split` takes `hash_leaf`, or `partition` with a hash ID;
- `key_promotion` takes `hash_leaf`;
- `range_split` takes `item_owner`, or `partition` with a range ID.

`repartitionStatus` takes each `at`.

`#enterAdmin` checks the identity of the receiver:

- A request with `rootContext` bootstraps a root with no identity.
- A receiver with no identity that is the partition of a `partition` target shows that the target does not exist:
  `requestRepartition` answers `partition_not_found`, and `repartitionStatus` answers null.
- Another receiver with no identity throws `#notInitialized(req.target)`, so the client falls back (4.2.2).
- A receiver whose identity differs from `req.target` throws `partition_context_mismatch`.

`#adminHop` then gives the next partition, `HERE` when the receiver is the answer, or `NOT_FOUND`. It reads no item
and never uses the Bloom filter. Each forward goes to a known partition, or to the target after a known partition
shows that the target exists. Each forward keeps `at` and `origin`.

1. `hash_leaf`: `#hashHop` resolves the routingHash of the key in the hash tree only, with the hash arena and the
   topology cache of the receiver. It ignores the route overrides. The receiver forwards to the deepest hash
   partition that it knows, or it is the answer when it is the hash leaf. A range partition, or a hash partition that
   does not hold the routingHash, throws `partition_misrouted`, because the client sends a `hash_leaf` request into
   the hash tree only.
2. `item_owner`: the receiver resolves `(hashKey, sortKey)` with the resolution of a point read, with the learned
   range slices and without the Bloom filter. It forwards through routers and route overrides. A key outside the
   receiver throws `partition_misrouted`.
3. `partition`: when the receiver is `at.ref`, it is the answer. Else the receiver decodes `at.ref` with
   `decodeTargetRef`:
   - A hash target: when the receiver is at the depth of the target or deeper, it throws `partition_misrouted`.
     Else `#hashHop` gives the owner of the first routingHash of the target. When the receiver is that owner, the
     target does not exist. When the owner is at the depth of the target or deeper, the target exists, and the
     receiver forwards to the target. Else it forwards to the owner.
   - A range target: the receiver resolves the first key of the target with the durable facts only, with no learned
     slice. A key outside the receiver throws `partition_misrouted`. When the receiver owns the first key, the target
     does not exist. A hash partition forwards to the next hash partition or to the range root. A range partition
     forwards to the range root or the range child only when it holds the whole target. Else the target does not
     exist.

   A target that does not exist gives `partition_not_found` or null. A child of a split is not a target before the
   cutover, because the source still owns its keys. After the cutover, the child is `awaiting_data` or `importing`
   until its import ends. While it imports, `requestRepartition` throws `partition_migrating`, and
   `repartitionStatus` gives the import state.

At the answer, when `expectedPartitionId` is present and differs from the partition ID of the answer,
`requestRepartition` answers `expected_partition_mismatch`. It queues nothing.

The automatic promotion path calls the same handler. When a hash partition has a promotion candidate, it handles
`requestRepartition` with `repartition: "key_promotion"`, `at: { kind: "hash_leaf" }`, and `origin: "auto"`. A router
forwards it to the hash leaf with the same peer call, so a forwarded automatic promotion keeps its origin. A range
partition queues no promotion, because its routingHash is already promoted.

Each hop is one Durable Object request. With a current topology cache, the client enters at the answer, so the
common path has zero forwards.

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
| `range_split` | a hash identity, and an override of the routingHash before `cutover` | `promotion_in_progress`, row |
| `range_split` | the identity is a hash partition | `not_promoted` |
| `range_split` | the host gives no `computeRangeBoundaries` hook | `not_supported` |
| `range_split` | a split row exists, in any state | `already_split`, with the row |
| all | `canRepartition` returns `{ refuse }` | the reason of the host, for example `fewer_items` |

A `hash_split` or a `key_promotion` never reaches the floor checks on a range partition. With a key, the request uses
`hash_leaf`, and a range partition throws `partition_misrouted` (4.2.3). With an explicit target, `hash_split` takes a
hash ID only, and `key_promotion` has no explicit target.

A `range_split` by item gets to a hash partition when the routingHash of the item has no promotion after its cutover.
Then the answer is `promotion_in_progress` or `not_promoted`.

When the answer is `already_split` or `already_promoted`, and the row of the answer is in `queued`, `planned`, or
`cutover`, the runtime first moves the fallback alarm earlier and wakes the scheduler. A repeated request is the one
signal that a partition gets when an eviction lost its alarm, so a retry of the admin request also repairs a stuck
repartition. The other refusals with a row (`split_in_progress`, `promotion_in_progress`) do not, because the
automatic promotion path asks on each write of a large key.

When every check passes, the runtime moves the fallback alarm earlier, calls `RepartitionSource.queue`, and wakes the
scheduler, the same as `#evaluateSplit` does. When `queue` refuses the request, a concurrent request won. The runtime
reads the rows again and answers with the matching refusal from the table.

`max_depth` comes before the queue because `#plan` cannot compute children below the depth limit. Without the
check, the row stays `queued` and blocks every later repartition of the partition.

`not_supported` comes before the queue for the same reason. Without `computeRangeBoundaries`, the plan step of a
`range_split` defers with no end. `FokosDBTransactionCoordinatorDO` gives no such hook. It refuses each key promotion
(4.2.5), so it has no range partition, but another host of the runtime can have one. The runtime does this check,
because the hook is part of the runtime contract.

`fewer_items` comes before the queue for the same reason. `FokosDBPartitionDO` gives it through `canRepartition`
(4.2.5). Each range child needs at least one item, because the planner puts each boundary at a gap between two
items. With fewer than `rangeSplitN` items, no data-derived boundary exists. A delete between the check and the
plan step can still make the plan step defer. That case is the same as for an automatic range split, and a later
write ends it.

A hash split has no item floor: its child intervals come from the routingHash, not from the data. Thus a split of an
empty partition gives the same layout as a split under load, with no import cost. A promotion has no item floor: it
moves the routingHash to its own range root, and the range root takes the load of the key.

#### 4.2.5 The `canRepartition` and `maxSizeBytes` hooks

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
the FokosDB hosts.

The runtime calls the hook on each path that queues a key promotion: a `requestRepartition` of each origin, which
includes the automatic promotion (4.2.3). When the hook refuses an automatic promotion, the runtime queues nothing. A
split that `#evaluateSplit` queues does not call the hook, because the host already decided in `evaluateSplit`.

`FokosDBPartitionDO` and `FokosDBMaterializationDO` implement the hook. Both give `computeRangeBoundaries` through
`SplitPlanner.rangeBoundaries`, and that method returns null when the slice holds fewer than `childCount` items:

- `range_split`: `SplitSource.countItems(routingHash, start, end, childCount) >= childCount`, else
  `{ refuse: "fewer_items" }`. The count reads at most `childCount` rows of the primary key of the item table (4
  with the default `rangeSplitN`).
- `hash_split` and `key_promotion`: `true` (4.2.4).

`FokosDBTransactionCoordinatorDO` implements the hook:

- `hash_split`: `true`. An admin hash split of a coordinator has no floor of the host, the same as for a partition.
  Thus an operator can pre-split the coordinators of a table.
- `key_promotion`: `{ refuse: "not_supported" }`. A promotion moves one routingHash of tokens to a range tree. The
  coordinator has no `computeRangeBoundaries`, so that range tree can never split. No automatic path promotes on a
  coordinator, because its `evaluateSplit` never answers `promote`. Thus the hook stops a promotion that a peer
  requests.
- `range_split`: the runtime refuses it with `not_supported` before the hook (4.2.4).

When a host gives `computeRangeBoundaries` and no `canRepartition`, the runtime checks only its own rules. For a
`range_split`, the plan step then defers when the slice holds too few items.

`FokosShardingHooks` also gets one optional hook for the size cap that the host enforces:

```ts
/** The size above which the host splits this partition, in bytes, or 0 when it has no limit. */
maxSizeBytes?(input: { identity: FokosPartitionIdentity; policy: TPolicy }): number;
```

The runtime calls it with the stored policy for the status (4.2.7). A host without the hook gives 0.

- `FokosDBPartitionDO` and `FokosDBMaterializationDO` answer `maxSplitBytes(identity, policy)`.
- `FokosDBTransactionCoordinatorDO` answers the threshold of its `evaluateSplit`: the smaller of the hash split
  threshold of the policy and its own size limit, `maxDatabaseBytes / ADMISSION_MARGIN`. The size limit is a server
  setting of the coordinator, not a field of the policy. Thus only the host can compute the cap.

#### 4.2.6 The debug info of a repartition

`fokos_repartitions` gets one generic column for facts that the runtime only reads back, for example the origin. A
new fact of this kind is a new field, not a new column.

The `CREATE TABLE` of the first migration of the sharding store (`idMonotonicInc: 1`) declares it as the last column,
after `routing_hash`:

```sql
debug_info BLOB,
```

The value is SQLite JSONB, or NULL. The sharding store also stores the events of `fokos_admin_outbox` as JSONB
(the second migration). The insert writes the value with `jsonb(?)`, and the status reads it with `json(debug_info)`.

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
  comment of the table keeps wide columns out of the hot reads. Only the reads of the operator read the column: the
  admin status, and the `status` and `promotions` actions, which `fokosInspect` and `FokosShardingClient` use. Each
  one reads it with a statement of its own.
- No query filters, sorts, or indexes by a field of the column. When a later change needs that for a field, that
  field moves to a column of its own.

`RepartitionSource.queue` takes `origin` from the request and writes it into `debug_info` in the insert of the row.
`#evaluateSplit` and the automatic promotion write `auto`, so the column is NULL. An admin request writes `admin`
(4.2.3). The runtime writes the log line after the queue, in `#evaluateSplit` and in the handler of
`requestRepartition`. Each of these log lines has the field `origin`.

A repartition row is permanent, so the debug info stays after `cleaned`. A hash child stores each promotion that it
imports from its parent as a new row with NULL, so the origin of an inherited promotion is `auto`, and its
`repartitionId` is the ID of the row of the child.

The wire shapes of the `status` and `promotions` actions (`protocol/sharding/control.ts`) give the origin and the
size. `fokosInspect` returns `FokosStatusPage` in its `repartition` section, so it shows both too:

```ts
type FokosStatusEntry = {
	repartition: {
		id: string;
		seq: number;
		kind: RepartitionKind;
		state: RepartitionState;
		routingHash: RoutingHash | null;
		/** From `debug_info` (4.2.6). */
		origin: "admin" | "auto";
	};
	target: null | { index: number; ref: FokosPartitionRef; initialization: TargetInitialization; acknowledged: boolean };
};

type FokosStatusPage = {
	// ...the other fields
	initialized: boolean;
	/** `ctx.storage.sql.databaseSize`. Also present on a partition with no identity. */
	databaseSizeBytes: number;
};
```

`FokosStatusEntry` is the type of each entry of the split list and of each page of `promotions`. A page of
`promotions` reads `debug_info` of each of its entries, at most `promotionsPageEntries` rows. The `status` action reads
it for the split row only.

#### 4.2.7 The status

The runtime answers `repartitionStatus` at the answer of 4.2.3, with no forward after it:

```ts
type FokosRepartitionStatus = {
	ref: FokosPartitionRef;
	interval:
		| { kind: "hash"; rootIndex: number; path: number[] }
		| { kind: "range"; routingHash: RoutingHash; start: FokosCompositeKey | null; end: FokosCompositeKey | null };
	/** The `policyVersion` of the stored policy: the policy that the partition enforces. */
	policyVersion: number;
	depth: number;
	role: "owner" | "router";
	destroying: boolean;
	/** `ctx.storage.sql.databaseSize`. */
	databaseSizeBytes: number;
	/** The `maxSizeBytes` hook with the stored policy (4.2.5), or 0. */
	maxSizeBytes: number;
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

The status runs during an import and behind the destroy fence (4.2.3). It writes nothing, except the root bootstrap
of 4.2.2.

The status and `fokosInspect` are different reads:

| | `repartitionStatus` | `fokosInspect`, section `repartition` |
| --- | --- | --- |
| Address | a key, or a partition that a known partition shows to exist | the name of one Durable Object |
| A partition that does not exist | no request gets to it | the call starts its Durable Object |
| Content | the facts of this section | `FokosStatusPage`: identity, role, import state, split targets, origin, size |
| User | an operator, through `db.admin` | an operator or a test checker, through a stub |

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
			/** The `policyVersion` of the policy that the partition enforces. */
			policyVersion: number;
			depth: number;
			role: "owner" | "router";
			destroying: boolean;
			databaseSizeBytes: number;
			/** The size cap that the partition enforces with its stored policy, or 0 when it has no limit. */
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
and a `partitionId` is the only form of a range partition that the admin API accepts as a target.

The status does not contain the stored policy, so the shape of the policy does not become a public contract. The
partition computes `maxSizeBytes` with its `maxSizeBytes` hook and its stored policy (4.2.5). This is the cap that the
partition enforces, also when the client has a newer or an older policy version. The client imports no code of the
size model for it.

The client computes these fields from the status of the runtime:

- `partitionLogicalName`: the DO name of a hash partition after `<shardGroup>~`. A range partition has none.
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
  `requestRepartition` action on `TestPartition`. `debugForcePromoteKey` threw `errExceededDatabaseSize` for a
  refused promotion. A test that checks that error checks `split_in_progress` instead.
- `promotedKeyStatus` is removed. A test reads `promotion` of a `hash_leaf` status.
- The `status` test view and `PartitionStatusView` are removed. A test reads the admin status, or the `repartition`
  section of `fokosInspect` (`test/inspect.ts`) for a partition that the test names.
- The types and helpers of the three RPCs are removed: `DebugForcePromoteKeyRequest`,
  `DebugForcePromoteKeyResponse`, `PromotedKeyStatus`, `SplitStatusView`, `statusView`, `promotedKeyStatusOf`, and
  `derivedMigrationStatus`.
- No other test RPC exists. Thus `#requireTestRpcs`, the code `test_rpc_disabled` (`shared/errors.ts` and
  `shared/errors-operations.ts`), the binding `FOKOS_ENABLE_TEST_RPCS` in `vitest.config.ts`, and
  `test/partition-do/test-rpcs-gate.test.ts` are removed.
- The `whileDestroying` option of a `local` operation is removed. Only the `status` test view used it. The destroy
  fence lets through only the control actions `status`, `promotions`, `repartitionStatus`, `prepareDestroy`, and
  `destroy`.
- The public types `SplitType` and `SplitStatus` of the sharding library are removed. No module uses them.
- The runtime methods `FokosShardingRuntime.requestPromotion()` (milestone 1) and
  `FokosShardingRuntime.promotionState()` (milestone 4) are removed. Only the three RPCs call them. The new actions
  cover both:
  - `requestPromotion()`: the `requestRepartition` action with `repartition: "key_promotion"`. A host sends it
    in-process with `this.fokos.fokosRpc(...)` and its own level, or a caller sends it through `db.admin.repartition`.
    The action also gives the hash split and the range split, and the origin of the row.
  - `promotionState()`: `promotion` of a `repartitionStatus` with a `hash_leaf` target. It also gives the
    `repartitionId`, the origin, and the range root.

These tests also change:

- `test/materialization-do/split.test.ts` sends `requestRepartition` with `repartition: "key_promotion"` to a
  materialization root.
- `test/protocol-refusal.test.ts` lists each control action. The list has `requestRepartition` and
  `repartitionStatus`, and no `requestPromotion`.

#### 4.2.11 Errors

| Error | When | Retry |
| --- | --- | --- |
| `admin_repartition_invalid` | an unknown kind, a bad reference (4.2.2), a kind that does not take its target | no |
| `partition_migrating` | an import, the destroy fence | yes, by the client |
| `protocol_version_unsupported` | the level of the sender is outside the window of the receiver | yes, by the client |
| `partition_init_failed` | a failed initialization of the partition | no |
| `partition_context_mismatch` | the identity differs from the `target` of the request | no |
| `partition_misrouted` | the receiver does not hold the key or the target (4.2.3) | no, defect |

`admin_repartition_invalid` is a validation error. `partition_migrating` and `protocol_version_unsupported` are
unavailable errors.

A refusal of 4.2.4 is a result value, not an error. Each refusal describes a valid state of the table.

The two methods of `db.admin` use the retry policy of the `FokosDB` client (`#retryPolicy` in `client/db.ts`). Both
retry `partition_migrating` and `protocol_version_unsupported` until `partitionMigratingRetryDeadlineMs`. Each of
these errors comes before the request has an effect.

- `repartition` uses `#retryPolicy(false)`. It does not retry a transient fault, because the row can be queued
  before the answer is lost. A retry by key can then split a child (4.2.9).
- `repartitionStatus` uses `#retryPolicy(true)`. It writes nothing, so a retry of a transient fault is safe.

`admin_repartition_invalid` is a code in `SHARDING_VALIDATION_CODES`, defined with `defineCodes` as
`docs/agent-plans/2026-11-27-open-error-codes.md` describes. It has a stable ID, as each code of those tables has.

#### 4.2.12 Performance

- A trigger with a current topology cache is one client RPC and zero forwards. This applies to a key target, and to
  an explicit target that the cache knows or that has a known partition below it.
- Each level that the cache of the client does not know adds at most one forward. A receiver forwards as deep as its
  hash arena and its topology cache know, so one forward can skip more than one level.
- The floor checks (4.2.4, 4.2.5) and the status (4.2.7) read no item data, so their cost does not grow with the data
  of the partition.
- An admin hash split of an empty partition imports zero rows. The children leave `partition_migrating` after one
  import page and one acknowledgement.

#### 4.2.13 Deployment and rollback

The change removes the `requestPromotion` action and three test RPCs, and it adds two control actions. Each of
these is a change of the wire format (`docs/agent-plans/2026-12-09-wire-protocol-version.md`, section 4.2.7).

Release 1.0 is not published: the package version is `0.0.0`. This change ships before release 1.0, so the protocol
level stays 1, and the rule "the reader comes first" does not apply yet. If release 1.0 ships first, this change
needs two releases, each one level higher: the first adds the readers of the new actions, and the second sends them
and removes `requestPromotion`.

A deploy with old and new code at the same time has this window. Both versions have level 1, so the level check
accepts each request. A receiver of the other version does not know the action, and it answers
`sharding_operation_invalid`, an internal error with no retry. Thus an automatic promotion that a router forwards to
a partition of the other version fails. The next write or the fallback alarm repeats the promotion. An admin request
to a partition of the old version fails, and the operator sends it again after the deploy. A rollback has the same
window in the other direction.

The `debug_info` column is a change to the first migration, not a new migration. The migration runner records each
migration that it ran, and it does not run a recorded migration again. Thus a partition that ran the first migration
before this change has no `debug_info` column, and its first statement that names `debug_info` fails. The queue
insert names the column, so such a partition cannot queue an automatic split or promotion either. When it grows past
its cap, it refuses writes. This change supports only tables that are created after it. A table from before this
change must be destroyed and created again. This is acceptable, because this change can break compatibility
(section 2), and no release is published. After release 1.0, a column needs a new migration, because a release must
read each stored format that an older release wrote (`docs/agent-plans/2026-12-09-wire-protocol-version.md`,
section 4.2.12).

A rollback to a version before this change is safe for a table that this change created. The old version names its
columns in each `SELECT` and `INSERT` (`REPARTITION_SELECT`, `insertRepartition`), so it does not read `debug_info`.
An insert of the old version writes NULL, which reads as `origin: "auto"`.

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
- A root forwards a `partition` target to a child that exists.
- An explicit target below a hash leaf or a range leaf: `repartition` answers `partition_not_found`,
  `repartitionStatus` returns `exists: false`, and no request gets to the Durable Object of the target.
- A hash target that is a sibling of the receiver throws `partition_misrouted`.
- A range target that is the union of two range children, or that starts or ends with a range child: the answer is
  `partition_not_found`, and no request gets to the Durable Object of the target.
- An explicit target that the cache knows, or that has a known partition below it: the client sends the request to
  the target.
- A child of a split before the cutover answers `partition_not_found`. After the cutover and before the end of its
  import, `repartitionStatus` gives its import state and `repartition` answers `partition_migrating`.
- A key target with a Bloom-filter hit for a routingHash that is not promoted: the client sends no request to the
  range root of the routingHash.
- A `hash_split` with a range ID, and a `range_split` with a hash ID, throw `admin_repartition_invalid`. A reference
  that is not canonical throws the same error.
- `repartitionStatus` during an import and behind the destroy fence.
- `maxSizeBytes` of the status comes from the stored policy: a client with a higher `maxSizeMb` and the same
  `policyVersion` reads the stored cap.
- A range status with a string boundary and a binary boundary: `hk` and `sk` equal `encodeRangeComponent` of the
  bytes, and `hkBytes` and `skBytes` decode to the bytes.
- `repartitionStatus` with `{ hashKey }` of a promoted key answers the hash leaf with `promotion`. With
  `{ hashKey, sortKey }` it answers the range leaf.
- `repartitionStatus` on a partition with a failed initialization answers `partition_init_failed`.
  `requestRepartition` behind the destroy fence answers `partition_migrating`.
- `range_split` on a range partition of a host with no `computeRangeBoundaries` answers `not_supported`, and writes
  no row.
- `range_split` on a materialization range leaf with fewer than `rangeSplitN` items answers `fewer_items`.
- An admin `hash_split` of an empty coordinator root with `group: "coordinators"`: the root splits, and a new
  transaction whose token routes to a child commits there.
- `requestRepartition` with `key_promotion` to a coordinator, from an admin and from a peer with `origin: "auto"`,
  answers `not_supported`, and writes no row.
- `repartitionStatus` of a coordinator gives `maxSizeBytes` of its `evaluateSplit` threshold, also when the server
  size limit of the coordinator is smaller than the hash split threshold of the policy.
- `fokosInspect` and the `status` action give `origin` for an admin split and for an automatic promotion, and
  `databaseSizeBytes` also on a partition with no identity.
- `test/protocol-refusal.test.ts` refuses `requestRepartition` and `repartitionStatus` at a level outside the window,
  and the storage of the receiver does not change.
- A key target whose entry from the cache has no identity: `sendAdmin` falls back to a shallower partition, as `send`
  does.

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
- **Send an explicit target straight to its Durable Object.** Rejected: a mistyped or deeper target starts a Durable
  Object that does not exist, and its schema migrations write storage that no destroy visits.
- **A status that takes the `RepartitionRequest`.** Rejected: it ties a read to a `kind`. The rule of 4.2.2 (a sort
  key selects the item owner) gives the same answer with a simpler target.
- **A `one_owner` partition operation for the trigger.** Rejected: a `one_owner` operation for a promoted key goes to
  the range tree, but `hash_split` and `key_promotion` must reach the hash leaf.
- **Send the admin requests through `send`.** Rejected: `send` calls a routed operation, and a routed operation goes
  through `dispatch` and the owner resolution of the operation. The admin requests resolve their own target (4.2.3),
  so they are control actions with a send method of their own.
- **One host hook for each kind** (for example `canRangeSplit`). Rejected: each new kind adds a hook. One
  `canRepartition` hook with an input for each kind changes only its input union.
- **Each host checks the `range_split` support in `canRepartition`.** Rejected: `computeRangeBoundaries` is part of
  the runtime contract, so the runtime can check it for each host. A host with no `canRepartition` is then safe too.
- **The size cap from the policy of the client.** Rejected: the partition enforces its stored policy, and the client
  can have another policy version.
- **The status returns the stored policy, and the client computes the cap.** Rejected: a coordinator also splits at
  its own size limit, a server setting that the policy does not hold. Only the host knows each input of its cap, so
  the `maxSizeBytes` hook computes it.
- **Coordinators accept a key promotion.** Rejected: a coordinator has no `computeRangeBoundaries`, so the range tree
  of a promoted routingHash of tokens can never split. A hash split is enough to spread the tokens.
- **Decoded keys for the range boundaries in the status.** Rejected: a boundary is cut at a byte, so it is not always
  a valid `HashKey` or `SortKey`. The readable form of the DO name shows each boundary exactly.
- **Only base64url for the range boundaries.** Rejected: a person cannot read it. The status returns the readable
  form and the base64url form.
- **A new migration that adds the `debug_info` column.** Rejected: this change can break compatibility, and one
  `CREATE TABLE` keeps the schema of the table in one place.
- **A column for each fact, for example `origin TEXT NOT NULL DEFAULT 'auto'`.** Rejected: each new fact needs a
  schema change. The runtime only reads these facts back, so it does not need a column for each one.
- **The origin in the plan head.** Rejected: the final cleanup deletes the plan chain, so the origin of each cleaned
  row would read as `auto`.
- **The origin as more values of `state`.** Rejected: the origin is independent of the lifecycle. Each value of
  `state` would need an admin copy, and each query and transition that reads `state` would change.
- **The status as more fields of `fokosInspect`.** Rejected: `fokosInspect` goes to one Durable Object by its name. It
  cannot take a key, and a call to a partition that does not exist starts its Durable Object. The admin status goes
  only to partitions that exist.

## 6. Frequently asked questions

**Can an admin hash split move a large routingHash into a child?**
Yes. The split decision promotes large routingHashes before it splits, and the admin trigger does not. The child
then gets the whole routingHash and promotes it later, with a second copy of its data.

**How does an operator pre-split a new table?**
Call `repartition({ kind: "hash_split", target: { partitionLogicalName: "h.<root>" } })` for each root. Wait until
`repartitionStatus` shows the split as `cleaned`, then repeat for the children. To pre-split the coordinators, do the
same with `group: "coordinators"` in the target and the roots `h.0` to `h.<coordinatorRootsN - 1>`.

## 7. References

- `docs/agent-plans/2026-09-17-unified-repartition-flow.md`
- `docs/agent-plans/2026-09-19-fokos-sharding-runtime.md`
- `docs/agent-plans/2026-09-20-over-size-partition-split-deadlock.md`
- `docs/agent-plans/2026-09-27-over-size-split-trigger.md`
- `docs/agent-plans/2026-10-31-item-size-facts-and-range-split.md`
- `docs/agent-plans/2026-11-01-routing-hash.md`
- `docs/agent-plans/2026-11-27-open-error-codes.md`
- `docs/agent-plans/2026-11-16-protocol-aware-deterministic-simulation-testing.md` (section 4.2.5, `fokosInspect`)
- `docs/agent-plans/2026-12-09-wire-protocol-version.md`
- `docs/agent-plans/range-partition-splits-v2.md`
