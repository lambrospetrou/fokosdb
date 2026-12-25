# RFC — Routing by footprint and execution in `FokosShardingRuntime`

**State:** Implemented
**Date:** 2026-11-28
**Author:** Lambros
**Status:** Milestones 1 to 5 are built (section 3). Milestone 6 moved to
`docs/agent-plans/2026-11-27-graph-get-items.md`, section 4.2.11: a `fan_out` of interval spans comes with its first
consumer. The `FokosExecutor` interface of section 4.2.5 is optional, and nothing of it is built. The extension of
section 4.4 is planned, and nothing of it is built. This RFC gives the design that section 8 of
`docs/agent-plans/2026-11-20-scan-items.md` asks for. It is a breaking change of the host API one time, by decision.
After it, a new kind of dispatch must be an additive change (section 4.3).

References:

- `docs/agent-plans/2026-11-20-scan-items.md`, section 8 "Appendix: dispatch by footprint and execution"
- `docs/agent-plans/2026-09-19-fokos-sharding-runtime.md`, sections 4.2.6 to 4.2.12
- `docs/agent-plans/2026-09-27-learned-routes-for-every-dispatch-shape.md`
- `docs/agent-plans/2026-11-27-graph-get-items.md`
- `docs/ideas/2026-09-20-query-entry-point-into-a-range-tree.md`
- `packages/fokosdb/src/sharding/runtime.ts`, `runtime-types.ts`, `client.ts`, `range-frontier.ts`,
  `storage-position.ts`
- `packages/fokosdb/src/shared/query/sk-interval.ts`
- `packages/fokosdb/src/server/do-partition.ts`, `operations()`
- `packages/fokosdb/src/client/db.ts`, `#scanItems`

## Table of contents

- [1. Overview and context](#1-overview-and-context)
- [2. Goals and requirements](#2-goals-and-requirements)
- [3. Milestones](#3-milestones)
- [4. Proposed solution](#4-proposed-solution)
- [5. Alternative options](#5-alternative-options)
- [6. Frequently asked questions](#6-frequently-asked-questions)
- [Appendix A. Findings of the implementation](#appendix-a-findings-of-the-implementation)

## 1. Overview and context

### 1.1 The problem

Before this change, a host declared each operation with one dispatch shape: `point`, `group`, `single_owner`,
`range`, or `local` (`FokosOperation` in `sharding/runtime-types.ts`). A shape answers two questions at one time:

1. **Footprint.** What part of the storage order does the request read or write?
2. **Execution.** How does the runtime run the owners of that part?

Each new use case needed a new answer to one of the two questions, and got it as a special case:

- `scanItems` needed "the owner of a position". It overloaded `point` with `RouteKey | FokosStorageKey`. The runtime
  (`#dispatchPoint`) and the client (`FokosShardingClient.point`) told the two apart with `"routingHash" in key`.
- `queryItems` needed "an ordered walk over an interval". The `range` shape carried the FokosDB query model into the
  sharding layer: a hash key, an `SkInterval` with inclusive bounds, a direction, and a `FokosRangeCursor`.
- `graphGetItems` (draft) needs gets and queries in one step to one partition. A `group` item is a `RouteKey` only, so
  the spec routes a query by its hash key, and the partition dispatches a second `range` request when the key is
  promoted (`2026-11-27-graph-get-items.md`, section 4.2.11).

The next use cases also need new answers: a scan walk inside a Durable Object, a count or a delete over an interval, a
batch of queries, and a fan-out to each owner of the table for backup or replication. With the shapes, each one adds
a shape or overloads one more.

### 1.2 Why now

The shapes are the core contract between a host and the runtime. Three hosts use them: `FokosDBPartitionDO`,
`FokosDBTransactionCoordinatorDO`, and `FokosDBMaterializationDO`. Each new shape or overload changes this contract.
Each change spans about 19 `descriptor.shape` branches in `runtime.ts`. The design must be decided before the next
consumer. A breaking change of the host API is acceptable now. A breaking change for each later kind of dispatch is
not acceptable.

### 1.3 The code before this change

The guarantees of section 2.5 held before this change. The cost was in how they held: each shape had its own
resolver, its own forward function, its own fallback, its own read-through branch, and its own admission input.

| Item    | Mechanism before this change                                                              | Where (`runtime.ts` unless named)                   |
| ------- | ----------------------------------------------------------------------------------------- | --------------------------------------------------- |
| Q1, G1  | `#resolvePosition` with `EXACT`: topology, then route override, then router role          | `#resolvePosition`                                  |
| Q2, G11 | `#resolvePosition` with `HINTED`: Bloom, hash arena, topology cache, learned slices       | `#resolvePosition`, `#hashTopologyOwner`            |
| Q3, G4  | `#planRange` and `planRangeFrontier`, on the sort keys of one hash key                    | `#planRange`, `range-frontier.ts`                   |
| Q4, G6  | `#groupByOwner` and `#guardBloomHits`                                                     | `#groupByOwner`, `#guardBloomHits`                  |
| Q5      | `owns`, `ownerCheck`, `storageInterval`, `ownedStorageInterval`, `call.ownedSliceEnd`     | `owns` to `resolveOwner`, `#ownedSliceEnd`          |
| Q6, G8  | `#whileImporting` (2 branches) and `#executeLocal` (3 branches)                           | `#whileImporting`, `#executeLocal`                  |
| Q7, P2  | `#forwardTo`, `#learn`, `RouteCollector`                                                  | `#forwardTo`, `#learn`                              |
| G2      | `out_of_range`, `#assertCanOwnRange`, `#ownsByTopology`                                   | `#assertCanOwnRange`, `#ownsByTopology`             |
| G3      | A synchronous `local`, and `localMode: "async"` for the coordinator                       | `#runLocal`                                         |
| G7      | `#missLadder(routingHash, resolution, e, readOnly, shape)` and three forward functions    | `#missLadder`                                       |
| G9      | `#settleGroup`, `partition_fanout_failed`                                                 | `#settleGroup`                                      |
| G10     | `key(req)`, `items(req)`, `range(req)` at each hop                                        | `FokosOperation` in `runtime-types.ts`              |
| P3      | The host budget in `walk`, and the visit loop of the client                               | `walkRangeVisits` in `do-partition.ts`, `client/db.ts` |

### 1.4 Verification of the scanItems conclusion

Section 8.1 of the `scanItems` RFC makes four claims. The code confirms each claim, with the corrections below. The
code also shows five more problems.

**Claim 1: each shape answers two questions at one time.** Confirmed. `#dispatch` selects one code path for each
shape. The footprint and the execution are not separate anywhere in the runtime.

**Claim 2: `point` is a `group` with one item.** Partly true. A `point` differs from a one-item `group` in four ways,
and a merged design must keep each one as a parameter, not as a shape:

- A `point` retry can use the Bloom step again. A `group` retry turns it off (`HINTED_NO_BLOOM`). With one hash key,
  the Bloom step cannot break the one-call-per-owner rule, so the rule is "Bloom off on a retry when the spans have
  more than one hash key".
- A `point` error reaches the caller unchanged. A remote failure of an `attempt_all` group becomes
  `partition_fanout_failed`.
- A `point` has no `subRequest` and no `merge`.
- A `point` key can be a position. A `group` item is a `RouteKey` only.

**Claim 3: `single_owner` is a `group` with a stricter policy.** Not correct. `single_owner` is not a fan-out. It
needs the whole request in one synchronous handler call on one owner, for atomicity. It answers `notApplicable` when
the keys are on more than one partition. It is a precondition on the execution: "one owner, or decline". It also
cannot read through: `#validateOperations` refuses it, and `#executeLocal` has no branch for it.

**Claim 4: the FokosDB key model is in the sharding layer.** Confirmed. `FokosRangeInput` holds `hashKey`, an
`SkInterval` with inclusive bounds, `descending`, and a `FokosRangeCursor`. The read-through gate checks the cursor
with `cursorFallsInChild`, and the planner projects composite slices on one hash key with `projectOnHashKey`. The lint
rule keeps FokosDB imports out of `sharding/`, but the concepts moved in as types of the sharding layer.

The code shows five more problems:

1. **The admission input is lossy.** `hooks.admit` gets `keys: RouteKey[]`. A position gives `[]` (`#dispatchPoint`).
   A range gives the made-up key `{ hashKey, sortKey: NO_SORT_KEY }` (`#dispatchRange`). A hook cannot tell "no key"
   from "a scan", and cannot see an interval.
2. **The coordinator makes up a key too.** `tokenKey` in `do-transaction-coordinator.ts` sets `sortKey: NO_SORT_KEY`,
   because a footprint must be a `RouteKey` also when the host routes by a token only.
3. **The walk runs in two places.** `queryItems` walks inside the Durable Object with the `walk` callback.
   `scanItems` walks in the client with a loop of `point` steps. The two use different continuation values:
   `FokosRangeCursor` and `next: FokosStorageKey`.
4. **The client has a smaller model than the runtime.** `FokosShardingClient` has `resolve`, `resolveRange`,
   `resolveAll`, `point`, `range`, and `send`. `send` ignores its `_keys` argument. The client has no fan-out, so
   `client/db.ts` (5 places), the coordinator, `gsi-writer.ts`, and `do-partition.ts` each group with `resolveAll`
   and merge the parts themselves.
5. **An empty `group` runs locally on the partition that receives it, also on a router** (`#dispatchGroup`).
   `txPrepare` has a handler branch for an empty request. It is a hidden rule of the shape, not a declared choice.

**What already exists.** Milestone 1 of `scanItems` did part of the work. `#resolvePosition` uses only
`(routingHash, hk, sk)`, and a `RouteKey` becomes a position in its first line. `storageInterval()`,
`ownedStorageInterval()`, and `call.ownedSliceEnd(pos)` use the storage coordinate. The route overrides, the learned
slices, and the arena have routingHash keys or composite boundaries, not hash keys. The coordinate of requirement A1
(section 2.7) is therefore already the internal coordinate for points. Intervals are the part that remains.

### 1.5 Glossary

- **Position** — a place in the storage order `(routingHash, hk, sk)`. Type `FokosStoragePosition`, which was
  `FokosStorageKey` before milestone 3. An absent `hk` or `sk` is the empty key, the minimum.
- **Storage interval** — a half-open interval `[start, end)` of positions. Type `FokosStorageInterval`.
- **Scope** — the storage interval that one partition can own, from its identity (`storageInterval()`).
- **Span** — one element of a footprint: an item, a hash key, a position, or a storage interval. Type `FokosSpan`.
  Each span normalizes to storage intervals.
- **Footprint** — the list of spans of one request. Type `FokosFootprint`.
- **Visit** — one target partition, or `local`, with the spans that it serves. A planner gives a list of visits.
- **Execution** — the rule that runs the visits of one request: `one_owner`, `fan_out`, or `walk`.
- **Normalized form** — the checked form of a position or a span, inside the runtime only: `NormalizedPosition` and
  `NormalizedSpan` (section 4.2.1).

## 2. Goals and requirements

### 2.1 In scope

- An operation declares its footprint, its execution, and its gates as three separate fields.
- The five shapes go. Every operation of the three hosts moves to the new form in the same change. This is a
  breaking change of the host API of `fokosdb/sharding/server`, by decision.
- One planner model gives the visits of any footprint: items, hash keys, positions, and storage intervals, mixed in
  one request.
- One forward function with one fallback ladder serves every visit.
- One read-through gate checks any footprint against the caller slice, and plans it again at the source.
- `hooks.admit` gets the full footprint.
- The client resolves the same footprint types as the runtime.
- **A later span kind, execution kind, or gate is an additive change** for the host API, the wire, and the stored
  state (section 4.3).

### 2.2 Out of scope

- **A change of the wire protocol.** `op(ctx, req)`, the `fokosRpc` actions, and the envelope stay the same.
- **A change of stored state.** The route overrides, the learned slices, the arena, and the Bloom filter stay the same.
- **New user-facing operations.** This RFC enables them. Each one gets its own RFC.
- **A walk that writes.** Section 4.2.12 gives the conditions for it.

### 2.3 Requirements

- Every guarantee of section 2.5 must hold for every footprint and every execution.
- Each moved operation must give the same targets, the same errors, and the same answers as before the change.
- The property-based suites and the routing suites must pass after each milestone. A test changes only for a renamed
  API.
- The sharding layer must not import a FokosDB module, also not as `import type`.
- An unknown span kind or execution kind must fail at construction with `sharding_operation_invalid`, never at request
  time.
- The design of section 4 must keep each item of sections 2.4 to 2.7.

### 2.4 The questions that routing answers

These items are independent of the API.

| #   | Question                                                                                      | Exact or hinted                                     |
| --- | --------------------------------------------------------------------------------------------- | --------------------------------------------------- |
| Q1  | Which partition owns position `p` now?                                                        | Exact                                               |
| Q2  | Which partition gets `p`, with the fewest hops?                                               | Hinted: a cache can be wrong, and a miss falls back |
| Q3  | Which disjoint segments of an interval does each owner hold, in storage order?                | Exact cover, hinted targets                         |
| Q4  | Which spans of one request have the same owner?                                               | Exact grouping                                      |
| Q5  | What does this partition own: its scope, the end of its owned slice, and does it own key `k`? | Exact                                               |
| Q6  | During an import: which source answers the reads, and inside which caller slice?              | Exact                                               |
| Q7  | Which partitions served this request, and how many forwards did it cost?                      | Evidence for learning and metering                  |

### 2.5 Safety guarantees

- **G1 One owner.** At each instant, each position has exactly one owner. The topology, the cut-over route overrides,
  and the repartition state decide it.
- **G2 No misroute.** A partition never runs a handler for a span outside its scope. It throws
  `partition_misrouted`, and does not apply the request.
- **G3 No cutover race.** The ownership decision, the admission, and the local write of a synchronous handler run in
  one synchronous block. The first `await` is a remote call.
- **G4 Exact cover.** The visits of an interval cover it with no gap and no overlap. The planner uses a learned slice
  only when it holds the whole segment (`2026-09-20-query-entry-point-into-a-range-tree.md`).
- **G5 Stable order.** An ordered walk visits owners in storage order. A repartition does not move a position, so a
  continuation position stays valid across splits and promotions.
- **G6 One call per owner.** The spans of one request that have one owner reach it in one sub-request. `txCommit`
  needs this rule (`commit_keyset_mismatch`).
- **G7 Safe fallback.** A cache-miss fallback starts only after an error that proves that no handler ran on the
  target. A fan-out operation must be idempotent for each span, because a router can apply one part before another
  part fails.
- **G8 Correct read-through.** During an import, only a read-only operation reads through. The source serves only the
  caller slice, and sends a promoted routingHash to its range tree, so it never serves a stale copy.
- **G9 No swallowed failure.** A failed part fails the request, except when the execution gives the failed part to
  `merge` (`collect`).
- **G10 One derivation.** Each hop derives the footprint from the request with the same function. The wire carries
  `op(ctx, req)` and no plan. Two hops of different versions agree when the function is the same.
- **G11 Hints do not change answers.** The Bloom filter, the hash arena, the topology cache, and the learned slices
  change only the number of hops.

### 2.6 Performance properties

- **P1 Few hops.** A request enters at the deepest known partition that holds its whole footprint, and jumps over
  known routers. `maxForwardRetries` bounds the fallbacks.
- **P2 Learning.** Every answer and every routed error carries `servedBy`, and each forwarder learns from it.
- **P3 Bounded fan-out.** A page visits at most `MAX_PARTITION_VISITS_PER_PAGE` (100) partitions.
- **P4 Progress during a repartition.** Reads continue through the source. Writes get `partition_migrating` and retry.

### 2.7 API properties

- **A1 Key-model independence.** The sharding layer knows positions and storage intervals only. It does not know
  sort-key conditions, cursors, or directions of FokosDB.
- **A2 Additive growth.** A new operation with a new footprint or a new execution adds no shape and no branch in the
  read-through gate, the admission, the miss ladder, or the learning.
- **A3 One coordinate in the client and the runtime.** Both resolve the same footprint types.
- **A4 A stable wire and stable storage.** A change of the host API changes no RPC and no stored state.

## 3. Milestones

Each milestone ships on its own, and the full test suite passes after each one. Appendix A lists the findings of
each milestone, with their numbers.

| #   | Milestone                         | State     |
| --- | --------------------------------- | --------- |
| 1   | The executor core                 | Built     |
| 2   | The composite frontier            | Built     |
| 3   | The new descriptor (breaking)     | Built     |
| 4   | The client (breaking)             | Built     |
| 5   | Intervals across routingHashes    | Built     |
| 6   | The first new consumer            | Moved     |

1. **The executor core.** Inside the runtime: one normalization of spans to storage intervals, one planner for
   points, one `#forwardVisit`, one read-through gate, and the compiled executors of section 4.2.5. The shapes still
   are the input, and the runtime maps each shape to an executor. The host API and the behaviour do not change. This
   milestone isolates the risk of the refactor from the risk of the API change.
2. **The composite frontier.** `planRangeFrontier` plans a composite interval of one routingHash, and the projection
   on one hash key goes from the planner. The planner of an interval reads the topology cache, as the planner of a
   point does. The walk reads through with the executor, and its own branch in `#executeLocal` goes.
3. **The new descriptor (breaking).** The shapes, `FokosRangeInput`, `FokosRangeVisit`, `SkInterval`, and
   `FokosRangeCursor` leave the sharding layer. Every operation of the three hosts moves. `hooks.admit` gets `spans`
   in place of `keys`. The coordinator uses a `hash_key` span, and `apiScanItems` uses a `position` span. The position
   types get their new names (section 4.2.1): `FokosStorageKey` becomes `FokosStoragePosition`, and the internal
   `FokosStoragePosition` becomes `NormalizedPosition`.
4. **The client (breaking).** `FokosShardingClient.plan(spans)` and `send` replace `resolve`, `resolveRange`,
   `resolveAll`, `point`, and `range`. `fanOut` replaces the five copies of the grouping code.
5. **Intervals across routingHashes.** The planner of section 4.2.4 plans an interval across routingHashes on a hash
   partition, with the plan limit of section 4.2.4 and the admission of section 4.2.7. `scanItems` walks inside a
   Durable Object: the client sends one call for each known hash partition, in place of one call for each owned
   slice.
6. **The first new consumer.** The `graphGetItems` step, with gets and queries in one `fan_out`, proves the design.
   This milestone moved to `docs/agent-plans/2026-11-27-graph-get-items.md`, section 4.2.11, because `fan_out` gets
   interval spans only with a consumer.

### 3.1 What milestone 1 built

The change is in `sharding/runtime.ts`, and one callback in `sharding/repartition-flow.ts`. The host API, the wire,
and the stored state do not change. The full test suite passes with no test change: 148 files and 2809 tests, and the
26 tests of `examples/http-api`, the same as before the change. Findings 1 to 9 are in appendix A.1.

- **Spans.** `#spansOf` gives the footprint of each shape as `NormalizedSpan`s: an `item`, a `position`, or the
  `interval` of a `range` request. Each span carries its position, so the runtime hashes a key one time for each
  request. The import gate, the admission (`admittedKeys`), and the learning (`routingHashesOf`) read spans. The
  `"routingHash" in key` check of the runtime is in `#spansOf` only.
- **Compiled operations.** The constructor compiles each descriptor to a `CompiledOperation` with its execution kind
  (`compileOperation`), and checks it against `EXECUTION_RULES`. `#execute` is the only `switch` on the execution kind.
  `point` and `single_owner` are one executor, `one_owner`, with `onManyOwners` for `single_owner`. `group` is
  `fan_out`, and `range` is `walk`.
- **One point planner.** `#planPoints` plans the point spans of every point executor, with the Bloom guard.
  `#planInCallerSlice` is the same plan for a read-through.
- **One forward, one miss ladder.** `#forwardVisit` forwards the spans of a point visit, and `#forwardRangeVisit`
  forwards a range visit. Both use `#missLadder` with a `MissHint`. A planned range visit carries a hint, as a point
  resolution does.
- **One read-through path for the point executors.** `#executeLocal` runs the same executor as the owner, with an
  `ExecutionScope` of kind `readThrough`. The scope turns off the admission, `beforeForward`, and the signals, and it
  gives the local call the caller slice. The walk keeps its own read-through branch until milestone 2.
- **The epoch check.** A cutover increments `#ownershipEpoch` (`runtimeInternalOnCutover` of the repartition flow).
  A point plan records the epoch, and `#runLocalScope` and the local part of a `fan_out` check it with an invariant.

### 3.2 What milestone 2 built

The change is in `sharding/range-frontier.ts`, `sharding/runtime.ts`, and one function in `sharding/key-codec.ts`. The
host API changes only in the experimental export `planRangeFrontier`, which takes a `CompositeInterval` now. The full
test suite passes, with two new tests and no other test change. Findings 10 to 15 are in appendix A.2.

- **`KeyCodec.after(k)`** gives the smallest key above `k`: `k || 0x00`. `KeyCodec.successor` also exists, but it is
  the upper bound of a prefix, which is a different key.
- **`hashKeyInterval`** turns the sort-key interval of one hash key into a half-open composite interval with `after`.
  An open upper bound ends at `(after(hk), empty)`.
- **`planRangeFrontier`** plans on composite keys. It compares the learned slices and the bases directly, and it does
  not project them on a hash key. Until milestone 3, the runtime projects each planned segment on the hash key of the
  request, because the `range` shape gives the host sort-key visits.
- **The topology cache.** On a hash router, a range request goes to the deepest hash descendant that the hash arena
  or the topology cache knows, through `#hashTopologyOwner`, as a point does. The miss ladder cuts a topology hint
  that missed.
- **The walk reads through with the executor.** `#executeLocal` runs every executor with the read-through scope.
  The walk executor answers a read-through with one visit: the local handler for the part inside the caller slice,
  or a forward to the range root of a promoted routingHash.
- **A property test** compares the planner with a brute-force cover: random range trees, random learned slices,
  random intervals, and both directions (`range-frontier.test.ts`).

### 3.3 What milestone 3 built

The host API of `fokosdb/sharding/server` and `fokosdb/sharding/client` changes, by decision (section 2.1). The wire
and the stored state do not change. The full test suite passes, and the tests change only for the new API: the test
hosts, the helpers that build a range request, and the admission check of the counter host. A new suite,
`test/sharding/operation-rules.test.ts`, tests the rules of the descriptors. Findings 16 to 21 are in appendix A.3.

- **The descriptor.** `FokosOperation` is `FokosRoutedOperation` (`footprint`, `execution`, and the gates) or
  `FokosLocalOperation` (`execution: { kind: "local" }`). The five shapes, `FokosOperationBase`, `FokosRangeInput`, and
  `FokosRangeVisit` are gone. `FokosGroupPart` and `FokosGroupFailure` are `FokosPart` and `FokosPartFailure`.
- **The spans.** `FokosSpan` has the kinds `item`, `hash_key`, `position`, and `interval`. `FokosFootprint` and
  `FokosVisit` are public. A visit of a walk holds one interval span, clipped to the part that its target serves.
- **The positions.** `FokosStorageKey` is `FokosStoragePosition`, and the internal position is `NormalizedPosition`.
  `hashKeyInterval(routingHash, hashKey, start?, end?)` builds the interval of one hash key, and
  `sortKeysOf(hashKey, interval)` reads the sort keys of a visit. Both are in `sharding/storage-position.ts`, and the
  client and the runtime share them.
- **The sort-key intervals leave the sharding layer.** `sk-interval.ts` (`SkInterval`, `FokosRangeCursor`, and the
  cursor helpers) is in `shared/query/` now. `sortKeyStorageInterval` turns a query interval into a storage interval
  with `KeyCodec.after`.
- **Admission and local calls.** `hooks.admit` gets `spans` in place of `keys`. `FokosLocalCall.spans` gives the spans
  that a call serves. The runtime makes them when the handler first reads them.
- **The hosts.** Every operation of the partition, the coordinator, and the materialization hosts, of the two test
  hosts, and of the two example hosts moved. The coordinator routes by a `hash_key` span. `apiScanItems` uses a
  `position` span. `apiQueryItems` is a `walk` over the interval of its hash key, and the cursor stays in the request.
  Every `fan_out` declared `onEmpty: "local"`, the behaviour before the change. The field is gone: section 4.2.2
  gives the rule for a request with no spans.
- **The client.** `range` and `resolveRange` take a `FokosStorageInterval`. Milestone 4 does the rest of section
  4.2.9.
- **The primitives.** `visitsOf(op, req)` and `forwardVisit(visit, op, req)` take the place of `rangeVisits` and
  `forwardRangeVisit`.

The executors stay private methods of the runtime, with one `switch` in `#execute` and the rules in
`EXECUTION_RULES` (section 4.2.5).

### 3.4 What milestone 4 built

The FokosDB client, the coordinator, the GSI writer, the export of the partition, the test helpers, and the example
routes use the client API of section 4.2.9. The full test suite passes, and the tests change only for the new API.
Findings 22 to 24 are in appendix A.4.

### 3.5 What milestone 5 built

The planner plans an interval across routingHashes on a hash partition, and `scanItems` walks inside a Durable
Object. The full test suite passes. Only the tests of the scan step, which had the step protocol of the slice read,
change. Findings 25 to 29 are in appendix A.5, and the defects 30 to 35, which a review after the milestone found, are
in appendix A.6.

- **The span.** An `interval` span can cross routingHashes. A `walk` plans it in ascending order only, and refuses a
  descending order with `sharding_operation_invalid`. `#spansOf` makes the check, so it holds on every path, also on
  an importing target and in a read-through (defect 36). An interval that ends at the start of the next routingHash
  stays inside one routingHash.
- **A hash router** plans one visit for each child that the interval touches. Each visit goes to the deepest hash
  descendant that the hash arena or the topology cache knows and that holds the whole part. The children got the
  route overrides of the router in the overrides phase of their split, so each child applies them. A promoted
  routingHash under a router thus costs one more hop than a point request to it, which goes from the router to the
  range tree directly.
- **A hash owner** plans its rows between the cut-over route overrides as local visits, and the range tree of each
  promoted routingHash with the composite frontier of milestone 2 and its learned slices. `firstCutOverRouteOverride`
  gives the next override in one seek. The plan stops at the plan limit of section 4.2.4.
- **A read-through** of a `hash_child` caller slice plans the same way inside the slice, with the overrides of the
  source. A promoted routingHash goes to the root of its range tree, as for an interval inside one routingHash.
- **The scan.** `apiScanItems` is a `walk` of the interval `[start, end)`. `walkScanVisits` serves the visits in
  order while the page budgets last. It gives `next`: the position where a budget, the visit budget, or the plan
  limit stopped it, or null at the end of the interval. A position is inclusive, and an exclusive start is the
  position after it (`positionAfter`). The client cuts the interval at the end of the deepest known hash partition
  of each call start (`knownHashPartitionEnd`), so each call enters at that partition. Each call of a page ends at a
  budget, or reads its part to the end or to the plan limit. The visits inside a root stay in the Durable Objects.
- **The client.** `entryOf` of an interval across routingHashes gives the deepest cached hash partition that holds
  the whole interval, or the root.
- **The deploy.** Milestone 5 changes the request and the response of `apiScanItems`, and its execution, in place.
  `ScanItemsRpcRequest` loses `startInclusive` and gets `remainingPartitionVisits`. `ScanItemsRpcResponse` loses
  `sliceComplete` and gets `budgetStopped`. When a client and a partition of different versions meet, a scan call can
  skip the first row of the call, read it twice, or stop the page early. A deploy must therefore put the client and
  every partition on the same version before scans run. The scan cursor keeps its format, so a cursor of the old
  version stays valid.

## 4. Proposed solution

### 4.1 High-level overview

An operation has three independent parts:

1. **A footprint function** gives the spans of a request.
2. **An execution** says how the runtime runs the owners of the spans.
3. **Gates** say what the runtime does around the handler: `whileMigrating`, `readOnly`, `admissionTag`,
   `localMode`, and, for a `local` operation, `whileDestroying`.

Inside the runtime, every request goes through one pipeline. Only the executor step depends on the execution, and the
executor reaches partitions only through the primitives of the pipeline.

```
 req ──► footprint(req) ──► normalize ──► gates ──► executor ──► envelope
                            (every span  (import,   │  uses only:
                             becomes      admit)     ├─ plan(spans)       → visits
                             intervals)              ├─ runLocal(visit)     → the handler, inside the sync window
                                                     └─ forwardVisit(visit) → forward, miss ladder, learning
```

The shapes become these combinations:

| Shape          | Footprint                        | Execution                                   |
| -------------- | -------------------------------- | ------------------------------------------- |
| `point`        | one item, or one position        | `one_owner`                                 |
| `single_owner` | some items                       | `one_owner` with `onManyOwners: { answer }` |
| `group`        | some items                       | `fan_out` with a failure policy             |
| `range`        | one interval inside one hash key | `walk`                                      |
| `local`        | none                             | `local`                                     |

The new form adds the combinations that have no shape:

| Use case                                 | Footprint                         | Execution           | State     |
| ---------------------------------------- | --------------------------------- | ------------------- | --------- |
| A coordinator request                    | one hash key                      | `one_owner`         | Built     |
| `scanItems` walk inside a Durable Object | one interval across routingHashes | `walk`              | Built     |
| `graphGetItems` step                     | items and intervals               | `fan_out`           | Not built |
| A count or a delete over an interval     | one interval                      | `fan_out`           | Not built |
| A batch of queries                       | some intervals                    | `walk` or `fan_out` | Not built |
| Each owner of the table, for backup      | the interval of the whole table   | `fan_out`           | Not built |

### 4.2 Technical details

#### 4.2.1 The footprint

```ts
/** One element of a footprint. `split` gets the footprint index of each span (section 4.2.2). */
export type FokosSpan<D = unknown> = (
	/** An item. The runtime hashes `key.hashKey`. */
	| { kind: "item"; key: RouteKey }
	/** Every position of one hash key, for a host that routes by a hash key with no sort key. */
	| { kind: "hash_key"; hashKey: KeyBytes }
	/** A position that names no item, for example the start of a slice read. */
	| { kind: "position"; position: FokosStoragePosition }
	/** A half-open storage interval. A `walk` plans an interval across routingHashes in ascending order only. */
	| { kind: "interval"; interval: FokosStorageInterval }
) & {
	/** Data of the host. The runtime never reads it, and gives it back with the same reference (section 4.2.2). */
	hostData?: D;
};

/** The spans of one request, in the order of the request. */
export type FokosFootprint<S extends FokosSpan = FokosSpan> = readonly S[];
```

Rules:

- Each span has an explicit `kind`. No code tells two kinds apart by the fields they have.
- The footprint function must be pure and deterministic (G10). The runtime calls it at each hop.
- **Each span kind normalizes to storage intervals, in one function.** An item and a position become a one-position
  interval. A hash key becomes `[(rh, hk), (rh, hk || 0x00))`. The planner, the read-through gate, the containment
  check, and the learning work on normalized spans. A one-position interval takes the `#resolvePosition` fast path.
- A forwarded request must have a footprint inside the scope of its target. The executor makes sure of this with
  `split`, so `partition_misrouted` always means a defect (G2).

**The public form and the normalized form.** Each storage type has two forms. The public form comes from a host or
from an RPC, so the runtime cannot trust it. The runtime checks the normalized form one time, at the edge of the
pipeline, and only the runtime uses it.

| Concept     | Public form (exported)                                          | Normalized form (internal)                                                                                    |
| ----------- | --------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------- |
| A position  | `FokosStoragePosition`: `{ routingHash: Uint8Array; hk?; sk? }` | `NormalizedPosition`: a checked 8-byte `RoutingHash`, `hk` and `sk` always present, and a `FokosCompositeKey` |
| An interval | `FokosStorageInterval`: bounds of `FokosStoragePosition`        | bounds of `NormalizedPosition`                                                                                |
| A span      | `FokosSpan`                                                     | `NormalizedSpan`: the span, its normalized intervals, and its routingHash interval                            |
| A footprint | `FokosFootprint`                                                | `readonly NormalizedSpan[]`                                                                                   |

- **The names.** Before milestone 3, `FokosStorageKey` was the public position, and `FokosStoragePosition` was the
  normalized position (`runtime-types.ts`). Milestone 3 renamed both. The word "key" then means an item key only, and
  a position does not look like a `RouteKey`. That likeness is what let `"routingHash" in key` decide the kind.
- **One check.** `storagePositionOf` is the normalization of a position. It checks the length of `routingHash` with
  `asRoutingHash`, and gives the empty key to an absent `hk` or `sk`. Only the normalized form reaches the planner,
  the read-through gate, and the learning.
- **Why `routingHash` stays `Uint8Array` in the public form.** The value comes from a host or over RPC, and the brand
  of `RoutingHash` is a type only, which an RPC does not keep. The comment of `FokosStorageKey` gave another reason:
  "a bound can also be the empty byte string". No code outside the tests makes such a bound, and `asRoutingHash`
  refuses it, so the comment of `FokosStoragePosition` drops that reason.
- `NormalizedPosition` and `NormalizedSpan` are not exported. A host gets the public form back in `split`, in
  `FokosLocalCall.spans`, and in `hooks.admit`.

**Intervals with inclusive bounds.** `KeyCodec.compare` is an unsigned byte compare. In this order, the smallest key
above `s` is `s || 0x00`, which `KeyCodec.after` gives. Only `KeyCodec` synthesizes keys. So:

- An inclusive upper bound `u` becomes the exclusive end `after(u)`.
- An exclusive lower bound `l` becomes the inclusive start `after(l)`.
- The end of all sort keys of hash key `hk` is the position `(rh, after(hk))`.

A cursor narrows the interval before the footprint function returns it. A direction is a parameter of `walk`, not of
the footprint. `SkInterval` and `FokosRangeCursor` are in `shared/query/sk-interval.ts`, outside the sharding layer.

A helper in `sharding/storage-position.ts` builds the interval of one hash key, so that a host does not build
positions by hand:

```ts
/** The positions of hash key `hashKey` with `start <= sk < end`. An absent bound is open. */
function hashKeyInterval(routingHash: RoutingHash, hashKey: KeyBytes, start?: KeyBytes, end?: KeyBytes): FokosStorageInterval;
```

#### 4.2.2 The execution

```ts
export type FokosExecution<Req, Res, S extends FokosSpan> =
	/** All spans must have one owner. The owner gets the whole request. */
	| { kind: "one_owner"; onManyOwners?: { answer: Res } }
	/** Each owner gets one sub-request with its spans. The answers are merged. */
	| {
			kind: "fan_out";
			split(req: Req, spans: readonly S[], footprintIndexes: readonly number[]): Req;
			merge(parts: Array<FokosPart<Req, Res>>): Res;
			failurePolicy: "fail_fast" | "attempt_all" | "collect";
	  }
	/** The host visits the owners in storage order, and owns the budget and the early exit. */
	| {
			kind: "walk";
			order(req: Req): "asc" | "desc";
			split(req: Req, spans: readonly S[], footprintIndexes: readonly number[]): Req;
			walk(input: FokosWalkInput<Req, Res, S>): Promise<Res>;
	  }
	/** No footprint: this partition runs the handler. */
	| { kind: "local" };
```

- **`one_owner`.** With no `onManyOwners`, more than one owner is `partition_misrouted`. That fits an item, a hash
  key, and a position. The single-shot transaction uses `{ answer: notApplicable }`. Before the runtime answers with
  `onManyOwners`, it resolves again with the Bloom step off, as `#singleOwner` did. An error reaches the caller
  unchanged.
- **`fan_out`.** `split` replaces `subRequest` and `clip`. In a sub-request, an interval span has the clipped interval
  of its visit, and an item span is unchanged. One owner gets one sub-request for all its spans, items and intervals
  together (G6). The `attempt_all` error stays `partition_fanout_failed`. Each `fan_out` operation must be idempotent
  for each span (G7). A request with no spans runs the handler on the partition that gets it.
- **`walk`.** `FokosWalkInput` has `request`, `visits`, `resume`, and the `local` and `forward` functions. `visits` is
  `readonly FokosVisit<S>[]`, and the plan limit of section 4.2.4 bounds its length. `resume` is the first position
  of the interval that `visits` does not cover, or null when the visits cover the whole interval. A host that serves
  every visit resumes at `resume`, for example with a cursor. The host stops the walk when its budget is used up. A
  walk is `readOnly: true` (section 4.2.12). The host awaits each visit, so a cutover can come between the plan and a
  later local visit. Such a visit plans its part again, and the runtime walks the owners of now for that part with
  the same `walk` function. The part has the form of a forward to a router, so the host folds it unchanged, also when
  a budget stops it with a cursor.
- **`local`.** The `local` shape. The destroy fence and the import gate apply as before.

`S` is the span type of the footprint function of the operation. `split`, `merge`, and `walk` get only that type
(section 4.3.2).

**From a span back to the request.** The host finds the part of its request that a span stands for in one of two
ways:

- **The footprint index.** `split(req, spans, footprintIndexes)` gets the position of each span in `footprint(req)`.
  A host whose footprint has one span for each element of a list of the request reads the part by that position:
  `footprintIndexes.map((i) => req.items[i])`. It costs nothing, and the FokosDB operations use it.
- **`hostData`.** For any other footprint, the host puts what it needs on the span: a request with no list, a
  footprint with one span for each group of elements, or spans that a computation gives. The runtime never reads the
  field, and gives the span back with the same reference in `split`, `merge`, `walk`, `FokosLocalCall.spans`, and
  `hooks.admit`. A part of a clipped interval keeps the reference of the span that it came from. The field does not
  cross an RPC: each partition calls `footprint(req)` again, so the value comes from the request at each hop, and
  no hop compares it with the value of another hop. The runtime can give one span to more than one call, so the host
  must not change it. The operation spec declares its type with its `span` field: `span: FokosSpan<MyData>`.

The type of the span types the result in both ways, so `split` needs no cast, and the runtime does not copy the
request into its spans. `split` always gets the request that gave the footprint, also on a retry. The footprint of
the result must give exactly `spans`, because the owner derives its spans from the sub-request again. For a `walk`,
the runtime calls `split` only in a read-through, to cut the request to the caller slice, and `footprintIndexes` is
`[0]`. The host's `walk` builds the sub-request of each visit itself.

**The empty fan-out.** Two internal paths send a request with no spans: the recovery of a coordinator, which sends
`txPrepare` with no items to a participant, and `debugForceResolveTransaction` with no pending rows. Both are no-ops
on the partition that gets them. No span was served, so `servedBy` lists no `executed` node. The type of `fan_out`
documents the rule, so it is not a hidden rule of the execution (problem 5 of section 1.4).

#### 4.2.3 The visit

```ts
export type FokosVisit<S extends FokosSpan = FokosSpan> = {
	target: FokosPartitionRef | "local";
	/** The spans that this visit serves. An interval is clipped to the scope of the target. */
	spans: readonly S[];
	speculative: boolean;
};
```

`FokosVisit` replaces `FokosRangeVisit`, whose `start` and `end` were sort keys of one hash key. The `rangeVisits`
and `forwardRangeVisit` primitives become `visitsOf(op, req)` and `forwardVisit(visit, op, req)`.

#### 4.2.4 The planner

The planner gives the visits of a footprint, inside the owned scope of the partition, or inside the caller slice
during a read-through. It has one method for each kind of span:

- **Point spans** (`#planPoints`). Each one-position span resolves with `#resolvePosition`. `#planInCallerSlice` is
  the same plan for a read-through.
- **An interval inside one routingHash** (`#planInterval`). On a range partition, and for the range tree of a
  promoted routingHash, it uses `planRangeFrontier` on composite keys. The learned slices already have composite
  boundaries, so the planner does not project them on one hash key. The rule of G4 stays: a learned slice replaces
  its base only when the slice holds the whole segment.
- **An interval across routingHashes on a hash owner** (`#planAcross`). The planner cuts the interval at each cut-over
  route override inside it. The parts between overrides are `local` visits. Each promoted routingHash `P` gets the
  visits of its range tree for `[P, P + 1)`, planned with the learned slices of `P`. `firstCutOverRouteOverride`
  gives the next override in one seek, as `ownedSliceEnd` does.
- **An interval across routingHashes on a hash router** (`#planAcrossChildren`). The planner cuts the interval by the
  routingHash intervals of the children. Each part goes to the deepest known partition that holds the whole part:
  the hash arena, then the topology cache, then the direct child (`#hashTargetHolding`). The children apply the
  route overrides of the router, which they got in the overrides phase of their split.
- **Grouping.** The planner merges the spans of one target into one visit, and runs `#guardBloomHits` over all
  spans, so G6 holds for mixed footprints.

**The plan limit.** A plan holds at most 10 promoted routingHashes (`MAX_PROMOTED_ROUTING_HASHES_PER_PLAN`). Hash
children do not count, because a router has at most `hashSplitN` of them.

- **A `walk` stops at the limit.** The plan of a hash owner stops before the eleventh promoted routingHash, and
  `FokosWalkInput.resume` gives the walk of the host that position. A position stays valid across repartitions, so
  the next page starts there. The scan of `scanItems` gives the position to the client as `next`, and the client
  continues there.
- **A `fan_out` fails at the limit** with `sharding_operation_invalid`, and the error says to use a `walk`. A
  `fan_out` runs its parts in parallel. When one part stops at the limit and a later part completes, the resume
  position is the first stop, and the next page runs the completed part again. A write can accept that, because each
  span of a `fan_out` is safe to repeat. A read such as a count or a backup counts twice. Thus only a `walk` pages. A
  `fan_out` takes no interval span yet (finding 19), so this rule has no code until the `graphGetItems` step.

#### 4.2.5 The executor contract

The constructor compiles each descriptor to a `CompiledOperation` with its execution kind, and checks it against
`EXECUTION_RULES`: the span kinds that the execution plans, whether it reads through, and whether it needs
`readOnly`. `#execute` is the only `switch` on the execution kind. Each executor is a private method of the runtime.
A new executor is one entry in `EXECUTION_RULES`, one case in `compileOperation`, one case in `#execute`, and one
method.

The target design puts each execution kind behind one `FokosExecutor` with a `FokosExecutionContext`. The executor is
then the only part of the pipeline that knows the kind:

```ts
/** Internal. One execution kind. */
interface FokosExecutor<E extends { kind: string }> {
	readonly kind: E["kind"];
	/** The rules of this kind, checked once at construction. */
	readonly rules: {
		spanKinds: ReadonlyArray<FokosSpan["kind"]> | "any";
		readSource: "allowed" | "refused";
		needsReadOnly: boolean;
	};
	/** Extra checks of the descriptor. Throws `sharding_operation_invalid`. */
	validate(execution: E): void;
	run(x: FokosExecutionContext, execution: E): Promise<unknown>;
}

/** What an executor can do. It cannot read storage or make a stub. */
type FokosExecutionContext = {
	op: string;
	req: unknown;
	spans: readonly NormalizedSpan[];
	plan(spans: readonly NormalizedSpan[], opts?: { bloom?: boolean }): readonly PlannedVisit[];
	/** Runs the handler here. Fails an invariant when the ownership epoch changed since the plan. */
	runLocal(visit: PlannedVisit, req: unknown): unknown;
	/** One forward with the miss ladder and the learning. A miss gives the visits of a new plan to the executor. */
	forwardVisit(visit: PlannedVisit, req: unknown): Promise<FokosForwardResult>;
	admit(spans: readonly NormalizedSpan[]): void;
	collector: RouteCollector;
};
```

The context is an internal interface, so it changes no host API and no wire. It is optional: `EXECUTION_RULES` and
the private executors already give each guarantee below. A second new executor checks its design best, for example
the `continue` executor of section 4.3.7. The `graphGetItems` step does not need it: its local continuation runs in a
synchronous handler with `ownerCheck` (`2026-11-27-graph-get-items.md`, section 4.2.12).

What the contract gives:

- **Guarantees by construction.** The executor gets the import gate, the admission, the planner, the forward, the
  fallback, and the learning from the runtime. G1, G2, G4, G7, G8, and G11 therefore hold for each executor, the new
  ones too.
- **G3 as a check, not only a rule.** A cutover increments the in-memory ownership epoch (`#ownershipEpoch`). A plan
  records the epoch. A local run fails an invariant when the epoch changed: a changed epoch is a defect of an
  executor, so `invariant_failed` is the correct answer, and the error catalog gets no new code. A `walk` awaits
  between its visits, so a local visit whose epoch changed plans its part again (section 4.2.2). Without the check, G3
  depends on each dispatch function to keep the plan and the local write in one synchronous block. With the check, a
  new executor that awaits between the two fails in a test, and it never writes on a partition that lost the key.
- **One miss ladder.** A forward that misses forgets the hint, and plans the spans of the visit again. The ladder runs
  also on the last allowed retry, so the next request does not repeat the miss. The executor decides what the new
  visits mean: `one_owner` answers `onManyOwners` for more than one visit, `fan_out` runs each one as a part, and
  `walk` puts them in the place of the failed visit. For a `one_owner` visit, the Bloom step stays on when all spans
  of the visit have one routingHash, and turns off otherwise. A `fan_out` retry always turns it off (finding 16).
- **Data-driven validation.** The constructor checks each descriptor against the rules of its executor. A new
  executor brings its own rules, and no table elsewhere changes.

#### 4.2.6 One read-through gate

On the importing target, `#whileImporting` checks each normalized span against the scope. Then it sends
`executeLocal` to the source.

On the source, `#executeLocal` derives the spans from the request, checks them against the caller slice, and runs
the executor of the operation with the plan limited to the caller slice and the `EXACT` options. The planner sends a
promoted routingHash of a `hash_child` caller slice to the root of its range tree, and it clips intervals to the
caller slice. This replaces the three branches of `#executeLocal`. The gate does not know the execution kind, so a
new executor gets the read-through with no new code. The `executeLocal` request does not change.

A read-through admits nothing, runs no `beforeForward`, and applies no signal: the target did the first two, and the
handler serves the slice of another partition. Its local call gets the caller slice, so `ownedSliceEnd` ends at the
caller slice. A `one_owner` operation with `onManyOwners` reads through like any other executor.

#### 4.2.7 Admission, local calls, and learning

`hooks.admit` gets the spans of the local part in place of `keys`:

```ts
admit?(input: {
	op: string;
	admissionTag?: string;
	/** The spans of the local part. Intervals are clipped to this partition. */
	spans: readonly FokosSpan[];
	lifecycle: FokosLifecycle;
	policy: TPolicy;
}): "allow" | { reject: Error };
```

The FokosDB hooks change in two lines. The partition hook tests `spans.length === 0` in place of
`keys.length === 0`. The coordinator hook reads `spans[0].hashKey` from its `hash_key` span.

**The admission of a walk** gets the parts of the interval that run here, as the admission of every other execution
does. The walk admits the local parts of its first plan before `beforeForward`. A new plan after a fallback or a
cutover admits its local parts that no earlier admission covers. A partition only gives rows away, so the local parts
of a new plan are inside the parts of the plan before it, and the admission of a part runs one time. The spans that
the admission gets are the spans of the local call.

Inside one routingHash, the whole span and the local parts are the same spans. The visits of a walk on one partition
are all local or all remote: a range router forwards each visit, a range leaf serves the whole interval that its
parent gave it, and a hash owner serves the routingHash or forwards it to its range tree. The difference starts when
an interval crosses routingHashes. Example: a scan walks the interval `[R1, R5)` on a hash owner H. The routingHash
`R3` is promoted, so H serves `[R1, R3)` and `[R3 + 1, R5)` itself, and forwards `[R3, R3 + 1)` to the range tree of
`R3`. The host freezes the hash key of `R3` for a backfill, and its admission refuses a request that touches a frozen
key.

- When H admits the whole interval `[R1, R5)`, H refuses the scan, also for the rows that H holds. The rows of `R3`
  are not on H.
- When H admits only its local parts, H serves its rows, and the range tree of `R3` refuses its own part. The refusal
  comes from the partition that holds the frozen key, as it does for a `fan_out`, whose admission gets only its
  local spans.

`FokosLocalCall` is the place for per-call facts. It gets `spans`, the part of the footprint that this call serves,
next to `signal` and `ownedSliceEnd`. The runtime makes the spans of a visit only when a new plan or the handler reads
them.

`#learn` takes the routingHashes of the spans (`routingHashesOf`): the routingHash of the start of each span. An item
or a position gives its routingHash, so the learning of points does not change.

#### 4.2.8 The descriptor

```ts
export type FokosOperation<Req, Res, S extends FokosSpan = FokosSpan> = FokosOperationGates<Req, Res> & {
	/** Absent only for the `local` execution. */
	footprint?(req: Req): FokosFootprint<S>;
	execution: FokosExecution<Req, Res, S>;
};
```

`FokosOperationGates` holds `whileMigrating`, `readOnly`, `admissionTag`, `localMode`, `local`, `beforeForward`, and
`forward`. A `local` operation has `whileDestroying`: "throw" (the default) throws `partition_migrating` behind the
destroy fence, and "allow" answers there. It is a value and not a flag, as `whileMigrating` is, so a later value is an
additive change. Each gate is optional or has a default, so a later gate is a new optional field (section 4.3.2).

`docs/agent-plans/2026-12-06-admin-repartition.md` (section 4.2.10) removes `whileDestroying`.

Examples, with FokosDB operations:

```ts
apiGetItem: {
	footprint: (req) => [{ kind: "item", key: { hashKey: req.hashKey, sortKey: req.sortKey } }],
	execution: { kind: "one_owner" },
	whileMigrating: "read_source", readOnly: true, admissionTag: "read",
	local: (req) => this.readItemLocally(req),
},
apiScanItems: {
	footprint: (req) => [{ kind: "interval", interval: { start: req.start, end: req.end } }],
	execution: {
		kind: "walk",
		order: () => "asc",
		split: (req, spans) => ({ ...req, start: spans[0].interval.start, end: spans[0].interval.end }),
		walk: ({ request, visits, resume, local, forward }) => walkScanVisits(request, visits, resume, local, forward),
	},
	whileMigrating: "read_source", readOnly: true, admissionTag: "read",
	local: (req) => this.scanItemsLocal(req),
},
txExecuteSingleShot: {
	footprint: (req) => req.items.map((item) => ({ kind: "item", key: keyOf(item) })),
	execution: { kind: "one_owner", onManyOwners: { answer: { outcome: "not_applicable" } } },
	whileMigrating: "throw", admissionTag: "write",
	local: (req, call) => this.singleShotLocal(req, call),
},
txCommit: {
	footprint: (req) => req.items.map((item) => ({ kind: "item", key: keyOf(item) })),
	execution: {
		kind: "fan_out",
		failurePolicy: "attempt_all",
		// One span for each item, in order, so a footprint index is an index into `req.items`.
		split: (req, _spans, footprintIndexes) => ({ ...req, items: footprintIndexes.map((i) => req.items[i]) }),
		merge: (parts) => ({ outcome: "committed", partitions: parts.flatMap((p) => p.result.partitions) }),
	},
	whileMigrating: "throw", admissionTag: "ignore_size_reject",
	local: (req, call) => this.commitLocal(req, call),
},
apiQueryItems: {
	// The host builds the interval from the hash key and the sort-key interval of the query.
	footprint: (req) => [
		{ kind: "interval", interval: sortKeyStorageInterval(this.fokos.routingHashForKey(req.hashKey), req.hashKey, req.interval) },
	],
	execution: {
		kind: "walk",
		order: (req) => req.direction,
		split: (req, spans) => clipQueryToVisit(req, visitSortKeys(req.hashKey, spans)),
		walk: ({ request, visits, local, forward }) => walkRangeVisits(request, visits, local, forward),
	},
	whileMigrating: "read_source", readOnly: true, admissionTag: "read",
	local: (req) => this.queryItemsLocal(req),
},
initiateWrite: {
	footprint: (req) => [{ kind: "hash_key", hashKey: encodeHashKey(req.clientRequestToken, DEFAULT_LIMITS) }],
	execution: { kind: "one_owner" },
	whileMigrating: "throw", localMode: "async", admissionTag: "write",
	local: async (req) => await this.initiateWriteLocal(req),
},
```

#### 4.2.9 The client

`FokosShardingClient` gets the same model, and its old resolve methods go:

- `entryOf(span, opts?)` gives the deepest known partition that holds the whole span. A point span goes to the
  deepest known partition of its position, and a `hash_key` span to that of the start of its hash key. An interval
  goes to the deepest known partition that holds the whole interval.
- `plan(spans, opts?)` gives `Array<{ ctx; footprintIndexes }>`: the spans with the same entry form one entry, in
  input order.
- `call(op, span, req, opts?)` sends a request of one span to `entryOf(span)`. It makes no plan, so the path of a
  single read or write makes no extra allocation.
- `send(op, entry, req, opts?)` sends one request to one entry, with the topology fallbacks and the retry policy. The
  unused `keys` argument goes.
- `fanOut(op, spans, requestOf, opts?)` sends one request for each entry of the plan in parallel, and gives back
  each part when every call settled: its entry, its request, and its value or its error. `requestOf` builds the
  request of an entry from its footprint indexes. It replaces the grouping code in `client/db.ts`, the
  coordinator, `gsi-writer.ts`, and `do-partition.ts`.
- `itemSpan(key)` makes the `item` span of a key, with no copy of the key.
- A caller of `plan` and `fanOut` gives the spans itself, so it finds the `hostData` of an entry with
  `spans[footprintIndexes[i]].hostData`.
- `knownHashPartitionEnd(routingHash)` gives the end of the deepest known hash partition of the routingHash: its leaf
  in the topology cache, or its root. No partition holds an interval across roots, so a caller that walks an interval
  across routingHashes cuts each call there, and the call enters at the partition that serves it. A stale cache only
  moves the cut: a leaf that split since is a router that walks its children, and a leaf that does not exist sends
  the call to the root.

The client does not import a descriptor. A host that wants one footprint function on both sides puts it in a shared
module, next to the request type.

#### 4.2.10 Performance

- **Points.** The pipeline adds one array of one span and one compiled-descriptor lookup. A point request makes one
  more small object than before: the span that the footprint function gives. `#spansOf` checks the kind of each span
  against a list of at most three kinds. A request of one span resolves its position directly, and the executors do
  not copy the span list. Milestone 1 must show no regression with the `profile-worker-local` skill on `getItem` and
  `putItem`. TODO: record the result of that profile.
- **Groups.** The cost is the same as before: one resolution for each span and one guard pass.
- **Intervals.** A plan costs one override seek for each promoted routingHash in the interval, plus one learned-slice
  list for each range tree that it enters. The plan limit of section 4.2.4 bounds both.
- **The range planner.** A benchmark of the pure planner, in Node, measured the best of 5 rounds of 200000 plans
  before and after milestone 2:

  | Case                                                 | Before         | After          |
  | ---------------------------------------------------- | -------------- | -------------- |
  | A range router with 8 children and 24 learned slices | about 16000 ns | about 12000 ns |
  | A leaf: one local base, no learned slice             | about 72 ns    | about 72 ns    |

- **Walks across routingHashes.** A point request and a walk inside one routingHash take the same path as in
  milestone 4: the new branch is one null check of the composite interval. A scan makes fewer calls from the client,
  and each call walks more visits inside the partition tree.
- **The client bundle.** `CLIENT_MAX_BYTES` in `tsdown.config.ts` is 138 kB, and the client bundle is 137.3 kB after
  milestone 5. The budget exists to catch a Durable Object class in the client, which costs tens of kB (findings 20,
  24, and 29).

#### 4.2.11 Testing

The suites of each milestone pass with no change of a test, except for the new API of milestones 3 and 4 and the scan
step of milestone 5. Every FokosDB operation runs through the executors, so the query, scan, split, promotion,
read-through, transaction, and routing suites cover the planner, the executors, and the fallbacks.

These tests cover the new code:

| Change                                                                                                                                                              | Test                                                                                                                                                                                                                                                        |
| ------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| The composite planner (milestone 2)                                                                                                                                 | `range-frontier.test.ts`: the unit tests, and a property test against a brute-force cover.                                                                                                                                                                  |
| The range fallback after a hash jump that misses (finding 1)                                                                                                        | `promotion.test.ts`: two queries through a planted hint to a grandchild that no split created, one of them also through a Bloom false positive and learned slices that do not exist. Both fail before milestone 1.                                          |
| The rules of the descriptors (milestone 3)                                                                                                                          | `operation-rules.test.ts`.                                                                                                                                                                                                                                  |
| The plan of an interval across routingHashes, its admission, and the descending refusal (milestone 5)                                                               | `operation-rules.test.ts`, and the scan suites: every scan page walks it on hash owners, routers, and promoted routingHashes.                                                                                                                               |
| The plan limit of 10 promoted routingHashes, and the resume position (milestone 5)                                                                                  | `scan-items.test.ts`: a scan over 11 promoted routingHashes takes two calls, and the second starts at the eleventh.                                                                                                                                         |
| The entry of an interval across routingHashes (milestone 5)                                                                                                         | `topology-cache.test.ts`: an interval inside a cached child goes to the child, and one across the children goes to the root.                                                                                                                                |
| The defects 30 to 33, and 36 (appendix A.6)                                                                                                                                 | `scan-items.test.ts`, `topology.test.ts`, `operation-rules.test.ts`, `promotion.test.ts`, and `partition-do/scan-items.test.ts`. Each test fails without its fix.                                                                                                                              |
| The route of every FokosDB operation through a tree with two hash splits and a split range tree, with a warm cache and with a cache that knows only the first split | `routing/routing-trace.test.ts`: no request enters at the root or goes through it. With a warm cache only a query of the whole range tree and the scan forward, each one time to each range leaf. `FOKOS_ROUTING_TRACE=1` prints the route of each request. |

These changes have no test, and the reason is in each row:

| Change                                                                                       | Reason                                                                                                                                                                                                                       |
| -------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| The new plan of a fallback with more than one visit (finding 12)                             | Only a race reaches it.                                                                                                                                                                                                      |
| The walk after a cutover (finding 9), and the epoch check                                    | Milestone 5 makes them reachable: a hash owner awaits a range tree visit, and a cutover can come before its next local visit. A test needs a cutover between two visits of one scan, which no test harness can schedule yet. |
| The Bloom rule of a `fan_out` retry (finding 16)                                             | No outcome depends on it.                                                                                                                                                                                                    |
| The read-through of a promoted point key, and `single_owner` read-through (findings 5 and 6) | A test needs an import in progress and a stale learned slice, or an operation that uses the path. No FokosDB operation does.                                                                                                 |
| `visitsOf` and `forwardVisit`, and a `hash_key` span inside a range tree                     | No host uses them.                                                                                                                                                                                                           |
| The admission of a new local part after a new plan (defect 34)                               | No request reaches it.                                                                                                                                                                                                       |

These tests are part of the design, and they are not built:

- A property test, for random topologies with hash splits, range splits, and promotions: for each footprint, the
  visits of the planner cover each span exactly once (G4), in storage order, and each visit is inside the scope of
  its target (G2). The property test of `range-frontier.test.ts` covers the range planner only.
- A property test, run once against the code before milestone 3: each moved operation gives the same targets, the
  same errors, the same answers, and the same admission decisions as its shape.
- A test that an executor that awaits between the plan and the local run across a cutover fails the epoch invariant.
- A test for each rule of each executor (section 4.2.5), when the executors move behind `FokosExecutor`.

#### 4.2.12 A walk that writes

`docs/agent-plans/2026-12-25-delete-items-by-query.md` (section 4.2.2) builds it.

A walk that writes is not built. `needsReadOnly` of `walk` in `EXECUTION_RULES` refuses it, and a later change lifts
the rule with no change of the API. A walk that writes must:

1. use `whileMigrating: "throw"`, because only a read can run on the source during an import;
2. give a cursor that is a resume position for a write, because a walk that stops at its budget leaves the interval
   written in part;
3. make each visit safe to repeat, because a retry runs again the visits that applied;
4. keep the epoch check of section 4.2.2, which plans a local visit again after a cutover.

### 4.3 Future compatibility: adding a dispatch kind later

This change breaks the host API one time. After it, a new kind of dispatch must be an additive change. This section
gives the rules that make it additive, for each of the four places where a change can break something.

#### 4.3.1 The three extension points

A "new kind of dispatch" is a change on one of three axes. Each axis has one extension point.

| Axis                             | Examples                                                                      | Extension point                              | What else changes   |
| -------------------------------- | ----------------------------------------------------------------------------- | -------------------------------------------- | ------------------- |
| What the request reads or writes | `hash_key` (in this RFC), a key prefix, a routingHash range                   | a span kind: one normalization to intervals  | nothing             |
| How the owners run               | a `continue` executor (section 4.3.7), a paged fan-out, a walk that writes    | an executor, with its rules (section 4.2.5)  | nothing             |
| What happens around the handler  | a new `whileMigrating` value                                                  | an optional gate with a default              | the gates code only |

The planner, the read-through gate, the admission, the learning, and the envelope work on normalized spans and on
visits. They do not know the span kind or the execution kind. This is what makes each axis additive.

#### 4.3.2 The host API (TypeScript)

1. **The unions that a host builds are open for new members.** `FokosSpan` and `FokosExecution` get new members.
   Code that builds an old member still compiles.
2. **The values that a host receives have the types that the host declared.** `split`, `merge`, and `walk` get `S`,
   the span type of the operation. The spec entry of the operation declares it with its optional `span` field,
   because a mapped type cannot infer it from the footprint function (finding 17). A new span kind therefore never
   reaches the code of an operation that does not use it, and an exhaustive `switch` in host code stays exhaustive.
3. **The values that the runtime makes are open, and the documentation says so.** `FokosServedRole`, the error codes,
   and `FokosVisit.target` can get new members. A consumer must have a default branch. The doc comment of each such
   type says this.
4. **Every new input is a field of an options object**, with a default that keeps the old behaviour. No new
   positional argument.
5. **An unknown kind fails at construction** with `sharding_operation_invalid`. A host that uses a new kind with an
   old runtime fails at deploy time, never at request time.

#### 4.3.3 The wire (two versions during a deploy)

During a gradual deploy, a router of version N can forward to a target of version N + 1. The rules:

1. **The wire carries no kind and no plan.** A forward is `stub[op](targetCtx, req)`. A read-through is
   `fokosRpc("executeLocal", { op, repartitionId, caller, request })`. Each hop derives the spans and the execution
   from its own descriptor of `op` (G10).
2. **The meaning of a request at its target does not depend on the execution kind.** The contract of every executor
   is: a target gets a request whose footprint is inside its scope, and serves exactly that footprint. A target
   therefore never needs to know which executor sent the request.
3. **The footprint function and the execution of an operation never change in place.** A router of version N and a
   router of version N + 1 must plan the same request the same way. A new dispatch for an existing operation is a new
   operation name, for example `apiScanItemsWalk`, or a field of the request that both versions read. The old name
   stays until no caller of the old version runs.
4. **A new operation must reach every Durable Object before a caller uses it.** This rule exists for any new method.
5. **The envelope gets optional fields only.** A value that one executor needs, for example a continuation position,
   goes in the host value, not in `FokosRouting`.

#### 4.3.4 Stored state

The executors store nothing. A new executor that must store a fact, for example the progress of a paged fan-out, uses
a new `fokos_` table or a new `__fokos/` key, and never changes the format of an existing one.

#### 4.3.5 The escape hatch

`visitsOf(op, req)` and `forwardVisit(visit, op, req)` are public on the runtime. A host can then build a new kind of
dispatch inside a `local` operation before the runtime has an executor for it. The guarantees of section 4.2.5 hold,
because the primitives give them. The target design also makes `runLocal` public, with the same epoch check. When the
dispatch becomes an executor, the operation gets a new name (rule 3 of section 4.3.3).

#### 4.3.6 Checklist for a new kind

1. Add the member to `FokosSpan` or to `FokosExecution`, with a doc comment.
2. For a span kind: add its normalization to intervals in the shared module, and a case in the coverage property
   test.
3. For an execution kind: add one executor with its rules. Use only the planner, the forward, the local run, and the
   admission primitives.
4. Add the validation tests of its rules, and the property test for G4 and G2 with the new kind.
5. Do not change the planner, the read-through gate, the admission, the learning, or the envelope. A change there means
   that the kind needs a new primitive, and that primitive needs its own RFC.

#### 4.3.7 Two worked examples

**A span kind: `hash_key`.** This RFC adds it for the coordinator. Its normalization is
`[(rh, hk), (rh, after(hk)))`. The planner, the gate, and the learning need no change. The coordinator stops making
up a sort key, and its admission hook reads `spans[0].hashKey`. Inside a range tree the runtime refuses a `hash_key`
span with `sharding_operation_invalid` (finding 18).

**An execution kind: a `continue` executor (hypothetical).** This example only shows how an executor is added. No
spec plans it. The local continuation of `graphGetItems` (`2026-11-27-graph-get-items.md`, section 4.2.12) does not
use it: one synchronous handler of `apiGraphGetStep` calls `ownerCheck` for each derived key, and needs no new
execution kind (section 4.2.5). In the example, the handler reads its spans, and returns derived reads as new spans.
The executor `continue` runs:

1. `plan` the spans, and run the local visit with `runLocal`.
2. Take the new spans from the answer, and `plan` them. Run the local visits in the same synchronous block, until no
   local span is ready or the answer is full.
3. Return the remaining spans as the frontier, or forward them with `forwardVisit`.

The executor uses only the context primitives. In this design, the epoch check replaces the rule "no checker is kept
across an `await`" of `ownerCheck`. No other part of the runtime changes, and the wire gets no new field.

### 4.4 Planned extension: the client walks into the range trees

**State: planned, after milestones 1 to 5 merge. Nothing is built.** The behaviour below is also the behaviour before
this RFC.

**The rule.** The client uses the cached topology as much as it can, and sends each request to the deepest partition
that it knows. A point request and a batch do this. A walk does it at the hash level only.

**The behaviour now.**

- A `queryItems` of a promoted hash key enters the deepest range partition that holds the whole interval of the
  query. For a query of the whole key this is the range root, which forwards to each range leaf.
- A scan cuts each call at the end of the cached hash leaf of its start (defect 31). The hash leaf walks the range
  tree of each promoted routingHash in its interval.
- Each router hop costs one more Durable Object call, and the items of the page go through the router a second time.

**The extension.**

1. **`queryItems`.** When the range topology of the routingHash is in the cache, the client walks the range
   partitions itself: one call for each range leaf that the interval touches, in storage order, with the remaining
   page budget, as the scan loop does. A stale range cache stays correct: a leaf that split since is a router that
   walks its children, and a partition that does not exist sends the call to its fallback. With no range topology in
   the cache, the call enters the deepest known hash partition.
2. **`scanItems`.** When the hash topology holds the exact `promoted` list, the client can list the promoted
   routingHashes inside a hash leaf. It then cuts each call at the start and the end of each promoted routingHash, and
   walks each range tree as in item 1. When the topology holds only the Bloom section, the client cannot list the
   promoted routingHashes of an interval, and a hit can be a false positive. The hash leaf then walks them.
3. **The Bloom section.** A walk can ignore the Bloom section and use only the exact list. A point request keeps the
   Bloom step.

**To measure first.** A range topology comes into the cache one time for each routingHash, and then it stays. The
measurement compares that fetch with a forward through the deepest known hash partition, and the gain of one hop and
one copy of the page for each range tree. Range trees exist only for hot keys, so the gain is largest for large
queries of those keys. TODO: measure.

## 5. Alternative options

- **Add a shape for each new use case.** Rejected. Each shape adds a resolver, a forward function, a fallback, a
  read-through branch, and an admission rule. The cost grows with the product of shapes and concerns.
- **Keep the shapes as presets of the new form.** Rejected. Backwards compatibility is not a requirement now, and two
  forms of one descriptor double the API that section 4.3 must keep stable.
- **The runtime gives only `plan` and `forwardVisit`, and the host runs every execution.** Rejected as the main API.
  The host then must keep G3, G6, G7, and G9 itself. The design keeps these primitives as the escape hatch
  (section 4.3.5).
- **Put the footprint or the execution kind on the wire.** Rejected. It changes the wire, it sends the same bytes
  twice, and a router then trusts a footprint that can disagree with the request. A kind on the wire also makes each
  new kind a wire change, which section 4.3 avoids.
- **A plugin API for executors that hosts register.** Rejected for now. An executor keeps G3, G6, and G7 only when it
  uses the primitives correctly, and the escape hatch already lets a host try a new dispatch. An executor moves into
  the runtime after it is proved.
- **Always walk in the client.** Rejected. A walk inside a Durable Object saves one round trip for each visit. The
  place of the walk is a choice of each operation.
- **A choice for each `fan_out` of how to run a request with no spans** (`onEmpty: "local" | { answer }`). Removed.
  Every `fan_out` declared `"local"`, and no operation answered with no handler. A later operation that needs the
  other choice can add an optional field, which is an additive change (section 4.3.2).
- **Only the footprint index, with no data on the span.** The first form of this design. A footprint index finds
  the part of a request only when the footprint has one span for each element of a list of the request. A host of the
  sharding layer can build its footprint in any other way, so the span gets the optional `hostData` too.
- **A lazy planner that yields visits.** The first design gave `walk` an `Iterable` of visits, so that an interval
  across many promoted routingHashes does not plan every visit at one time. The plan limit of section 4.2.4 bounds the
  plan instead, so `visits` is an array, and `resume` gives the rest of the interval.

## 6. Frequently asked questions

**Does every host change?**
Yes, in milestone 3. The three FokosDB hosts move in the same change. The wire protocol and the stored state do not
change, so the stored data needs no migration. One host request changes: milestone 5 changes `apiScanItems`, so a
deploy of milestone 5 must put the client and every partition on the same version before scans run (section 3.5).

**Is `point` gone?**
Yes, as a name. A point is a footprint of one item, one hash key, or one position, with `one_owner`.

**Why does `single_owner` not become a `fan_out`?**
Because it needs the whole request in one synchronous handler call, for atomicity. A `fan_out` gives each owner a part.
`one_owner` with `onManyOwners` says the rule directly.

**Why keep positions when intervals exist?**
A position names one point, so it has exactly one owner, and the owner decides how far it reads: up to the end of its
owned slice (`ownedSliceEnd`). An interval names the whole range before the request starts, so the caller decides the
end, and the range can have more than one owner. No FokosDB operation uses a position after milestone 5, when the scan
became a walk of an interval. The `locate` operation of the counter test host uses one.

**Why does a new dispatch for an existing operation need a new name?**
Because each hop plans the request with its own descriptor. During a deploy, two versions of one operation can be on
one route, and they must plan the same way. Milestone 5 changes `apiScanItems` in place, as part of the one-time
breaking change of this RFC. The rule applies to each change after it (section 4.3.3).

**Does the design change the order of rows?**
No. The storage order `(routingHash, hk, sk)` and the tree order stay the same. The design only lets an interval cross
routingHashes in the planner, which the scan of `scanItems` needs.

**Why does a walk enter a parent partition, and not each child from the client?**
The partition that holds the whole interval plans the cover from authoritative state: its children, its cut-over
route overrides, and its learned slices. It also handles a miss, a cutover, and an import during the walk. A page has
one budget and one cursor, so its visits run one after another in storage order. The client cuts a scan at the hash
leaves that it knows, because a Bloom filter cannot list the promoted routingHashes of an interval. Section 4.4 gives
the extension that moves more of the walk into the client.

## Appendix A. Findings of the implementation

Each milestone put the code of each shape next to the code of the other shapes, and found these differences and
defects. Each row gives the behaviour before and after the milestone. Other sections refer to the findings by number.

### A.1 Milestone 1

| #   | Finding                                                          | Before                                                                                                                                          | After                                                                                                                                                                                                                                                                                                                                                       |
| --- | ---------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 1   | The range forward had its own miss ladder.                       | A stale hash-arena hint on a range visit had no fallback: the error went to the caller. A point, a group, and a single-owner forward fell back. | `#forwardRangeVisit` uses `#missLadder`. A hash miss forgets the arena hint and plans again.                                                                                                                                                                                                                                                                |
| 2   | A range fallback that ran the visit here skipped steps.          | It did not admit, and it dropped the signals of the handler, in the walk and in `forwardRangeVisit`.                                            | It runs through the local function of the walk: it admits one time and keeps the signals.                                                                                                                                                                                                                                                                   |
| 3   | The read-through of `group` used the wrong scope.                | `ownedSliceEnd` of its local call gave the end of the owned slice of the source, not of the caller slice.                                       | Each read-through local call has the caller slice.                                                                                                                                                                                                                                                                                                          |
| 4   | The read-through of `group` applied signals on the source.       | The read-through of `point` applied none.                                                                                                       | No read-through applies a signal.                                                                                                                                                                                                                                                                                                                           |
| 5   | The read-through of a promoted `point` key had no miss fallback. | A stale learned slice gave an error. The read-through of `group` fell back.                                                                     | Both use `#forwardVisit`.                                                                                                                                                                                                                                                                                                                                   |
| 6   | `single_owner` could not read through.                           | `#validateOperations` refused it, because `#executeLocal` had no branch for it.                                                                 | The rule is in `EXECUTION_RULES`, and `one_owner` reads through.                                                                                                                                                                                                                                                                                            |
| 7   | The Bloom guard grouped spans by hash key.                       | The Bloom filter answers for a routingHash. Two hash keys with one routingHash were two groups.                                                 | The guard groups by routingHash. It needs no hash of the key.                                                                                                                                                                                                                                                                                               |
| 8   | A forward hashed each key again for the learning.                | `#forwardGroup` and `#forwardSingleOwner` hashed each key a second time.                                                                        | Each span carries its routingHash.                                                                                                                                                                                                                                                                                                                          |
| 9   | A walk could read stale rows after a cutover.                    | The walk planned its visits one time, and the host awaits each visit. A local visit after a cutover read the rows of this partition.            | A local visit whose plan is older than the last cutover plans its part again, and walks the owners of now from that point (section 4.2.2). Inside one routingHash the visits of a walk on one partition are all local or all remote, so a local visit runs in the tick of its plan. An interval across routingHashes (milestone 5) makes the case reachable. |

Milestone 1 made these choices of the design:

- The epoch check is an invariant, not the error code `sharding_cutover_raced` (section 4.2.5).
- The Bloom rule on a retry is a fact of each shape (`bloomOnRetry`): `point` and `range` keep the Bloom step, and
  `group` and `single_owner` turn it off. Milestone 3 gives each operation the rule by the number of routingHashes
  of the visit (finding 16).
- An empty `group` runs its handler here and lists no `executed` node in `servedBy`. Each other local run lists one.
  Section 4.2.2 keeps this behaviour.

### A.2 Milestone 2

| #   | Finding                                                                        | Before                                                                                                                                                                              | After                                                                                                                                                                                                                                                                                                                                                                  |
| --- | ------------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 10  | The planner ignored a learned slice that holds every sort key of the hash key. | It compared the projections on the hash key, and the projection of such a slice equals the projection of its base, when the slice is narrower than the base in the composite order. | The planner compares composite bounds, and sends the visit to the deeper slice. That saves one hop.                                                                                                                                                                                                                                                                    |
| 11  | A range request on a hash router read the hash arena only.                     | A point read the arena and the topology cache, so a range request could take more hops than a point to the same partition.                                                          | Both use `#hashTopologyOwner`.                                                                                                                                                                                                                                                                                                                                         |
| 12  | The fallback of a range visit expected one new visit.                          | An invariant failed when the new plan had more than one visit.                                                                                                                      | One remote visit takes the place of the failed target. The walk walks every other new plan for the part of the visit. Only a race reaches it: a fallback plans the part of its own visit, which the learned slices of the first plan already cut, so the new plan has one visit unless the Bloom filter learned the routingHash, or a promotion cut over, during the request. |
| 13  | The read-through cursor check ignored the hash key of the cursor.              | It compared the sort key only.                                                                                                                                                      | It compares the composite key.                                                                                                                                                                                                                                                                                                                                         |
| 14  | The planner compared each learned slice with each base.                        | It did O(bases × slices) composite compares.                                                                                                                                        | Each slice finds its base with a binary search.                                                                                                                                                                                                                                                                                                                        |
| 15  | An exclusive lower bound on a partition edge was not exact.                    | A partition that ends at `after(v)` counted as part of the interval "above `v`", which holds no key of it.                                                                          | The composite bounds are exact.                                                                                                                                                                                                                                                                                                                                        |

### A.3 Milestone 3

| #   | Finding                                                                                 | Before                                                                                                                                         | After                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| --- | --------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| 16  | The Bloom rule for a `fan_out` retry.                                                   | The design kept the Bloom step on a retry when the spans of the visit have one routingHash.                                                    | A `fan_out` retry turns the Bloom step off, as a `group` retry did, and a `one_owner` retry of one routingHash keeps it (`bloomOnRetry`). The design rule is also safe: a Bloom hit answers for a whole routingHash, so it cannot split the spans of a visit of one routingHash. An owner that gets a second sub-request after a fallback gets it with the Bloom step off too, because the fallback plans the spans of its own visit only. The code keeps the conservative rule, which costs one speculative hop at most on a retry. |
| 17  | A mapped type cannot infer the span type of each operation from its footprint function. | `FokosOperations<Ops>` gave each operation `FokosSpan`, so `split` and `walk` got every span kind.                                             | The spec entry of an operation has an optional `span` type (`apiQueryItems` declares `QueryItemsSpan`).                                                                                                                                                                                                                                                                                                                                                                                                     |
| 18  | A `hash_key` span inside a range tree has no single owner.                              | The coordinator made up the route key `(token, empty sort key)`.                                                                               | A `hash_key` span routes as the start of its hash key, in the hash tree. Inside a range tree the runtime refuses it with `sharding_operation_invalid`. The coordinator never promotes a hash key, and no other host uses the kind yet.                                                                                                                                                                                                                                                                      |
| 19  | A `fan_out` of interval spans has no consumer yet.                                      | The design gave every execution every span kind.                                                                                               | `EXECUTION_RULES` gives each execution the span kinds that it plans: point kinds for `one_owner` and `fan_out`, one interval for `walk`. Another kind throws `sharding_operation_invalid`. The `graphGetItems` step adds intervals to `fan_out`.                                                                                                                                                                                                                                                            |
| 20  | The planner came into the client bundle.                                                | The interval helpers were in `range-frontier.ts`, so the FokosDB client got the planner too. The client bundle went over its budget of 136 kB. | The helpers are in `storage-position.ts`. The client bundle is 135.8 kB (135.0 kB before), and the sharding client bundle is 46.1 kB (46.5 kB before).                                                                                                                                                                                                                                                                                                                                                      |
| 21  | The runtime read the query cursor.                                                      | The read-through gate checked the cursor against the caller slice.                                                                             | The cursor stays in the host request. The host check in `clipQueryToVisit` refuses a cursor beyond the visit, also in a read-through, because the runtime builds the request of a read-through with `split`.                                                                                                                                                                                                                                                                                               |

The visits of a query are clipped to the interval of the query. Before milestone 3 they were the whole part of each
target. The walk of the partition host clips each sub-request with `clipToChildRange` and skips visits behind the
cursor, so the clipped bounds give the same sub-requests, the same boundary cursors, and the same pages. The query
and the property suites check this.

### A.4 Milestone 4

| #   | Finding                                               | Before                                                                                                                                                               | After                                                                                                                                                                                                                   |
| --- | ----------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 22  | A request of one span needs no plan.                  | The design gave the client `plan`, `send`, and `fanOut` only, so a point read builds a plan of one entry.                                                            | `entryOf` and `call` take one span. A point read makes the same allocations as before.                                                                                                                                  |
| 23  | A failed part means a different thing to each caller. | Each caller grouped its items, sent each group, and settled the groups itself. A batch read gives each item of a failed group an outcome, and a transaction cancels. | `fanOut` gives back every part, settled, with its request. The caller decides what a failed part means for its items.                                                                                                   |
| 24  | The client bundle went over its budget.               | The client bundle was 135.8 kB, under a budget of 136 kB.                                                                                                            | It is 136.2 kB: `entryOf`, `plan`, `call`, and `fanOut` are about 0.4 kB more than the methods they replace. The budget is 137 kB. It exists to catch a Durable Object class in the client, which costs tens of kB. |

### A.5 Milestone 5

| #   | Finding                                                 | Before                                                                               | After                                                                                                                                                                                                                  |
| --- | ------------------------------------------------------- | ------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 25  | A walk across routingHashes needs a resume position.    | A walk stopped only at a budget of its host, and the host knew the position.         | The plan stops at its limit, and only the runtime knows where. `FokosWalkInput.resume` gives that position. The type changes for every walk, so the change is breaking for a host that builds the input. No host does. |
| 26  | A visit needs the part of the interval that it serves.  | A visit of a range tree had the clipped span of its target.                          | `RangePlan.part` holds the part. The admission of local parts (section 4.2.7) and the new plan of a fallback use it.                                                                                                   |
| 27  | A new plan after a fallback can have a resume position. | The new plan of a fallback took the place of the visit when it had one remote visit. | It also needs no resume position. Else the walk of the host walks the new plan, as for a plan with more than one visit.                                                                                                |
| 28  | The walk made the spans of each local visit.            | The spans of a local call were made when the handler first read them.                | They stay lazy: the walk makes them only for a new plan after a cutover, or when the handler reads them.                                                                                                               |
| 29  | The client bundle went over its budget.                 | 136.2 kB, under 137 kB.                                                              | 137.3 kB: the entry of an interval across routingHashes, `knownHashPartitionEnd`, and the scan loop. The budget is 138 kB.                                                                                             |

### A.6 Defects found after milestone 5

Each defect has a fix. Where a test can reach the defect, a test fails without the fix (section 4.2.11).

| #   | Defect                                                                                                                                                                                                                                                         | Fix                                                                                                                         | Test                                                                                                              |
| --- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------- |
| 30  | A row that does not fit the remaining bytes stops a scan call and leaves the budget not exhausted. The client called again from the same position, up to the visit budget: about 99 extra calls in one page, with too high `rowsReturned` and partition meta. | `ScanItemsRpcResponse.budgetStopped` tells a budget stop from a plan-limit stop. The client ends the page at a budget stop. | `scan-items.test.ts`: a page that a byte budget stops is one call.                                                |
| 31  | The client cut each scan call at the end of its root, so each call entered at the root Durable Object, every scan of a root went through it, and each page went back through every router.                                                                     | The client cuts each call at the end of the cached leaf of its start. A stale cache moves the cut only.                     | `topology.test.ts`: a scan after a split makes no forward (14 forwards before the fix).                           |
| 32  | An interval from the last routingHash to the end of the table was planned as an interval across routingHashes. A promoted last routingHash failed an invariant.                                                                                                | `compositeIntervalOf` gives the interval of the last routingHash.                                                           | `operation-rules.test.ts`: a descending walk of the last routingHash.                                             |
| 33  | On its last retry, a forward did not forget the hint of the miss, so the next request repeated the miss.                                                                                                                                                       | The miss ladder runs before the retry check, as before milestone 1.                                                         | `promotion.test.ts`: a point read and a query with no retries, through a hint to a partition that does not exist. |
| 34  | A walk admitted one time, so a local part of a new plan outside the first plan was not admitted. A partition only gives rows away, so no request reaches it.                                                                                                   | Each new plan admits its local parts that no earlier admission covers.                                                      | None: no request reaches it.                                                                                      |
| 35  | A forward of a walk visit made the span of its request also when the forward succeeded.                                                                                                                                                                        | The routingHash comes from the planned part, and the span is made only for a new plan after a miss.                         | The fallback tests of `promotion.test.ts`.                                                                        |
| 36  | A descending walk across routingHashes was refused only on the owned path. An importing hash child sent it to its source, and the read-through planned it in ascending order, with no error. No operation of FokosDB walks across routingHashes in descending order, so no request reaches it. | `#spansOf` refuses it. Every path makes its spans there, so the first partition that gets the request refuses it. | `partition-do/scan-items.test.ts`: a descending scan on an importing child. |
