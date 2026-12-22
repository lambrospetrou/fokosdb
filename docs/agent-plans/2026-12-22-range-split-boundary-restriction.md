# RFC — `boundaryRestriction`: range splits that keep related sort keys together

**State:** Draft
**Date:** 2026-12-22
**Author:** Lambros
**Status:** M1 and M2 are built. M3 is not built.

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

A range split selects its boundaries by bytes only. It does not know that some sort keys belong together. For example,
an application stores an order and its lines under one hash key:

```text
order#7
order#7#line#1
order#7#line#2      <- a range split can put a boundary here
order#7#line#3
```

After such a split, the order is on two partitions:

- A transaction on the order and its lines loses the single-partition fast path. It needs a coordinator and two-phase
  commit.
- A query for the lines of the order visits two partitions.
- A custom operation runs on one partition, so it cannot read or write the complete order.

No operation merges partitions, so the cut is permanent.

### 1.2 Glossary

| Term   | Meaning in this document                                                                                    |
| ------ | ----------------------------------------------------------------------------------------------------------- |
| family | The items of one hash key whose sort keys belong together, as the table declares. It is not a column family |
| gap    | The position between two adjacent items of a slice, in `(hk, sk)` order. A boundary is always at a gap      |
| edge   | The gap before the first item of a family, or the gap after its last item                                   |
| share  | The target size of one child: the estimate of the slice in bytes, divided by `rangeSplitN`                  |
| target | The ideal position of a boundary. Target `i` is `i` shares from the start of the slice                      |

### 1.3 What the reader must know about the current system

- **When a hash key splits.** All items of a hash key are on one partition until the hash key is promoted to its own
  range tree. Only a partition of a range tree splits by sort key.
- **The planner.** `planBucketBoundaries` in `packages/fokosdb/src/shared/partition/split-planner.ts` selects the gap
  nearest each target. It reads the facts of each bucket (`K` to `2K` items, with `K` = 2,048), and scans only the
  buckets that hold a target. Section 4.2.9 of `docs/agent-plans/2026-10-31-item-size-facts-and-range-split.md`
  specifies it.
- **The policy.** `FokosDBPolicy` travels in each request. A partition stores it, and replaces it only when a request
  has a higher `policyVersion`. The sharding library gives it to the `computeRangeBoundaries` hook and does not read it.

## 2. Goals and requirements

### 2.1 In scope

- A table can declare its families with `rangeSplitConditions.boundaryRestriction`, with one kind: `delimiter`.
- When a boundary of a base-table partition is inside a family, the planner moves it to a near edge of the family. This
  applies to size splits and to admin splits.
- The partition logs a warning when a split cuts a family.
- A later release can add another kind, or a restriction for a GSI, with no change to the planner.

### 2.2 Out of scope

- **GSIs.** A GSI serves reads, and a query can read two partitions in parallel.
- **Materialization partitions.** No transaction and no user query runs on them.
- **Repair of existing cuts.** No operation merges partitions.
- **Relief for a hot family.** A family on one partition keeps its traffic on one Durable Object.

### 2.3 Requirements

- **R1.** The restriction must be best effort. It must not stop, delay, or start a split.
- **R2.** Each split must give `rangeSplitN - 1` boundaries that strictly increase, and each child must get an item.
- **R3.** A split must not cut a family whose estimate is at most half a share. With the defaults (500 MB, 4 children),
  that is about 62 MB. This applies when the bucket facts are exact and no item is larger than one share.
- **R4.** A table with no restriction must get the same boundaries, scan the same buckets, and send the same bytes as now.
  The planner can read a single item at the end of a bucket again, at most two for each target.
- **R5.** A partition must not fail when it receives a kind that it does not know.
- **R6.** A wrong restriction must only change the balance and the locality. It must not lose or hide data.
- **R7.** The sharding library must not change.

## 3. Milestones

1. **M1 — The planner.** `RangeBoundaryRestriction`, `keyFamilyOf`, the new step of `planBucketBoundaries`, the warning of
   `SplitPlanner`, the tests, and the benchmark of section 4.2.8 in local workerd. Production code gives no restriction to the planner yet, so the behavior does not change.
2. **M2 — The option.** The field of the policy, the validation, the hook of `FokosDBPartitionDO`, and the partition tests. After M2, a table can use the option.
3. **M3 — The surfaces.** The README and the options of the HTTP example.

## 4. Proposed solution

### 4.1 High-level overview

The table declares how to find the family of a sort key:

```ts
new FokosDB({
	// ...
	rangeSplitConditions: {
		maxSizeMb: 500,
		boundaryRestriction: { kind: "delimiter", delimiter: "#", depth: 2 },
	},
	policyVersion: 1,
});
```

With depth 2, the family of a sort key is the part before the second `#`. Thus `order#7`, `order#7#line#1`, and
`order#7#line#2` are the family `order#7`.

The planner finds each boundary as it does now. When the boundary is inside a family, the planner does one more step:

1. It finds the two edges of the family.
2. It moves the boundary to the nearer edge that is at most 25% of a share from the target.
3. When both edges are farther than that, it keeps the boundary. The split then cuts the family, as it does now, and the
   partition logs a warning.

```text
target                              ^
family A   |-----------|            :
family B                |-----------:-------|
family C                                     |-----------|
now                                 X                        cuts family B
with the restriction                        X                the nearer edge of family B
allowed move              [---------:---------]              25% of a share to each side
```

A move takes bytes from one child and gives them to its neighbour. The limit of 25% keeps the children balanced.

A family up to half a share is always kept whole, because its nearer edge is never farther than 25% of a share from the
target. A larger family is kept whole only when the target is near one of its edges:

| Size of the family | Position of the target | Distance to the edges | Result     |
| ------------------ | ---------------------- | --------------------- | ---------- |
| 40% of a share     | In the middle          | 20% and 20%           | Kept whole |
| 75% of a share     | Near the start         | 10% and 65%           | Kept whole |
| 75% of a share     | In the middle          | 37.5% and 37.5%       | Cut        |

An application must not use the restriction for correctness. A family can always be on more than one partition.

### 4.2 Technical details

#### 4.2.1 The option and the wire type

`packages/fokosdb/src/protocol/fokosdb/policy.ts` gets these types, and `fokosdb/client` exports them:

```ts
/** The families that a range split tries to keep on one partition. Each kind has its own fields. */
export type RangeBoundaryRestriction = {
	kind: "delimiter";
	/** The bytes that separate the parts of a sort key. A string is its UTF-8 bytes. */
	delimiter: string | Uint8Array;
	/** The family of a sort key is the part before delimiter number `depth`, counted from 1. */
	depth: number;
};

export type RangeSplitConditions = SplitConditions & { boundaryRestriction?: RangeBoundaryRestriction };
```

`rangeSplitConditions` of the policy and of the table options uses `RangeSplitConditions`. `hashSplitConditions` keeps
`SplitConditions`, because a hash split never separates the sort keys of one hash key. With no restriction, the field is
absent from the policy.

The default `{ maxSizeMb: 500 }` applies only when the table gives no `rangeSplitConditions`. A table that gives only
`boundaryRestriction` has no size limit, so its range partitions do not split by size.

`createTableConfig` throws `partition_context_options_invalid` when a check fails:

| Field       | Check                                                                                                               |
| ----------- | ------------------------------------------------------------------------------------------------------------------- |
| `kind`      | `"delimiter"`                                                                                                       |
| `delimiter` | A well-formed string or a `Uint8Array`, of 1 to 16 bytes. The policy travels in each request, so it must stay small |
| `depth`     | An integer from 1 to 255                                                                                            |

#### 4.2.2 The family of a sort key

A new module, `packages/fokosdb/src/shared/partition/key-family.ts`, converts a restriction to a function:

```ts
/** The interval `[start, end)` of the family of an item. */
export type KeyFamily = { start: FokosCompositeKey; end: FokosCompositeKey };
export type KeyFamilyOf = (item: FokosCompositeKey) => KeyFamily;

/** The function of a restriction, or undefined when it is absent, its kind is unknown, or it has no delimiter. */
export function keyFamilyOf(restriction: RangeBoundaryRestriction | undefined): KeyFamilyOf | undefined;
```

For the kind `delimiter`:

1. Search the delimiter in the bytes of the sort key, from left to right, with no overlap. In a binary sort key, start
   after the tag byte `0xFF` of `KeyCodec.encode`.
2. The family prefix `P` is the part of the sort key before match number `depth`. With fewer matches, `P` is the
   complete sort key.
3. The family is `[(hk, P), (hk, KeyCodec.successor(P + delimiter)))`. When each byte of `P + delimiter` is `0xFF`, it
   has no successor. The family then ends at the smallest key of the next hash key.

`P` does not hold the delimiter, so a parent item such as `order#7` is in the family of its children. `order#70` is not
in the family, because it sorts after each key that starts with `order#7#`.

`depth` counts delimiters, and not characters. For example, with `{ kind: "delimiter", delimiter: "#", depth: 1 }`:

| Sort key                       | Family prefix `P`                                                    |
| ------------------------------ | -------------------------------------------------------------------- |
| `t1`                           | `t1`: the sort key has no delimiter, so `P` is the complete sort key |
| `t1#`                          | `t1`                                                                 |
| `t1#meta`, `t1#src`, `t1#src2` | `t1`                                                                 |
| `t1#a#b`                       | `t1`: only the first delimiter counts                                |
| `t10`, `t10#meta`              | `t10`: another family                                                |

The parent can be `t1` or `t1#`. With `t1#`, a query with `begins_with: "t1#"` returns the parent and its children.

A family is a key interval, and not a name. Thus the planner finds each edge with a seek. With a name, it would have to
scan the items to find where the name changes.

**Limit.** `order#7!x` sorts between `order#7` and `order#7#line#1`, because `!` is a lower byte than `#`. The planner
handles such a key as a family of its own, so a boundary next to it can separate `order#7` from its children. Only the
locality changes. A delimiter with a low byte value prevents this.

#### 4.2.3 The planner step

`planBucketBoundaries` gets one optional argument, `familyOf?: KeyFamilyOf`. It does not know the kinds of a
restriction. For each target, the planner selects the gap `pick` as it does now. Then:

1. Calculate the family of the upper item of `pick`. When the lower item is below `family.start`, `pick` is between two
   families. Keep it.
2. For `family.start` and for `family.end`, find the gap below the first item at or above that key:
   1. Find the bucket of the key with a binary search over the bucket bounds.
   2. When the estimates of the bucket show that the edge is more than 25% of a share from the target, skip the edge.
      This reads no item.
   3. Otherwise scan the bucket through `gapsOf`, which reads each bucket at most one time, and find the gap with a
      binary search over the keys.
   4. Skip the edge when it has no gap (the start or the end of the slice), when it is more than 25% of a share from the
      target, or when it is not after the previous boundary.
3. Use the edge nearer to the target, or the lower edge when the distances are equal. When no edge remains, keep `pick`.

Each gap inside a family has the same two edges. Thus the nearer edge is the nearest gap between two families, and the
planner does not have to examine other families.

These properties hold:

- A boundary is always between two items that the planner read, for each result of `familyOf` (R2, R6).
- A later item of a family stays on the side of its family. The stored separator is a prefix of the upper item, and all
  but its last byte is a prefix of the lower item. When a separator is inside the interval of a family, both items are
  in that family, so the gap is not an edge. The limit of section 4.2.2 applies.
- The restriction does not change when a partition splits, because `evaluateSplit` and `canRepartition` do not read it
  (R1).

The planner has a repair step for a large item near the end of the slice. That step does not use families.

#### 4.2.4 The limit of 25%

Let `t` be the largest move, as a part of the share `S`. The limit is the constant `FAMILY_TOLERANCE = 0.25` in
`split-planner.ts`.

- **Each family up to `2t * S` is kept whole.** `pick` is the gap nearest the target, so when `pick` is inside a family,
  the target is between the edges of the family. The nearer edge is at most half the size of the family away.
- **A child is from `(1 - 2t) * S` to `(1 + 2t) * S`,** because each of its two boundaries can move by `t * S`.
- **`t` must be less than 0.5.** Two targets are one share apart. At 0.5, two boundaries can move to the same edge.

With 500 MB and 4 children, `S` is 125 MB:

| `t`      | Each family is kept whole up to | Size of a child | Largest to smallest |
| -------- | ------------------------------- | --------------- | ------------------- |
| **0.25** | 62 MB                           | 62 to 188 MB    | 3 to 1              |
| 0.375    | 94 MB                           | 31 to 219 MB    | 7 to 1              |
| 0.5      | 125 MB                          | 0 to 250 MB     | No limit            |

`0.375` is also correct. `0.25` was chosen because a larger value makes small partitions next to large ones, and the
large ones split again sooner. The limit is not an option. No stored data depends on it, so a later release can change
it.

The limit is relative to the share, so an admin split of a small partition protects only smaller families.

R3 excludes an item larger than one share. Such an item can hold more than one target, and the planner puts the later
boundaries at the next gaps after it, which can be inside a small family. The largest estimate of an item is about
3.5 MiB (`maxItemEstimate`), so this needs a share below that size.

#### 4.2.5 The warning for a cut family

A boundary cuts a family when its lower item is at or above the start of the family of its upper item.
`planBucketBoundaries` checks each final boundary, also those of the repair step, and returns the families that it cuts
together with the boundaries.

When a split cuts a family, `SplitPlanner.rangeBoundaries` logs one `console.warn` for the plan:

| Field                     | Value                                                                                      |
| ------------------------- | ------------------------------------------------------------------------------------------ |
| `message`                 | `<logName>: a range split cuts a key family, because no edge of the family is near enough` |
| `cutBoundaries`           | The number of boundaries inside a family                                                   |
| `families`                | The start of each cut family, at most 5, in the form of `KeyCodec.compositeForLog`         |
| The fields of `logParams` | As in the other warnings of the planner                                                    |

The warning tells an operator that a family is too large for the partition, or that `depth` is too small. The split
continues. With no restriction, the planner logs nothing.

#### 4.2.6 Where the restriction applies

- `FokosDBPartitionDO` reads the restriction from the policy of the hook input, and gives `keyFamilyOf(restriction)` to
  `SplitPlanner.rangeBoundaries`. This is the policy at the time when the split was queued.
- `gsiTableConfig` and `materializationTableConfig` remove the field from the policy. The client and the Durable Objects
  make these configurations with the same functions, so all senders of one shard group send the same policy.
- `FokosDBMaterializationDO` gives no `familyOf` to its planner.

**Unknown kinds.** For a kind that it does not know, `keyFamilyOf` returns undefined and logs a warning, and the split
has no restriction. It must not throw, because the split would then never finish. The first release that has the option
must have this rule. The same rule applies to an absent or empty delimiter. Then a later release can add a kind, and a rollback is safe.

**The protocol level does not change.** An older partition stores the field, ignores it, and makes valid boundaries with
less locality. Thus the field is a hint, as section 4.2.7 of `docs/agent-plans/2026-12-09-wire-protocol-version.md`
defines. The rule for unknown kinds makes each later kind a hint also.

#### 4.2.7 Extensions

This RFC builds none of these. Each one needs only a new kind or a new `KeyFamilyOf`, and no change to the planner.

- **Different depths.** A list of rules, for example depth 2 for `issue#` and depth 4 for `tenant#`. An application can
  already use a separate delimiter for the family. With the delimiter `/` and depth 1, `order#7/line#1` and
  `tenant#1#order#7/line#1` each have the correct family.
- **A custom function.** The policy has only the kind, because a function cannot travel in it. A method of the class
  that extends `FokosDBPartitionDO` gives the `KeyFamily` interval. A prefix length is not sufficient: the prefix
  `order#7` also matches `order#70`.
- **Keys with more than one attribute.** A library can escape each attribute and join them with `00 00` in one binary
  sort key, as `encodeGsiSortKey` does. With strings and byte arrays, the delimiter `Uint8Array.of(0, 0)` then works
  with this RFC, and `depth` counts the attributes. An encoding of numbers can hold `00 00`, so it needs its own kind.
- **GSIs.** The GSI gets its own option. The physical sort key of a GSI entry also holds the keys of the base item, so
  the function must find the family in the GSI sort key only.

#### 4.2.8 Performance

Item reads and writes do not change. The restriction adds a few tens of bytes to each request.

A target scans its own bucket and at most two more, one for each edge. The planner reads at most
`min(3 * (N - 1), buckets) * 2K + 4N` items. Now it reads at most `min(N - 1, buckets) * 2K + 2N`. When families are
smaller than a bucket, the edges are usually in the bucket of the target, and the planner reads no more items.

`packages/fokosdb/test/storage-bench/split-planner.workerd-bench.ts` measures the planner in local workerd, over a range
leaf with 300,000 small items in buckets of 2,048 items. A production run is not necessary, because the planner is
synchronous code over local SQLite.

| Families     | `N` | Time, now | With the restriction | Items read, now | With the restriction | Cuts, now  | With the restriction |
| ------------ | --- | --------- | -------------------- | --------------- | -------------------- | ---------- | -------------------- |
| 37 items     | 4   | 17 ms     | 14 ms                | 6,144           | 6,144                | 3 of 3     | 0                    |
| 37 items     | 255 | 796 ms    | 767 ms               | 299,008         | 299,008              | 247 of 254 | 0                    |
| 12,000 items | 4   | 17 ms     | 45 ms                | 6,144           | 18,432               | 3 of 3     | 0                    |
| 12,000 items | 255 | 804 ms    | 823 ms               | 299,008         | 300,000              | 250 of 254 | 240                  |

The times change by some milliseconds from run to run, so a small difference has no meaning. In the last row, a share is
about 1,180 items. A family of 12,000 items is then larger than 10 shares, so most cuts are necessary.

The time is about 2.7 µs for each item read. This gives an estimate of the largest time, when each edge is in a bucket
of its own and each bucket holds `2K` items:

| Case                                | Now         | Largest with the restriction |
| ----------------------------------- | ----------- | ---------------------------- |
| `N = 4`                             | about 33 ms | about 100 ms                 |
| `N = 255`, with 762 buckets or more | about 2.8 s | about 8.4 s                  |

A prototype in Node, with items in memory, `N = 4`, and `K = 2,048`, gave these results:

| Case                                | Boundaries that cut a family, now | With the restriction | Items read, now | With the restriction |
| ----------------------------------- | --------------------------------- | -------------------- | --------------- | -------------------- |
| 12,000 families of 1 to 60 children | 3 of 3                            | 0                    | 7,861           | 7,861                |
| 30 families of 12,000 children      | 2 of 3                            | 0                    | 10,525          | 22,989               |
| One family of 80% of the slice      | 3 of 3                            | 3                    | 10,780          | 10,780               |

With small random slices and 2 to 5 children, the cuts went from 9,633 to 1,966 of 10,415 boundaries. Each family that
was still cut was larger than half a share.

#### 4.2.9 Deployment and rollback

1. Deploy the release that has the option.
2. Set `boundaryRestriction` and increase `policyVersion`. A partition uses the restriction for each split that it
   queues after it stores the new policy.

To remove the restriction, remove the field and increase `policyVersion`. A rollback to an older release is safe. A
boundary does not depend on the restriction after the split, so existing boundaries stay valid in each case.

#### 4.2.10 Testing

**`keyFamilyOf`:**

- A parent and its children, `order#7` with `order#70`, and a sort key with fewer matches than `depth`.
- An empty sort key, a binary sort key, a delimiter of two bytes, and a family with no successor.
- An unknown kind and an empty delimiter give undefined and a warning.

**`planBucketBoundaries`, property tests:**

- With no `familyOf`, the boundaries and the scanned buckets do not change (R4).
- With random families and bucket layouts, the boundaries are equal to those of a reference rule that reads every item.
- R2 holds with wrong bucket facts, and with a `familyOf` that gives random intervals (R6).
- R3 holds, and the read rows stay in the limit of section 4.2.8.
- With no key byte below the delimiter: a new random item of a family is on the same side of an edge as the family, and
  the returned cut families are exactly the families with items on two sides of a boundary.

**Partitions:**

- After a size split and after an admin split, each small family is on one child.
- A split that cuts a family logs one warning. A split that cuts none, or that has no restriction, logs none.
- A policy with an unknown kind splits.
- The GSI and materialization configurations have no `boundaryRestriction`.
- `createTableConfig` refuses each invalid value. The wire fixtures of level 1 do not change.

## 5. Alternative options

### 5.1 Detect the families from the keys

For each boundary, the planner selects the gap in the allowed move whose two keys have the shortest common prefix. It
needs no option. It was not chosen, because it changes the boundaries of tables that have no families, and because it
gives wrong families when the parts of the keys have different lengths.

### 5.2 Always cut at the prefix

HBase cuts the split key at a delimiter or at a fixed length, and does not check the size of the group. It was not
chosen, because a family larger than a partition must still split.

### 5.3 A prefix length in place of a delimiter

It was not chosen, because it works only when all identifiers have the same length. A later kind can add it.

### 5.4 Fewer children when no edge is near enough

It was not chosen, because the plan step of the sharding library needs exactly `rangeSplitN` children (R7).

### 5.5 Search only the bucket of the target

A split then reads no more items. It was not chosen, because it misses a family that is larger than a bucket or that
crosses the end of the bucket. R3 is then not true.

## 6. Frequently asked questions

### Do other databases do this?

| System       | Behavior                                                                                                      |
| ------------ | ------------------------------------------------------------------------------------------------------------- |
| HBase        | A split restriction for each table: a prefix length or a delimiter. Only the first delimiter counts           |
| Spanner      | Interleaved child rows stay with the parent row while they are below the split size limit and have no hotspot |
| CockroachDB  | A split must not separate the column families of one SQL row. This is a correctness rule                      |
| DynamoDB     | A local secondary index stops each split of an item collection. Without one, a sort-key split is possible     |
| FoundationDB | A shard splits near its middle                                                                                |

This RFC takes the declaration from HBase and the best-effort rule from Spanner.

### What happens when a family grows?

It stays on one partition until that partition splits. At that split, the rule applies again with the new size.

### What happens when `depth` is wrong?

When it is too small, the families are large, and the planner cuts them and logs a warning. When it is too large, each
item is its own family, and the restriction has no effect.

## 7. References

- `docs/agent-plans/2026-08-23-single-partition-transaction-fast-path.md`
- `docs/agent-plans/2026-10-31-item-size-facts-and-range-split.md`
- `docs/agent-plans/2026-11-22-gsi-sort-key-total-order.md`
- `docs/agent-plans/2026-12-06-admin-repartition.md`
- `docs/agent-plans/2026-12-09-wire-protocol-version.md`
- `docs/agent-plans/2026-12-10-custom-partition-operations.md`
- [HBase `DelimitedKeyPrefixRegionSplitRestriction`](https://hbase.apache.org/2.5/devapidocs/org/apache/hadoop/hbase/regionserver/DelimitedKeyPrefixRegionSplitRestriction.html)
- [HBase `KeyPrefixRegionSplitRestriction`](https://hbase.apache.org/2.5/devapidocs/src-html/org/apache/hadoop/hbase/regionserver/KeyPrefixRegionSplitRestriction.html)
- [Spanner: Schemas overview](https://docs.cloud.google.com/spanner/docs/schema-and-data-model)
- [CockroachDB: a load-based split could divide a SQL row](https://github.com/cockroachdb/cockroach/pull/104563)
- [DynamoDB: burst and adaptive capacity](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/burst-adaptive-capacity.html)
- [FoundationDB: shard splits for sequential inserts](https://github.com/apple/foundationdb/issues/1322)
