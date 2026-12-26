# RFC — `exclusiveStartKey` for each query of `queryItems`

**State:** Under-review
**Date:** 2026-12-26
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

## 1. Overview and context

### 1.1 The problem

`scanItems` can start after a key that the caller gives in `exclusiveStartKey`. `queryItems` cannot. Its caller must
write the start position as a `sortKeyCondition`.

That works for a base table, because a sort key names one item of a hash key. It does not work for a GSI. Entries of a
GSI can have the same GSI keys, and a sort-key condition cannot start between them:

```text
hashKey  sortKey  baseHashKey
OPEN     t1       o1
OPEN     t2       o2      <- "start after this entry" has no sort-key condition
OPEN     t2       o3
OPEN     t3       o4
```

### 1.2 What the reader must know about the current system

- **The request.** `QueryItemsOptions` holds a list, `queries`. Each query has a `hashKey`, an optional
  `sortKeyCondition`, and an optional `scanIndexForward`. Two queries can have the same hash key.
- **The page.** `queryItemsSteps` (`packages/fokosdb/src/shared/item-api.ts`) turns each condition into an `SkInterval`,
  and yields one partition call for each query. The client and the local API of a custom operation share it.
- **The cursor.** A `cursor` holds a position in one query, and a fingerprint of the intervals and the directions of all
  the queries.
- **The GSI sort key.** `gsiItemSortKey` stores a GSI entry under `(sortKey, baseHashKey, baseSortKey)`.

## 2. Goals and requirements

### 2.1 In scope

- Each query of `db.queryItems` and `db.gsi(indexName).queryItems` can start strictly after a key.
- A GSI query can start between two entries with the same GSI keys, in each direction.
- `opCtx.local.queryItems` of a custom operation takes the start key of a table query.

### 2.2 Out of scope

- **`lastEvaluatedKey`.** A page still returns a `cursor`. A page can stop at a partition boundary, which no key names.
- **Base keys in expressions.** A projection cannot name `baseHashKey` or `baseSortKey`.
- **A change of `scanItems`.** It accepts the same start keys as before.

### 2.3 Requirements

- **R1.** A query must never return an item outside its `sortKeyCondition`, whatever its start key is.
- **R2.** A request with no start key must return the same items, and a cursor from an earlier release must stay valid.
- **R3.** The wire format must not change.
- **R4.** The client must refuse a start key that is not valid before any partition call.

## 3. Milestones

1. The option for tables and GSIs, its checks, and the tests.
2. The field in the request schema of `examples/http-api`.

## 4. Proposed solution

### 4.1 High-level overview

```ts
await db.queryItems({
	queries: [{ hashKey: "user#1", sortKeyCondition: { op: "begins_with", prefix: "order#" }, exclusiveStartKey: { sortKey: "order#7" } }],
});

await db.gsi("byStatus").queryItems({
	queries: [{ hashKey: "OPEN", exclusiveStartKey: { sortKey: "t2", baseHashKey: "o2" } }],
});
```

The start key is one more bound of its query. An ascending query reads the keys above it, and a descending query reads
the keys below it. The client narrows the interval of the query with this bound, and sends the narrow interval to the
partition. A partition does not know that the request had a start key.

For the entries of section 1.1, a start key at `(t2, o2)` gives `o3` and `o4` in ascending order, and `o1` in descending
order.

### 4.2 Technical details

#### 4.2.1 The API

```ts
// QueryItemsOptions["queries"][number]
exclusiveStartKey?: { sortKey?: SortKey };

// GsiQueryItemsOptions["queries"][number]
exclusiveStartKey?: { sortKey?: SortKey; baseHashKey: HashKey; baseSortKey?: SortKey };
```

- The hash key of the start key is the `hashKey` of the query. A returned item is a valid start key, so the start key can
  also hold this hash key. The client refuses another hash key.
- The key can name an item that does not exist.
- An absent `sortKey` is the key of the item with no sort key. That item sorts before every other item of its hash key.
- An absent `baseSortKey` is the key of a base item with no sort key. The client cannot find out that a caller forgot it.
  The caller must copy each key field of the returned entry.
- The next page takes the same `queries`, with their start keys, and the `cursor`.

#### 4.2.2 The interval

`skIntervalAfter` (`packages/fokosdb/src/shared/query/sort-key-interval.ts`) replaces one bound of the interval:

| Direction | Bound that the start key replaces |
| --- | --- |
| ascending | `lower`, exclusive |
| descending | `upper`, exclusive |

The start key is inside the interval (section 4.2.3), so the new interval is a part of the old one. This holds R1.

The fingerprint of the cursor covers the narrow intervals, so it covers the start keys. A request with no start key has
the same fingerprint as before, which holds R2.

**The start key must not become the `cursor` of the partition call.** The cursor of a call replaces the near bound of the
interval in the SQL of the leaf. Also, a start key of a later query must apply on the page that reaches that query.

**Empty intervals.** A start key at the far bound leaves no key. The page skips a query with an empty interval and calls
no partition for it. `isEmptySkInterval` is the only check for this, for a condition and for a start key. It compares the
two bounds in half-open form, so it also finds an interval such as `(0x01, 0x01 0x00)`, whose two bounds are different and
which holds no key. A partition fails with `invariant_failed` for such an interval. Before this change, a `range`
condition with these bounds had this failure. Its fingerprint changes, which is the one exception to R2.

#### 4.2.3 Validation

| Case | Code |
| --- | --- |
| A key part breaks a rule of an item key | the code of the item key, for example `sort_key_empty` |
| The start key is not an object, or its `hashKey` is not the `hashKey` of the query | `query_start_key_invalid` |
| A GSI start key has no `baseHashKey` | `query_start_key_invalid` |
| A table start key has `baseHashKey` or `baseSortKey` | `query_start_key_invalid` |
| The start key is outside the `sortKeyCondition` | `query_start_key_outside_query` |

- A start key that is equal to a bound is accepted, also when the bound is exclusive.
- On a GSI, a bound is before or after all the entries with its sort key. So with `gt: "t2"`, a start key at an entry of
  `t2` is outside the condition.
- When no key can match the condition, for example `between` with `lower` above `upper`, each start key is outside.

**`baseHashKey` is mandatory on a GSI query.** Without it, the position is before all the entries with the GSI keys. An
ascending query then returns all of them, and a descending query skips all of them. A `sortKeyCondition` already gives
both results: `gte` and `lte` include these entries, and `gt` and `lt` exclude them. `scanItems` accepts a GSI start key
without base keys, because a scan has only the ascending direction.

`encodeStartKey` in `packages/fokosdb/src/shared/item-api.ts` checks and encodes the start keys of a scan and of a query.

#### 4.2.4 Compatibility

- The option is new and optional. The RPC request already carries an interval, so R3 holds.
- `db.gsi(indexName).queryItems` takes `GsiQueryItemsOptions`. A variable of the type `QueryItemsOptions` does not have
  this type, because its start key can have no `baseHashKey`. Such code needs a change of the type.

#### 4.2.5 Performance

A start key costs one key encoding in the client. The interval that routes the call is narrow, so a query of a promoted
hash key visits no partition before the start key.

#### 4.2.6 Testing

- The property suites of `queryItems` add start keys to their queries, on one partition, on a settled range tree, and on
  a range tree that splits. The model filters the items by itself.
- `gsi-query.test.ts` starts between entries with the same GSI sort key, in each direction.
- `db.test.ts` covers more than one query with start keys, the pages after a start key, empty intervals, and each code.

## 5. Alternative options

- **One start key for the request, with the index of its query.** Rejected: it needs the index, and a rule for a request
  that also has a `cursor`. A key in the query needs neither.
- **Keys in place of the cursor.** `docs/ideas/2026-11-21-query-items-key-pagination.md` describes it. Rejected: a page
  that stops at a partition boundary must then compute a key, and the partition must send the reason of the stop.
- **Accept a start key outside the condition, and ignore it or return no item.** Rejected: the key is most likely from
  another query, and an error shows the defect.
- **Base keys in projections.** Rejected: it changes the wire format, and a `cursor` continues a page of projected
  entries.

## 6. Frequently asked questions

**How does a caller continue after a projected GSI entry?**
With the `cursor` of the page. A projected entry has no base keys, so a caller cannot make a start key from it. A caller
that needs a start key sends no projection.

**Is a start key correct when the entry changes?**
Yes. The start key is a position in the key order, and the entry does not need to exist. When the GSI sort key of a base
item changes between two reads, its entry moves. The second read can then return the item again, or not at all. A cursor
has the same property.

## 7. References

- `AGENTS.md`
- `docs/agent-plans/2026-11-20-scan-items.md`
- `docs/agent-plans/2026-11-22-gsi-sort-key-total-order.md`
- `docs/ideas/2026-11-21-query-items-key-pagination.md`
- `docs/ideas/2026-11-24-public-api-and-wire-protocol-audit.md`
