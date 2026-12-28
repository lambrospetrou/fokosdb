# RFC — Black-box checks for the property-based suites

**State:** Under-review
**Date:** 2026-12-24
**Author:** Lambros Petrou
**Status:** M1 to M6 are built.

## Table of contents

- [1. Overview and context](#1-overview-and-context)
- [2. Goals and requirements](#2-goals-and-requirements)
- [3. Milestones](#3-milestones)
- [4. Proposed solution](#4-proposed-solution)
  - [4.1 High-level overview](#41-high-level-overview)
  - [4.2 Technical details](#42-technical-details)
- [5. Alternative options](#5-alternative-options)
- [6. Frequently asked questions](#6-frequently-asked-questions)
- [7. References](#7-references)

## 1. Overview and context

The property-based suites are in `packages/fokosdb/test/property-based/`. Each one sends random commands to a table.
Most of them compare the answers with a model in memory.

### 1.1 What the suites check today

| Suite | What it checks |
| --- | --- |
| `item-crud`, `updates` | Serial puts, deletes, and update transactions agree with the model. |
| `transactions`, `transactions-split` | Serial transactions, reads, and batches agree with the model. The second table splits by hash. |
| `transactions-concurrent` | 2 to 4 transactions run at the same time. The model predicts the disjoint ones. For the others, some order of the committed transactions must give the final state. A probe write to each touched key finds a lock. |
| `transactions-serial-faulty` | One prepare, commit, cancel, or single-shot call fails. The model, the lock probe, and a token replay agree. |
| `transactions-ordered` | Three write paths leave the same stored state in one Durable Object. |
| `query-items`, `query-items-split`, `query-items-active-split`, `scan-items` | Drained pages give each item one time, also while a range tree splits. |
| `ownership`, `partition-names` | Pure functions: one owner for each key, and the codec of the partition names. |
| `history` (M1 to M3) | Concurrent clients, with and without lost calls. Some order of the calls explains every answer. |
| `differential` (M5) | A table that gets repartitions gives the same answers as a table that does not. |
| `gsi-convergence` (M6) | At most 5 s after random writes, each GSI has exactly the entries that the items give. |
| The end-state check (M4) | When all work is done, no lock is left and each transaction is terminal. |

`selfCheck` of `fokosInspect` runs on each root partition after each command. At the end of a run it also runs on the
root coordinators and on the split targets. It checks the derived state of one Durable Object:

- In a partition, the size buckets agree with the items, and each lock has its transaction row.
- In a coordinator, the state of a transaction agrees with its times, its participants, and its answers.

### 1.2 What the suites miss

- No suite has a GSI on a table that splits, a push target, a `retry` row, or a fault on the way to a GSI.

## 2. Goals and requirements

### 2.1 In scope

1. A history checker: single-item operations are linearizable for each key, and transactions are strictly serializable.
2. A differential run: the same serial commands give the same answers on a table that splits and on one that does not.
3. End-state checks: when all work is done, no lock is left, each transaction is terminal, and each GSI agrees with the
   base table.

### 2.2 Requirements

1. Each check has at least one test that makes it fail.
2. The checks add no production hook. They read protocol state only through `fokosInspect`.
3. `pnpm test` grows by at most 1 minute.
4. The replay of a seed and a path continues to work.
5. The deterministic simulation (DST) can use the checks from its milestone M3.

### 2.3 Out of scope

- Concurrent histories on a table that splits. DST M6 controls the time of a split, and the suites do not.
- Push targets, retry rows, and faults on the way to a GSI. Milestone 2 of the GSI coverage plan has them.
- The rule that each due job has an armed alarm. Section 4.2.8 of the DST spec has it.

## 3. Milestones

Each milestone merges alone.

| # | Delivers | Depends on |
| --- | --- | --- |
| M1 (DONE) | The search of the history checker, as a pure module, with unit tests over written histories. | — |
| M2 (DONE) | `history.test.ts` with no faults. | M1 |
| M3 (DONE) | Faults in `history.test.ts`: lost requests and lost answers. | M2 |
| M4 (DONE) | The end-state check in the suites that write transactions. | — |
| M5 (DONE) | `differential.test.ts`. | — |
| M6 (DONE) | `gsi-convergence.test.ts`. | — |

In this document, M3, M5, and M6 with the prefix "DST" are milestones of the DST spec.

## 4. Proposed solution

### 4.1 High-level overview

| Check | Question | How it answers |
| --- | --- | --- |
| History | Is there an order of the calls that explains every answer? | It records the start, the end, and the answer of each concurrent call. A search then looks for the order. |
| Differential | Does a split change an answer? | It sends each command to two tables. Only one of them splits and promotes keys. |
| End state | Is work left over? | It waits for the background work. It then reads each partition and each coordinator. |
| GSI convergence | Does each GSI agree with the base table? | It reads both until they agree. |

```text
fast-check draw ──► clients ──► FokosDB ──► answers ──► pure checker ──► pass or fail
                                   │
                                   └──► end of the run ──► end-state check
```

The history check finds a wrong order. The differential check finds a wrong answer that no model must predict. The
end-state check and the GSI check find a state that no answer of a write shows.

### 4.2 Technical details

#### 4.2.1 The history checker

`history-checker.ts` has the search, and its top comment describes it. `history-harness.ts` has the clients and the
recorder. `history.test.ts` has the two properties: one with no faults, and one that loses requests and answers.

**Outcomes.** Section 4.2.6 of the DST spec gives the outcome of each answer. A failed condition is also a read of its
key. A cancelled transaction gives one such read for each condition, because each participant answers alone.

**Two searches.** Both use the same search:

- **Each key: linearizable.** All operations take part. A transaction gives its part for that key.
- **All keys of the run: strictly serializable.** The plain reads do not take part, because they give no snapshot of a
  transaction.

**Limits.** A search that reaches 1,000,000 states fails the run, and the message names the limit. In 18,000 simulated
runs with correct answers, the largest search had less than 66,000 states.

**Defects that the check misses.** A `transactGetItems` that does not compare its two reads, because no fault makes a
read slow. A single write that ignores the lock of a `check`. `tx-read-revisions.test.ts` and `partition-errors.test.ts`
find them.

#### 4.2.2 The differential run

`differential.test.ts` sends the same serial calls to two tables with the same options. The size caps are 500 MB, so no
table splits alone.

1. For a repartition, it calls `db.admin.repartition` on table B only. It does not wait for the end, so the next calls
   meet the import. The kinds are `hash_split`, `key_promotion`, and `range_split`.
2. It sends each call to both tables. When an answer applied nothing and can change on a retry, it sends the call again.
3. It compares the two answers, without the fields that can differ. Errors compare too.
4. At the end, it puts each key that has no item, because a range split waits until its partition has two items.
5. It waits until each repartition is complete. It then compares a drained `scanItems`, because a read goes to the
   source until the import is complete. It also checks the end state of table B (section 4.2.3).

The calls are the single-item operations, both batches, both transactions, `queryItems`, and `scanItems`. They use
conditions, `returnValues`, and `ttlAt`.

**The fields that can differ:**

| Field | Rule |
| --- | --- |
| `meta`, `partitionIndex` | Ignore. They name partitions and costs. |
| `transactionId`, `error_id` | Ignore. They are different for each call. |
| The message and the attributes of an error | Ignore. They can name a partition or a transaction. |
| `idempotencyToken` | Ignore. The single-partition path does not return a generated token. |
| `cursor`, and the end of each page | Compare the drained list. |
| `version` | Compare the difference between the tables. It must be constant until a delete of the item. On table B, the version of a key must not go down. |

Every other field must be equal, and also the order of `queryItems` and `scanItems`.

**Cost.** 8 runs of about 30 steps need about 8 s. A run that does not end in the time limit is a failure. A failure
can need about 100 s, because fast-check shrinks the program until the limit.

**Coverage.** The suite fails when a kind of repartition did not occur. Each program promotes one key near its start,
because a range split needs a promoted key.

**Defects that only this check finds.** A field that an import loses, for example `ttlAt`. A wrong old image or
condition on a range partition. A wrong transaction on a promoted key. An import that does not end.

**Limits.** The check does not find a defect that is the same on both tables, so the model suites stay. The items are
few and small, so an import has one page. The calls are serial, so a partition has a lock during a split only by
chance.

#### 4.2.3 The end state of the protocol

`expectEndState(db)` in `harness.ts` reads each partition, also in the promoted range trees, and each coordinator with
`fokosInspect`. It repeats until no partition has a lock, each transaction is `COMMITTED` or `CANCELLED`, and
`selfCheck` has no violation. A router must also delete its copies of the locks and the transactions that it moved. The
check fails after 40 s, because two recovery attempts of one transaction can be 30 s apart.

The differential suite calls it in each run, because each run has its own tables. Each other suite that writes
transactions calls it one time, after the last run of a property. A wrong state stays in the table, so one call finds
what each run left. The report names the object and the transaction, and it has the command that runs the seed again. It
does not name the run. The two suites that split a range tree also call it.

**Defects that we still miss.** A split that loses or keeps a lock that it moves. No suite holds a lock on a partition
on purpose while the partition splits.

#### 4.2.4 The end state of the GSIs

`gsi-convergence.test.ts` sends random writes to a table with the two GSIs of `GsiMaterializationDO`. The writes come
in rounds, and the check runs after each round. In a round, the writes do not wait for the GSIs. A write of a later
round changes or deletes an entry that a GSI already has. The check uses only the public API:

1. Drain `db.scanItems`. Calculate the expected entries of each GSI with a function in the test. An item has no entry
   when a key attribute of the GSI is missing, `null`, empty, or not a string.
2. Drain `db.gsi(name).scanItems`. Compare the key, the base key, the data, and `ttlAt`. Ignore `version`, which belongs
   to the entry.
3. Repeat steps 1 and 2 until the two sets are equal. After 5 s, fail with the missing entries and the extra entries.

The function does not import `gsi-target.ts`, because a defect there then changes both sides.

**Cost.** 8 runs need about 4 s. A failure of these 8 runs needs about 1 minute, because fast-check shrinks the program
until the time limit.

**Defects that this check finds.** A GSI entry that is missing, old, or extra after random writes.

**Limits.** The suite has the first part of the oracle of Milestone 2 of the GSI coverage plan. It does not drive the
work until none is due, but reads again for at most 5 s. The writes are serial, so a unit test must check a race of some
writes with one export.

#### 4.2.5 The defect tests

Each check has tests that make a defect and expect the check to fail. They need no new class:

- The history check gets a write that the recorder does not see.
- The end-state check gets a lost cancel and a wrong row in a table.
- The differential check gets a wrong row in table B.
- The GSI check gets an item that changes or goes away with no export.

#### 4.2.6 Seed replay

`fast-check` draws each client program, each fault, and each repartition. The checkers draw nothing. The new suites draw
arrays, so `FOKOS_PROPERTY_SEED` and `FOKOS_PROPERTY_PATH` are sufficient. The README of the suites says how to replay a
failure of the history check.

#### 4.2.7 The budget

M5 adds about 8 s of file time to `vitest run`, and M6 adds about 4 s.

#### 4.2.8 Use in the DST

The search is a pure module. It imports nothing from `cloudflare:`, `vitest`, or `fast-check`. The functions of sections
4.2.2 and 4.2.4 are in their suites, and a milestone that uses one moves it to a module.

| DST milestone | What it uses |
| --- | --- |
| DST M3 | The search, with the step numbers of the simulator as the start and the end. The rules of section 4.2.3, in the heal phase. |
| DST M5 | The function of section 4.2.4. |
| DST M6 | The compare function of section 4.2.2. |

TODO: DST M3 measures the cost of the search on a history of more than 48 operations.

## 5. Alternative options

- **Elle, for the history check.** It needs a JVM and a workload of list appends. The versions and the unique values
  already keep the search small.
- **Small size caps, for the differential run.** A split then needs much more data. It also starts at a time that the
  seed does not set. `db.admin.repartition` makes the split a part of the draw.

## 6. Frequently asked questions

**Does a check find a read of a cancelled write?** Yes. A cancelled write is not in the order of the search, and its
value is unique. A read of that value has no explanation, so the check of that key fails.

**Why does the end-state check not replace the lock probe?** The probe shows that a client can write to the key soon
after the transaction. The end-state check waits up to 40 s.

## 7. References

References:

- `docs/agent-plans/2026-11-16-protocol-aware-deterministic-simulation-testing.md`, sections 4.2.5 to 4.2.9
- `docs/ideas/2026-09-26-testing-approaches.md`, sections 5.2, 5.4, and 5.10
- `docs/ideas/2026-10-26-gsi-and-push-target-test-coverage.md`, section 4.2.3
- `packages/fokosdb/test/property-based/README.md`
- [Wing and Gong, Testing and Verifying Concurrent Objects](https://doi.org/10.1006/jpdc.1993.1015)
