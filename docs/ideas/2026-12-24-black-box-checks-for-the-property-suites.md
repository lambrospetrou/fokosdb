# RFC — Black-box checks for the property-based suites

**State:** Under-review
**Date:** 2026-12-24
**Author:** Lambros Petrou
**Status:** M1 to M4 are built. M5 and M6 are not built. A prototype outside the repository gave the measurements of
Appendix A.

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
- [Appendix A. Measurements](#appendix-a-measurements)

## 1. Overview and context

The property-based suites are in `packages/fokosdb/test/property-based/`. Each one sends random commands to a table, and
compares the answers with a model in memory.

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

`selfCheck` of `fokosInspect` runs on each root partition after each command. At the end of a run it also runs on the
root coordinators and on the split targets. It checks the derived state of one Durable Object:

- In a partition, the size buckets agree with the items, and each lock has its transaction row.
- In a coordinator, the state of a transaction agrees with its times, its participants, and its answers.

### 1.2 What the suites miss

- No read, single-item write, or batch overlaps a transaction.
- The concurrent check uses the final state only. It does not use the answers of the reads, or the real-time order.
- No suite compares a table that splits with one that does not. No transaction touches a promoted key.
- No suite uses `updateItem`, `returnValues`, or a GSI, and no suite that uses the client writes a `ttlAt`.
- No suite checks that each transaction becomes terminal, and no suite runs `selfCheck` on a promoted range tree.

The prototype put four defects of these kinds in a test partition, one at a time. The suites of today reported none of
them as a wrong result (Appendix A).

## 2. Goals and requirements

### 2.1 In scope

1. A history checker: single-item operations are linearizable for each key, and transactions are strictly serializable.
2. A differential run: the same serial commands give the same answers on a table that splits and on one that does not.
3. End-state checks: when all work is done, no lock is left, each transaction is terminal, and each GSI agrees with the
   base table.

### 2.2 Requirements

1. Each check has at least one seeded defect in a test-only subclass, and a test that finds it.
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
| M2 (DONE) | `history.test.ts` with no faults, and the seeded defects `joined-read` and `dirty-read`. | M1 |
| M3 (DONE) | Faults in `history.test.ts`: lost requests and lost answers. | M2 |
| M4 (DONE) | The end-state check in the suites that write transactions, and the seeded defect `lost-cancel`. | — |
| M5 | `differential.test.ts`, and the seeded defect `ttl-loss`. | — |
| M6 | `gsi-convergence.test.ts`, and the seeded defect `gsi-delete-loss`. | — |

The first of M2, M4, M5, and M6 to merge also adds the class of section 4.2.5. In this document, M3, M5, and M6 with the
prefix "DST" are milestones of the DST spec.

## 4. Proposed solution

### 4.1 High-level overview

| Check | Question | How it answers |
| --- | --- | --- |
| History | Is there an order of the calls that explains every answer? | It records the start, the end, and the answer of each concurrent call. A search then looks for the order. |
| Differential | Does a split change an answer? | It sends each command to two tables. Only one of them splits and promotes keys. |
| End state | Is work left over? | It waits for the background work. It then reads each partition and each coordinator, and it compares each GSI with the base table. |

```text
fast-check draw ──► clients ──► FokosDB ──► answers ──► pure checker ──► pass or fail
                                   │
                                   └──► end of the run ──► end-state check
```

The history check finds a wrong order. The differential check finds a wrong answer that no model must predict. The
end-state check finds a state that no answer shows.

### 4.2 Technical details

#### 4.2.1 The history checker

**Record.** A wrapper of `FokosDB` takes a number from one counter when a call starts, and again when it ends. Operation
A comes before operation B when A ended before B started. Calls with one idempotency token are one operation, from the
first start to the first definite answer. A refusal of a replay is not definite, because the first call can still apply.
A transaction with an open outcome and a token is replayed one time. Each write stores a unique value.

Each run ends with two `transactGetItems` of all its keys. A transaction with a pending commit locks its keys until the
commit applies, and the first read succeeds only when it finds no such lock. Thus each pending commit applied before the
first read ended, and the second read must see it.

**Outcomes.** Section 4.2.6 of the DST spec gives the outcome of each answer. A failed condition is also a read of its
key. A cancelled transaction gives one such read for each failed condition, because each participant answers alone.

**Search.** The checker is the Wing-Gong search with a memo:

1. The state is the model of `harness.ts`: the data and the version of each key.
2. A candidate is an operation that started before the earliest end of the operations that remain and must apply.
3. The search applies a candidate to the state. The candidate fails when its recorded answer does not agree.
4. A read that agrees and does not change the state goes first, with no other branch. A read that gives the exact
   version of a new item changes the state, so it gets no preference.
5. The memo holds each pair of applied operations and state, so the search visits a pair one time.
6. The history passes when no operation that must apply remains. An operation with an unknown outcome can stay out.

**Two passes.** Both passes use the same search:

- **Each key: linearizable.** All operations take part. A transaction gives its part for that key.
- **All keys of the run: strictly serializable.** `transactWriteItems`, `transactGetItems`, and the writes of one item
  take part. Plain reads do not, because they give no snapshot of a transaction. But a value in a plain read shows that
  its write applied before the read ended. When only one operation wrote that value, the end of the read is also the
  latest end of that operation.

**Cost.** On simulated correct histories of 48 operations with 4 unknown outcomes, the median search needs about 3 ms,
and 95% need less than 25 ms. Many transactions and unknown outcomes make the search slow, so a run loses at most 4
writes that no token can replay. A search that goes above 1,000,000 states fails the run after some seconds, and the
message names the limit.

**Suite.** `history.test.ts` runs 6 clients with 8 operations each, on 4 keys. The table does not split. One property
has no faults. The other loses requests and answers of the writes through the controls of `ControlledPartitionDO`, the
commit calls included. It loses calls to the coordinator through the control of `ControlledTransactionCoordinatorDO`, so
that a token replays a transaction with an open outcome.

A lost commit call makes the time longer between the commits of two participants. A `transactGetItems` that returns a
part of a transaction needs that time. With the defect `dirty-read`, the check failed in 36 of 200 runs with lost calls,
and in 0 of 240 runs with no faults.

**Defects that we miss today.** A stale read under load. A lost update between two concurrent writes. A
`transactGetItems` that returns a part of a transaction. An answer that arrives before its effect.

#### 4.2.2 The differential run

**Algorithm.** One draw gives a serial list of commands and repartitions, for two tables with the same options. The size
caps are 500 MB, so no table splits alone.

1. For a repartition, call `db.admin.repartition` on table B only. Do not wait for its end, so that the next commands
   meet the import. The kinds are `hash_split`, `key_promotion`, and `range_split`.
2. For a command, send it to table A and then to table B. When an answer applied nothing and can change on a retry, send
   the command again.
3. Compare the two answers, without the fields that can differ. Errors compare too.
4. At the end, compare a drained `scanItems`.

The commands are the single-item operations, both batches, both transactions, and a drained `queryItems`. They use
conditions, `returnValues`, and `ttlAt`.

**The fields that can differ:**

| Field | Rule |
| --- | --- |
| `meta`, `partitionIndex` | Ignore. They name partitions and costs. |
| `transactionId`, `error_id`, the error message | Ignore. They are different for each call. |
| `idempotencyToken` | Ignore. The single-partition path does not return a generated token. |
| `cursor`, and the end of each page | Compare the drained list. |
| `version` | Compare the difference between the tables. It must be constant from the create of an item to its delete. |
| `itemOmitted` | Keep the payloads small, so that no answer omits an item. |
| `partition_migrating`, a lock conflict, `timestamp_conflict`, `clock_skew`, `read_conflict` | Send the command again. |

Every other field must be equal, and also the order of `queryItems` and `scanItems`.

**Cost.** 10 runs of 30 entries need about 8 s.

**Suite.** `differential.test.ts`. The suite asserts that each kind of repartition occurred. The generator draws a range
split more frequently after a promotion, because a range split needs a promoted key.

**Defects that we miss today.** A field that an import loses, for example `ttlAt`. A wrong old image or condition on a
range partition. A wrong transaction on a promoted key. The check does not find a defect that is the same on both
tables, so the model suites stay.

#### 4.2.3 The end state of the protocol

**Algorithm.** `FokosShardingClient.walk()` yields each partition, also in the promoted range trees, and each
coordinator. The helper `expectEndState(db)` reads each one with `fokosInspect`, and repeats until these rules hold:

1. A partition with the role `owner` has no lock.
2. Each transaction of a coordinator with the role `owner` is `COMMITTED` or `CANCELLED`.
3. `selfCheck` has no violation.
4. No import is in progress. Until the import ends, a lock or a transaction can be only in the source, which is a router.

A router can keep copies of locks and transactions until its cleanup, so rules 1 and 2 skip it. The helper fails after
40 s, with each broken rule and the name of its Durable Object. Two recovery attempts of one transaction can be 30 s
apart.

**Cost.** One check of a table that does not split needs about 25 ms, and one of a split table needs about 0.25 s.

**Suites.** Each suite that writes transactions. A suite with a table that does not split runs the check at the end of
each run, because a recovery waits for half the age of its transaction. A suite that shares a split table runs it one
time at the end of each property.

The two suites that split a range tree, `query-items-split.test.ts` and `query-items-active-split.test.ts`, write no
transactions. They also run the check, because no suite with transactions promotes a key.

After a failure, the wrong state stays in the table, so the later runs on that table do nothing. Thus `fast-check`
reports the input that failed and not a smaller one. A check at the end of a property has no seed in its report.

**Defects that we miss today.** A transaction that never becomes terminal. A lock on a key that no probe touches. A
wrong size bucket in a promoted range tree.

**Defects that we still miss.** A split that loses or keeps a lock that it moves. No suite holds a lock on a partition
while the partition splits.

#### 4.2.4 The end state of the GSIs

**Algorithm.** The check uses only the public API:

1. Drain `db.scanItems`. Calculate the expected entries of each GSI with a function in the test. An item has no entry
   when a key attribute of the GSI is missing, `null`, empty, or not a string.
2. Drain `db.gsi(name).scanItems`. Compare the key, the base key, the data, and `ttlAt`. Ignore `version`, which belongs
   to the entry.
3. Repeat step 2 until the two sets are equal. After 3 s, fail with the missing entries and the extra entries.

The function must not import `gsi-target.ts`, because a defect there then changes both sides.

**Cost.** 8 runs of 25 commands need about 4 s.

**Suite.** `gsi-convergence.test.ts`, with the two GSIs of `GsiMaterializationDO`. It is the first part of Milestone 2
of the GSI coverage plan.

**Defects that we miss today.** A GSI entry that is missing, old, or extra after random writes.

#### 4.2.5 The seeded defects

`SeededDefectPartitionDO` extends `ControlledPartitionDO`, in its own file and with one binding. The table name selects
one defect, for example `defect-ttl-loss.<uuid>`. The name of each partition contains the table name. Thus the children
of a split, the range trees, and the GSI partitions have the same defect, with no setup call.

| Defect | What the partition does | Found by |
| --- | --- | --- |
| `joined-read` | `apiGetItem` holds its answer until a second caller reads the same key. It gives both callers that answer. | History, each key |
| `dirty-read` | `txReadForTransaction` clears `hasPendingWrite`. | History, all keys |
| `ttl-loss` | `fokosRpc` clears the TTL of each item in a `migrationPull` page. | Differential |
| `lost-cancel` | `txCancel` does its work, and then always answers an error. The transaction stays `CANCELLING`. | End state of the protocol |
| `gsi-delete-loss` | `gsiWriteEntries` acknowledges a delete, and does not do it. | End state of the GSIs |

Each defect has one test that expects the check to fail. The same test on a table with no defect must pass.

The two history tests send a fixed sequence of calls, so they do not depend on the timing. For `joined-read`, a write
completes between the start of the first read and the start of the second. For `dirty-read`, the commit call to one
participant fails until `transactGetItems` answers. The end-state tests use a deadline of 0.5 s, because each find waits
for the full deadline.

#### 4.2.6 Seed replay

`fast-check` draws each client program, each fault, and each repartition. The checkers draw nothing. The new suites draw
arrays, so `FOKOS_PROPERTY_SEED` and `FOKOS_PROPERTY_PATH` are sufficient, and `replay-setup.ts` does not change.

A seed does not set the timing. Thus a failure of the history check also prints the history as JSON. The pure checker
gives the same result for that JSON each time. The property does not shrink, because a smaller input has a different
timing.

#### 4.2.7 The budget

`vitest run` needs 184 s today, on 4 CPUs.

| Part | File time that it adds (estimate) |
| --- | --- |
| History: 30 runs with no faults, 15 runs with faults, 2 seeded defects | 11 s |
| Differential: 10 runs, 1 seeded defect | 10 s |
| End state of the protocol, 1 seeded defect | 10 s |
| End state of the GSIs: 8 runs, 1 seeded defect | 8 s |
| **Total** | **39 s** |

The total is below 1 minute, also when no two files run at the same time.

#### 4.2.8 Use in the DST

The search, the rules of section 4.2.3, and the function of section 4.2.4 are pure modules. They import nothing from
`cloudflare:`, `vitest`, or `fast-check`.

| DST milestone | What it uses |
| --- | --- |
| DST M3 | The search, with the step numbers of the simulator as the start and the end. The rules of section 4.2.3, in the heal phase. |
| DST M5 | The function of section 4.2.4. |
| DST M6 | The compare function of section 4.2.2. |

TODO: DST M3 measures the cost of the search on a history of more than 48 operations.

## 5. Alternative options

- **Elle, for the history check.** It needs a JVM and a workload of list appends. The versions and the unique values
  already keep the search small.
- **Small size caps, for the differential run.** A split then needs about 4 MB of data, and it starts at a time that the
  seed does not set. `db.admin.repartition` makes the split a part of the draw.
- **One class for each seeded defect.** It needs five bindings.
- **Seeded defects as a mode of `ControlledPartitionDO`.** It needs no new binding, but it puts defects in a class that
  other suites use.

## 6. Frequently asked questions

**Why do plain reads stay out of the check across keys?** `getItem` does not look at the locks. While a commit reaches
its participants, a client can read the new value of one key and the old value of another key. Both values are
committed. Section 4.2.6 of the DST spec permits this.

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

## Appendix A. Measurements

The prototype ran in a container with 4 CPUs. Up to 4 test processes ran at the same time. It did not test `updateItem`
or `batchWriteItems` in the history check.

**Cost:**

| Check | Input | Result |
| --- | --- | --- |
| History | 30 runs, no faults | 4.6 to 5.8 s, of which the search needed 16 to 39 ms |
| History | 90 runs with lost calls, 417 unknown outcomes | At most 11,266 states in one run |
| Search only | 48 operations, 4 unknown outcomes | At most 9,924 states and 69 ms |
| Search only | 48 operations, 12 unknown outcomes | Some searches went above 200,000 states and 2 s |
| Differential | 15 runs of 30 entries | 9 to 12 s |
| End state of the protocol | 40 runs of `transactions-serial-faulty` | 1.2 s in total |
| End state of the GSIs | 8 runs of 25 commands | 4.2 s, of which 0.3 s was the wait |

In the differential runs, 81 of 115 keys had a different `version` on the two tables. The difference never changed
during the life of an item. 30 runs queued 33 hash splits, 28 promotions, and 9 range splits.

**Seeded defects:**

| Defect | Found | Suites of today with the same defect |
| --- | --- | --- |
| `joined-read` | Fixed sequence: 10 of 10. Random runs: 33 of 180, with each read held for 10 ms. | `item-crud`, `updates`, and `transactions-concurrent` passed. |
| `dirty-read` | Fixed sequence: 10 of 10. Random runs: 0 of 60 with no faults, and 2 of 60 with lost calls. | `transactions-concurrent` and `transactions-split` passed. |
| `ttl-loss` | In the first run | `transactions-split`, `query-items-split`, and `query-items-active-split` passed. |
| `lost-cancel` | In the first run | `transactions-serial-faulty` passed. One property of `transactions-concurrent` went above its time limit, because each cancel used its full budget of 5 s. |
| `gsi-delete-loss` | Within 8 runs | No suite has a GSI. |

The two fixed sequences also passed 10 of 10 times with no defect. With no seeded defect, 210 history runs, 75
differential runs, 40 end-state runs, and 8 GSI runs passed.
