# RFC — Write turn: one event for the concurrent single-item writes of a partition

**State:** Draft
**Date:** 2026-12-21
**Author:** Lambros
**Status:** Not built. A prototype is in the benchmark code (see section 7).

## Table of contents

1. [Overview and context](#1-overview-and-context)
2. [Goals and requirements](#2-goals-and-requirements)
3. [Milestones](#3-milestones)
4. [Proposed solution](#4-proposed-solution)
5. [Measurements](#5-measurements)
6. [Frequently asked questions](#6-frequently-asked-questions)
7. [References](#7-references)

## 1. Overview and context

A partition Durable Object serves each `putItem`, `updateItem`, and `deleteItem` as its own RPC. Each write runs
its local handler, and the Durable Object then commits the write to durable storage. The output gate holds the
response until the commit is durable. A commit takes about 10 to 35 ms in production (section 5.4).

The Durable Object puts all the writes that run without an `await` between them into one implicit transaction.
Today each RPC is its own event, so each write is its own implicit transaction. One partition stops at about 1,100
to 1,600 acknowledged writes per second in production, and the latency goes up with each extra writer (sections 5.1
and 5.2).

The commit latency does not set this limit. At 1,100 writes per second and a commit of about 15 ms, about 16 writes
are in flight for each durable confirmation, so the storage already confirms the writes of many events together.
The local runtime does not replicate a commit, and it stops at about the same rate, 1,100 to 1,300 writes per
second (section 5.3). The limit is the cost of one event for each write in the partition.

A client cannot batch the writes of different requests, because a Worker request cannot share its I/O context with
another request. The batch must form inside the partition.

## 2. Goals and requirements

In scope:

- A partition groups the single-item writes that wait at the same time into one write turn. The writes of one turn
  share one implicit transaction.
- Each write keeps its own dispatch, its own result, and its own error. A failed write does not change the result
  or the stored state of another write of the same turn.
- The partition runs the operations in the order they arrive.
- With one writer, the latency does not go up.

Requirements:

- A response must not leave the partition before its write is durable. The output gate already holds this rule. The
  write turn must not change it.
- The routing plan and the local run of an operation must stay in one synchronous block (`#assertEpoch` in
  `src/sharding/runtime.ts`). The wait for a turn must come before the routing plan.
- The sharding library must not know about FokosDB operations. The write turn is a generic feature of
  `FokosShardingRuntime`, and the partition declares which operations use it.

Out of scope:

- Batching in the client. See section 6.1.
- Other write operations: `batchWriteItems`, `transactWriteItems`, and the 2PC operations. They keep their current
  path. A later spec can add them.
- The CPU cost of one `updateItem`. See section 6.6.

## 3. Milestones

1. **M1.** The write turn in `FokosShardingRuntime`, with `apiPutItem`, `apiUpdateItem`, and `apiDeleteItem`
   declared as `writeTurn: "join"`. The tests of section 4.2.6.

## 4. Proposed solution

### 4.1 High-level overview

When a write arrives and no turn is open, the partition opens a turn: a promise that `setTimeout(0)` resolves. Each
write that arrives while the turn is open waits for the same promise. When the timer fires, all the waiting writes
resume in one macrotask, in the order they arrived. Each write then runs its normal dispatch. The local handlers are
synchronous, so all the writes of the turn run with no I/O between them. The Durable Object puts them into one
implicit transaction. The output gate releases their responses when that transaction is durable.

Any other operation that arrives while a turn is open waits for the turn, and then runs. This keeps the order of
arrival for reads and for the other operations.

```
RPC arrives:  put A   put B   get C   put D        (one macrotask later)
              open    join    wait    join    ->   A, B, D dispatch, then C dispatches
              turn                                 one implicit transaction: A, B, D
                                                   durable, then the output gate releases A, B, C, D
```

With one writer, the turn holds one write, and `setTimeout(0)` adds no time in production (section 5.4). Under
load, the turn holds many writes, and one event and one implicit transaction serve all of them.

### 4.2 Technical details

#### 4.2.1 The operation declaration

`FokosOperation` in `src/sharding/runtime-types.ts` gets one optional field:

```ts
/** "join": the operation waits for the open write turn, or opens one. Absent: it waits for an open turn only. */
writeTurn?: "join";
```

`FokosDBPartitionDO` declares `writeTurn: "join"` on `apiPutItem`, `apiUpdateItem`, and `apiDeleteItem`. No other
operation declares it. The coordinator and the materialization Durable Objects declare it on no operation, so for
them the turn is never open, and nothing changes.

#### 4.2.2 The turn

`FokosShardingRuntime` keeps one field: `turn: { promise: Promise<void>; writes: number } | undefined`.

At the start of `dispatch`, before the routing plan:

1. When the operation declares `writeTurn: "join"`:
   1. When no turn is open, or the open turn holds `MAX_TURN_WRITES` writes, the runtime opens a new turn. The new
      turn is a promise that `setTimeout(0)` resolves. When it resolves, the runtime clears the field, if the field
      still holds that turn.
   2. The runtime adds 1 to the count of the turn, and awaits its promise.
2. When the operation does not declare it, and a turn is open, the runtime awaits the promise of that turn. Without
   an open turn, the operation runs at once, as today.

Then `dispatch` runs as today.

The writes that await one promise resume in the order they awaited it. An operation that waits behind a turn
resumes after the writes of that turn, because it awaited the promise later. When a turn is full, the next turn
uses a later timer, so it resumes after the full turn.

`MAX_TURN_WRITES` is 128. It limits the time that one macrotask holds the partition. One `putItem` costs about 25
to 60 µs of CPU in the local runtime, so a full turn of 128 writes takes about 3 to 8 ms. At 512 writers in
production, turns with a cap of 64 were full (section 5.1). In the local runtime, a cap of 128 gives about 20% more
throughput than 64 at 512 writers, and the same throughput at fewer writers (section 5.3). In production, caps of 64
and 128 give the same throughput within the variation between rounds, and a cap of 512 gives no more throughput and
a higher p99 (section 5.5).

#### 4.2.3 Why the writes share one implicit transaction

After the timer fires, each write of the turn runs `dispatch` until its first I/O await. The local handler of a
single-item write is synchronous, and it writes before the first `await` of `dispatch`. All the writes of the turn
therefore write in one macrotask, with no I/O between them. The Durable Object commits all the writes of one
macrotask in one implicit transaction.

When `dispatch` awaits I/O before the local handler (for example a forward to another partition), that write
leaves the shared implicit transaction. It is still correct. It only gets its own implicit transaction, as today.

#### 4.2.4 Errors

- Each write runs in its own `transactionSync` in its local handler, as today. When a write fails its condition or
  throws, its savepoint rolls back. The other writes of the turn keep their writes.
- Each write awaits the turn in its own async call. An error of one write rejects only its own call.
- When the durable write of a turn fails, the Durable Object resets, and every write of that turn gets an error. The
  same happens today to the writes that share an implicit transaction. The write turn makes the group larger: up to
  `MAX_TURN_WRITES` writes.

#### 4.2.5 Cost

- One extra macrotask hop for each write and for each operation that arrives while a turn is open. In production
  the hop takes 0 ms (section 5.4).
- With one writer, the throughput and the latency do not change (section 5).

#### 4.2.6 Testing

- Port `test/write-batching-bench/write-turn-errors.workerd-bench.ts` to `test/partition-do/`. It must prove that:
  - each write of one turn gets its own result or error: a failed condition, `update_not_applicable`,
    `item_locked_by_transaction`, and `partition_over_size`;
  - a failed write does not change its item, and the other writes of the same turn are stored;
  - two conditional puts of the same key in one turn run in the order they arrived;
  - a read that arrives after the writes of a turn sees them;
  - the turn after a turn in which every write failed works;
  - a `deleteItem` in a turn behaves as a `deleteItem` without a turn. The benchmarks did not measure deletes.
- The existing partition, split, and migration suites must pass without change.

### 4.3 Follow-ups

#### 4.3.1 A size limit for a turn

The turn limits the number of writes, not their size. The cost of a commit is the number of SQLite pages that the
writes of the turn change. With small items, a full turn is small: 128 puts of 200 bytes are about 25 KB of item
data. With large items, a full turn is large: `MAX_ITEM_BYTES` is 1 MiB, so 128 puts can change more than 128 MiB of
pages in one commit. The benchmarks used items of about 100 bytes and did not measure large commits.

A follow-up can close a turn early, at a limit on the request bytes of its writes, or on the pages that its writes
change. TODO: measure the commit latency and the memory of a turn of large items before this limit is chosen.

## 5. Measurements

Each A/B runs both arms on the same partition Durable Object, with the turn on and off, in alternate order for each
of 3 rounds. The numbers are medians of the 3 rounds. The writers are closed-loop `putItem` or `updateItem` calls
through the `FokosDB` client. Each write goes to a different key of a table with one partition. A write counts when
its call returns, after the output gate releases its response. Every run had 0 errors.

Each measurement lasts 4 to 8 seconds: 4,000 to 8,000 writes. One partition gets many measurements over 10 to 15
minutes, with pauses between them. Section 5.6 has one load of 30 seconds. TODO: measure a load of some minutes.

### 5.1 Production, IAD

The Worker `fokos-batching-bench`. 4 parallel Worker invocations send 1,000 writes each. Partition in IAD. Commit
after a write: 10 to 20 ms.

| Writers | Op | Off: writes/s (p50 ms) | On: writes/s (p50 ms) | Average writes per turn |
| ---: | --- | ---: | ---: | ---: |
| 16 | put | 710 (20) | 701 (21) | 2 |
| 64 | put | 1,128 (51) | 1,208 (47) | 10 |
| 256 | put | 1,262 (184) | 1,284 (186) | 50–60 |
| 512 | put | 1,434 (326) | 2,170 (218) | 56–62 |
| 16 | update | 842 (16) | 814 (17) | 3 |
| 64 | update | 1,145 (53) | 1,239 (47) | 12–19 |
| 256 | update | 1,317 (180) | 1,867 (121) | 25–48 |
| 512 | update | 1,355 (348) | 1,923 (262) | 55–64 |

### 5.2 Production, by region (`putItem`)

The table option `locationHint` places the partition. 16 driver Durable Objects with the same location hint send 500
writes each. The script picks the 16 drivers with the lowest round trip to the partition, out of 48. One client
invocation sends at most about 200 to 400 writes per second, so one partition needs many clients near it to reach
its limit.

| Region | Partition colo | Commit ms | Driver RTT ms | 64 writers: off → on | 512: off → on | 1,024: off → on | Turn size, 1,024 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| WEUR | LHR | 15 | 2–10 | 936 → 970 | 1,443 → 2,049 | 1,301 → 2,009 | 51 |
| EEUR | OTP | 34 | 1–31 | 808 → 786 | 1,499 → 1,977 | 1,568 → 1,559 | 56 |
| ENAM | EWR | 13 | 1–8 | 851 → 1,001 | 1,579 → 1,773 | 1,488 → 2,110 | 41 |
| WNAM | DEN | 27 | 2–25 | 829 → 825 | 1,218 → 1,309 | 1,261 → 1,583 | 60 |
| APAC | KIX | 10 | 2–12 | 569 → 618 | 1,085 → 1,035 | 1,020 → 1,091 | 7 |

Values are writes per second. Write p50 at 1,024 writers, off → on: WEUR 739 → 479 ms, ENAM 611 → 416 ms, WNAM
793 → 628 ms, APAC 922 → 493 ms. At 64 writers the p50 is the same with and without the turn, within 5 ms.

- In WEUR and ENAM, the turn gives 1.4 to 1.5 times the throughput at 1,024 writers, the same as in IAD.
- In EEUR and WNAM, the gain is smaller and the rounds vary more. Some drivers there were 25 to 31 ms from the
  partition.
- In APAC, the turns held 7 to 13 writes, so the drivers did not load the partition. The APAC numbers do not show
  the limit of the partition.

### 5.3 Local runtime (workerd)

`pnpm --filter fokosdb bench:workerd test/write-batching-bench/server-group`, 4,000 writes for each case, medians of
3 runs. The runtime and the Durable Objects share one process, and local storage does not replicate a commit. The
numbers show the CPU limit of one partition, not production. "RPC floor" is an RPC that does nothing.

| Writers | RPC floor | put off | put on (64) | put on (128) | update off | update on (64) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 663 | 449 | 432 | 331 | 340 | 301 |
| 16 | 2,303 | 1,105 | 1,452 | 1,491 | 863 | 1,405 |
| 64 | 3,187 | 1,176 | 2,197 | 2,112 | 1,023 | 1,645 |
| 256 | 3,187 | 1,272 | 2,418 | 2,446 | 1,119 | 2,216 |
| 512 | 3,260 | 1,206 | 2,027 | 2,483 | 956 | 1,809 |

Write p50 at 256 writers: put 202 ms off, 99 ms on. Update 218 ms off, 111 ms on. With 1 writer, the p50 is 2 to 3
ms in all cases. The values for 1 writer vary by up to 40% between runs.

### 5.4 Production probes

- `setTimeout(0)` returns after 0 ms in a partition, idle and after a write.
- `storage.sync()` after a write takes 10 to 20 ms in IAD, and 10 to 34 ms in the other regions (section 5.2).
- The write turn did not change any result or error. A test with failing and succeeding writes in one turn, through
  the client, gave the same results as the local test of section 4.2.6.

### 5.5 Production, cap of the turn, 1 KB items (`putItem`)

ENAM, with the setup of section 5.2. Each item has a string field of 1,000 bytes. The arms rotate in each round:
turn off, cap 64, cap 128, cap 512. Partition in IAD, commit after a write: 19 ms.

| Writers | Arm | Writes/s, 3 rounds | Median writes/s | p50 ms | p99 ms | Average writes per turn |
| ---: | --- | --- | ---: | ---: | ---: | ---: |
| 512 | off | 839, 1,154, 1,256 | 1,154 | 398 | 1,376 | – |
| 512 | 64 | 865, 1,427, 1,868 | 1,427 | 356 | 476 | 55–59 |
| 512 | 128 | 1,573, 1,540, 1,969 | 1,573 | 298 | 556 | 55–94 |
| 512 | 512 | 1,546, 1,563, 1,444 | 1,546 | 301 | 657 | 54–82 |
| 1,024 | off | 1,287, 1,595, 1,362 | 1,362 | 699 | 869 | – |
| 1,024 | 64 | 1,607, 1,809, 1,799 | 1,799 | 549 | 858 | 57–63 |
| 1,024 | 128 | 1,617, 2,090, 1,288 | 1,617 | 619 | 911 | 81–121 |
| 1,024 | 512 | 1,605, 2,076, 1,435 | 1,605 | 619 | 1,146 | 138–276 |

- With 1 KB items, the turn gives 1.2 to 1.4 times the throughput of no turn.
- The rounds of one arm vary by up to 50%. The differences between caps 64, 128, and 512 are smaller than that.
- With a cap of 512, the turns hold up to 512 writes, and the p99 is the highest of the three caps.
- With 1 KB items, the throughput is 10 to 25% lower than with 100-byte items in the same region (section 5.2).

### 5.6 Production, 30 seconds of load (`putItem`)

ENAM, with the setup of section 5.2: 16 drivers, 1,024 writers, items with a string field of 1,000 bytes. Each arm
writes for 30 seconds on the same partition: first without the turn, then with a cap of 128. Partition in ATL,
`storage.sync()` after a write: 2 ms. 6 drivers were 1 to 3 ms from the partition, and 10 drivers were 14 to 16 ms
from it. 0 errors.

| Arm | Acknowledged writes | Seconds | Writes/s | Writes in each second | p50 ms | p99 ms |
| --- | ---: | ---: | ---: | --- | ---: | ---: |
| off | 44,088 | 30.7 | 1,434 | 1,024 to 2,049, no trend | 658 | 1,142 |
| cap 128 | 59,599 | 30.3 | 1,965 | 1,255 to 1,805 in seconds 1–16, 2,077 to 2,597 after | 514 | 799 |

- Without the turn, the partition keeps about 1,400 writes per second for 30 seconds.
- With the turn, the rate goes up during the run, and the average is 1.37 times the rate without the turn.

## 6. Frequently asked questions

### 6.1 Why not batch in the client?

Won't do. A client batch must share one I/O context across Worker requests, and a Worker request cannot do that.
The batch also helps only one client, not the sum of all clients of a partition.

### 6.2 Why not wait 5 or 10 ms to collect more writes?

Won't do. A fixed window adds its full time to every write at low load. Under load, the 0 ms turn already fills,
because the writes queue in the partition.

### 6.3 Why not a microtask or `storage.sync()` as the trigger?

Won't do. A microtask resumes before the next RPC arrives, so a turn holds 1 write. A chain on `storage.sync()`
held about 2 writes in the local runtime.

### 6.4 Why not one batched local handler for all the writes of a turn?

Won't do. One handler for the whole turn gave somewhat more throughput in the local runtime. It needs a new batch
operation, and it must separate the result and the error of each write inside one handler. Each write in its own
dispatch keeps the current code path and its error behavior, and gets most of the gain.

### 6.5 Does the turn change the order of concurrent writes?

No. The partition runs the writes of a turn in the order they arrived. The RPCs of concurrent client calls can
arrive in any order, with or without the turn. In production, two concurrent conditional puts of one key arrived in
both orders, and the first to arrive always won.

### 6.6 Why does `updateItem` gain more than `putItem` at fewer writers?

An update costs more CPU (about 130 µs locally, against 25 to 60 µs for a put), so its RPCs queue earlier, and the
turns fill earlier. The update plan cache in `src/shared/expression/request-plans.ts` uses the expression object as
its key, and every RPC deserializes a new object, so the cache never hits. That is a separate change.

## 7. References

- `packages/fokosdb/test/write-batching-bench/bench-dos.ts` — `GroupCommitPartitionDO`, the local prototype.
- `packages/fokosdb/test/write-batching-bench/server-group.workerd-bench.ts` — the local benchmark.
- `packages/fokosdb/test/write-batching-bench/write-turn-errors.workerd-bench.ts` — the error test.
- `examples/http-api/bench/index.ts` and `examples/http-api/wrangler.bench.jsonc` — the production benchmark Worker.
- [Rules of Durable Objects](https://developers.cloudflare.com/durable-objects/best-practices/rules-of-durable-objects/)
- [Durable Objects: Easy, Fast, Correct — Choose three](https://blog.cloudflare.com/durable-objects-easy-fast-correct-choose-three/)
