# RFC — A sharded message queue on Durable Objects and FokosDB

**State:** Draft
**Date:** 2026-12-13
**Author:** Lambros Petrou

**Status:** Nothing is built. This document proposes an architecture for a new Cloudflare Queues backend.

## Table of contents

- [1. Overview and context](#1-overview-and-context)
  - [1.1 The problem](#11-the-problem)
  - [1.2 Platform facts](#12-platform-facts)
  - [1.3 FokosDB facts](#13-fokosdb-facts)
  - [1.4 Glossary](#14-glossary)
- [2. Goals and requirements](#2-goals-and-requirements)
- [3. Milestones](#3-milestones)
- [4. Proposed solution](#4-proposed-solution)
  - [4.1 High-level overview](#41-high-level-overview)
  - [4.2 What we take from Pub/Sub and Pulsar](#42-what-we-take-from-pubsub-and-pulsar)
  - [4.3 The catalog in FokosDB](#43-the-catalog-in-fokosdb)
  - [4.4 Lanes and the lane map](#44-lanes-and-the-lane-map)
  - [4.5 Segments: the publish path](#45-segments-the-publish-path)
  - [4.6 Delayed messages](#46-delayed-messages)
  - [4.7 Cursors: acknowledgements, leases, and retries](#47-cursors-acknowledgements-leases-and-retries)
  - [4.8 Brokers: push and pull delivery](#48-brokers-push-and-pull-delivery)
  - [4.9 The concurrency limit of a push consumer](#49-the-concurrency-limit-of-a-push-consumer)
  - [4.10 Retention and deletion](#410-retention-and-deletion)
  - [4.11 Regions](#411-regions)
  - [4.12 Failures and their effect](#412-failures-and-their-effect)
  - [4.13 Capacity and cost](#413-capacity-and-cost)
  - [4.14 Latency budget](#414-latency-budget)
  - [4.15 Invariants](#415-invariants)
- [5. Alternative options](#5-alternative-options)
- [6. Open questions](#6-open-questions)
- [7. References](#7-references)
- [Appendix A. Experiments in workerd](#appendix-a-experiments-in-workerd)

## 1. Overview and context

### 1.1 The problem

Each queue of Cloudflare Queues today has one Durable Object that holds its state. That object limits the
throughput of one queue. This RFC proposes a design in which no single Durable Object is on the path of each
message, and the failure of one Durable Object stops only a small part of one queue.

The design uses FokosDB for the catalog of queues and subscriptions. It uses Durable Objects of its own for
the message data, because the message data has an access pattern that FokosDB does not serve well. Section
1.3 and Section 5.1 give the reasons, with measurements.

### 1.2 Platform facts

These facts come from the Durable Objects documentation (read on 2026-12-13) and from the product owner.

- One Durable Object sustains about 200 durable write commits each second in production. Without writes, it
  sustains 600 to 1,000 requests each second. The documentation gives a soft limit of 1,000 requests each
  second.
- One Durable Object stores at most 10 GB. A row or a BLOB is at most 8 MB.
- Each RPC method call on a Durable Object stub is one billed request.
- A row written costs $1.00 for each million. A row read costs $0.001 for each million. A delete counts as a
  row written. Each `setAlarm()` counts as one row written.
- An isolate has at most 128 MB of memory, and all Durable Objects in the isolate share it.
- `ctx.storage.sync()` resolves when all earlier writes are durable. By default, the output gate holds each
  outgoing message until the earlier writes are durable.
- A commit of a Durable Object takes tens of milliseconds in production (product owner).
- `deleteAll()` removes the whole SQLite database of a Durable Object in one atomic step. It is not billed for
  each row (product owner).
- A location hint applies only to the first `get()` of an object. A Durable Object never moves after it is
  created. The creation of a new Durable Object with a location hint takes a few hundred milliseconds (product
  owner). Thus a design must create a Durable Object before the first message needs it.
- A Worker invocation can have 6 connections that wait for response headers at the same time. The documentation
  does not say whether a Durable Object RPC call counts. Appendix A, E5 shows no limit in local workerd.

### 1.3 FokosDB facts

These facts come from the code on `main` (commit `f165bdd`) and from the experiments of Appendix A.

- After a split, a client sends each request directly to the leaf partition, through the cached topology. Thus
  the throughput of a table grows with the count of leaf partitions, not with `rootTreesN`.
- Today a partition splits only by size (`hashSplitConditions.maxSizeMb`, `rangeSplitConditions.maxSizeMb`). The
  split decision is a hook (`evaluateSplit`), so a split by throughput or by another condition is possible. A
  merge is not possible today.
- All items of a hash key are in one partition until the hash key is promoted to a range tree. The range tree
  splits by `(hashKey, sortKey)`. When the sort keys increase, for example a time or a sequence number, each
  new write goes to the last range partition, for each split condition. Appendix A, E8 shows this: 15
  partitions served 3,000 writes, but each partition served one contiguous block of writes.
- A split copies the items to the children in the background. During the import, a write gets
  `partition_migrating` and the client sends it again (E8).
- A `putItem` writes 2 rows. A `deleteItem` writes 1 row (E7). With `captureChanges`, the outbox adds more rows.
- A change to the sort key of an item is a delete and a put. When the two keys are in different partitions, the
  change is a two-phase transaction.
- The TTL sweep deletes expired items row by row. Each deleted row is a row written.
- The client caches the topology in Workers Cache through `FokosDBTopologyCache`, and a stale topology is safe.
- Push targets send the latest image of each changed item to a Worker or a Durable Object.

### 1.4 Glossary

| Term | Meaning |
| --- | --- |
| Queue | The object that publishers send messages to. |
| Subscription | The delivery state of one consumer of a queue. A queue has at most 10 subscriptions. Each subscription gets each message. |
| Consumer | The code that receives the messages of one subscription: a Worker (push) or an HTTP client (pull). |
| Region | A location hint group, for example `weur`. A queue has one or more publish regions. |
| Lane | One of the parallel append lines of a queue in one region. The lane map gives the count of lanes. |
| Window | A fixed interval of time, `T = 10 min`. Each lane has one segment for each window. |
| Segment | A Durable Object that holds the messages of one lane in one window. It is append-only. |
| Entry | One row of a segment. It holds the messages of one group commit. |
| Delay slot | A segment that holds the delayed messages of one lane that are due in one hour. |
| Cursor | A Durable Object that holds the delivery state of one subscription on one lane. |
| Broker | A Durable Object that delivers the messages of one subscription in one region, to push or pull consumers. |
| Lease | The right of one delivery to hold a message until a deadline. The visibility timeout gives the deadline. |
| Lane controller | A Durable Object for each queue and region that changes the lane count. It is not on the message path. |
| Allocator | A Durable Object for each subscription that lends concurrency between regions. It is not on the message path. |
| Catalog | The FokosDB table that holds the queues, the subscriptions, and the lane maps. |

## 2. Goals and requirements

1. One queue takes 50,000 to 100,000 messages each second. The average message is 1 KB to 4 KB. A message is
   at most 500 KB.
2. A publish answers in less than 300 ms, after the message is durable.
3. A push consumer gets a message less than 1 s after its publish, and less than 500 ms when possible.
4. A visibility timeout is at most 15 minutes.
5. A publisher can delay a message by at most 24 hours.
6. A queue keeps an unacknowledged message for its retention period, at most 7 days. A message that all
   subscriptions acknowledged can go at once. No replay of acknowledged messages.
7. A queue has at most 10 subscriptions. Each subscription has its own acknowledgements, visibility timeouts,
   retries, and dead-letter queue.
8. A subscription delivers to a push consumer (a Worker) or to pull consumers (HTTP).
9. A push subscription never runs more consumer invocations at the same time than its `max_concurrency`. After a
   change to `max_concurrency`, the old value can apply for some seconds. Delivery can be below the limit for
   some seconds while it adapts.
10. Delivery is at least once. There is no order between messages. There is no publish deduplication.
11. Publishers are global.
12. No single Durable Object is on the path of each message of a queue. The failure of one Durable Object
    stops at most one lane of one queue, or one subscription of one lane.
13. The priority is durability, then reliability, then availability, then performance.

## 3. Milestones

1. **Catalog and lanes in one region.** The FokosDB catalog, the lane map, segments, and the publish path.
   Exit: 100,000 messages each second into one queue, measured in production, with the publish latency.
2. **Cursors and pull delivery.** Cursors, leases, acknowledgements, retries, and the pull API.
   Exit: 10 subscriptions at 100,000 messages each second with no lost message under Durable Object resets.
3. **Brokers and push delivery.** Brokers, the push loop, and `max_concurrency` in one region.
4. **Delayed messages and retention.** Delay slots, the retention alarm, segment deletion, and the backlog cap.
   The offload to R2 is optional and can come later.
5. **Lane controller.** Automatic lane count from the load.
6. **Many regions.** Regional lanes and the allocator.

## 4. Proposed solution

### 4.1 High-level overview

```mermaid
flowchart LR
    P(Publisher Worker) -->|publish| S1[(Segment lane 0, window w)]
    P -->|publish, another lane on failure| S2[(Segment lane 1, window w)]
    P -->|delay > 60 s| D[(Delay slot lane 1, hour h)]
    S1 -->|long poll, entries| C1[Cursor sub A, lane 0]
    S2 --> C2[Cursor sub A, lane 1]
    D --> C2
    S1 --> C3[Cursor sub B, lane 0]
    C1 -->|lease batch| B1[Broker sub A]
    C2 -->|lease batch| B1
    B1 -->|invoke, at most max_concurrency| W(Consumer Worker)
    W -->|ack, retry| B1
    B1 -->|ack| C1
    PC(Pull consumer) -->|pull| B2[Broker sub B]
    PC -->|ack by message ID| C3
    CAT[(FokosDB catalog)] -.->|queue config, lane map, cached| P
    CAT -.-> B1
    LC(Lane controller) -.->|lane count| CAT
```

The design has three layers:

1. **The write layer.** A queue spreads its messages over `L` lanes in each region. A lane is a chain of
   segments, one for each 10-minute window. A segment is an append-only Durable Object. Messages have no key and
   no order, so a publisher can write a message to any lane. When a segment fails or is overloaded, the
   publisher sends the message to another lane.
2. **The delivery state layer.** Each subscription has one cursor for each lane. The cursor reads the segments
   of its lane, and keeps the acknowledgements, the leases, and the retries of that lane. All the cursors of a
   subscription are independent.
3. **The delivery layer.** Brokers lease batches from cursors and give them to consumers. A push broker
   invokes the consumer Worker. A pull broker answers HTTP pull requests. The broker count of a push
   subscription sets its concurrency.

FokosDB holds the catalog: the queues, the subscriptions, and the lane maps. All callers read the catalog
through a cache. No Durable Object of the catalog is on the path of a message.

The addresses of segments, delay slots, and cursors are computed from their names. No layer reads a
directory to find a segment, so no directory can stop the flow of messages.

### 4.2 What we take from Pub/Sub and Pulsar

| Idea | Source | Use in this design |
| --- | --- | --- |
| Ledgers that roll over, written once and deleted as a whole | Pulsar (BookKeeper ledgers) | Segments for each window. Deletion is one `deleteAll()`, not one delete for each message. |
| Batch entries: one storage entry holds many messages | Pulsar | One row for each group commit (Appendix A, E1: 100 times fewer rows written for 1 KB messages). |
| A subscription is a cursor over shared storage, not a copy of the messages | Pulsar | Each message is stored one time. 10 subscriptions read the same segment. |
| Individual acknowledgements as ranges, with a mark-delete position | Pulsar (managed cursor) | Acknowledgement bitmaps for each entry in the cursor. |
| A delayed delivery index in time buckets | Pulsar (bucket-based delayed delivery) | Delay slots for each hour, read one minute at a time, with an exact timer in memory for the next minute. |
| Tailing reads from memory | Pulsar (managed ledger cache) | A long poll on the segment answers from memory after the commit. |
| No partitions visible to the user, and automatic scaling | Pub/Sub | The lane controller sets the lane count from the load. |
| Publish in the nearest region | Pub/Sub (publishing forwarders) | Regional lanes (Section 4.11). |
| Leases with an ack deadline that the consumer can extend | Pub/Sub | Leases in the cursor, extended by the lease ID. |
| Push flow control that adapts to the consumer | Pub/Sub | Brokers reduce the batch rate when the consumer fails or is slow. |
| Retry policy with backoff, and a dead-letter topic | Pub/Sub | A retry schedule in the cursor, and a dead-letter queue. |
| A new subscription gets the messages after its creation | Pub/Sub | A cursor starts at the window of the creation time. |

### 4.3 The catalog in FokosDB

The catalog is one FokosDB table for all queues of all accounts. Cloudflare has millions of queues, so the
catalog must scale without a central Durable Object. FokosDB gives that, with strong consistency and
transactions.

| Hash key | Sort key | Data |
| --- | --- | --- |
| `q#<queueId>` | `config` | Retention, regions, jurisdiction, the config version. |
| `q#<queueId>` | `lanes#<region>` | The lane map of a region (Section 4.4). |
| `q#<queueId>` | `sub#<name>` | The subscription: type, consumer, `max_batch_size`, `max_batch_timeout`, `max_concurrency`, visibility timeout, retry policy, dead-letter queue, creation time, purge time. |
| `acct#<accountId>` | `q#<queueName>` | The queue ID. |

Rules:

- Each sort key is fixed. No operation changes a sort key, so no item moves to another partition, and no write
  needs a two-phase transaction because of a move.
- An operation that changes more than one item uses `transactWriteItems`. For example, the creation of a
  subscription writes the subscription item and a new config version.
- Each hash key has fewer than 30 items, so a hash key never gets a range tree.
- The catalog has few writes. The hash split by size is sufficient. Set `rootTreesN` for the read load of the
  cache misses, for example 256.
- A push target on the catalog sends each change to a Worker. The Worker tells the brokers and the lane
  controller of the queue to read the change at once. This makes a change of `max_concurrency` apply in
  less than 1 s in the normal case. The cache TTL is the upper bound when the push fails.

Each publisher, broker, cursor, and segment reads the catalog through a cached Worker entrypoint, with the
pattern of `FokosDBTopologyCache`: a TTL of 5 s and a stale period of 600 s. When the catalog partition of a
queue is unavailable, the queue continues with the cached config. Only config changes stop.

Every RPC of the message path carries the config version and the list of subscription IDs, as FokosDB carries
`PartitionContext`. Thus a segment knows the subscriptions without a catalog read.

### 4.4 Lanes and the lane map

A lane map has these fields for each region:

- `epoch`: increases with each change.
- `lanes`: the count of lanes that a publisher uses, `L`.
- `burstLanes`: the count of lanes that a publisher can use when a lane answers `overloaded`. It is `2 * L`.
- `maxLanesSince`: the highest `burstLanes` in the last retention period. Cursors and deletion use it, because
  a lane can hold messages after the lane count goes down.

A publisher picks a lane as follows:

1. It picks two random lanes in `[0, lanes)`, and it uses the lane with the lower recent latency in the memory
   of its isolate.
2. When the segment answers `overloaded` or the call fails, it sends the message to a random lane in
   `[0, burstLanes)` that it did not try.
3. It stops after 3 tries and returns the error.

A try after a timeout can make a duplicate, because the first segment can commit the message. Delivery is at
least once (Requirement 10).

Thus the publish path continues when one segment is down, and when the lane controller is down the queue can
still take twice the load of its lane count.

The lane controller of a queue and region gets a load report from each active segment every 5 s: the publish
calls, the messages, the bytes, and the commit latency. It sets `lanes` so that each lane stays below its
budget (Section 4.13). It increases `lanes` at once, and it decreases `lanes` after 10 minutes of low load. It
writes the lane map to the catalog. When the lane controller is down, the lane count does not change.

### 4.5 Segments: the publish path

The name of a segment is `seg/<queueId>/<region>/<lane>/<window>`, where `window = floor(now / T)`. The
publisher computes the name from its clock. It gets the stub with the location hint of the region.

A segment has these tables:

```sql
CREATE TABLE entry (
    entry_id     INTEGER PRIMARY KEY,
    first_index  INTEGER NOT NULL,  -- the index of the first message in the window of the lane
    n            INTEGER NOT NULL,
    published_ms INTEGER NOT NULL,
    body         BLOB    NOT NULL   -- the messages, each with its length, attributes, and delay
) STRICT;
CREATE TABLE segment_state (id INTEGER PRIMARY KEY CHECK (id = 1), sealed INTEGER NOT NULL, done_subs TEXT NOT NULL) STRICT;
```

The publish steps:

1. The segment adds the messages of the call to an in-memory group.
2. When no commit is in flight, or the group has 1 MiB, the segment writes the group as one `entry` row in one
   `transactionSync`. A commit takes tens of milliseconds, so the group collects the calls that arrive during
   the commit before it. The segment needs no timer to make groups.
3. It calls `ctx.storage.sync()`. Then it answers each publish of the group with its message IDs.
4. It answers each waiting long poll of a cursor with the new entries (Section 4.7).

A message ID is `(region, lane, window, entry_id, index in the entry)`. It is less than 24 bytes and it gives the
address of the cursor of each subscription without a lookup.

The segment accepts an append only in `[windowStart - 30 s, windowEnd + 30 s)` of its own clock. After
`windowEnd + 30 s`, its alarm writes `sealed = 1`. After that, it answers each append with `sealed`, and the
publisher sends the message to the segment of the next window.

The creation of a Durable Object takes a few hundred milliseconds, so no publish must be the first call to a
segment. Each segment makes the next segment of its lane:

1. When a segment starts, it sets an alarm for `windowEnd - 60 s`. It does this also when it gets no message.
2. The alarm calls `prepare` on the segment of the next window, with the location hint of the region.
3. The lane controller calls `prepare` on the segments and on the cursors of a new lane before it writes a lane
   map that has the lane. It does this for each lane in `[0, burstLanes)`. The creation of a subscription
   prepares its cursors in the same way.
4. A segment of a lane at or above `burstLanes` of the cached lane map does not make the next segment.

Thus each lane that a publisher can use has its current segment and its next segment. This costs one request and
one alarm for each lane every 10 minutes.

When a segment has more than 8 GB, it seals early. The publisher then uses the name with a part suffix,
`.../<window>.1`. At 2 MB each second for each lane, a window has 1.2 GB, so this case is rare.

A segment never splits and never moves data. A lane gets more throughput only from more lanes.

### 4.6 Delayed messages

A delayed message has `deliverAt = publishTime + delay`.

- When `delay <= 60 s`, the publisher writes the message to the normal segment with its `deliverAt`. The cursor
  holds it in memory until it is due.
- When `delay > 60 s`, the publisher writes the message to the delay slot
  `delay/<queueId>/<region>/<lane>/<hour>`, where `hour = floor(deliverAt / 1 h)`.

A delay slot is a segment with these changes:

- A group commit writes one row for each due minute of the group: `delayed (due_minute, entry_id, body)`. Thus the
  cursor reads one minute with one indexed query.
- It refuses a message when `deliverAt - 60 s` is before its own clock. The publisher then writes the message to
  the normal segment. Thus each message of minute `m` commits before `m` starts.
- It seals at the end of its hour.

A slot is for one hour, not for one minute, because each new Durable Object costs a few hundred milliseconds. With
delays of at most 24 hours, a lane needs 25 slots. When the slot of hour `h` starts, it calls `prepare` on the
slot of hour `h + 25`. The lane controller prepares the first 25 slots of a new lane. Thus a delayed publish never
waits for the creation of a slot.

The cursor of a lane reads minute `m` of its delay slot at `m - 30 s`, and one more time at `m + 30 s`. It keeps
the index of the messages in a timer heap in memory, and it releases each message at its `deliverAt`. One minute
of one lane at 1,000 messages each second is 60,000 index entries, about 3 MB.

A delayed message never makes a hole in the acknowledgements of a normal segment, because it is not in the
normal segment. This avoids the growth of the acknowledgement ranges that a delay causes in Pulsar.

### 4.7 Cursors: acknowledgements, leases, and retries

The name of a cursor is `cur/<queueId>/<subId>/<region>/<lane>`. It has the location hint of the region, so it is
near its segments.

**Reads.** The cursor reads the segments of its lane in window order, and the delay slots in minute order:

1. It sends a long poll `read(window, afterEntry, maxBytes)` to the segment. The segment answers at once
   when it has entries after `afterEntry`, and else when a new entry commits, or after 20 s.
2. It moves to the next window only when the segment is sealed and it read each entry.
3. When a lane has no message for 60 s, the cursor stops the long poll and sets an alarm for the next window.
   A segment that gets its first append after it starts sends `wake` to each cursor of its lane. Thus an idle
   cursor can hibernate, and a new message still reaches it in milliseconds.
4. It keeps at most 8 MiB of messages that it read and did not lease. When it has more, it stops reading.

**Leases.** A broker calls `lease(maxMessages, maxBytes, visibilityTimeout)`. The cursor:

1. selects due messages: redeliveries first, then delayed messages that are due, then new messages,
2. writes one `lease` row for the batch: the lease ID, the message IDs, and the deadline,
3. answers after the row is durable. The output gate holds the answer until then.

Thus a cursor that restarts knows each lease, and it does not deliver a message again before its deadline.

**Acknowledgements.** A call `ack(messageIds)` or `nack(messageIds, retryDelay)` goes to the cursor that the
message ID names. The cursor adds the call to a group, and it writes the group as one `ack_log` row after 20 ms.
In memory, it keeps a bitmap for each entry that has unacknowledged messages. Each 10,000 acknowledgements, it
writes the bitmaps as checkpoint rows and deletes the old `ack_log` rows. An entry with all messages
acknowledged leaves the bitmaps. A window with all entries acknowledged is done for the subscription.

An acknowledgement of an earlier lease of the message also acknowledges it. `extend(leaseId, messageIds,
visibilityTimeout)` needs the current lease ID.

**Retries.** A `nack` or an expired lease increases the delivery count of the message, in a sparse map. When the
count is above `max_retries`, the cursor publishes the message to the dead-letter queue with the normal publish
call, and then it acknowledges it. Else the cursor schedules the retry after the retry delay of the subscription,
with an exponential backoff of 10 s to 600 s when no delay is given. The cursor keeps the retries of the next
60 s in a heap in memory, and the later retries in a `retry` table, one row for each `nack` call.

**Expiry.** The cursor skips a message that is older than the retention of the queue, counted from its
`deliverAt`.

**Purge.** The subscription has a purge time in the catalog. The cursor treats each message published before
the purge time as acknowledged.

### 4.8 Brokers: push and pull delivery

A broker is `brk/<queueId>/<subId>/<region>/<index>`. Each broker owns a set of lanes: lane `k` belongs to broker
`k mod B`, and as a second owner to broker `(k + 1) mod B`.

**The push loop.** A push broker runs `P` loops. Each loop does these steps:

1. It leases messages from the cursors of its lanes, from the lane with the oldest message first, until it has
   `max_batch_size` messages or `max_batch_timeout` passed.
2. It invokes the consumer Worker with the batch.
3. It sends the acknowledgements and the retries of the result to the cursors.

The broker sets the lease deadline to the time limit of a consumer invocation, at most 15 minutes. When the
broker fails during an invocation, the lease expires and the cursor delivers the messages again.

The second owner of a lane leases from it only when the cursor reports an oldest message older than 5 s. The
lease in the cursor makes sure that two brokers never get the same message at the same time.

**Flow control.** When the consumer fails or its latency increases, a loop waits before its next invocation,
from 100 ms to 60 s, and it halves the wait after each success. The broker never runs more loops than its share of
`max_concurrency` (Section 4.9).

**Pull.** The pull API `pull(subscription, maxMessages, visibilityTimeout)` goes to a random pull broker of the
region of the caller. The pull broker leases from the cursors of its lanes, and answers with the messages and a
receipt for each message. The receipt is the message ID and the lease ID. `ack`, `nack`, and `extend` go from the
API Worker straight to the cursor that the receipt names, not through a broker. The count of pull brokers comes
from the pull request rate: one broker for each 300 pull calls each second.

### 4.9 The concurrency limit of a push consumer

The rule: the sum of the running consumer invocations of a subscription is at most `max_concurrency`.

**In one region.** The broker count is `B = ceil(max_concurrency / P)`. Broker `i` runs
`min(P, max_concurrency - i * P)` loops. Each loop runs one invocation at a time. Thus the limit holds by
construction, with no shared counter. `P` is 6 until production measurements show that a Durable Object can
have more outgoing calls at the same time (Section 6).

**After a change of `max_concurrency`.** The catalog push target tells each broker of the subscription. A broker
that gets the new value stops its extra loops after their current invocation. When the push fails, the broker
reads the value within the 5 s TTL of the cache. A broker that cannot read the catalog keeps the last value,
because no other caller can change the value while the catalog partition is unavailable.

**In more than one region.** Each region `r` has a static share `s_r = floor(max_concurrency * w_r)`, where
`w_r` is a weight in the catalog and the sum of the weights is 1. The sum of the static shares is at most
`max_concurrency`. The allocator of the subscription moves unused concurrency between regions with loans:

1. A region below its share gives a loan of its unused loops to the allocator, with a lease of 30 s.
2. The allocator gives the loan to a region that has a backlog. The loan to the borrower expires no later than
   the lease of the lender.
3. The lender gets its loops back only when its lease expires.
4. When a region cannot reach the allocator, it renews nothing. When its lease expires, it uses its static share.

At each time, each region uses its static share, minus what it lent, plus what it borrowed. Each loan expires
before the lender gets it back. Thus the sum is at most `max_concurrency`, also when the allocator is down. When
the allocator is down, delivery continues with the static shares, and it can be below the limit.

### 4.10 Retention and deletion

A segment is deleted when one of these is true:

- Each subscription that existed at the window start reports the window as done. The segment stores the done
  subscriptions in `segment_state.done_subs`.
- The age of the segment is more than the retention of the queue plus 24 hours. The segment sets this alarm when
  it is created.

To delete, the segment calls `deleteAll()`. One call removes the whole window, which is about 1 GB at full load,
and it is not billed for each row. A cursor deletes itself when it has no lease, no retry, and no segment that is
not done, and the index of its lane is at or above `maxLanesSince`.

**The backlog cap.** Each queue has `maxBacklogBytes` in the catalog. Each segment reports the bytes that it holds
to the lane controller with its load report (Section 4.4). When the sum is above the cap, the lane controller
writes `acceptPublishes = false` to the lane map, and publishers answer `backlog_full`. The cap is approximate: it
can go over by the publishes of one cache TTL, 5 s at full load is about 2 GB. When the lane controller is down,
the cap is not applied. A segment also refuses appends when its own database is above 8 GB (Section 4.5).

**The optional offload to R2.** A queue can set `offloadAfter`, for example 1 hour. When a sealed segment is older
than `offloadAfter` and some subscription is not done with it, the segment does these steps:

1. It writes its entries to one R2 object, `<queueId>/<region>/<lane>/<window>`, with an index of the entries at
   the end.
2. It reads the object back and compares its length and its checksum.
3. It deletes the `entry` rows in chunks of 1,000 rows, and keeps `segment_state` with the R2 key. The rows of
   an offloaded segment are fewer than 10,000, because each row holds a group commit.
4. It answers the reads of the cursors with range reads of the object.

The object is written one time and never changed, so no reader can see a partial object. With the offload, the
cap protects the R2 bucket, and the cap can be larger than the storage of the Durable Objects.

### 4.11 Regions

Publishers are global. A publish from Sydney to a segment in western North America has a round trip of about
150 ms before the commit. To keep the publish below 300 ms for all publishers, a queue can have more than one
publish region, as Pub/Sub publishes in the nearest region:

- The catalog has the publish regions of the queue. Each region has its own lane map and lane controller.
- A publisher uses the region nearest to its colo. When all tries in that region fail, it uses the next region.
- The segments, the cursors, and the brokers of a region all have the location hint of that region. Thus the
  message path stays in the region, and the consumer Worker runs near the broker.
- A queue with a jurisdiction can use only the regions of its jurisdiction.

A queue with one region is the default. A region is a unit of failure: when a region is down, publishers use
another region, and the messages in the region that is down wait until it is back.

### 4.12 Failures and their effect

| Failure | Effect |
| --- | --- |
| One segment | Publishes go to other lanes, with one more try. The messages in the segment wait until it is back. No message is lost. |
| One delay slot | The delayed messages of one lane and one hour are late until it is back. |
| One cursor | One subscription stops on one lane: `1 / L` of its messages. Other subscriptions and lanes continue. |
| One broker | The second owner of its lanes leases from them after 5 s. The concurrency of the subscription is lower until the broker is back. |
| Lane controller | The lane count does not change. Publishers can still use `2 * L` lanes. |
| Allocator | Each region uses its static share after 30 s. |
| Catalog partition | The queues of the partition continue with the cached config for 600 s, and longer when the cache keeps the stale value. Config changes fail. |
| A region | Publishers use another region. Messages in the region wait. |
| Consumer Worker | Leases expire, messages come back with backoff, and then go to the dead-letter queue. Other subscriptions continue. |

No row in this table stops a whole queue, except the loss of all lanes of all regions.

### 4.13 Capacity and cost

The budget of one lane is the lowest of these numbers. Each is below the limits of Section 1.2:

- 400 publish calls each second. This keeps the segment below half of its request limit, with room for the
  long polls of 10 cursors.
- 2 MB each second of messages. With 10 subscriptions, the segment sends 20 MB each second to the cursors.
- At most one commit in flight. A commit takes tens of milliseconds, so a segment makes 15 to 50 commits each
  second, far below the limit of 200.

For 100,000 messages each second of 1 KB to 4 KB, sent one message in each call, the queue needs `L = 250` lanes
(100 MB to 400 MB each second). With 10 subscriptions, it has 2,500 cursors. With `sendBatch` calls of 100
messages, the lane count comes from the 2 MB limit: 50 to 200 lanes.

Rows written each second at 100,000 messages each second, 10 subscriptions, and batches of 100 messages to
consumers:

| Path | This design | One FokosDB item for each message |
| --- | --- | --- |
| Publish | at most 12,500 (250 lanes, 50 commits each second) | 200,000 (2 rows for each `putItem`, E7) |
| Acknowledgement state | about 20,000 (one lease row and one `ack_log` row for each batch of 100) | at least 1,000,000 (one row for each message and subscription) |
| Deletion | 0 (`deleteAll()` for each window) | 100,000 (1 row for each `deleteItem`, E7) |
| Total | about 32,500 | about 1,300,000 |

Storage in the normal case is a few windows of each lane. When all consumers stop for 7 days at 100,000 messages
each second of 4 KB, the queue holds 242 TB. The backlog cap and the optional offload to R2 (Section 4.10)
limit this.

### 4.14 Latency budget

Publish, inside one region:

| Step | Time |
| --- | --- |
| Worker to segment | 5 ms to 40 ms |
| Wait for the commit in flight | 0 to one commit, tens of milliseconds |
| Commit and `sync()` | tens of milliseconds |
| Total | about 30 ms to 150 ms, plus the time from the publisher to its colo |

Push delivery, from the commit to the invocation of the consumer:

| Step | Time |
| --- | --- |
| Segment answers the long poll of the cursor | under 5 ms |
| Broker lease: wait for the commit in flight, and the commit of the lease row | 20 ms to 120 ms |
| Broker batch window (`max_batch_timeout`) | the setting of the subscription, for example 50 ms |
| Broker to consumer Worker | under 10 ms |
| Total | about 100 ms to 200 ms after the publish answers |

The design meets 500 ms from the publish when `max_batch_timeout` is below 150 ms. A subscription can set
`durableLeases = false`. Then the cursor answers a lease before the lease row is durable (`allowUnconfirmed`),
and this removes the lease commit from the path. When the cursor restarts before the row is durable, it can
deliver the messages again before the deadline. That is a duplicate, never a lost message. A delayed message has an error below 50 ms on
its `deliverAt`.

### 4.15 Invariants

1. A segment answers a publish only after the entry of the message is durable.
2. A segment that answered `sealed` never accepts an append again. It writes `sealed = 1` before it answers.
3. A cursor moves past a window only after the segment is sealed and the cursor read each entry.
4. A cursor gives a lease to a broker only after the lease row is durable, when `durableLeases` is true.
5. Two brokers never hold a lease of the same message at the same time.
6. A segment is deleted only when each subscription is done with it, or after its retention.
7. The running consumer invocations of a subscription are at most `max_concurrency`, apart from the stale window
   of a change.
8. No FokosDB item of the catalog changes its sort key.

## 5. Alternative options

### 5.1 Messages as FokosDB items

Each message, or each group of messages, is an item. A client sends each write directly to the leaf partition
through the cached topology, so the throughput grows with the count of leaf partitions. With a split by
throughput, FokosDB can spread the publish load. The key of the item then has two choices, and each choice has a
problem:

- **One hash key for each lane and window, with an increasing sort key.** The cursor reads the window in order
  with `queryItems`. But each new write goes to the last range partition of the hash key, for each split
  condition (E8). Thus one lane gets the throughput of one Durable Object, the same as a segment.
- **A new hash key for each group of messages.** The writes spread over all leaf partitions. But the messages of
  a lane are no longer together. A cursor must find them with a scan of all partitions, or with an index, and an
  index is the first choice again.

A segment has both properties: all messages of a lane and a window are in one Durable Object, and the lane count
spreads the load. These problems stay also with a split by throughput:

- A split copies the items when the partition is hot, and the writes of the source get `partition_migrating`
  during the import (E8). A segment never splits: a new window starts in a new Durable Object, and nothing is
  copied.
- No merge exists. A queue moves its data through time, so a tree that splits for a peak keeps its leaves after
  the data is gone. The segment count follows the load of each window.
- The TTL sweep deletes each message as a row written. `deleteAll()` deletes a window with no cost for each row.
- Each put writes 2 rows and each delete writes 1 row (E7). Section 4.13 shows about 40 times more rows written.
- A visibility timeout or a retry time in the sort key makes each lease a move of the item, and a move between
  partitions is a two-phase transaction.

### 5.2 A fixed count of partitions for each queue

This is the partitioned topic of Pulsar. The user chooses the count, and the count is hard to change. Lanes give
the same structure with a count that the lane controller changes, because a message has no key and can go to
any lane.

### 5.3 One subscription Durable Object for each subscription

One object holds all acknowledgements of a subscription. At 100,000 messages each second, it gets 100,000
acknowledgements each second, which is above the limit of one Durable Object. Cursors for each lane remove this
limit.

### 5.4 Segments that push entries to the cursors

The segment sends each entry to the 10 cursors. At 100 commits each second, this is 1,000 calls each second, at
the request limit of the segment. The long poll sends one answer for each cursor and each commit at most, and
the segment needs no list of the cursors for the data path.

### 5.5 A segment for each size instead of each window

A segment rolls over at a size, and a head pointer gives the current segment. The publisher then needs the head
pointer, which is a directory on the write path. Windows give the name from the clock.

### 5.6 A global counter for `max_concurrency`

One Durable Object counts the running invocations. Each invocation needs two calls to it, and its failure stops
all push delivery. The static loop count needs no counter.

## 6. Open questions

1. What is the byte throughput of one segment in production? The lane budget of Section 4.13 depends on it.
2. Does an RPC call from a Durable Object to a Worker or another Durable Object count toward the 6 connections?
   Local workerd ran 24 calls at the same time without a queue (E5). `P` depends on the answer.
3. Does retention count from the publish time or from `deliverAt` for a delayed message? This RFC uses
   `deliverAt`.

## 7. References

- [ATC 2023, Idziorek et al.](https://www.usenix.org/system/files/atc23-idziorek.pdf) and
  [ATC 2022, Elhemali et al.](https://www.usenix.org/system/files/atc22-elhemali.pdf): the DynamoDB papers that
  FokosDB follows.
- Apache Pulsar: managed ledgers, managed cursors, delayed message delivery, tiered storage.
- Google Cloud Pub/Sub: the architecture overview, push subscriptions, exactly-once and ordering documents.
- [Durable Objects limits](https://developers.cloudflare.com/durable-objects/platform/limits/) and
  [pricing](https://developers.cloudflare.com/durable-objects/platform/pricing/).

## Appendix A. Experiments in workerd

A scratch vitest project ran in local workerd (`@cloudflare/vitest-plugin`, compatibility date 2026-05-23). Local
workerd has no replication, so the times show CPU and RPC costs only. The rows written and the storage sizes are
exact.

**E1. The storage layout of a segment.** Each row of the table is one run with the same payload bytes.

| Message size | Messages | Layout | Rows written | Database bytes / payload bytes |
| --- | --- | --- | --- | --- |
| 1 KB | 20,000 | one row for each message | 20,000 | 1.34 |
| 1 KB | 20,000 | one row for each 100 messages | 200 | 1.01 |
| 1 KB | 20,000 | one row for each message, `WITHOUT ROWID` | 20,000 | 4.57 |
| 4 KB | 5,000 | one row for each message | 5,000 | 1.13 |
| 4 KB | 5,000 | one row for each 100 messages | 50 | 1.00 |
| 500 KB | 40 | one row for each message | 40 | 1.00 |

**E2. Group commit.** A group commit with `sync()` works with calls that are in flight at the same time: 2,000
calls made 744 commits locally. In production each commit is slower, so each group is larger.

**E3. RPC cost.** One segment answered about 1,000 calls each second one after another, and 3,000 to 4,000 calls
each second with 50 in flight, for payloads up to 4 KB. With 500 KB payloads, it moved 300 MB to 660 MB each second.

**E4. Long poll.** A cursor long poll answered 5 ms after the append that it waited for.

**E5. Outgoing calls.** A Durable Object sent 24 calls of 200 ms at the same time. All ended after 245 ms.

**E6. `deleteAll()`.** The database size went from 4.6 MB to 4 KB.

**E7. FokosDB writes.** A `putItem` of 1 KB wrote 2 rows. A `batchWriteItems` of 100 items wrote 200 rows. A
`deleteItem` wrote 1 row.

**E8. One hot hash key in FokosDB.** 3,000 puts of 4 KB to one hash key, with increasing sort keys, and a split
size of 2 MB. The hash key was promoted, and its range tree split. 15 partitions served the writes. The serving
partition changed 14 times, so each partition served one contiguous block. Writes 2,000 to 3,000 went to 6
partitions in blocks of 131, 218, 215, 214, 215, and 7. The writes got `partition_migrating` during the imports.
