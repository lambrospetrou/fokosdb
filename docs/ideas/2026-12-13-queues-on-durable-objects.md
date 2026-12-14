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
  - [4.4 Lanes, windows, and the lane map](#44-lanes-windows-and-the-lane-map)
  - [4.5 Segments: the publish path](#45-segments-the-publish-path)
  - [4.6 Delayed messages](#46-delayed-messages)
  - [4.7 Cursors: reads, leases, acknowledgements, and retries](#47-cursors-reads-leases-acknowledgements-and-retries)
  - [4.8 Brokers: push delivery](#48-brokers-push-delivery)
  - [4.9 The concurrency limit of a push consumer](#49-the-concurrency-limit-of-a-push-consumer)
  - [4.10 Pull delivery](#410-pull-delivery)
  - [4.11 Retention, deletion, and the backlog cap](#411-retention-deletion-and-the-backlog-cap)
  - [4.12 Regions and jurisdictions](#412-regions-and-jurisdictions)
  - [4.13 Failures and their effect](#413-failures-and-their-effect)
  - [4.14 Capacity and cost](#414-capacity-and-cost)
  - [4.15 Latency budget](#415-latency-budget)
  - [4.16 Invariants](#416-invariants)
- [5. Alternative options](#5-alternative-options)
- [6. Open questions](#6-open-questions)
- [7. References](#7-references)
- [Appendix A. Experiments in workerd](#appendix-a-experiments-in-workerd)

## 1. Overview and context

### 1.1 The problem

Each queue of Cloudflare Queues today has one Durable Object that holds its state. That object limits the
throughput of one queue. This RFC proposes a design in which no single Durable Object is on the path of each
message, and the failure of one Durable Object stops only a small part of one queue.

The design uses FokosDB for the catalog of queues and subscriptions. It uses Durable Objects of its own for the
message data, because the message data is an append-only log with a short life. Section 5.1 compares the two.

### 1.2 Platform facts

These facts come from the Durable Objects and Queues documentation (read on 2026-12-13) and from the product owner.

- One Durable Object sustains about 200 durable write commits each second. Without writes, it sustains 600 to
  1,000 requests each second. The documentation gives a soft limit of 1,000 requests each second.
- A commit takes tens of milliseconds in production (product owner).
- One Durable Object stores at most 10 GB. A row or a BLOB is at most 8 MB. An RPC payload is at most 32 MiB.
- Each RPC method call on a Durable Object stub is one billed request.
- A row written costs $1.00 for each million. A row read costs $0.001 for each million. A delete counts as a
  row written. Each `setAlarm()` counts as one row written.
- `deleteAll()` removes the whole SQLite database of a Durable Object in one atomic step. It is not billed for
  each row (product owner). With a compatibility date of 2026-02-24 or later, it also deletes the alarm.
- An isolate has at most 128 MB of memory, and all Durable Objects in the isolate share it.
- `ctx.storage.sync()` resolves when all earlier writes are durable. By default, the output gate holds each
  outgoing message until the earlier writes are durable.
- A location hint applies only to the first `get()` of an object, and it is best effort. A Durable Object never
  moves after it is created. A jurisdiction is a hard limit, and it is part of the object ID.
- The creation of a new Durable Object with a location hint takes a few hundred milliseconds (product owner).
- A Worker invocation can have 6 connections that wait for response headers at the same time. The documentation
  does not say whether a Durable Object RPC call counts. Appendix A, E5 shows no limit in local workerd.
- Queues today: the retention of a queue is from 60 s to 14 days, default 4 days. A queue with no consumer keeps
  its messages until the retention ends. A queue can have a delivery delay for all messages, at most 24 hours.

### 1.3 FokosDB facts

These facts come from the code on `main` (commit `f165bdd`) and from the experiments of Appendix A.

- After a split, a client sends each request directly to the leaf partition, through the cached topology. Thus
  the throughput of a table grows with the count of leaf partitions.
- Today a partition splits only by size. The split decision is a hook (`evaluateSplit`), so a split by throughput
  is possible. No merge exists.
- All items of a hash key are in one partition until the hash key is promoted to a range tree. The range tree
  splits by `(hashKey, sortKey)`. When the sort keys increase, each new write goes to the last range partition,
  for each split condition (E8).
- Hash keys with near routing hashes share a partition until a split separates them.
- A split copies the items to the children in the background. During the import, a write gets
  `partition_migrating` and the client sends it again (E8).
- A `putItem` writes 2 rows. A `deleteItem` writes 1 row (E7). The TTL sweep deletes each expired item as one row
  written.
- Each request to a partition is its own storage transaction. A partition has no group commit across requests
  and no long-poll read of new items.
- A consistent `getItem` reads the item from its partition. `FokosDBTopologyCache` serves only topologies, with
  `max-age=10` (`server/topology-entrypoint.ts`).
- Push targets send the latest image of each changed item to a Worker or a Durable Object.

### 1.4 Glossary

| Term | Meaning |
| --- | --- |
| Queue | The object that publishers send messages to. |
| Subscription | The delivery state of one consumer of a queue. A queue has at most 10 subscriptions. Each subscription gets each message. |
| Consumer | The code that receives the messages of one subscription: a Worker (push) or an HTTP client (pull). |
| Region | A location hint group, for example `weur`. A queue has one or more publish regions. |
| Lane | One of the parallel append lines of a queue in one region. The lane map gives the count of lanes. |
| Window | An interval of time with a length `T` from the lane map. Each lane has one segment for each window. |
| Segment | A Durable Object that holds the messages of one lane in one window. It is append-only. |
| Entry | One row of a segment. It holds the messages of one group commit, and an index of them. |
| Delay slot | A segment that holds the delayed messages of one lane that are due in one fixed interval of 10 minutes. |
| Cursor | A Durable Object that holds the delivery state of one subscription on one lane. |
| Broker | A Durable Object that gives the messages of one subscription to a consumer. |
| Lease | The right of one delivery to hold a message until a deadline. |
| Lane controller | A Durable Object for each queue and region that sets the lane map. It is not on the message path. |
| Catalog | The FokosDB table that holds the queues, the subscriptions, and the lane maps. |

## 2. Goals and requirements

1. One queue takes 50,000 to 100,000 messages each second. The average message is 1 KB to 4 KB. A message is
   at most 500 KB.
2. A publish answers in less than 300 ms, after the message is durable.
3. A push consumer gets a message less than 1 s after its publish, and less than 500 ms when possible.
4. A visibility timeout is at most 15 minutes.
5. A publisher can delay a message by at most 24 hours. A queue can delay all its messages.
6. A queue keeps an unacknowledged message for its retention period, at most 7 days and at least 60 s. A queue
   with no subscription keeps its messages until the retention ends. No replay of acknowledged messages.
7. A queue has at most 10 subscriptions. Each subscription has its own acknowledgements, visibility timeouts,
   retries, and dead-letter queue.
8. A subscription delivers to a push consumer (a Worker) or to pull consumers (HTTP). A pull consumer in any
   region gets the messages of all publish regions.
9. A push subscription starts no new consumer invocation above its `max_concurrency`. After a decrease, the
   invocations that run can finish. After a change, the old value can apply for some seconds. Delivery can be
   below the limit for some seconds while it adapts.
10. When the catalog is unavailable, push delivery continues with the last known `max_concurrency`.
    Availability comes before a strict limit in this case.
11. Delivery is at least once. There is no order between messages. There is no publish deduplication.
12. Publishers are global.
13. No single Durable Object is on the path of each message of a queue. The failure of one Durable Object stops
    at most one lane of one queue, or one subscription of one lane.
14. The priority is durability, then reliability, then availability, then performance.

## 3. Milestones

1. **Catalog and lanes in one region.** The FokosDB catalog, the lane map, segments, and the publish path.
   Exit: 100,000 messages each second into one queue, measured in production, with the publish latency.
2. **Cursors and pull delivery.** Cursors, leases, acknowledgements, retries, and the pull API.
   Exit: 10 subscriptions at 100,000 messages each second with no lost message under Durable Object resets.
3. **Brokers and push delivery.** Brokers, the push loop, and `max_concurrency`.
4. **Delayed messages, retention, and deletion.** Delay slots, deletion, and the backlog cap. The offload to R2
   is optional and can come later.
5. **Lane controller.** The lane count and the window length from the load.
6. **Many regions.** Regional lanes.

## 4. Proposed solution

### 4.1 High-level overview

```mermaid
flowchart LR
    P(Publisher Worker) -->|publish| S1[(Segment lane 0, window w)]
    P -->|publish, another lane on failure| S2[(Segment lane 1, window w)]
    P -->|delay > 60 s| D[(Delay slot lane 1, slot v)]
    S1 -->|long poll, index| C1[Cursor sub A, lane 0]
    S2 --> C2[Cursor sub A, lane 1]
    D --> C2
    S1 --> C3[Cursor sub B, lane 0]
    C1 -->|ready, lease with bodies| B1[Broker sub A]
    C2 -->|ready, lease with bodies| B1
    B1 -->|invoke, at most max_concurrency| W(Consumer Worker)
    B1 -->|ack, retry| C1
    PC(Pull consumer) -->|pull| B2[Pull broker sub B]
    B2 -->|lease| C3
    PC -->|ack by signed receipt| C3
    CAT[(FokosDB catalog)] -.->|config, lane map| P
    CAT -.-> B1
    LC(Lane controller) -.->|lane map| CAT
```

The design has three layers:

1. **The write layer.** A queue spreads its messages over `L` lanes in each region. A lane is a chain of
   segments, one for each window. A segment is an append-only Durable Object. Messages have no key and no order,
   so a publisher can write a message to any lane. When a segment fails or is overloaded, the publisher sends the
   message to another lane.
2. **The delivery state layer.** Each subscription has one cursor for each lane. The cursor reads the index of
   the segments of its lane, and keeps the acknowledgements, the leases, and the retries of that lane. All the
   cursors of a subscription are independent.
3. **The delivery layer.** Brokers lease batches from cursors and give them to consumers. A push broker invokes
   the consumer Worker. A pull broker answers HTTP pull requests. A broker can lease from each cursor of its
   subscription, in each region.

FokosDB holds the catalog. No Durable Object of the catalog is on the path of a message. The addresses of
segments, delay slots, cursors, and brokers are computed from their names and the lane map.

### 4.2 What we take from Pub/Sub and Pulsar

| Idea | Source | Use in this design |
| --- | --- | --- |
| Ledgers that roll over, written once and deleted as a whole | Pulsar (BookKeeper ledgers) | Segments for each window. Deletion is one `deleteAll()`, not one delete for each message. |
| Batch entries: one storage entry holds many messages | Pulsar | One row for each group commit (Appendix A, E1: 100 times fewer rows written for 1 KB messages). |
| A subscription is a cursor over shared storage, not a copy of the messages | Pulsar | Each message is stored one time. 10 subscriptions read the same segment. |
| Individual acknowledgements as ranges | Pulsar (managed cursor) | A bitmap for each window in the cursor. |
| A delayed delivery index in time buckets | Pulsar (bucket-based delayed delivery) | Delay slots for each window, read as a log, with a timer in memory for the due messages. |
| Tailing reads from memory | Pulsar (managed ledger cache) | A long poll on the segment answers after the commit. |
| No partitions visible to the user, and automatic scaling | Pub/Sub | The lane controller sets the lane count and the window length. |
| Publish in the nearest region | Pub/Sub (publishing forwarders) | Regional lanes (Section 4.12). |
| Leases with an ack deadline that the consumer can extend | Pub/Sub | Leases in the cursor, extended by the lease ID. |
| One delivery pool for a subscription across all regions | Pub/Sub | One broker pool for each subscription. |
| Push flow control that adapts to the consumer | Pub/Sub | Brokers reduce the batch rate when the consumer fails or is slow. |
| Retry policy with backoff, and a dead-letter topic | Pub/Sub | A retry schedule in the cursor, and a dead-letter queue. |

### 4.3 The catalog in FokosDB

The catalog is one FokosDB table for all queues of all accounts. Cloudflare has millions of queues, so the
catalog must scale without a central Durable Object. FokosDB gives that, with strong consistency and transactions.

| Hash key | Sort key | Data |
| --- | --- | --- |
| `q#<queueId>` | `config` | State (`active` or `deleted`), retention, delivery delay, regions, jurisdiction, backlog cap, config version. |
| `q#<queueId>` | `lanes#<region>` | The lane map of a region (Section 4.4). |
| `q#<queueId>` | `sub#<subId>` | The subscription: state, type, consumer, `max_batch_size`, `max_batch_timeout`, `max_concurrency`, `loopsPerBroker`, delivery region, visibility timeout, retry policy, dead-letter queue, creation time, purge time. |
| `acct#<accountId>` | `q#<queueName>` | The queue ID. |

Rules:

- Each sort key is fixed. No operation changes a sort key, so no item moves to another partition.
- An operation that changes more than one item uses `transactWriteItems`, for example the creation of a
  subscription and a new config version.
- A `q#` hash key has fewer than 30 items. An `acct#` hash key has one item for each queue of the account. When an
  account has many queues, FokosDB promotes that hash key to a range tree. This has no effect on the message path.
- The catalog has few writes. Set `rootTreesN` for the read load of the cache misses, for example 256.
- A configuration with a cycle of dead-letter queues, or with a dead-letter queue in another jurisdiction, is
  refused when it is written.

**Reads.** A new cached Worker entrypoint, `QueueCatalogCache`, serves the catalog items with the pattern of
`FokosDBTopologyCache`: Workers Cache with `max-age=5` and stale-while-revalidate of 600 s. Thus the normal
staleness is at most two TTLs, 10 s. Two callers do not use the cache:

- A broker reads its subscription with a consistent `getItem` every 5 s (Section 4.9).
- The deletion of a segment reads the subscriptions with a consistent `queryItems` (Section 4.11).

**Fallbacks.** Each segment, cursor, and broker stores the last config and the last lane map that it read, in its
own storage. Each region has a lane map mirror, `map/<queueId>/<region>`, a Durable Object that the lane controller
writes after each change of the catalog. A publisher with no lane map in memory or in the cache, and with no answer
from the catalog, reads the mirror. Thus a cold caller needs the catalog or the mirror, not both.

**Changes.** A push target on the catalog sends each change to a Worker. The Worker tells the brokers, the lane
controllers, and the mirrors of the queue to read the change at once. When this push fails, the reads above apply
the change within their TTL.

### 4.4 Lanes, windows, and the lane map

A lane map has these fields for each region:

- `epoch`: increases with each change.
- `lanes`: the count of lanes that a publisher uses, `L`. At least 1.
- `burstLanes`: the count of lanes that a publisher can use when a lane answers `overloaded`. It is `2 * L`.
- `windows`: a list of `{ fromMs, T }`. Each item starts a window epoch, with windows of length `T` from `fromMs`.
  `T` is 10 minutes, 1 hour, or 24 hours.

The name of a window is `<fromMs>.<index>`, where `index = floor((now - fromMs) / T)` in the newest window epoch with
`fromMs <= now`. Thus a publisher computes the segment name from its clock and the lane map. A segment answers each
call with its clock, and the publisher keeps the offset in memory. Thus a publisher with a wrong clock corrects it
after one call.

A publisher picks a lane as follows:

1. It picks two random lanes in `[0, lanes)`, and it uses the lane with the lower recent latency in the memory of
   its isolate.
2. When the segment answers `overloaded` or the call fails, it sends the message to a random lane in
   `[0, burstLanes)` that it did not try.
3. It stops after 3 tries and returns the error.

A try after a timeout can make a duplicate, because the first segment can commit the message. Delivery is at least
once (Requirement 11). A publisher does not use a lane map older than 15 minutes. It reads the mirror instead.

**The lane controller.** It gets a load report from each segment that has traffic, every 5 s: the publish calls,
the messages, the bytes, the commit latency, and the bytes that the segment holds. It does these actions:

- It increases `lanes` at once when a lane is above its budget (Section 4.14). It decreases `lanes` after 30
  minutes of low load.
- It sets `T` from the bytes each second of a lane: `T = 10 min` above 100 KB/s, `T = 1 h` above 2 KB/s, and
  `T = 24 h` below. Thus an idle queue has one segment for each lane each day. A change of `T` starts a new window
  epoch 2 minutes later, so that the segments of the new epoch can be prepared first.
- It writes the lane map to the catalog and to the mirror.

When the lane controller is down, the lane map does not change. Publishers can still use `2 * L` lanes.

### 4.5 Segments: the publish path

The name of a segment is `seg/<queueId>/<region>/<lane>/<window>`. The publisher gets the stub with the location
hint of the region and the jurisdiction of the queue (Section 4.12).

A segment has these tables:

```sql
CREATE TABLE entry (
    entry_id     INTEGER PRIMARY KEY,
    n            INTEGER NOT NULL,
    published_ms INTEGER NOT NULL,
    idx          BLOB    NOT NULL,  -- for each message: offset, length, deliverAt, attribute bytes
    body         BLOB    NOT NULL   -- the messages
) STRICT;
CREATE TABLE seg_state (
    id         INTEGER PRIMARY KEY CHECK (id = 1),
    sealed_ms  INTEGER,             -- set one time, never cleared
    lane_epoch INTEGER NOT NULL,    -- the newest lane map epoch that the segment saw
    bytes      INTEGER NOT NULL,
    r2_key     TEXT                 -- set after an offload
) STRICT;
CREATE TABLE park (cursor TEXT PRIMARY KEY, after_entry INTEGER NOT NULL) STRICT;
```

The publish steps:

1. The segment checks the call: the window is open on its clock, the lane is below `burstLanes` of the newest lane
   map that it knows, and its queue of calls that wait for a commit has less than 4 MiB. Else it answers `sealed`,
   `retired` with the newest lane map, or `overloaded`.
2. It adds the messages of the call to the next group. A group closes at 1 MiB, and the calls after that wait for
   the group after it.
3. When no commit is in flight, it writes the next group as one `entry` row in one `transactionSync`. A commit
   takes tens of milliseconds, so the group collects the calls that arrive during the commit before it.
4. It calls `ctx.storage.sync()`. Then it answers each publish of the group with its message IDs, and it answers
   each long poll of a cursor (Section 4.7). The output gate also holds each answer until the entry is durable.
5. It sends `wake` to each cursor in `park`, and it deletes the `park` row when the cursor answers.

A message ID is `(region, lane, window, entry_id, index in the entry)`. It gives the address of the cursor of each
subscription without a lookup.

**The seal.** The segment accepts an append only in `[windowStart - 30 s, windowEnd + 30 s)` of its own clock. The
first call or alarm after `windowEnd + 30 s` writes `sealed_ms`. After that, the segment answers each append with
`sealed`, and the publisher sends the message to the segment of the next window. When the segment has more than
8 GB, it answers `overloaded`, and the lane controller adds lanes.

**A segment with no state.** A segment that has no `seg_state` row and whose window ended more than 30 s ago answers
each read with `{ entries: [], final: true }`, and writes nothing. That segment got no message, or it was deleted
(Section 4.11). Thus a deleted segment needs no tombstone.

**Preparation.** A publish must not be the first call to a segment, because a creation takes a few hundred
milliseconds:

1. When a segment gets its first append, it sets its alarm for `windowEnd - 60 s`.
2. The alarm calls `prepare` on the segment of the next window, with the location hint. A segment that got no append
   in its window does not prepare the next one, so the chain of an idle lane stops.
3. The lane controller calls `prepare` on the segments of the current and the next window of each lane in
   `[0, burstLanes)`, before it writes a lane map that adds lanes, and before each new window epoch.
4. A lane whose chain stopped pays the creation time on its next publish, a few hundred milliseconds. With
   `T = 24 h`, this happens at most one time each day for each lane.

**The alarm.** A segment has one alarm. The alarm handler runs each due task (prepare, seal, offload, deletion,
`wake` again), sets the alarm for the earliest next task, and catches each error. It sets the alarm before it runs
the tasks, so an error in a task cannot stop the alarm.

### 4.6 Delayed messages

A delayed message has `deliverAt = publishTime + delay`. The delay comes from the message or from the delivery
delay of the queue.

- When `delay <= 60 s`, the publisher writes the message to the normal segment with its `deliverAt`. The cursor
  releases it when it is due.
- When `delay > 60 s`, the publisher writes the message to the delay slot
  `delay/<queueId>/<region>/<lane>/<slot>`, where `slot = floor(deliverAt / 10 min)`. The slot length is fixed,
  so a change of `T` does not change the name of a slot.

A delay slot is a segment with these changes:

- It refuses a message when `deliverAt - 60 s` is before its own clock. The publisher then writes the message to the
  normal segment.
- Each answer to a read has `closedThroughMs`. Each message with `deliverAt <= closedThroughMs` is in an entry that
  is durable now. The slot computes it as follows. When no call waits, it is `now + 60 s`. Else it is the time of
  the oldest call that waits, plus 60 s. This is correct on the clock of the slot alone: each call after that time
  has a `deliverAt` more than 60 s after its arrival.
- It seals at `slotEnd - 60 s`.
- When it gets its first append, it prepares the next delay slot. Thus a queue with a fixed delivery delay always
  has its next slot ready. A random delay can hit a slot that is not prepared, and that publish pays the creation
  time.
- When it gets its first append, it sends `slot(slotId)` to each cursor of its lane, from the subscriptions in its
  stored config. It sends the call again from its alarm until each cursor answers. A cursor reads only the slots that
  it knows, so an idle lane has no read of an empty slot.

The cursor reads a delay slot as a log, by `entry_id`, the same as a normal segment. It releases a message when
`deliverAt <= min(now, closedThroughMs)`. A slot holds at most one window of delayed messages, and the lane budget
limits its bytes: at 2 MB each second, one slot holds at most 1.2 GB. A read answers at most 4 MiB, so a cursor
reads a large slot in pages.

A delayed message never makes a hole in the acknowledgements of a normal segment, because it is not in the normal
segment. This avoids the growth of the acknowledgement ranges that a delay causes in Pulsar.

### 4.7 Cursors: reads, leases, acknowledgements, and retries

The name of a cursor is `cur/<queueId>/<subId>/<region>/<lane>`. It has the location hint of the region, so it is
near its segments.

**The start position.** A cursor gets its start from the catalog when it starts with no state:

- The cursor of a new subscription starts at the oldest window and slot of its lane that still have data, back to
  the retention. It gets the list from the lane controller, which has a report of each segment and slot that holds
  data (Section 4.11). When the lane controller is down, the cursor reads each window name of the lane maps back to
  the retention, and a read of a window with no data answers final with no write. Thus the first subscription of a
  queue gets the messages that waited for it. Each subscription gets each message published after its creation
  (Section 4.11).
- A cursor that a `wake` starts reads from the window of the `wake` and each older window of the lane that is not
  final.

Thus a cursor can always start from the catalog, and `prepare` only makes the first message faster.

**Reads.** The cursor reads the index of each open window of its lane at the same time. Messages have no order,
so one window that is slow or unavailable does not stop the others:

1. It sends a long poll `read(afterEntry, maxBytes)` to each window that is not finished: normally the current
   window, the previous window until it seals, and the delay slots that are due within 60 s. The segment answers
   with the `idx` column of the entries after `afterEntry`, not the bodies. It answers when it has new entries
   and 50 ms passed since its last answer to this cursor, or after 20 s. Thus each cursor sends at most 20 reads
   each second to a segment.
2. A window is finished when the segment is sealed, or final, and the cursor read each entry.
3. When a lane has no new message for 60 s, the cursor sends `park(afterEntry)` to the current window and stops the
   long poll. The segment answers at once when it has later entries. Else it writes a `park` row. On the next
   commit it sends `wake`, and it sends `wake` again from its alarm until the cursor answers.
4. A parked cursor also polls each 60 s, doubled after each empty poll, at most each hour. This is a fallback for a
   lost `wake`.
5. A cursor writes its read position, `(window, afterEntry)`, with its next commit.

**Memory.** The cursor keeps an index entry (about 64 bytes) for each message that it read and did not acknowledge.
It keeps at most 50,000 of them, about 3 MB, and stops its reads above that. This cap counts the leased messages,
the messages in retry within 60 s, and the due messages. The bodies stay in the segment.

**Leases.** A broker calls `lease(maxMessages, maxBytes, leaseMs)`. The cursor:

1. selects due messages: retries first, then delayed messages that are due, then new messages,
2. reads their bodies from the segments with one call for each segment,
3. writes one `lease` row: the lease ID, the message IDs, the attempt number of each message, and the deadline,
4. answers with the messages after the row is durable.

A lease is 30 s by default. A push broker extends it every 10 s while an invocation runs (Section 4.8). A pull
consumer sets its visibility timeout, at most 15 minutes, and can extend it with the lease ID.

**Acknowledgements.** A call `ack(messageIds)` or `nack(messageIds, retryDelay)` goes to the cursor that the message
ID names. The cursor adds the calls to a group, and writes the group as one `ack_log` row with its next commit. In
memory, it keeps a bitmap for each window. Each 60 s, or each 100,000 acknowledgements, it writes the bitmap of each
changed window as one checkpoint row, and deletes the `ack_log` rows that the checkpoint covers. An acknowledgement
of an earlier lease of the message also acknowledges it. `extend` needs the current lease ID.

**Retries.** A `nack` or an expired lease increases the attempt number of the message. The cursor writes one `retry`
row for each `nack` call or expiry, with the attempt numbers and the due time. The due time comes from the retry
delay, or from an exponential backoff of 10 s to 600 s.

**The dead-letter queue.** When the attempt number is above `max_retries`, the cursor publishes the messages to the
dead-letter queue in batches, with the normal publish call, and acknowledges them after the publish answers. When
that publish fails, the messages stay in `retry` with backoff, until the retention of the queue ends.

**Recovery.** After a restart, the cursor rebuilds its memory from its tables and from the segments:

- A message is acknowledged when its bit is set in the checkpoint or in `ack_log`.
- A message is leased when a `lease` row that is not expired has it. It is due again at the deadline of that row,
  with its attempt number.
- A message is in retry when a `retry` row has it.
- Each other message after the start position is due now.

The cursor deletes a `lease` row when each message of the row is acknowledged or in a newer row.

**The alarm.** A cursor sets its alarm for the earliest of these: the first lease deadline, the first retry, the
first due delayed message, the next fallback poll, and the next checkpoint. An idle cursor with no lease and no
retry sets only the fallback poll.

**Expiry and purge.** The cursor skips a message that is older than the retention of the queue, counted from its
`deliverAt`. The cursor treats each message published before the purge time of the subscription as acknowledged.

**Done windows.** When each message of a finished window is acknowledged or expired, the cursor sends `done(subId)`
to the segment and drops the bitmap of the window. A cursor deletes itself when its subscription is deleted, or when
its lane is at or above `burstLanes` and it has no window that is not done. A later `wake` starts it again from the
catalog.

### 4.8 Brokers: push delivery

A push subscription has `B` brokers, `brk/<queueId>/<subId>/<index>`, with the location hint of its delivery
region. Section 4.9 gives `B` and the loops of each broker.

**Finding work.** Lane `k` of region `r` has two preferred brokers, from a hash of `(r, k)`. When a cursor has due
messages and no lease call in progress, it sends `ready(dueCount, oldestAgeMs)` to its two preferred brokers. A
broker keeps the ready cursors in memory, and leases from the cursor with the oldest message first. A broker with
free loops and no ready cursor leases from 2 random cursors of the subscription, each 1 s. Thus each broker can serve
each lane, and the preference only spreads the work.

**The push loop.** Each loop does these steps:

1. It takes messages from the broker buffer. When the buffer has less than one batch, the broker leases more: at most
   `2 * loops * max_batch_size` messages in the buffer. It waits at most `max_batch_timeout` for a full batch.
2. It invokes the consumer Worker with the batch.
3. While the invocation runs, the broker extends the leases of the batch every 10 s, with one call for each cursor.
4. It sends the acknowledgements and the retries of the result to the cursors. The broker groups them for 50 ms,
   with one call for each cursor.

When the broker fails, its leases expire within 30 s, and the cursors deliver the messages again.

**Flow control.** When the consumer fails or its latency increases, a loop waits before its next invocation, from
100 ms to 60 s, and halves the wait after each success.

**Liveness.** A broker sets an alarm each 30 s while it has a loop or a lease. The alarm starts the loops again after
an eviction or a deploy. A broker with no work sets no alarm. A `ready` call starts it again.

### 4.9 The concurrency limit of a push consumer

The rule: a broker starts an invocation only when its running invocations are below its loop count. The loop counts
of the brokers add up to `max_concurrency`.

- `P = loopsPerBroker` comes from the subscription item, default 6, so all brokers read the same `P`.
- `B = max(min(2, max_concurrency), ceil(max_concurrency / P))`. Thus a subscription with a limit of 2 or more has
  2 brokers, and one broker failure does not stop it.
- Broker `i` runs `floor(max_concurrency / B)` loops, plus 1 when `i < max_concurrency mod B`.

Thus the limit holds by construction, with no shared counter, in all regions.

**A change of the limit.** A broker reads its subscription with a consistent `getItem` every 5 s while it has work,
and the catalog push target tells it at once. After a decrease, the broker starts no new invocation above its new
loop count, and the invocations that run finish (Requirement 9). After an increase, the push target Worker calls
`prepare` on the new brokers. A broker with an index at or above the new `B` stops its loops after their current
invocation.

**When the catalog is unavailable.** A broker keeps the last value that it read, and it stores the value in its own
storage. A decrease that commits while the partition is unavailable to a broker applies when the broker can read
again. Requirement 10 accepts this.

### 4.10 Pull delivery

The pull API `pull(subscription, maxMessages, visibilityTimeoutMs)` goes to a pull broker of the region of the caller,
`pbrk/<queueId>/<subId>/<region>/<index>`. The count of pull brokers in a region comes from the pull call rate: one
broker for each 300 pull calls each second, at least 1. The lane controller sets it in the lane map.

A pull broker gets `ready` calls as a push broker does, from the cursors of all regions. It leases from the cursors of
its own region first, then from the cursors of the other regions. When it has no due message, it holds the pull call
for at most the wait time of the caller.

Each message in the answer has a receipt: the message ID, the lease ID, and an HMAC of both with the subscription.
`ack`, `nack`, and `extend` go from the API Worker straight to the cursor that the receipt names. The API Worker checks
the HMAC and that the subscription is the subscription of the authenticated call.

### 4.11 Retention, deletion, and the backlog cap

**Deletion of a segment.** A segment deletes itself when one of these is true:

1. **Done.** The segment is sealed, `sealed_ms` is more than 5 minutes ago, the queue has at least one subscription,
   and each subscription created before `windowEnd + 30 s` sent `done`. The segment reads the subscriptions with a
   consistent `queryItems` of the catalog at this time, not from a cache.
2. **Retention.** The time is after `sealed_ms + retention` for a normal segment, or after `slotEnd + retention` for
   a delay slot. The segment reads the retention again when the alarm fires, so a change of the retention applies.

A subscription created after that read has a creation time after `sealed_ms + 5 min`, so it starts after the window.
The 5 minutes also cover the clock difference between the catalog writer and the segment. A queue with no
subscription keeps each segment until the retention (Requirement 6).

To delete, the segment deletes its R2 object when it has one, and then calls `deleteAll()`. After that, it answers
each read as a segment with no state (Section 4.5).

**A deleted subscription or queue.** A deleted subscription is not in the consistent read, so it does not hold a
segment. Its cursors and brokers delete themselves when their alarm reads the deleted state. A deleted queue stops
each chain of preparation, and each of its objects deletes itself at its next alarm or call.

**The backlog cap.** Each queue has `maxBacklogBytes` in the catalog. Each segment sends its bytes to the lane
controller with its load report, one time when it seals, and one time when it is deleted. Each report has the segment
name, so a report sent again counts one time. When the sum is above the cap, the lane controller writes
`acceptPublishesUntilMs` to the lane map as a time in the past, and publishers answer `backlog_full`. Else it writes a
time 60 s ahead, again each 30 s. When the lane controller is down, the time passes and publishes go on. The cap is
approximate: it can go over by the publishes of one cache TTL.

**The optional offload to R2.** A queue can set `offloadAfter`, for example 1 hour. When a sealed segment is older than
`offloadAfter` and it is not done, the segment does these steps:

1. It writes its entries to one R2 object, `<queueId>/<region>/<lane>/<window>`, in the bucket of the jurisdiction of
   the queue, with an index of the entries at the end.
2. It reads the object back and compares its length and its checksum.
3. It writes `r2_key`, and deletes the `entry` rows in chunks of 1,000 rows.
4. It answers the reads of the cursors with range reads of the object.

The object is written one time and never changed, so no reader can see a partial object.

### 4.12 Regions and jurisdictions

Publishers are global. A publish from Sydney to a segment in western North America has a round trip of about 150 ms
before the commit. To keep the publish below 300 ms for all publishers, a queue can have more than one publish region:

- Each region has its own lane map, lane controller, and mirror.
- A publisher uses the region nearest to its colo. When all tries in that region fail, it uses the next region.
- The segments and the cursors of a region have the location hint of that region.
- The brokers of a subscription lease from the cursors of all regions (Sections 4.8 and 4.10). Thus a consumer gets
  the messages of all regions, and one concurrency limit covers all regions.

A queue with a jurisdiction gets each namespace through `namespace.jurisdiction(j)`, as `shared/do-stubs.ts` does
in FokosDB, and it can use only the regions of its jurisdiction. Its R2 bucket has the same jurisdiction.

### 4.13 Failures and their effect

| Failure | Effect |
| --- | --- |
| One segment | Publishes go to other lanes, with one more try. The cursors read the other windows of the lane. The messages in the segment wait until it is back. No message is lost. |
| One delay slot | The delayed messages of one lane and 10 minutes are late until it is back. |
| One cursor | One subscription stops on one lane: `1 / L` of its messages. Other subscriptions and lanes continue. |
| One broker | The other brokers continue with their loops. The leases of the broker expire within 30 s, and other brokers get the messages. The subscription runs below its limit until the broker is back. |
| All brokers of a subscription with `max_concurrency = 1` | Push stops for that subscription until the broker is back. |
| Lane controller | The lane map does not change. Publishers can use `2 * L` lanes. The backlog cap stops after 60 s. |
| Catalog partition | Callers use the cache, their own storage, and the mirror. Config changes fail. |
| A region | Publishers use another region. Messages in the region wait. Brokers continue with the other regions. |
| Consumer Worker | Leases expire, messages come back with backoff, and then go to the dead-letter queue. Other subscriptions continue. |
| Dead-letter queue | The messages stay in retry until the retention ends. |

No row in this table stops a whole queue, except the loss of all lanes of all regions.

### 4.14 Capacity and cost

The budget of one lane is the lowest of these numbers. Each is below the limits of Section 1.2:

- 300 publish calls each second.
- 2,000 messages each second.
- 2 MB each second of messages.

The calls to one segment at the budget: 300 publishes, at most 200 index reads (10 cursors, 20 each second), the
body reads of the leases (about 10), and the load report. That is about 510 calls each second, half of the soft limit.
A segment has at most one commit in flight, so it makes 15 to 50 commits each second.

The calls to one cursor at the budget: at most 20 reads each second for each open window, about 4 leases, 4 extend
calls, and 4 acknowledgement calls each second with leases of 500 messages. The acknowledgement groups of the brokers
keep a cursor at or below 20 acknowledgement calls each second for each broker that serves it.

For 100,000 messages each second of 1 KB to 4 KB:

| Publish calls | Limit | Lanes `L` | Cursors (10 subscriptions) |
| --- | --- | --- | --- |
| One message in each call | 300 calls each second | 334 | 3,340 |
| `sendBatch` of 100 messages, 1 KB | 2,000 messages each second | 50 | 500 |
| `sendBatch` of 100 messages, 4 KB | 2 MB each second | 200 | 2,000 |

Rows written each second, with one message in each publish call, 10 subscriptions, and consumer batches of 100:

| Path | Rows written each second |
| --- | --- |
| Publish: one `entry` row for each commit, 334 lanes at 50 commits | 16,700 |
| Leases: one row and one delete for each lease of 500 messages | 4,000 |
| Lease extends: about one for each invocation every 10 s | 1,000 to 5,000 |
| Acknowledgements: one `ack_log` row and one delete for each group | 20,000 to 70,000 |
| Checkpoints, read positions, alarms, reports | about 2,000 |
| Deletion (`deleteAll()`) | 0 |
| Total | about 44,000 to 98,000 |

The acknowledgement path is the largest cost, and it depends on the group size of the brokers. A consumer batch of 10
messages moves the total to the high end.

Storage in the normal case is a few windows of each lane. When all consumers stop for 7 days at 100,000 messages each
second of 4 KB, the queue holds 242 TB. The backlog cap and the offload to R2 (Section 4.11) limit this.

An idle queue with 1 lane and `T = 24 h` creates 1 segment each day, and its 10 cursors each send 1 `park` and about
24 fallback polls each day.

### 4.15 Latency budget

The commit time is tens of milliseconds. The numbers are for the median commit. A p99 commit adds to each step that
waits for a commit. The p99 of a commit in production is an open question (Section 6).

Publish, inside one region:

| Step | Time |
| --- | --- |
| Worker to segment | 5 ms to 40 ms |
| Wait for the commit in flight | 0 to one commit |
| Commit and `sync()` | one commit |
| Total | about 30 ms to 150 ms, plus the time from the publisher to its colo |

Push delivery, from the commit to the invocation of the consumer:

| Step | Time |
| --- | --- |
| Segment answers the long poll of the cursor | under 50 ms |
| Cursor sends `ready` to the broker | 5 ms in the region, up to 150 ms across regions |
| Lease: body read, wait for the commit in flight, commit of the lease row | 30 ms to 130 ms |
| Broker batch window (`max_batch_timeout`) | the setting of the subscription, for example 50 ms |
| Broker to consumer Worker | under 10 ms |
| Total | about 130 ms to 250 ms in one region, up to 400 ms across regions |

The broker buffer removes the `ready` and the lease steps for most messages when the subscription has traffic. A
delayed message has an error below 100 ms on its `deliverAt`.

### 4.16 Invariants

1. A segment answers a publish only after the entry of the message is durable.
2. A cursor reads an entry only after it is durable.
3. A segment that wrote `sealed_ms` never accepts an append again.
4. A segment with no state accepts no append after its window, and answers each read as final.
5. A delay slot never answers a read with `closedThroughMs` past a message that is not durable.
6. A cursor gives a lease to a broker only after the lease row is durable.
7. Two brokers never hold a lease of the same message at the same time.
8. A segment is deleted only when each subscription is done with it, after a consistent read of the subscriptions,
   or after its retention.
9. A cursor can always start again from the catalog. A cursor deletes itself only when it has no window that is not
   done.
10. The sum of the loop counts of the brokers of a subscription is at most `max_concurrency`, apart from the stale
    period of a change.
11. No FokosDB item of the catalog changes its sort key.

## 5. Alternative options

### 5.1 Messages as FokosDB items

Each publish call writes one item that holds its messages. A client sends each write directly to the leaf partition,
so the throughput grows with the leaf count, and a split by throughput can spread the load. The key of the item has
two choices:

- **One hash key for each lane and window, with an increasing sort key.** A cursor reads the window in order with
  `queryItems`. But each new write goes to the last range partition of the hash key (E8). The lane then gets the
  throughput of one Durable Object, the same as a segment, but with splits and imports on the write path.
- **A new hash key for each publish call.** The writes spread over all leaf partitions. But the messages of a lane are
  no longer together, and a cursor needs a scan or an index to find them.

The design of the segment is possible inside FokosDB, but each of these needs a change of FokosDB:

- **Group commit.** Each request to a partition is its own transaction. With one message in each publish call, a
  partition writes 2 rows for each message (E7): 200,000 rows each second, against 16,700 for the segments.
- **A tail read.** A partition has no long poll of new items, so a cursor must poll.
- **A lane of its own.** Hash keys share a partition until a size split, so a hot lane slows the other lanes of its
  partition, and a split copies the data of all of them when the partition is hot (E8).
- **Deletion.** The TTL sweep deletes each item as a row written. `deleteAll()` of a segment costs nothing for each
  row, and no merge exists to remove the empty leaves after a peak.

A segment never splits and never copies data: a new window starts in a new Durable Object. The cost is that this
design adds its own routing outside `FokosShardingRuntime`: the lanes, the lane controller, the chains of preparation,
and the deletion. The routing is simple, because a message has no key: any lane accepts any message, and a name comes
from the clock.

### 5.2 Subscription state in the segment

Each segment holds the bitmaps, the leases, and the retries of each subscription for its window. The deletion is then
local and atomic, and no cursor exists. Rejected: each lease, extend, and acknowledgement call of 10 subscriptions
goes to the segment, on top of the publishes. A segment then reaches its request limit at a fraction of the lane
budget, and the queue needs more lanes. A cursor takes that load away from the publish path.

### 5.3 A fixed count of partitions for each queue

This is the partitioned topic of Pulsar. The user chooses the count, and the count is hard to change. Lanes give the
same structure with a count that the lane controller changes, because a message has no key.

### 5.4 One subscription Durable Object for each subscription

One object holds all acknowledgements of a subscription. At 100,000 messages each second, it gets more calls than one
Durable Object can take. Cursors for each lane remove this limit.

### 5.5 A broker pool for each region, with loans of concurrency between regions

Each region has its own brokers and a share of `max_concurrency`, and an allocator lends unused loops between regions.
Rejected: a share rounds down to 0 for a small limit, a pull consumer in one region misses the other regions, and a
loan that expires does not stop an invocation that runs, so the sum can go above the limit. One broker pool that leases
from all regions has none of these problems.

### 5.6 A global counter for `max_concurrency`

One Durable Object counts the running invocations. Each invocation needs two calls to it, and its failure stops all
push delivery. The static loop counts need no counter.

## 6. Open questions

1. What is the byte throughput of one segment in production? The 2 MB each second of the lane budget depends on it.
2. What are the p99 and the p99.9 of a commit in production? The latency budget of Section 4.15 uses the median.
3. Does an RPC call from a Durable Object to a Worker or another Durable Object count toward the 6 connections? Local
   workerd ran 24 calls at the same time without a queue (E5). The default `loopsPerBroker` depends on the answer.
4. Does retention count from the publish time or from `deliverAt` for a delayed message? This RFC uses `deliverAt`.

## 7. References

- [ATC 2023, Idziorek et al.](https://www.usenix.org/system/files/atc23-idziorek.pdf) and
  [ATC 2022, Elhemali et al.](https://www.usenix.org/system/files/atc22-elhemali.pdf): the DynamoDB papers that FokosDB
  follows.
- Apache Pulsar: managed ledgers, managed cursors, delayed message delivery, tiered storage.
- Google Cloud Pub/Sub: the architecture overview, push subscriptions, flow control.
- [Durable Objects limits](https://developers.cloudflare.com/durable-objects/platform/limits/),
  [pricing](https://developers.cloudflare.com/durable-objects/platform/pricing/), and the
  [Queues configuration](https://developers.cloudflare.com/queues/configuration/configure-queues/).

## Appendix A. Experiments in workerd

A scratch vitest project ran in local workerd (`@cloudflare/vitest-plugin`, compatibility date 2026-05-23). Local
workerd has no replication, so the times show CPU and RPC costs only. The rows written and the storage sizes are exact.

**E1. The storage layout of a segment.** Each row of the table is one run with the same payload bytes.

| Message size | Messages | Layout | Rows written | Database bytes / payload bytes |
| --- | --- | --- | --- | --- |
| 1 KB | 20,000 | one row for each message | 20,000 | 1.34 |
| 1 KB | 20,000 | one row for each 100 messages | 200 | 1.01 |
| 1 KB | 20,000 | one row for each message, `WITHOUT ROWID` | 20,000 | 4.57 |
| 4 KB | 5,000 | one row for each message | 5,000 | 1.13 |
| 4 KB | 5,000 | one row for each 100 messages | 50 | 1.00 |
| 500 KB | 40 | one row for each message | 40 | 1.00 |

**E2. Group commit.** A group commit with `sync()` works with calls that are in flight at the same time: 2,000 calls
made 744 commits locally. In production each commit is slower, so each group is larger.

**E3. RPC cost.** One segment answered about 1,000 calls each second one after another, and 3,000 to 4,000 calls each
second with 50 in flight, for payloads up to 4 KB. With 500 KB payloads, it moved 300 MB to 660 MB each second.

**E4. Long poll.** A cursor long poll answered 5 ms after the append that it waited for.

**E5. Outgoing calls.** A Durable Object sent 24 calls of 200 ms at the same time. All ended after 245 ms.

**E6. `deleteAll()`.** The database size went from 4.6 MB to 4 KB.

**E7. FokosDB writes.** A `putItem` of 1 KB wrote 2 rows. A `batchWriteItems` of 100 items wrote 200 rows. A
`deleteItem` wrote 1 row.

**E8. One hot hash key in FokosDB.** 3,000 puts of 4 KB to one hash key, with increasing sort keys, and a split size of
2 MB. The hash key was promoted, and its range tree split. 15 partitions served the writes. The serving partition
changed 14 times, so each partition served one contiguous block. Writes 2,000 to 3,000 went to 6 partitions in blocks
of 131, 218, 215, 214, 215, and 7. The writes got `partition_migrating` during the imports.
