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
  - [4.4 Lanes and windows](#44-lanes-and-windows)
  - [4.5 Segments: the publish path](#45-segments-the-publish-path)
  - [4.6 Delayed messages](#46-delayed-messages)
  - [4.7 Delivery state in the segment](#47-delivery-state-in-the-segment)
  - [4.8 Pointers](#48-pointers)
  - [4.9 Brokers: push delivery](#49-brokers-push-delivery)
  - [4.10 The concurrency limit of a push consumer](#410-the-concurrency-limit-of-a-push-consumer)
  - [4.11 Pull delivery](#411-pull-delivery)
  - [4.12 Retention, deletion, and the backlog cap](#412-retention-deletion-and-the-backlog-cap)
  - [4.13 Regions and jurisdictions](#413-regions-and-jurisdictions)
  - [4.14 Failures and their effect](#414-failures-and-their-effect)
  - [4.15 Capacity and cost](#415-capacity-and-cost)
  - [4.16 Latency budget](#416-latency-budget)
  - [4.17 Invariants](#417-invariants)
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
  is possible. No merge exists. `rootTreesN` never changes after the table has data.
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
- `FokosDBTopologyCache` serves only topologies, with `max-age=10` (`server/topology-entrypoint.ts`).
- Push targets send the latest image of each changed item to a Worker or a Durable Object.

### 1.4 Glossary

| Term | Meaning |
| --- | --- |
| Queue | The object that publishers send messages to. |
| Subscription | The delivery state of one consumer of a queue. A queue has 1 to 10 subscriptions. Each subscription gets each message published after its creation. |
| Default subscription | The subscription that the creation of a queue makes. A consumer that is attached later uses it. |
| Consumer | The code that receives the messages of one subscription: a Worker (push) or an HTTP client (pull). |
| Region | A location hint group, for example `weur`. A queue has one or more publish regions. |
| Lane | One of the parallel append lines of a queue in one region. |
| Window | One hour of time, `floor(now / 1 h)`. Each lane has segments for each window. |
| Segment | A Durable Object that holds the messages of one lane in one window, and the delivery state of each subscription for those messages. |
| Part | One segment of a lane and a window. A window has part 0, and more parts when a part is full. |
| Entry | One row of a segment. It holds the messages of one group commit, and an index of them. |
| Delay slot | A segment that holds the delayed messages of one lane that are due in one window. |
| Pointer | A Durable Object for one subscription and one lane. It holds the list of segments that have messages that the subscription did not finish. |
| Broker | A Durable Object that leases messages from segments and gives them to a consumer. |
| Lease | The right of one delivery to hold a message until a deadline. |
| Lane controller | A Durable Object for each queue and region that sets the lane count. It is not on the message path. |
| Catalog | The FokosDB table that holds the queues and the subscriptions. |

## 2. Goals and requirements

1. One queue takes 50,000 to 100,000 messages each second. The average message is 1 KB to 4 KB. A message is
   at most 500 KB.
2. A publish answers in less than 300 ms, after the message is durable. The first publish to a lane in a window
   that had no message can take a few hundred milliseconds more, because it creates a Durable Object.
3. A push consumer gets a message less than 1 s after its publish, and less than 500 ms when possible.
4. A visibility timeout is at most 15 minutes.
5. A publisher can delay a message by at most 24 hours. A queue can delay all its messages.
6. A queue keeps an unacknowledged message for its retention period, at most 7 days and at least 60 s. No replay
   of acknowledged messages.
7. Each subscription gets each message published after its creation. The creation of a queue makes the default
   subscription. Thus a queue with no consumer keeps its messages until a consumer is attached or the retention
   ends.
8. A queue has at most 10 subscriptions. Each subscription has its own acknowledgements, visibility timeouts,
   retries, and dead-letter queue.
9. A subscription delivers to a push consumer (a Worker) or to pull consumers (HTTP). A pull consumer in any
   region gets the messages of all publish regions.
10. A push subscription starts no new consumer invocation above its `max_concurrency`. After a decrease, the
    invocations that run can finish. After a change, the old value can apply for some seconds. Delivery can be
    below the limit for some seconds while it adapts.
11. When the catalog is unavailable, push delivery continues with the last known `max_concurrency`.
12. A lease of a push delivery that expires with no result from the consumer does not count toward `max_retries`.
13. Delivery is at least once. There is no order between messages. There is no publish deduplication.
14. Publishers are global.
15. No single Durable Object is on the path of each message of a queue. The failure of one Durable Object stops at
    most one lane of one queue.
16. The priority is durability, then reliability, then availability, then performance.

## 3. Milestones

1. **Catalog and lanes in one region.** The FokosDB catalog, the lane controller, segments, and the publish path.
   Exit: 100,000 messages each second into one queue, measured in production, with the publish latency, and the
   call budget of one segment of Section 4.15.
2. **Delivery state, pointers, and pull delivery.** Leases, acknowledgements, retries, pointers, and the pull API.
   Exit: 10 subscriptions at 100,000 messages each second with no lost message under Durable Object resets.
3. **Brokers and push delivery.** Brokers, the push loop, and `max_concurrency`.
4. **Delayed messages, retention, and deletion.** Delay slots, deletion, and the backlog cap.
5. **Many regions.** Regional lanes.
6. **Optional: offload to R2.** Sealed segments that wait for a slow consumer move their entries to R2.

## 4. Proposed solution

### 4.1 High-level overview

```mermaid
flowchart LR
    P(Publisher Worker) -->|publish| S1[(Segment lane 0, window w)]
    P -->|publish, another lane on failure| S2[(Segment lane 1, window w)]
    P -->|delay > 60 s| D[(Delay slot lane 1, window v)]
    S1 -->|announce| PA[Pointer sub A, lane 0]
    S2 -->|announce| PB[Pointer sub A, lane 1]
    D -->|announce| PB
    PA -->|ready| B1[Broker sub A]
    PB -->|ready| B1
    B1 -->|lease, ack| S1
    B1 -->|lease, ack| S2
    B1 -->|invoke, at most max_concurrency| W(Consumer Worker)
    PC(Pull consumer) -->|pull| B2[Pull broker sub B]
    B2 -->|lease| S1
    PC -->|ack by signed receipt| S1
    CAT[(FokosDB catalog)] -.->|config| P
    CAT -.-> S1
    CAT -.-> B1
    LC(Lane controller) -.->|lane count| P
```

The design has three parts:

1. **Segments.** A queue spreads its messages over `L` lanes in each region. Each lane has one segment for each
   hour. A segment is an append-only Durable Object. It also holds the delivery state of each subscription for its
   own messages: the acknowledgements, the leases, and the retries. Thus a lease is one local transaction, and a
   segment decides its own deletion. Messages have no key and no order, so a publisher can write a message to any
   lane.
2. **Pointers.** A pointer holds, for one subscription and one lane, the list of segments that have messages that
   the subscription did not finish. A segment announces itself to the pointers when it gets its first message.
3. **Brokers.** A broker leases batches directly from segments and gives them to a consumer. A push broker
   invokes the consumer Worker. A pull broker answers HTTP pull calls. Pointers tell brokers where the due
   messages are.

FokosDB holds the catalog. No Durable Object of the catalog is on the path of a message. The names of segments,
delay slots, pointers, and brokers are computed. The window length is fixed, so no caller needs a lane map to
compute a name.

### 4.2 What we take from Pub/Sub and Pulsar

| Idea | Source | Use in this design |
| --- | --- | --- |
| Ledgers that roll over, written once and deleted as a whole | Pulsar (BookKeeper ledgers) | A segment for each lane and hour. Deletion is one `deleteAll()`, not one delete for each message. |
| Batch entries: one storage entry holds many messages | Pulsar | One row for each group commit (Appendix A, E1: 100 times fewer rows written for 1 KB messages). |
| Each message is stored one time, and each subscription keeps its own acknowledgements | Pulsar (managed cursor) | 10 subscriptions share the entries of a segment. Each has its own bitmap in the segment. |
| A delayed delivery index in time buckets | Pulsar (bucket-based delayed delivery) | Delay slots for each hour, with due buckets of 10 s. |
| No partitions visible to the user, and automatic scaling | Pub/Sub | The lane controller sets the lane count from the load. |
| Publish in the nearest region | Pub/Sub (publishing forwarders) | Regional lanes (Section 4.13). |
| Leases with an ack deadline that the consumer can extend | Pub/Sub | Leases in the segment, extended by the lease ID. |
| One delivery pool for a subscription across all regions | Pub/Sub | One broker pool for each subscription. |
| Push flow control that adapts to the consumer | Pub/Sub | Brokers reduce the batch rate when the consumer fails or is slow. |
| Retry policy with backoff, and a dead-letter topic | Pub/Sub | A retry schedule in the segment, and a dead-letter queue. |

### 4.3 The catalog in FokosDB

The catalog is one FokosDB table for all queues of all accounts. Cloudflare has millions of queues, so the
catalog must scale without a central Durable Object. FokosDB gives that, with strong consistency and transactions.

| Hash key | Sort key | Data |
| --- | --- | --- |
| `q#<queueId>` | `config` | State (`active` or `deleted`), retention, delivery delay, regions, jurisdiction, `minLanes`, backlog cap, config version. |
| `q#<queueId>` | `sub#<subId>` | The subscription: state, `startMs`, type, consumer, `max_batch_size`, `max_batch_timeout`, `max_concurrency`, `loopsPerBroker`, delivery region, visibility timeout, retry policy, dead-letter queue, purge time. |
| `acct#<accountId>` | `q#<queueName>` | The queue ID. |

Rules:

- Each sort key is fixed. No operation changes a sort key, so no item moves to another partition.
- The creation of a queue writes `config` and the default subscription in one `transactWriteItems`. The creation
  of each other subscription writes the subscription and a new config version in one `transactWriteItems`.
- `startMs` is the commit time of the creation of the subscription. A subscription owns each window that ends
  after `startMs - 30 s` (Section 4.12).
- A `q#` hash key has fewer than 15 items. An `acct#` hash key has one item for each queue of the account. When an
  account has many queues, FokosDB promotes that hash key to a range tree. This has no effect on the message path.
- A configuration with a cycle of dead-letter queues, or with a dead-letter queue in another jurisdiction, is
  refused when it is written.
- `rootTreesN` is 1,024, sized for the consistent reads of the brokers (Section 4.10): 2 million brokers with work
  send about 33,000 reads each second, about 33 for each partition.

**Reads.** A new cached Worker entrypoint, `QueueCatalogCache`, serves the catalog items with the pattern of
`FokosDBTopologyCache`: Workers Cache with `max-age=5` and stale-while-revalidate of 600 s. The normal staleness is
at most two TTLs, 10 s. These reads are consistent `getItem` or `queryItems` calls, not cache reads:

- A segment reads the subscriptions of its queue at its first append, when a publish carries a config version that
  is newer than its own, at its seal, and before its deletion.
- A broker reads its subscription every 60 s, and when the push target tells it of a change.

Each segment, pointer, and broker stores the last config that it read, in its own storage.

**Changes.** A push target on the catalog sends each change to a Worker. The Worker tells the brokers and the
lane controllers of the queue to read the change at once. When this push fails, the cache applies the change within
10 s, and the consistent read of a broker within 60 s.

### 4.4 Lanes and windows

A window is one hour: `window = floor(now / 1 h)`. The length is fixed, so a publisher computes a segment name from
its clock alone. A segment answers each call with its clock, and the publisher keeps the offset in memory.

**The lane count.** The lane controller of a queue and region, `lc/<queueId>/<region>`, holds `lanes`, the count of
lanes that a publisher uses. It stores the value in its own storage, and serves it through `QueueCatalogCache` with
the same TTLs. It is not in FokosDB. A publisher that cannot get the value uses `minLanes` from the queue config.

A publisher picks a lane as follows:

1. It picks two random lanes in `[0, lanes)`, and it uses the lane with the lower recent latency in the memory of
   its isolate.
2. When the segment answers `overloaded` or the call fails, it sends the message to a random lane in
   `[0, 2 * lanes)` that it did not try.
3. It stops after 3 tries and returns the error.

Any lane accepts any message, also a lane at or above `2 * lanes`. A stale lane count only changes the spread of
the load. A try after a timeout can make a duplicate, because the first segment can commit the message. Delivery is
at least once (Requirement 13).

**The lane controller.** Each segment with traffic sends it a load report every 5 s: the calls, the messages, the
bytes, the commit latency, and the bytes that the segment holds. The controller increases `lanes` at once when a
segment is above its budget (Section 4.15), and decreases it after 30 minutes of low load. When the controller is
down, the lane count does not change, and publishers can still use `2 * lanes` lanes.

**Parts.** A segment is `seg/<queueId>/<region>/<lane>/<window>/<part>`. When part `p` holds 4 GB, it seals itself,
writes `next_part = p + 1`, prepares part `p + 1`, and answers each later append with `sealed(nextPart)`. The
publisher keeps the part of each lane in memory. Thus a lane continues to accept messages when the lane controller
is down, and no segment gets near the 10 GB limit. At the lane budget of 2 MB each second, a window holds 7.2 GB, so
it has 2 parts.

### 4.5 Segments: the publish path

A publisher gets the stub of a segment with the location hint of the region and the jurisdiction of the queue
(Section 4.13).

A segment has these tables. Section 4.7 gives the delivery tables.

```sql
CREATE TABLE entry (
    entry_id     INTEGER PRIMARY KEY,
    first_index  INTEGER NOT NULL,  -- the index of the first message of the entry in the segment
    n            INTEGER NOT NULL,
    published_ms INTEGER NOT NULL,
    due_bucket   INTEGER NOT NULL,  -- 0 in a normal segment; the 10 s bucket of deliverAt in a delay slot
    idx          BLOB    NOT NULL,  -- for each message: offset, length, deliverAt, attribute bytes
    body         BLOB    NOT NULL
) STRICT;
CREATE INDEX entry_due ON entry (due_bucket, entry_id);
CREATE TABLE seg_state (
    id         INTEGER PRIMARY KEY CHECK (id = 1),
    sealed_ms  INTEGER,            -- set one time, never cleared
    next_part  INTEGER,
    config     BLOB    NOT NULL,   -- the last queue config and subscriptions that the segment read
    bytes      INTEGER NOT NULL
) STRICT;
```

The publish steps:

1. The segment checks the call. The window is open on its clock, the part is not sealed, and the calls that wait
   for a commit have less than 4 MiB. Else it answers `sealed(nextPart)` or `overloaded`.
2. When the segment has no `seg_state` row, it reads the queue config and the subscriptions with a consistent read
   (Section 4.3). This call already pays the creation time of the object.
3. It adds the messages of the call to the next group. A group closes at 1 MiB, and the calls after that wait for
   the group after it.
4. When no commit is in flight, it writes the next group in one `transactionSync`: one `entry` row, and the rows of
   the delivery calls that wait (Section 4.7). A commit takes tens of milliseconds, so the group collects the calls
   that arrive during the commit before it.
5. It calls `ctx.storage.sync()`. Then it answers each publish of the group with its message IDs. The output gate
   also holds each answer until the entry is durable.

A message ID is `(region, lane, window, part, entry_id, index in the entry)`. It gives the address of its segment.

**The seal.** The segment accepts an append only in `[windowStart - 30 s, windowEnd + 30 s)` of its own clock. The
first call or alarm after `windowEnd + 30 s` writes `sealed_ms`. After that, the segment answers each append with
`sealed`, and the publisher sends the message to the segment of the next window.

**Announcement.** A pointer learns of a segment only from the segment:

1. At its first commit, the segment writes one `announce` row for each subscription that owns its window, and
   sends `announce(segment)` to the pointer of that subscription and lane.
2. It deletes the row when the pointer answers. Its alarm sends the call again until the pointer answers.
3. When the segment reads the subscriptions again (Section 4.3), it announces itself to each new subscription that
   owns its window. The read at the seal is the last chance for a subscription created during the window.

Thus each segment with a message is known to the pointer of each subscription that owns it. No pointer reads a
segment that did not announce itself, so an empty window costs nothing.

**A segment with no state.** A segment with no row in any table and no group in memory answers each delivery call
with `gone`. Only a deleted segment can get such a call, because a caller knows of a segment only after its
announcement, which comes after its first commit.

**Preparation.** At `windowEnd - 60 s`, the alarm of a segment that got a message calls `prepare` on part 0 of the
next window of its lane, with the location hint. The chain stops after a window with no message. The first publish
to an idle lane then pays the creation time (Requirement 2).

**The alarm.** A segment has one alarm. The alarm handler sets the alarm for the earliest next task, then runs each
due task: prepare, seal, announcement, lease expiry, due retries, deletion. It catches each error, so an error in a
task cannot stop the alarm.

### 4.6 Delayed messages

A delayed message has `deliverAt = publishTime + delay`. The delay comes from the message or from the delivery
delay of the queue.

- When `delay <= 60 s`, the publisher writes the message to the normal segment with its `deliverAt`. The segment
  does not lease it before it is due.
- When `delay > 60 s`, the publisher writes the message to the delay slot
  `delay/<queueId>/<region>/<lane>/<window>/<part>`, where the window is `floor(deliverAt / 1 h)`.

A delay slot is a segment with these changes:

- It refuses a message when `deliverAt - 60 s` is before its own clock. The publisher then writes the message to
  the normal segment.
- A group commit writes one `entry` row for each due bucket of the group. A due bucket is 10 s of `deliverAt`.
- A lease reads only the due buckets with `bucketStart < now`, through the index `entry_due`.
- It seals at `windowEnd - 60 s`. It has parts of 4 GB, as a normal segment. Thus a slot that gets the messages of
  24 hours of publishes for one due hour grows by parts.
- When it gets its first append, it prepares the delay slot of the next window, so a queue with a fixed delivery
  delay has its next slot ready.

**Why a lease never misses a due message.** A message that waits for a commit arrived less than one commit ago, and
its `deliverAt` is more than 60 s after its arrival. Thus each message that is due now is in a committed entry. The
slot needs no clock of another object for this rule.

The cap of the bitmaps and leases of Section 4.7 counts only the messages that are due. A message that is not due
uses only its row on disk.

### 4.7 Delivery state in the segment

Each segment holds, for each subscription that owns its window, the delivery state of its messages:

```sql
CREATE TABLE sub_state (
    sub_id     TEXT    PRIMARY KEY,
    done       INTEGER NOT NULL,   -- 1 when each message is acknowledged or expired
    checkpoint BLOB                -- the bitmap at the last checkpoint, as ranges
) STRICT;
CREATE TABLE ack_log (seq INTEGER PRIMARY KEY, sub_id TEXT NOT NULL, acked BLOB NOT NULL) STRICT;
CREATE TABLE retry (seq INTEGER PRIMARY KEY, sub_id TEXT NOT NULL, due_ms INTEGER NOT NULL, msgs BLOB NOT NULL) STRICT;
CREATE TABLE lease (lease_id TEXT PRIMARY KEY, sub_id TEXT NOT NULL, deadline_ms INTEGER NOT NULL, msgs BLOB NOT NULL) STRICT;
```

In memory, the segment keeps for each subscription a bitmap of the acknowledged messages as ranges, the leases, the
retries that are due within 60 s, and a read position.

**Leases.** A broker calls `lease(subId, maxMessages, maxBytes, leaseMs, waitMs)`. The segment:

1. selects due messages of the subscription: due retries first, then due delayed messages, then new messages,
2. reads their bodies from `entry`,
3. adds the lease to the next group commit, and answers with the messages and the lease ID after the commit,
4. when no message is due and `waitMs > 0`, holds the call until a message is due or `waitMs` passes.

A push subscription keeps its leases in memory only, with a default of 30 s. A lease that a restart loses is a
duplicate delivery after the restart, never a lost message. A lease expiry does not count toward `max_retries`
(Requirement 12), so a lease row has no other use. A pull subscription writes a `lease` row, because its visibility
timeout can be 15 minutes, and a pull consumer depends on it. `extend(leaseId, leaseMs)` needs the current lease ID.

**Acknowledgements.** `ack(subId, messageIds)` and `nack(subId, messageIds, retryDelay)` add one `ack_log` row or one
`retry` row to the next group commit. The segment answers after the commit. Every 10 minutes, it writes the bitmap
of each changed subscription to `sub_state.checkpoint`. It does not delete `ack_log` rows, because `deleteAll()`
removes them with the segment for no cost.

**Retries.** A `nack` or a failed push invocation increases the attempt number of each message. The `retry` row holds
the attempt numbers and the due time: the retry delay, or an exponential backoff of 10 s to 600 s. When the attempt
number is above `max_retries`, the broker publishes the messages to the dead-letter queue in batches, with the normal
publish call, and then acknowledges them. When that publish fails, the broker sends `nack` with backoff, and the
messages stay in the segment until the retention ends.

**Recovery.** After a restart, the segment rebuilds its memory:

- The bitmap of a subscription is its checkpoint, plus each `ack_log` row after it.
- A message in an unexpired `lease` row is leased until the deadline of the row. When two `lease` rows have the
  message, the newer row wins.
- A message in a `retry` row is due at the time of the newest `retry` row that has it, with its attempt number. A
  newer `lease` row wins over an older `retry` row.
- Each other message that is not acknowledged is due now, at its `deliverAt`.

**Expiry and purge.** A lease skips a message that is older than the retention of the queue, counted from its
`deliverAt`. A lease treats each message published before the purge time of the subscription as acknowledged.

**Done.** When each message is acknowledged or expired for a subscription, the segment writes `done = 1` and sends
`done(segment)` to the pointer. A lease call of a subscription that is done answers `done`.

**Memory.** The bitmaps are ranges, so a subscription that acknowledges in order uses a few bytes. The worst case is
random acknowledgements of 5.4 million messages, about 700 KB for each subscription. A segment holds at most 50,000
leased or due-retry messages for each subscription, and answers `overloaded` to a lease above that.

### 4.8 Pointers

A pointer is `ptr/<queueId>/<subId>/<region>/<lane>`, with the location hint of the region. It has one table: the
segments that announced themselves and are not done, each with the earliest due time that the pointer knows.

- `announce(segment)` adds a row. `done(segment)` deletes it.
- A segment sends `due(segment, dueMs)` when it gets a due time that is earlier than the last one that it sent: new
  messages, a retry, a lease expiry, a delay bucket.
- While the pointer has a segment with a due time in the past and no lease in progress from a broker, it sends
  `ready(segments)` to the two preferred brokers of the lane, and again every 5 s until a broker leases.
- After a restart, a pointer sends `ready` for each segment that it has, and each segment answers its next lease
  with its real due time.
- A pointer with no row deletes itself. A later `announce` starts it again, and the `done` state in the segment
  makes sure that it does not deliver a finished window again.

A pointer is not on the path of a message. When a pointer is down, its brokers lease from the segments that they
already know, and the segments keep the announcements until the pointer is back.

### 4.9 Brokers: push delivery

A push subscription has brokers `brk/<queueId>/<subId>/<index>`, with the location hint of its delivery region.
Section 4.10 gives the count of brokers and their loops.

**Finding work.** Lane `k` of region `r` has two preferred brokers, from a hash of `(r, k)`. The preferred brokers
of a lane hold one long-poll lease (`waitMs = 20 s`) on the current window of the lane while it has messages, so a
new message reaches a broker one commit after its publish. Other work comes from `ready` calls of the pointers. A
broker with free loops and no ready segment asks 2 random pointers of the subscription each second.

**The push loop.** Each loop does these steps:

1. It takes a batch from the broker buffer. The buffer holds at most one batch for each free loop, and at most
   32 MiB. When the buffer has less than one batch, the broker leases more. It waits at most `max_batch_timeout`.
2. It invokes the consumer Worker with the batch.
3. It sends the acknowledgements and the retries of the result to the segments, with one call for each segment.

The broker extends each lease that it holds every 10 s, also the leases of the buffer, with one call for each
segment. When an extend fails, the broker drops those messages from its buffer. When a broker fails, its leases
expire within 30 s, and the messages become due again with no change of their attempt numbers.

**Flow control.** When the consumer fails or its latency increases, a loop waits before its next invocation, from
100 ms to 60 s, and halves the wait after each success.

**Liveness.** A broker sets an alarm every 30 s while it has a loop or a lease. The alarm starts the loops again
after an eviction or a deploy. A broker with no work sets no alarm. A `ready` call starts it again.

### 4.10 The concurrency limit of a push consumer

The rule: a broker starts an invocation only when its running invocations are below its loop count. The loop counts
of the brokers add up to `max_concurrency` (`m`), and each loop count never decreases when `m` increases.

With `P = loopsPerBroker` (default 6, in the subscription item):

- Broker 0 has `min(P, ceil(m / 2))` loops.
- Broker 1 has `min(P, floor(m / 2))` loops.
- Broker `i >= 2` has `min(P, max(0, m - i * P))` loops.

The sum is `m`. A subscription with `m >= 2` has at least 2 brokers, so one broker failure does not stop it. Each
count increases or stays when `m` increases, and decreases or stays when `m` decreases. Thus, while some brokers use
the old `m` and others use the new `m`, the sum is at most the larger of the two values.

**A change of `m`.** A broker learns the change from the push target at once, from the cache within 10 s, or from
its consistent read within 60 s. After a decrease, it starts no new invocation above its new count, and the
invocations that run finish (Requirement 10). After an increase, the push target Worker calls `prepare` on the new
brokers.

**A change of `P`.** A change of `loopsPerBroker` moves loops between brokers, so it has two steps. The first step
writes the lower of the old and new counts for each broker. The second step writes the new `P` after 60 s.

**When the catalog is unavailable.** A broker keeps the last value that it read, from its own storage
(Requirement 11).

**After a restart.** A broker starts its loops at once. An invocation of the old instance can still run if the
platform does not cancel it when the broker resets. Section 6 has this question. If the platform does not cancel it,
the broker must wait one lease period, 30 s, before it starts its loops.

### 4.11 Pull delivery

The pull API `pull(subscription, maxMessages, visibilityTimeoutMs, waitMs)` goes to a pull broker of the region of the
caller, `pbrk/<queueId>/<subId>/<region>/<index>`. Each region with a Cloudflare colo has at least 2 pull brokers
for each pull subscription. The API Worker picks one at random, and tries the other one and then the nearest
publish region when a call fails. The lane controller of the region of the caller sets more pull brokers from the
pull call rate: one for each 300 calls each second.

A pull broker finds work in the same way as a push broker: the pointers of all regions send `ready` to its preferred
pull brokers. A pull broker with no waiting call ignores `ready`. A pull broker leases from the segments of its own
region first. It leases at most `maxMessages` of the waiting calls, and it holds a call for at most `waitMs`.

Each message in the answer has a receipt: the message ID, the lease ID, and an HMAC of both with the subscription.
The HMAC key comes from a secret binding, and two keys are valid during a rotation. `ack`, `nack`, and `extend` go
from the API Worker straight to the segment that the receipt names. The API Worker checks the HMAC, and checks that
the subscription is the subscription of the authenticated call.

### 4.12 Retention, deletion, and the backlog cap

**Ownership.** A subscription owns a window when `windowEnd + 30 s > startMs`. The segment of the window keeps its
messages for each subscription that owns it. A subscription that owns the window also gets the messages of the
window that were published before its creation. That is more than Requirement 7 asks.

**Deletion of a segment.** A segment deletes itself when one of these is true:

1. **Done.** The segment is sealed, `sealed_ms` is more than 5 minutes ago, and each subscription that owns the
   window has `done = 1`. The segment reads the subscriptions with a consistent read at this time.
2. **Retention.** The time is after `sealed_ms + 60 s + retention` for a normal segment, or after
   `windowEnd + 60 s + retention` for a delay slot. The 60 s cover the delay of a message in a normal segment. The
   segment reads the retention again when the alarm fires.
3. **No owner.** The queue is deleted, or no subscription owns the window.

A subscription created after the read of rule 1 has `startMs` after `sealed_ms + 5 min`, so it does not own the
window. The 5 minutes cover the clock difference between the catalog and the segment. A deleted subscription is not
in the read, so it does not hold a segment.

To delete, the segment sends `done` to each pointer that it announced to, and then calls `deleteAll()`.

**A deleted subscription or queue.** Its pointers and brokers delete themselves when they read the deleted state.
A deleted queue stops each chain of preparation.

**The backlog cap.** Each queue has `maxBacklogBytes` in the config. Each segment sends its bytes to the lane
controller with its load report, one time when it seals, and one time when it is deleted. Each report has the
segment name, so a report sent again counts one time. While the sum is above the cap, the lane controller writes
`rejectPublishesUntilMs = now + 60 s`, again every 30 s, and publishers answer `backlog_full` until that time. The
default is to accept. Thus a stale value or a controller that is down stops the rejection within 60 s. The cap is
approximate: it can go over by the publishes of one cache TTL.

**The offload to R2 (optional, later).** A sealed segment that is older than `offloadAfter` and not done writes its
entries to one R2 object in the bucket of its jurisdiction, reads it back to check it, and deletes its `entry` rows.
It serves leases from range reads of the object, and deletes the object before `deleteAll()`.

### 4.13 Regions and jurisdictions

Publishers are global. A publish from Sydney to a segment in western North America has a round trip of about 150 ms
before the commit. To keep the publish below 300 ms for all publishers, a queue can have more than one publish region:

- Each region has its own lanes and lane controller.
- A publisher uses the region nearest to its colo. When all tries in that region fail, it uses the next region.
- The segments and the pointers of a region have the location hint of that region.
- The brokers of a subscription lease from the segments of all regions. Thus a consumer gets the messages of all
  regions, and one concurrency limit covers all regions.

A queue with a jurisdiction gets each namespace through `namespace.jurisdiction(j)`, as `shared/do-stubs.ts` does in
FokosDB, and it can use only the regions of its jurisdiction.

### 4.14 Failures and their effect

| Failure | Effect |
| --- | --- |
| One segment | Publishes go to other lanes, with one more try. The messages in the segment wait until it is back. No message is lost. |
| One delay slot | The delayed messages of one lane and one hour are late until it is back. |
| One pointer | The brokers lease from the segments that they know. New segments of one lane wait for one subscription. Their announcements wait in the segments. |
| One broker | The other brokers continue with their loops. The leases of the broker expire within 30 s, and other brokers get the messages. |
| The broker of a subscription with `max_concurrency = 1` | Push stops for that subscription until the broker is back. |
| Lane controller | The lane count does not change. Publishers can use `2 * lanes` lanes. A full part continues in the next part. The backlog cap stops within 60 s. |
| Catalog partition | Callers use the cache and their own storage. A new segment cannot read the subscriptions, so the first publish to it fails, and the publisher tries a lane with a segment that exists. Config changes fail. |
| A region | Publishers use another region. Messages in the region wait. Brokers continue with the other regions. |
| Consumer Worker | Messages come back with backoff, and then go to the dead-letter queue. Other subscriptions continue. |
| Dead-letter queue | The messages stay in the segment with backoff until the retention ends. |

No row in this table stops a whole queue, except the loss of all lanes of all regions.

### 4.15 Capacity and cost

A segment holds the publishes and the delivery calls of its lane, so the budget of a lane counts all calls:

- 600 calls each second in total.
- 250 publish calls each second.
- 1,500 messages each second.
- 2 MB each second of messages.

The calls to one segment at 1,500 messages each second, with 10 push subscriptions and batches of 100:

| Calls each second | Count |
| --- | --- |
| Publishes | 250 |
| Leases (15 for each subscription) | 150 |
| Acknowledgements (one for each batch) | 150 |
| Extends | about 15 |
| Announcements, due calls, load reports | under 5 |
| Total | about 570 |

A consumer with small batches makes more lease and acknowledgement calls. The lane controller counts the calls of
each segment, so it adds lanes for that load too. The total is near the soft limit of 1,000, so Milestone 1 must
measure the call budget of one segment in production before the numbers are final. All writes of a segment go into
one group commit, with at most one commit in flight, so a segment makes 15 to 50 commits each second.

For 100,000 messages each second of 1 KB to 4 KB:

| Publish calls | Limit | Lanes |
| --- | --- | --- |
| One message in each call | 250 calls each second | 400 |
| `sendBatch` of 100 messages, 1 KB | 1,500 messages each second | 67 |
| `sendBatch` of 100 messages, 4 KB | 2 MB each second | 200 |

The queue then has 400 pointers for each subscription, and 9,600 new segments each day at 400 lanes.

Rows written each second at 100,000 messages each second, with one message in each publish call, 10 push
subscriptions, and batches of 100:

| Path | Rows written each second |
| --- | --- |
| Publish: one `entry` row for each commit, 400 lanes at up to 50 commits | up to 20,000 |
| Acknowledgements: one `ack_log` row for each batch | 10,000 |
| Retries | under 1,000 with a healthy consumer |
| Leases of push subscriptions | 0 (in memory) |
| Checkpoints, announcements, alarms, reports | about 1,000 |
| Deletion (`deleteAll()`) | 0 |
| Total | about 32,000, or about $2,800 each day |

A pull subscription with batches of 10 adds one `lease` row and one `ack_log` row for each 10 messages: 20,000 rows
each second for each such subscription. With 10 such subscriptions, the total is about 230,000 rows each second.

Storage in the normal case is about one hour of messages. When all consumers stop for 7 days at 100,000 messages
each second of 4 KB, the queue holds 242 TB. The backlog cap limits this.

### 4.16 Latency budget

The commit time is tens of milliseconds. The numbers are for the median commit. A p99 commit adds to each step that
waits for a commit. Section 6 has the question of the p99.

Publish, inside one region:

| Step | Time |
| --- | --- |
| Worker to segment | 5 ms to 40 ms |
| Wait for the commit in flight | 0 to one commit |
| Commit and `sync()` | one commit |
| Total | about 30 ms to 150 ms, plus the time from the publisher to its colo |

Push delivery, from the publish answer to the invocation of the consumer:

| Step | Time |
| --- | --- |
| The long-poll lease of a preferred broker gets the message | the next group commit, 20 ms to 100 ms |
| Segment to broker | 5 ms in the region, up to 150 ms across regions |
| Broker batch window (`max_batch_timeout`) | the setting of the subscription, for example 50 ms |
| Broker to consumer Worker | under 10 ms |
| Total | about 80 ms to 200 ms in one region, up to 350 ms across regions |

A delayed message is due at the start of its 10 s bucket or later. Its error on `deliverAt` is at most the time to
the next lease: the long poll of a preferred broker ends when the bucket is due, so the error is about one commit.

### 4.17 Invariants

1. A segment answers a publish only after the entry of the message is durable.
2. A segment answers a lease only with messages in durable entries.
3. A segment that wrote `sealed_ms` never accepts an append again. A segment accepts no append after its window on
   its clock.
4. Each segment with a message announces itself to the pointer of each subscription that owns its window, and
   repeats the announcement until the pointer answers.
5. Two brokers never hold a lease of the same message at the same time.
6. A segment is deleted only when each subscription that owns it is done, after a consistent read of the
   subscriptions, or after its retention, or when no subscription owns it.
7. A lease expiry with no result from the consumer does not change the attempt number of a push delivery.
8. In each mix of old and new values of `max_concurrency`, the sum of the loop counts is at most the larger value.
9. No FokosDB item of the catalog changes its sort key.

## 5. Alternative options

### 5.1 Messages as FokosDB items

Each publish call writes one item that holds its messages. A client sends each write directly to the leaf partition,
so the throughput grows with the leaf count, and a split by throughput can spread the load. The key of the item has
two choices:

- **One hash key for each lane and window, with an increasing sort key.** But each new write goes to the last range
  partition of the hash key (E8). The lane then gets the throughput of one Durable Object, the same as a segment, but
  with splits and imports on the write path.
- **A new hash key for each publish call.** The writes spread over all leaf partitions. But the messages of a lane are
  no longer together, and a broker needs a scan or an index to find them.

A segment is possible inside FokosDB, but each of these needs a change of FokosDB:

- **Group commit.** Each request to a partition is its own transaction. With one message in each publish call, a
  partition writes 2 rows for each message (E7): 200,000 rows each second, against 20,000 for the segments.
- **A long-poll read** of new items.
- **A lane of its own.** Hash keys share a partition until a size split, so a hot lane slows the other lanes of its
  partition, and a split copies the data of all of them when the partition is hot (E8).
- **Deletion.** The TTL sweep deletes each item as a row written. `deleteAll()` of a segment costs nothing for each
  row, and no merge exists to remove the empty leaves after a peak.

The cost of segments is that this design adds its own routing outside `FokosShardingRuntime`. The routing is simple,
because a message has no key: any lane accepts any message, and a name comes from the clock.

### 5.2 Cursors with their own copy of the index

The first version of this RFC had a cursor for each subscription and lane. The cursor read the index of each segment,
kept the acknowledgements and the leases, and read the bodies back from the segment at each lease. Rejected: the
index reads were about 40 % of the calls to a segment, each lease had one more hop and one more commit, and the
deletion and the recovery needed protocols between two objects. Each of these protocols had a way to lose a message.
With the state in the segment, a lease and a deletion are local.

### 5.3 A fixed count of partitions for each queue

This is the partitioned topic of Pulsar. The user chooses the count, and the count is hard to change. Lanes give the
same structure with a count that the lane controller changes, because a message has no key.

### 5.4 One subscription Durable Object for each subscription

One object holds all acknowledgements of a subscription. At 100,000 messages each second, it gets more calls than one
Durable Object can take.

### 5.5 A broker pool for each region, with loans of concurrency between regions

Rejected: a share rounds down to 0 for a small limit, a pull consumer in one region misses the other regions, and a
loan that expires does not stop an invocation that runs. One broker pool that leases from all regions has none of
these problems.

### 5.6 A global counter for `max_concurrency`

One Durable Object counts the running invocations. Each invocation needs two calls to it, and its failure stops all
push delivery. The static loop counts need no counter.

### 5.7 Two backends by rate

A queue below about 100 messages each second stays on one Durable Object, as today, and moves to lanes above that
rate. This removes the cost of segments, pointers, and brokers for small queues. Not chosen now: it is two backends
and a move between them. Lanes with one lane and a fixed window already cost little for an idle queue. The move is
simple if it becomes necessary, because messages have no order.

### 5.8 K2 Streams as the storage of the segments

Cloudflare K2 Streams gives durable logs with subscriptions. Not evaluated. Section 6 has the question.

## 6. Open questions

1. What is the call budget of one segment in production, with publishes, leases, and acknowledgements together, and
   what is its byte throughput? The lane budget of Section 4.15 depends on them.
2. What are the p99 and the p99.9 of a commit in production? The latency budget of Section 4.16 uses the median.
3. When a Durable Object resets, does the platform cancel the consumer invocations that it started through a service
   binding? A restarted broker must wait 30 s if not (Section 4.10).
4. Does an RPC call from a Durable Object to a Worker or another Durable Object count toward the 6 connections? Local
   workerd ran 24 calls at the same time without a queue (E5). The default `loopsPerBroker` depends on the answer.
5. Does retention count from the publish time or from `deliverAt` for a delayed message? This RFC uses `deliverAt`.
6. How many messages can a publisher delay to the same hour of one lane? Parts make a slot grow without a limit, so the
   backlog cap is the only limit.
7. Can K2 Streams hold the segments (Section 5.8)?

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

**E4. Long poll.** A long poll answered 5 ms after the append that it waited for.

**E5. Outgoing calls.** A Durable Object sent 24 calls of 200 ms at the same time. All ended after 245 ms.

**E6. `deleteAll()`.** The database size went from 4.6 MB to 4 KB.

**E7. FokosDB writes.** A `putItem` of 1 KB wrote 2 rows. A `batchWriteItems` of 100 items wrote 200 rows. A
`deleteItem` wrote 1 row.

**E8. One hot hash key in FokosDB.** 3,000 puts of 4 KB to one hash key, with increasing sort keys, and a split size of
2 MB. The hash key was promoted, and its range tree split. 15 partitions served the writes. The serving partition
changed 14 times, so each partition served one contiguous block. Writes 2,000 to 3,000 went to 6 partitions in blocks
of 131, 218, 215, 214, 215, and 7. The writes got `partition_migrating` during the imports.
