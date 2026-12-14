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
  - [4.4 Forwarders, lanes, and windows](#44-forwarders-lanes-and-windows)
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

- A Durable Object that accesses storage sustains about 200 requests each second, reads and writes together
  (product owner). This RFC plans for 150 each second, to keep a margin for bursts. A Durable Object that does
  not access storage sustains 600 to 1,000 requests each second. The documentation gives a soft limit of 1,000
  requests each second.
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
| Forwarder | A Durable Object with no storage. It collects the publishes of many publishers and writes them to a segment in one append. |
| Lane | One of the parallel append lines of a queue in one region. |
| Window | One hour of time, `floor(now / 1 h)`. Each lane has segments for each window. |
| Segment | A Durable Object that holds the messages of one lane in one window, and the delivery state of each subscription for those messages. |
| Part | One segment of a lane and a window. A window has part 0, and more parts when a part is full. |
| Entry | One row of a segment. It holds the messages of one group commit, and an index of them. |
| Delivery log | The table of a segment that holds the acknowledgements, the retries, and the durable leases. It has one row for each group commit. |
| Delay slot | A segment that holds the delayed messages of one lane that are due in one window. |
| Pointer | A Durable Object for one subscription and one lane. It holds the list of segments that have messages that the subscription did not finish. |
| Broker | A Durable Object that leases messages from segments and gives them to a consumer. |
| Sync call | The one call that a broker sends to a segment. It carries acknowledgements, retries, and lease extensions, and it asks for the next lease. |
| Lease | The right of one delivery to hold a message until a deadline. |
| Lane controller | A Durable Object for each queue and region that sets the counts of lanes and forwarders. It is not on the message path. |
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
17. The design creates all its Durable Objects on demand, by name. A new queue needs no deploy and no binding.

## 3. Milestones

1. **Catalog, forwarders, and lanes in one region.** The FokosDB catalog, the lane controller, forwarders, segments,
   and the publish path. Exit: measure in production the call budget of one segment with publishes and sync calls
   together, its byte throughput, and the call budget of one forwarder. Then 100,000 messages each second into
   one queue, with the publish latency of Section 4.16.
2. **Delivery state, pointers, and pull delivery.** Sync calls, the delivery log, pointers, and the pull API.
   Exit: 10 subscriptions at 100,000 messages each second with no lost message under Durable Object resets.
3. **Brokers and push delivery.** Brokers, the push loop, and `max_concurrency`.
4. **Delayed messages, retention, and deletion.** Delay slots, deletion, and the backlog cap.
5. **Many regions.** Regional lanes.
6. **Optional: offload to R2.** Sealed segments that wait for a slow consumer move their entries to R2.

## 4. Proposed solution

### 4.1 High-level overview

```mermaid
flowchart LR
    P(Publisher Worker) -->|publish| F1[Forwarder 0]
    P -->|publish, another forwarder on failure| F2[Forwarder 1]
    P -.->|after 2 forwarder failures| S2
    F1 -->|append a group| S1[(Segment lane 0, window w)]
    F2 -->|append a group| S2[(Segment lane 1, window w)]
    F2 -->|delay > 60 s| D[(Delay slot lane 1, window v)]
    S1 -->|announce| PA[Pointer sub A, lane 0]
    S2 -->|announce| PB[Pointer sub A, lane 1]
    D -->|announce| PB
    PA -->|ready| B1[Broker sub A]
    PB -->|ready| B1
    B1 -->|sync: acks, extends, next lease| S1
    B1 -->|sync| S2
    B1 -->|invoke, at most max_concurrency| W(Consumer Worker)
    PC(Pull consumer) -->|pull, ack| B2[Pull broker sub B]
    B2 -->|sync| S1
    CAT[(FokosDB catalog)] -.->|config| F1
    CAT -.-> S1
    CAT -.-> B1
    LC(Lane controller) -.->|counts of lanes and forwarders| P
```

The design has four parts:

1. **Forwarders.** A publisher sends each publish to a forwarder of its region. A forwarder has no storage, so it
   takes 600 to 1,000 calls each second. It collects the publishes for 25 ms, writes them to a segment in one
   append, and answers each publish after the segment answers.
2. **Segments.** A queue spreads its messages over `L` lanes in each region. Each lane has one segment for each
   hour. A segment is an append-only Durable Object. It also holds the delivery state of each subscription for its
   own messages: the acknowledgements, the leases, and the retries. Thus a lease is one local transaction, and a
   segment decides its own deletion. Messages have no key and no order, so a forwarder can write a message to any
   lane.
3. **Pointers.** A pointer holds, for one subscription and one lane, the list of segments that have messages that
   the subscription did not finish. A segment announces itself to the pointers when it gets its first message.
4. **Brokers.** A broker leases batches directly from segments and gives them to a consumer. A push broker
   invokes the consumer Worker. A pull broker answers HTTP pull calls. Pointers tell brokers where the due
   messages are.

A segment accesses storage on each call, so it has the smallest call budget: 150 calls each second. The design
keeps the calls to a segment low in two ways:

- Forwarders join the publishes of many publishers into one append. Thus the count of appends does not depend on
  how many messages a publisher sends in one call.
- A broker sends one sync call to a segment at most every 250 ms. It carries all acknowledgements, retries, and
  lease extensions of the broker for that segment, and it asks for the next lease. Thus the count of delivery
  calls does not depend on the count of messages or consumers.

FokosDB holds the catalog. No Durable Object of the catalog is on the path of a message. The names of forwarders,
segments, delay slots, pointers, and brokers are computed. The window length is fixed, so no caller needs a lane
map to compute a name.

### 4.2 What we take from Pub/Sub and Pulsar

| Idea | Source | Use in this design |
| --- | --- | --- |
| Ledgers that roll over, written once and deleted as a whole | Pulsar (BookKeeper ledgers) | A segment for each lane and hour. Deletion is one `deleteAll()`, not one delete for each message. |
| Batch entries: one storage entry holds many messages | Pulsar | One row for each group commit (Appendix A, E1: 100 times fewer rows written for 1 KB messages). |
| Each message is stored one time, and each subscription keeps its own acknowledgements | Pulsar (managed cursor) | 10 subscriptions share the entries of a segment. Each has its own bitmap in the segment. |
| A delayed delivery index in time buckets | Pulsar (bucket-based delayed delivery) | Delay slots for each hour, with due buckets of 10 s. |
| No partitions visible to the user, and automatic scaling | Pub/Sub | The lane controller sets the counts of lanes and forwarders from the load. |
| Publishing forwarders in the nearest region | Pub/Sub | Forwarders in each region collect publishes before they reach storage (Sections 4.4 and 4.13). |
| Leases with an ack deadline that the consumer can extend | Pub/Sub | Leases in the segment, extended by the lease ID. |
| One delivery pool for a subscription across all regions | Pub/Sub | One broker pool for each subscription. |
| Push flow control that adapts to the consumer | Pub/Sub | Brokers reduce the batch rate when the consumer fails or is slow. |
| Retry policy with backoff, and a dead-letter topic | Pub/Sub | A retry schedule in the segment, and a dead-letter queue. |

### 4.3 The catalog in FokosDB

The catalog is one FokosDB table for all queues of all accounts. Cloudflare has millions of queues, so the
catalog must scale without a central Durable Object. FokosDB gives that, with strong consistency and transactions.

| Hash key | Sort key | Data |
| --- | --- | --- |
| `q#<queueId>` | `config` | State (`active` or `deleted`), retention, delivery delay, regions, jurisdiction, `minLanes`, `minForwarders`, backlog cap, config version. |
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

- A segment reads the subscriptions of its queue at its first append, when an append carries a config version
  that is newer than its own, at its seal, and before its deletion.
- A broker reads its subscription every 60 s, and when the push target tells it of a change.

Each segment, pointer, and broker stores the last config that it read, in its own storage. A forwarder keeps it in
memory.

**Changes.** A push target on the catalog sends each change to a Worker. The Worker tells the brokers and the
lane controllers of the queue to read the change at once. When this push fails, the cache applies the change within
10 s, and the consistent read of a broker within 60 s.

### 4.4 Forwarders, lanes, and windows

A window is one hour: `window = floor(now / 1 h)`. The length is fixed, so a forwarder computes a segment name
from its clock alone. A segment answers each call with its clock, and the forwarder keeps the offset in memory.

**The counts.** The lane controller of a queue and region, `lc/<queueId>/<region>`, holds `lanes` and
`forwarders`. It stores them in its own storage, and serves them through `QueueCatalogCache` with the same TTLs.
They are not in FokosDB. A caller that cannot get them uses `minLanes` and `minForwarders` from the queue config.

**Publishers.** A publisher sends each publish call to the forwarder `fwd/<queueId>/<region>/<i>`, with the location
hint of the region:

1. It picks two random forwarders in `[0, forwarders)`, and it uses the forwarder with the lower recent latency in
   the memory of its isolate.
2. When the forwarder answers `overloaded` or the call fails, it tries a random forwarder that it did not try.
3. After two forwarder failures, it appends the messages directly to a random lane in `[0, lanes)`, with the
   rules of the forwarder below. Thus the failure of forwarders makes publishes slower, but it does not stop them.

**Forwarders.** A forwarder has no storage. It holds at most 32 MiB of messages that wait, and answers `overloaded`
above that. It does these steps:

1. It adds the messages of each publish to an open group for the target segment: the normal segment, or a delay
   slot (Section 4.6).
2. It closes a group 25 ms after its first message, or at 1 MiB.
3. It appends a closed group to a lane:
   - It picks two random lanes in `[0, lanes)`, and it uses the lane with the lower recent latency.
   - When the segment answers `overloaded` or the call fails, it sends the group to a random lane in
     `[0, 2 * lanes)` that it did not try.
   - It stops after 3 tries, and answers each publish of the group with the error.
4. It answers each publish of the group with its message IDs after the segment answers.

Any lane accepts any message, also a lane at or above `2 * lanes`. A stale lane count only changes the spread of
the load. A try after a timeout can make a duplicate, because the first segment can commit the group. Delivery is
at least once (Requirement 13).

**The lane controller.** Each segment with traffic sends it a load report every 5 s: the calls, the messages, the
bytes, the commit latency, and the bytes that the segment holds. Each forwarder reports its calls and bytes. The
controller increases `lanes` at once when a segment is above 120 calls each second or 1.6 MB each second, and
increases `forwarders` when a forwarder is above 400 calls each second or 8 MB each second. It decreases a count
after 30 minutes of low load. When the controller is down, the counts do not change, and forwarders can still use
`2 * lanes` lanes.

**Parts.** A segment is `seg/<queueId>/<region>/<lane>/<window>/<part>`. When part `p` holds 4 GB, it seals itself,
writes `next_part = p + 1`, prepares part `p + 1`, and answers each later append with `sealed(nextPart)`. The
forwarder keeps the part of each lane in memory. Thus a lane continues to accept messages when the lane controller
is down, and no segment gets near the 10 GB limit. At the lane budget of 2 MB each second, a window holds 7.2 GB, so
it has 2 parts.

### 4.5 Segments: the publish path

A forwarder gets the stub of a segment with the location hint of the region and the jurisdiction of the queue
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
CREATE TABLE announce (sub_id TEXT PRIMARY KEY) STRICT;  -- announcements that no pointer confirmed
```

The append steps:

1. The segment checks the call. The window is open on its clock, the part is not sealed, the calls that wait for
   a commit have less than 4 MiB, and the segment got fewer than 150 calls in the last second. Else it answers
   `sealed(nextPart)` or `overloaded`.
2. When the segment has no `seg_state` row, it reads the queue config and the subscriptions with a consistent read
   (Section 4.3). This call already pays the creation time of the object.
3. It adds the messages of the call to the next group. A group closes at 1 MiB, and the calls after that wait for
   the group after it.
4. When no commit is in flight, it writes the next group in one `transactionSync`: one `entry` row, and one
   delivery log row for the sync calls that wait (Section 4.7). A commit takes tens of milliseconds, so the group
   collects the calls that arrive during the commit before it.
5. It calls `ctx.storage.sync()`. Then it answers each append of the group with its message IDs. The output gate
   also holds each answer until the entry is durable.

A message ID is `(region, lane, window, part, entry_id, index in the entry)`. It gives the address of its segment.

The segment keeps the last 8 MB of entries in memory, so a lease of new messages reads no row.

**The seal.** The segment accepts an append only in `[windowStart - 30 s, windowEnd + 30 s)` of its own clock. The
first call or alarm after `windowEnd + 30 s` writes `sealed_ms`. After that, the segment answers each append with
`sealed`, and the forwarder sends the group to the segment of the next window.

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
due task: prepare, seal, announcement, deletion. It catches each error, so an error in a task cannot stop the
alarm. A lease expiry and a due retry need no alarm: the segment computes them when a sync call comes, and the
pointer knows the due time (Section 4.8).

### 4.6 Delayed messages

A delayed message has `deliverAt = publishTime + delay`. The delay comes from the message or from the delivery
delay of the queue.

- When `delay <= 60 s`, the forwarder writes the message to the normal segment with its `deliverAt`. The segment
  does not lease it before it is due.
- When `delay > 60 s`, the forwarder writes the message to the delay slot
  `delay/<queueId>/<region>/<lane>/<window>/<part>`, where the window is `floor(deliverAt / 1 h)`. A forwarder has
  one open group for each window of delay slots that it got a message for.

A delay slot is a segment with these changes:

- It refuses a message when `deliverAt - 60 s` is before its own clock. The forwarder then writes the message to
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
CREATE TABLE dlog (
    seq  INTEGER PRIMARY KEY,
    ops  BLOB    NOT NULL   -- the acks, the retries, and the durable leases of one group commit, for each subscription
) STRICT;
CREATE TABLE sub_state (
    sub_id     TEXT    PRIMARY KEY,
    done       INTEGER NOT NULL,   -- 1 when each message is acknowledged or expired
    upto_seq   INTEGER NOT NULL,   -- the last dlog row that the checkpoint includes
    checkpoint BLOB                -- the bitmap as ranges, the retries, and the durable leases at upto_seq
) STRICT;
```

In memory, the segment keeps for each subscription a bitmap of the acknowledged messages as ranges, the leases, the
retries, and a read position.

**The sync call.** A broker calls
`sync(subId, brokerId, acks, nacks, extends, lease?: {maxMessages, maxBytes, leaseMs, waitMs})`. The segment:

1. applies the acks, the nacks, and the extends to its memory, and adds them to the delivery log row of the next
   group commit,
2. when the call asks for a lease, selects due messages of the subscription: due retries first, then due delayed
   messages, then new messages, at most 1,000 messages or 4 MiB,
3. reads their bodies from memory or from `entry`,
4. adds a durable lease to the delivery log row when the subscription is a pull subscription,
5. answers after the group commit when steps 1 or 4 wrote to the log, else at once,
6. when no message is due and `waitMs > 0`, holds the call until a message is due or `waitMs` passes.

Each group commit writes at most one delivery log row, for all subscriptions and all sync calls of the group.

**The call budget.** A broker sends at most one sync call to a segment every 250 ms. At most 2 brokers of a
subscription can lease from one segment in each second. A third broker gets `busy` and the due time, and its pointer
gives it another segment. A sync call with no lease is always accepted. With 10 subscriptions, sync calls use at
most 80 of the 150 calls each second of a segment.

**Leases.** A push subscription keeps its leases in memory only, with a default of 30 s. A lease that a restart
loses is a duplicate delivery after the restart, never a lost message. A lease expiry does not count toward
`max_retries` (Requirement 12), so a durable lease has no other use. A pull subscription writes each lease to the
delivery log, because its visibility timeout can be 15 minutes, and a pull consumer depends on it. An extend needs
the current lease ID.

**Retries.** A `nack` or a failed push invocation increases the attempt number of each message. The retry in the
delivery log holds the attempt numbers and the due time: the retry delay, or an exponential backoff of 10 s to
600 s. When the attempt number is above `max_retries`, the broker publishes the messages to the dead-letter queue in
batches, with the normal publish call, and then acknowledges them. When that publish fails, the broker sends `nack`
with backoff, and the messages stay in the segment until the retention ends.

**Checkpoints.** Every 10 minutes, the segment writes the state of each changed subscription to `sub_state`, with
the last `dlog` row that it includes. It does not delete `dlog` rows, because `deleteAll()` removes them with the
segment for no cost.

**Recovery.** After a restart, the segment rebuilds the state of each subscription:

1. It starts from the checkpoint.
2. It applies each `dlog` row after `upto_seq`, in `seq` order. A later operation on a message replaces an earlier
   one: an ack, a retry, or a lease.
3. A message with a lease that expired, or with no operation, is due at its `deliverAt`, with its last attempt
   number.

At 30 commits each second, 10 minutes of the log is 18,000 rows.

**Expiry and purge.** A lease skips a message that is older than the retention of the queue, counted from its
`deliverAt`. A lease treats each message published before the purge time of the subscription as acknowledged.

**Done.** When each message is acknowledged or expired for a subscription, the segment writes `done = 1` and sends
`done(segment)` to the pointer. A sync call of a subscription that is done answers `done`.

**Memory.** The bitmaps are ranges, so a subscription that acknowledges in order uses a few bytes. The worst case is
random acknowledgements of 5.4 million messages, about 700 KB for each subscription. A segment holds at most 50,000
leased or due-retry messages for each subscription, and answers a lease above that with no messages.

### 4.8 Pointers

A pointer is `ptr/<queueId>/<subId>/<region>/<lane>`, with the location hint of the region. It has one table: the
segments that announced themselves and are not done, each with the earliest due time that the pointer knows.

- `announce(segment)` adds a row. `done(segment)` deletes it.
- A segment sends `due(segment, dueMs)` when it gets a due time that is earlier than the last one that it sent: new
  messages, a retry, a lease deadline, a delay bucket. It sends at most one `due` call to each pointer each second.
- While the pointer has a segment with a due time in the past and no lease from a broker since that time, it sends
  `ready(segments)` to the two preferred brokers of the lane, and again every 5 s until a broker leases.
- After a restart, a pointer sends `ready` for each segment that it has, and each segment answers its next sync
  call with its real due time.
- A pointer with no row deletes itself. A later `announce` starts it again, and the `done` state in the segment
  makes sure that it does not deliver a finished window again.

A pointer is not on the path of a message. When a pointer is down, its brokers lease from the segments that they
already know, and the segments keep the announcements until the pointer is back.

### 4.9 Brokers: push delivery

A push subscription has brokers `brk/<queueId>/<subId>/<index>`, with the location hint of its delivery region.
Section 4.10 gives the count of brokers and their loops.

**Finding work.** Lane `k` of region `r` has two preferred brokers, from a hash of `(r, k)`. While a preferred broker
has free room in its buffer, it holds one long-poll sync call (`waitMs = 20 s`) on the current window of the lane.
Other work comes from `ready` calls of the pointers. A broker with free loops and no ready segment asks 2 random
pointers of the subscription each second.

**The buffer.** The buffer of a broker holds at most one batch for each free loop, and at most 32 MiB. A broker asks
for a lease only for its free room, from the segments with the earliest due time first. When the buffer is full, it
sends sync calls only for acknowledgements and extends, and it holds no long poll.

**The push loop.** Each loop does these steps:

1. It takes a batch from the buffer. It waits at most `max_batch_timeout`.
2. It invokes the consumer Worker with the batch.
3. It adds the acknowledgements and the retries of the result to the next sync call of each segment.

The broker extends each lease that it holds every 10 s, also the leases of the buffer, in its sync calls. When an
extend fails, the broker drops those messages from its buffer. When a broker fails, its leases expire within 30 s,
and the messages become due again with no change of their attempt numbers. An acknowledgement that a broker did not
send before it failed makes a duplicate delivery.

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

Each message in the answer has a receipt: the message ID, the lease ID, the pull broker, and an HMAC of all of them
with the subscription. The HMAC key comes from a secret binding, and two keys are valid during a rotation.

`ack`, `nack`, and `extend` go to the pull broker that the receipt names. When that call fails, the API Worker sends
it to another pull broker of the subscription in the same region. Any pull broker can forward an acknowledgement,
because the segment checks the lease ID. The API Worker checks the HMAC, and checks that the subscription is the
subscription of the authenticated call. The pull broker adds the call to its next sync call to the segment, and
answers after the segment answers. Thus the calls to a segment do not depend on the count of pull consumers.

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
`rejectPublishesUntilMs = now + 60 s`, again every 30 s, and forwarders answer `backlog_full` until that time. The
default is to accept. Thus a stale value or a controller that is down stops the rejection within 60 s. The cap is
approximate: it can go over by the publishes of one cache TTL.

**The offload to R2 (optional, later).** A sealed segment that is older than `offloadAfter` and not done writes its
entries to one R2 object in the bucket of its jurisdiction, reads it back to check it, and deletes its `entry` rows.
It serves leases from range reads of the object, and deletes the object before `deleteAll()`.

### 4.13 Regions and jurisdictions

Publishers are global. A publish from Sydney to a forwarder in western North America has a round trip of about
150 ms before the commit. To keep the publish below 300 ms for all publishers, a queue can have more than one publish
region:

- Each region has its own forwarders, lanes, and lane controller.
- A publisher uses the region nearest to its colo. When all tries in that region fail, it uses the next region.
- The forwarders, segments, and pointers of a region have the location hint of that region.
- The brokers of a subscription lease from the segments of all regions. Thus a consumer gets the messages of all
  regions, and one concurrency limit covers all regions.

A queue with a jurisdiction gets each namespace through `namespace.jurisdiction(j)`, as `shared/do-stubs.ts` does in
FokosDB, and it can use only the regions of its jurisdiction.

### 4.14 Failures and their effect

| Failure | Effect |
| --- | --- |
| One forwarder | Its publishes that wait fail, and the publishers try another forwarder. No message is lost, because a forwarder answers only after the segment commits. |
| All forwarders of a region | Publishers append directly to lanes. Publishes are slower, and segments refuse appends above their budget, so more publishes go to another region. |
| One segment | Forwarders send groups to other lanes, with one more try. The messages in the segment wait until it is back. No message is lost. |
| One delay slot | The delayed messages of one lane and one hour are late until it is back. |
| One pointer | The brokers lease from the segments that they know. New segments of one lane wait for one subscription. Their announcements wait in the segments. |
| One broker | The other brokers continue with their loops. The leases of the broker expire within 30 s, and other brokers get the messages. |
| The broker of a subscription with `max_concurrency = 1` | Push stops for that subscription until the broker is back. |
| One pull broker | The API Worker uses another pull broker of the region. Its leases expire after their visibility timeout. |
| Lane controller | The counts do not change. Forwarders can use `2 * lanes` lanes. A full part continues in the next part. The backlog cap stops within 60 s. |
| Catalog partition | Callers use the cache and their own storage. A new segment cannot read the subscriptions, so the first append to it fails, and the forwarder tries a lane with a segment that exists. Config changes fail. |
| A region | Publishers use another region. Messages in the region wait. Brokers continue with the other regions. |
| Consumer Worker | Messages come back with backoff, and then go to the dead-letter queue. Other subscriptions continue. |
| Dead-letter queue | The messages stay in the segment with backoff until the retention ends. |

No row in this table stops a whole queue, except the loss of all lanes of all regions.

### 4.15 Capacity and cost

**The budget of a segment.** A segment accesses storage on each call, so its budget is 150 calls each second, 2 MB
each second of messages, and about 30 commits each second (one commit in flight). The calls at full load, with
10 push subscriptions:

| Calls each second | Count |
| --- | --- |
| Appends from forwarders | at most 60 |
| Sync calls: 2 brokers for each subscription, 4 calls each second each | at most 80 |
| Announcements, due calls, load reports | under 5 |
| Total | at most 145 |

The sync calls do not grow with the message rate, the batch size, or the count of pull consumers. The appends do
not grow with the count of publish calls.

**The budget of a forwarder.** A forwarder accesses no storage, so its budget is 500 calls each second and 10 MB
each second. It sends at most 40 appends each second.

**Counts for 100,000 messages each second.** The lane count is the largest of: the appends divided by 60, the bytes
divided by 2 MB, and the messages divided by 3,000.

| Publish calls | Forwarders | Appends each second | Lanes |
| --- | --- | --- | --- |
| One message of 1 KB in each call | 200 (calls) | 8,000 | 134 (appends) |
| One message of 4 KB in each call | 200 (calls) | 8,000 | 200 (bytes) |
| `sendBatch` of 100 messages of 1 KB | 10 (bytes) | 400 | 50 (bytes) |
| `sendBatch` of 100 messages of 4 KB | 40 (bytes) | 1,600 | 200 (bytes) |

At 200 lanes, a queue has 200 pointers for each subscription and region, and 4,800 new segments each day.

**Rows written.** A group commit writes at most one `entry` row and one `dlog` row. Thus a segment writes at most
about 60 rows each second, for any count of subscriptions, and for push or pull.

| Lanes | Rows written each second | Cost each day |
| --- | --- | --- |
| 50 | about 3,000, plus under 1,000 for checkpoints, announcements, and alarms | about $350 |
| 200 | about 12,000, plus under 1,000 | about $1,100 |

Deletion with `deleteAll()` writes no row for each message.

Storage in the normal case is about one hour of messages. When all consumers stop for 7 days at 100,000 messages
each second of 4 KB, the queue holds 242 TB. The backlog cap limits this.

### 4.16 Latency budget

The commit time is tens of milliseconds. The numbers are for the median commit. A p99 commit adds to each step that
waits for a commit. Section 6 has the question of the p99.

Publish, inside one region:

| Step | Time |
| --- | --- |
| Worker to forwarder | 5 ms to 40 ms |
| The forwarder group | 0 to 25 ms |
| Forwarder to segment | about 5 ms |
| Wait for the commit in flight | 0 to one commit |
| Commit and `sync()` | one commit |
| Answers back to the Worker | about 10 ms |
| Total | about 50 ms to 200 ms, plus the time from the publisher to its colo |

Push delivery, from the publish answer to the invocation of the consumer. The message is committed when the publish
answers.

| Step | Time |
| --- | --- |
| The long-poll sync call of a preferred broker gets the message | 0 to 250 ms, from the limit of one sync call each 250 ms |
| Segment to broker | 5 ms in the region, up to 150 ms across regions |
| Broker batch window (`max_batch_timeout`) | the setting of the subscription, for example 50 ms |
| Broker to consumer Worker | under 10 ms |
| Total | about 65 ms to 315 ms in one region, up to about 465 ms across regions |

A delayed message is due at the start of its 10 s bucket or later. The long-poll sync call of a preferred broker
ends when the bucket is due, so the error on `deliverAt` is at most about 250 ms.

### 4.17 Invariants

1. A segment answers an append only after the entry of the message is durable. A forwarder answers a publish only
   after the segment answers.
2. A segment answers a lease only with messages in durable entries.
3. A segment answers a sync call that wrote to the delivery log only after the commit of that row.
4. A segment that wrote `sealed_ms` never accepts an append again. A segment accepts no append after its window on
   its clock.
5. Each segment with a message announces itself to the pointer of each subscription that owns its window, and
   repeats the announcement until the pointer answers.
6. Two brokers never hold a lease of the same message at the same time.
7. A segment is deleted only when each subscription that owns it is done, after a consistent read of the
   subscriptions, or after its retention, or when no subscription owns it.
8. A lease expiry with no result from the consumer does not change the attempt number of a push delivery.
9. In each mix of old and new values of `max_concurrency`, the sum of the loop counts is at most the larger value.
10. No FokosDB item of the catalog changes its sort key.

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
  partition writes 2 rows for each message (E7): 200,000 rows each second, against at most 12,000 for the segments.
- **A long-poll read** of new items.
- **A lane of its own.** Hash keys share a partition until a size split, so a hot lane slows the other lanes of its
  partition, and a split copies the data of all of them when the partition is hot (E8).
- **Deletion.** The TTL sweep deletes each item as a row written. `deleteAll()` of a segment costs nothing for each
  row, and no merge exists to remove the empty leaves after a peak.

The cost of segments is that this design adds its own routing outside `FokosShardingRuntime`. The routing is simple,
because a message has no key: any lane accepts any message, and a name comes from the clock.

### 5.2 Publishers that append directly to segments

Each publish call goes to a segment, with no forwarder. Rejected as the normal path: at 150 calls each second for a
segment, and 80 of them for sync calls, a segment takes about 70 publish calls each second. 100,000 publish calls of
one message each need about 1,400 lanes. The pointers, the long polls, and the leases spread over 1,400 lanes, so each
lease has few messages. The direct append stays as the path when forwarders fail (Section 4.4).

### 5.3 Cursors with their own copy of the index

The first version of this RFC had a cursor for each subscription and lane. The cursor read the index of each segment,
kept the acknowledgements and the leases, and read the bodies back from the segment at each lease. Rejected: the
index reads were about 40 % of the calls to a segment, each lease had one more hop and one more commit, and the
deletion and the recovery needed protocols between two objects. Each of these protocols had a way to lose a message.
With the state in the segment, a lease and a deletion are local.

### 5.4 A fixed count of partitions for each queue

This is the partitioned topic of Pulsar. The user chooses the count, and the count is hard to change. Lanes give the
same structure with a count that the lane controller changes, because a message has no key.

### 5.5 One subscription Durable Object for each subscription

One object holds all acknowledgements of a subscription. At 100,000 messages each second, it gets more calls than one
Durable Object can take.

### 5.6 A broker pool for each region, with loans of concurrency between regions

Rejected: a share rounds down to 0 for a small limit, a pull consumer in one region misses the other regions, and a
loan that expires does not stop an invocation that runs. One broker pool that leases from all regions has none of
these problems.

### 5.7 A global counter for `max_concurrency`

One Durable Object counts the running invocations. Each invocation needs two calls to it, and its failure stops all
push delivery. The static loop counts need no counter.

### 5.8 Two backends by rate

A queue below about 100 messages each second stays on one Durable Object, as today, and moves to lanes above that
rate. This removes the cost of forwarders, segments, pointers, and brokers for small queues. Not chosen now: it is two
backends and a move between them. Lanes with one lane and a fixed window already cost little for an idle queue. The
move is simple if it becomes necessary, because messages have no order.

### 5.9 K2 Streams as the storage of the segments

Rejected. K2 Streams has a slower end-to-end latency than a segment, a Worker cannot get a binding to a stream at run
time, and each stream must exist before a producer writes to it. This design creates each segment by name when it
gets its first message (Requirement 17).

## 6. Open questions

1. What is the call budget of one segment in production, with appends and sync calls together, and what is its byte
   throughput? A group commit joins about 5 calls, so the budget can be higher than 150. The lane counts of
   Section 4.15 depend on it.
2. What is the call budget of one forwarder in production, with 40 outgoing appends each second?
3. What are the p99 and the p99.9 of a commit in production? The latency budget of Section 4.16 uses the median.
4. When a Durable Object resets, does the platform cancel the consumer invocations that it started through a service
   binding? A restarted broker must wait 30 s if not (Section 4.10).
5. Does an RPC call from a Durable Object to a Worker or another Durable Object count toward the 6 connections? Local
   workerd ran 24 calls at the same time without a queue (E5). The default `loopsPerBroker` depends on the answer.
6. Does retention count from the publish time or from `deliverAt` for a delayed message? This RFC uses `deliverAt`.
7. How many messages can a publisher delay to the same hour of one lane? Parts make a slot grow without a limit, so the
   backlog cap is the only limit.

## 7. References

- [ATC 2023, Idziorek et al.](https://www.usenix.org/system/files/atc23-idziorek.pdf) and
  [ATC 2022, Elhemali et al.](https://www.usenix.org/system/files/atc22-elhemali.pdf): the DynamoDB papers that FokosDB
  follows.
- Apache Pulsar: managed ledgers, managed cursors, delayed message delivery, tiered storage.
- Google Cloud Pub/Sub: the architecture overview, publishing forwarders, push subscriptions, flow control.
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
second with 50 in flight, for payloads up to 4 KB. With 500 KB payloads, it moved 300 MB to 660 MB each second. Local
workerd has no replication, so these numbers are much higher than the production budget of Section 1.2.

**E4. Long poll.** A long poll answered 5 ms after the append that it waited for.

**E5. Outgoing calls.** A Durable Object sent 24 calls of 200 ms at the same time. All ended after 245 ms.

**E6. `deleteAll()`.** The database size went from 4.6 MB to 4 KB.

**E7. FokosDB writes.** A `putItem` of 1 KB wrote 2 rows. A `batchWriteItems` of 100 items wrote 200 rows. A
`deleteItem` wrote 1 row.

**E8. One hot hash key in FokosDB.** 3,000 puts of 4 KB to one hash key, with increasing sort keys, and a split size of
2 MB. The hash key was promoted, and its range tree split. 15 partitions served the writes. The serving partition
changed 14 times, so each partition served one contiguous block. Writes 2,000 to 3,000 went to 6 partitions in blocks
of 131, 218, 215, 214, 215, and 7. The writes got `partition_migrating` during the imports.
