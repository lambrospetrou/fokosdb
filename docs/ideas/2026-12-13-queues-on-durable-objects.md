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
  - [4.6 Delayed messages and transfers](#46-delayed-messages-and-transfers)
  - [4.7 Delivery state in the segment](#47-delivery-state-in-the-segment)
  - [4.8 Pointers](#48-pointers)
  - [4.9 Brokers](#49-brokers)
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

- A request that writes to storage waits for the output gate. The gate adds 5 ms to 20 ms of commit latency for
  the writes that the object collected until then (product owner). From experience, one object sustains about 200
  such requests each second. This RFC plans for 110 each second, and refuses writes above 150 each second.
- A request that an object answers from memory, or that the object or the runtime refuses at once, costs much
  less. One object sustains 600 to 1,000 such requests each second.
- The platform does not batch requests. Only the writes of one object at the same time go into one commit, also
  when they come from different requests (product owner). Batching across publishers needs an object that holds the
  requests in memory.
- One Durable Object stores at most 10 GB. A row or a BLOB is at most 8 MB. An RPC payload is at most 32 MiB.
- Each RPC method call on a Durable Object stub is one billed request.
- A row written costs $1.00 for each million. A row read costs $0.001 for each million. A delete counts as a
  row written. Each `setAlarm()` counts as one row written.
- `deleteAll()` removes the whole SQLite database of a Durable Object in one atomic step. It is not billed for
  each row (product owner). With a compatibility date of 2026-02-24 or later, it also deletes the alarm.
- An isolate has at most 128 MB of memory. Many objects share an isolate only when they are on the same machine at
  very high scale (product owner). Each object class of this RFC has a memory cap.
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
- A table has a jurisdiction, and `shared/do-stubs.ts` applies it to each object of the table.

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
| Window | One hour of one lane. Each lane has its own offset, so the windows of the lanes do not end at the same time. |
| Segment | A Durable Object that holds the messages of one lane in one window, and the delivery state of each subscription for those messages. |
| Part | One segment of a lane and a window. A window has part 0, and more parts when a part is full. |
| Entry | One row of a segment. It holds the messages of one append, and an index of them. |
| Delivery log | The table of a segment that holds the acknowledgements, the retries, and the durable leases. It has at most one row for each commit. |
| Delay slot | A segment that holds the delayed messages of one lane that are due in one hour. |
| Transfer | A batch of messages that a segment moves to a delay slot or to a dead-letter queue. |
| Pointer | A Durable Object for one lane. It holds the segments of the lane that have messages that a subscription did not finish. |
| Broker | A Durable Object that leases messages from segments and gives them to a consumer. |
| Lessee slot | The right of one broker to lease the messages of one subscription from one segment. |
| Invocation slot | One of the loops of a push broker, with the durable record of the invocation that it runs. |
| Lease | The right of one delivery to hold a message until a deadline. |
| Lane controller | A Durable Object for each queue and region that sets the counts of lanes and forwarders. It is not on the message path. |
| Catalog | The FokosDB table that holds the queues and the subscriptions. Each jurisdiction has its own catalog table. |

## 2. Goals and requirements

1. One queue takes 50,000 to 100,000 messages each second. The average message is 1 KB to 4 KB. A message is
   at most 500 KB.
2. A publish answers in less than 300 ms, after the message is durable, when the publisher is in a publish region
   of the queue. The first publish to a lane in a window that had no message can take a few hundred milliseconds
   more, because it creates a Durable Object.
3. A push consumer in the same region gets a message less than 1 s after its publish, and less than 500 ms when
   possible.
4. No timer or fixed wait adds to the latency of a publish or a delivery at low load.
5. A visibility timeout is at most 15 minutes.
6. A publisher can delay a message by at most 24 hours. A queue can delay all its messages. A delayed message never
   arrives before its time. It arrives at most 10 s late when the consumer keeps up.
7. A queue keeps an unacknowledged message for its retention period, at most 7 days and at least 60 s. No replay
   of acknowledged messages.
8. Each subscription gets each message published after its creation. The creation of a queue makes the default
   subscription. Thus a queue with no consumer keeps its messages until a consumer is attached or the retention
   ends.
9. A queue has at most 10 subscriptions. Each subscription has its own acknowledgements, visibility timeouts,
   retries, and dead-letter queue.
10. A subscription delivers to a push consumer (a Worker) or to pull consumers (HTTP). A pull consumer gets the
    messages of all publish regions.
11. A push subscription starts no new consumer invocation above its `max_concurrency`. The design point is
    `max_concurrency = 1,000` and `max_batch_size = 100`. Only a change of the setting can apply late, for some
    seconds. A deploy, a restart, or a move of an object never makes the running invocations go above the limit.
    After a decrease, the invocations that run can finish. Delivery can be below the limit for some seconds while
    it adapts.
12. When the catalog is unavailable, push delivery continues with the last known `max_concurrency`.
13. A lease of a push delivery that expires with no result from the consumer does not count toward `max_retries`.
    A lease of a pull delivery that expires counts toward `max_retries`.
14. Delivery is at least once. There is no order between messages. There is no publish deduplication.
15. Publishers are global.
16. No single Durable Object is on the path of each message of a queue. The failure of one Durable Object stops at
    most one lane of one queue.
17. The priority is durability, then reliability, then availability, then performance.
18. The design creates all its Durable Objects on demand, by name. A new queue needs no deploy and no binding.
19. All data and metadata of a queue with a jurisdiction stay in that jurisdiction, also its catalog items.
20. The backlog cap can stop while the lane controller is down, if it starts again when the controller is back.

## 3. Milestones

1. **Catalog, forwarders, and lanes in one region.** The FokosDB catalog, the lane controller, forwarders, segments,
   and the publish path. Exit: measure in production the write budget of one segment with appends and sync calls
   together, its byte throughput in and out, and the call budget of one forwarder. Then 100,000 messages each second
   into one queue, with the publish latency of Section 4.16.
2. **Delivery state, pointers, brokers, and pull delivery.** Sync calls, the delivery log, pointers, brokers, and the
   pull API. Exit: 10 subscriptions at 100,000 messages each second with no lost message under Durable Object
   resets.
3. **Push delivery.** Push brokers, invocation slots, and `max_concurrency`. Exit: no excess over `max_concurrency`
   during deploys.
4. **Delayed messages, retention, deletion, and dead-letter queues.** Transfers, delay slots, deletion, and the
   backlog cap.
5. **Many regions.** Regional lanes.
6. **Optional: offload to R2.** Sealed segments that wait for a slow consumer move their entries to R2.

## 4. Proposed solution

### 4.1 High-level overview

```mermaid
flowchart LR
    P(Publisher Worker) -->|publish| F1[Forwarder 0]
    P -->|publish, another forwarder on failure| F2[Forwarder 1]
    F1 -->|append a group| S1[(Segment lane 0)]
    F2 -->|append a group| S2[(Segment lane 1)]
    S2 -->|transfer delay > 60 s| D[(Delay slot lane 1)]
    S1 -->|announce, due| PA[Pointer lane 0]
    S2 -->|announce, due| PB[Pointer lane 1]
    D -->|announce, due| PB
    PA -->|ready| B1[Broker sub A]
    PB -->|ready| B1
    B1 -->|watch, sync| S1
    B1 -->|watch, sync| S2
    B1 -->|invoke, at most max_concurrency| W(Consumer Worker)
    PC(Pull consumer) -->|pull, ack| B2[Pull broker sub B]
    B2 -->|sync| S1
    CAT[(FokosDB catalog)] -.->|config| F1
    CAT -.-> S1
    CAT -.-> B1
    LC(Lane controller) -.->|counts| F1
```

The design has four parts:

1. **Forwarders.** A publisher sends each publish to a forwarder of its region. A forwarder has no storage, so it
   takes many calls each second. It collects the publishes that arrive while its last append is in flight, writes
   them to a segment in one append, and answers each publish after the segment commits.
2. **Segments.** A queue spreads its messages over `L` lanes in each region. Each lane has one segment for each
   hour. A segment is an append-only Durable Object. It also holds the delivery state of each subscription for its
   own messages: the acknowledgements, the leases, and the retries. Thus a lease is one local step, and a segment
   decides its own deletion. Messages have no key and no order, so a forwarder can write a message to any lane.
3. **Pointers.** A pointer holds, for one lane, the segments that have messages that a subscription did not finish.
   A segment announces itself to its pointer when it gets its first message, and tells the pointer when it has due
   messages that no broker leases.
4. **Brokers.** A broker leases batches directly from segments and gives them to a consumer. A push broker
   invokes the consumer Worker. A pull broker answers HTTP pull calls. Pointers tell brokers where the due
   messages are.

A segment writes to storage on most calls, so it has the smallest budget: 110 writing calls each second. The design
keeps the writing calls to a segment low in two ways:

- Forwarders join the publishes of many publishers into one append. Thus the count of appends does not depend on
  how many messages a publisher sends in one call.
- A broker sends at most 2 writing sync calls to a segment each second. Each one carries all acknowledgements,
  retries, and lease extensions of the broker for that segment. A lease of a push subscription writes nothing.
  Thus the count of writing calls does not depend on the count of messages, consumers, or regions.

FokosDB holds the catalog. No Durable Object of the catalog is on the path of a message, and a catalog failure does
not stop the publish path (Section 4.5). The names of forwarders, segments, delay slots, pointers, and brokers are
computed. A broker gets the names of segments only from pointers.

### 4.2 What we take from Pub/Sub and Pulsar

| Idea | Source | Use in this design |
| --- | --- | --- |
| Ledgers that roll over, written once and deleted as a whole | Pulsar (BookKeeper ledgers) | A segment for each lane and hour. Deletion is one `deleteAll()`, not one delete for each message. |
| Batch entries: one storage entry holds many messages | Pulsar | One row for each append (Appendix A, E1: 100 times fewer rows written for 1 KB messages). |
| Each message is stored one time, and each subscription keeps its own acknowledgements | Pulsar (managed cursor) | 10 subscriptions share the entries of a segment. Each has its own bitmap in the segment. |
| A delayed delivery index in time buckets | Pulsar (bucket-based delayed delivery) | Delay slots for each hour, with an index of due buckets of 10 s. |
| No partitions visible to the user, and automatic scaling | Pub/Sub | The lane controller sets the counts of lanes and forwarders from the load. |
| Publishing forwarders in the nearest region | Pub/Sub | Forwarders in each region collect publishes before they reach storage (Sections 4.4 and 4.13). |
| Leases with an ack deadline that the consumer can extend | Pub/Sub | Leases in the segment, extended by the lease ID. |
| One delivery pool for a subscription across all regions | Pub/Sub | One broker pool for each subscription. |
| Push flow control that adapts to the consumer | Pub/Sub | Brokers reduce the batch rate when the consumer fails or is slow. |
| Retry policy with backoff, and a dead-letter topic | Pub/Sub | A retry schedule in the segment, and a dead-letter queue. A pull lease that expires counts as a delivery attempt. |

### 4.3 The catalog in FokosDB

The catalog is a FokosDB table for all queues of all accounts. Cloudflare has millions of queues, so the catalog
must scale without a central Durable Object. FokosDB gives that, with strong consistency and transactions. Each
jurisdiction has its own catalog table, and one table holds the queues with no jurisdiction (Section 4.13).

| Hash key | Sort key | Data |
| --- | --- | --- |
| `q#<queueId>` | `config` | State (`active` or `deleted`), retention, delivery delay, regions, `minLanes`, `minForwarders`, backlog cap, config version. |
| `q#<queueId>` | `sub#<subId>` | The subscription: state (`creating`, `active`, or `deleted`), `startMs`, type, consumer, `max_batch_size`, `max_batch_timeout`, `max_concurrency`, `loopsPerBroker`, invocation timeout, delivery region, visibility timeout, retry policy, dead-letter queue, purge time. |
| `acct#<accountId>` | `q#<queueName>` | The queue ID. The ID holds the jurisdiction. |

Rules:

- Each sort key is fixed. No operation changes a sort key, so no item moves to another partition.
- The creation of a queue writes `config` and the default subscription in one `transactWriteItems`.
- The creation of a subscription has two steps. Step 1 writes the subscription in state `creating`, and a new config
  version, in one `transactWriteItems`. After step 1 commits, step 2 sets `startMs = now` and state `active`. Thus
  each read that happens after `startMs` sees the subscription, in one of the two states.
- A segment treats a subscription in state `creating` as an owner of its window. A subscription owns a window when
  `windowEnd + 30 s > startMs` (Section 4.12).
- A `q#` hash key has fewer than 15 items. An `acct#` hash key has one item for each queue of the account in the
  jurisdiction of the table. When an account has many queues, FokosDB promotes that hash key to a range tree. This
  has no effect on the message path.
- A configuration with a cycle of dead-letter queues, or with a dead-letter queue in another jurisdiction, is
  refused when it is written.
- `rootTreesN` is 1,024, sized for the consistent reads of the brokers: 2 million brokers with work send about
  33,000 reads each second, about 33 for each partition.

**Reads.** A new cached Worker entrypoint, `QueueCatalogCache`, serves the catalog items with the pattern of
`FokosDBTopologyCache`: Workers Cache with `max-age=5` and stale-while-revalidate of 600 s. A busy colo sees a
change within 10 s. A quiet colo can serve a stale item for up to 600 s, so no rule of correctness depends on the
cache.

These reads are consistent `getItem` or `queryItems` calls, not cache reads:

- A segment reads the subscriptions of its queue after its first commit, when it sees a newer config version, at its
  seal, 5 minutes after its seal, and before its deletion. Section 4.5 gives the details.
- A broker reads its subscription every 60 s, and when the push target tells it of a change.

Each segment, pointer, and broker stores the last config that it read, with its version, in its own storage. A
forwarder keeps it in memory.

**Changes.** A push target on the catalog sends each change to a Worker. The Worker tells the brokers and the lane
controllers of the queue to read the change at once. A lane controller answers each load report of a segment with
the newest config version, so each open segment learns a change within 5 s. When the push target fails, the
consistent read of a broker gets the change within 60 s.

### 4.4 Forwarders, lanes, and windows

**Windows.** Lane `k` has the offset `o(k) = hash(queueId, k) mod 1 h`. Its window is
`floor((now + o(k)) / 1 h)`. Thus the windows of the lanes of a queue, and of all queues, end at different times,
and the catalog does not get the seal reads of all lanes at the same second. A forwarder computes a segment name
from its clock alone. A segment answers each call with its clock, and the forwarder keeps the offset of the clocks
in memory.

**The counts.** The lane controller of a queue and region, `lc/<queueId>/<region>`, sets `lanes` and `forwarders`.
It stores them in its own storage with the time when it set them, `countsAtMs`. The counts travel with the traffic:

- Each append carries the counts that the forwarder knows.
- Each answer of a segment, of a forwarder, and of the lane controller carries the counts that it knows.
- Each caller keeps the counts with the newest `countsAtMs` that it saw.

A cold caller with no counts uses `minLanes` and `minForwarders` from the queue config for its first call, and gets
the counts in the answer. Thus when the lane controller is down, the counts do not change, and a new forwarder or
publisher gets them with its first call.

**Publishers.** A publisher sends each publish call to the forwarder `fwd/<queueId>/<region>/<i>`, with the location
hint of the region:

1. It picks two random forwarders in `[0, forwarders)`, and it uses the forwarder with the lower recent latency in
   the memory of its isolate.
2. When the forwarder answers `overloaded` or the call fails, it tries a random forwarder that it did not try, up to
   3 forwarders in total.
3. Then it tries the next publish region of the queue, when the queue has one.
4. Then it returns the error.

**Forwarders.** A forwarder has no storage. It holds at most 8 MiB of messages that wait, and answers `overloaded`
above that. It does these steps:

1. It adds the messages of each publish call to the open group. A group holds whole publish calls only, so all
   messages of one call go into one entry, and a publish call commits or fails as one.
2. It sends the open group as one append when it has no append in flight, or when its one append in flight is older
   than 20 ms. It has at most 2 appends in flight. Thus at low load a message goes at once, and at high load a
   forwarder sends at most 50 appends each second, each with the publishes of the time before it.
3. It appends a group to a lane:
   - It picks two random lanes in `[0, lanes)`, and it uses the lane with the lower recent latency.
   - When the segment answers `overloaded`, or does not answer within 150 ms, it sends the group to a random lane in
     `[0, 2 * lanes)` that it did not try.
   - It stops after 3 tries, and answers each publish of the group with the error.
4. It answers each publish of the group with its message IDs after the segment answers.

Any lane accepts any message, also a lane at or above `2 * lanes`. A stale lane count only changes the spread of
the load. A try after a timeout can make a duplicate, because the first segment can commit the group. Delivery is
at least once (Requirement 14).

**The lane controller.** Each segment with traffic sends it a load report every 5 s: the writing calls, the other
calls, the messages, the bytes in and out, the commit latency, and the bytes that the segment holds. Each forwarder
reports its calls and bytes. The controller increases `lanes` at once when a segment is above 110 writing calls each
second or 1.5 MB each second in, and increases `forwarders` when a forwarder is above 500 calls each second or
8 MB each second. It decreases a count after 30 minutes of low load. When the controller is down, the counts do not
change.

**Parts.** A segment is `seg/<queueId>/<region>/<lane>/<window>/<part>`. When part `p` holds 6 GB, it seals itself,
writes `next_part = p + 1`, prepares part `p + 1`, and answers each later append with `sealed(nextPart)`. The
forwarder keeps the part of each lane in memory. A new forwarder learns the part from the first `sealed` answer. At
the lane budget of 1.5 MB each second, a window holds 5.4 GB, so it has one part. The cap of 6 GB keeps a margin to
the 10 GB limit for the delivery log and the checkpoints.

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
    src          TEXT,              -- in a delay slot: the segment and transfer that wrote the entry
    idx          BLOB    NOT NULL,  -- for each message: offset, length, deliverAt, attempt, attribute bytes
    body         BLOB    NOT NULL
) STRICT;
CREATE UNIQUE INDEX entry_src ON entry (src) WHERE src IS NOT NULL;
CREATE TABLE seg_state (
    id           INTEGER PRIMARY KEY CHECK (id = 1),
    sealed_ms    INTEGER,          -- set one time, never cleared
    next_part    INTEGER,
    config       BLOB    NOT NULL, -- the queue config and the subscriptions, with the config version
    config_read  INTEGER NOT NULL, -- 1 after a consistent read of the subscriptions
    moved_upto   INTEGER NOT NULL, -- the last entry whose delayed messages are transferred
    bytes        INTEGER NOT NULL
) STRICT;
CREATE TABLE notice (sub_id TEXT NOT NULL, kind TEXT NOT NULL, PRIMARY KEY (sub_id, kind)) STRICT;
-- kind is 'announce' or 'done': a call to the pointer that the pointer did not confirm
```

**Config.** Each append carries the config that the forwarder has. A `prepare` call carries the config of the
segment that sends it. The segment does not need the catalog to accept an append:

- When the segment has no `seg_state` row, it stores the config of the append or of the `prepare`, with
  `config_read = 0`.
- After its first commit, it reads the subscriptions with a consistent read, and sets `config_read = 1`. While the
  catalog fails, its alarm tries again.
- When it sees a newer config version in an append or in the answer of the lane controller, it reads again.

A late read only makes an announcement late and keeps data longer. It never loses a message, because the deletion
needs a successful read (Section 4.12).

**The append steps:**

1. The segment checks the call. The window is open on its clock, the part is not sealed, the appends that wait for a
   commit have less than 4 MiB, and the segment got fewer than 150 writing calls in the last second. Else it
   answers `sealed(nextPart)` or `overloaded` at once.
2. It adds the messages of the call to the next commit.
3. When no commit is in flight, it writes the next commit in one `transactionSync`: one `entry` row for each append,
   and at most one delivery log row (Section 4.7).
4. It calls `ctx.storage.sync()`. Then it answers each append of the commit with its message IDs. The output gate
   also holds each answer until the entry is durable.

A message ID is `(region, lane, window, part, entry_id, index in the entry)`. It gives the address of its segment.

The segment keeps the last 8 MB of entries in memory, so a lease of new messages reads no row.

**The seal.** The segment accepts an append only in `[windowStart - 30 s, windowEnd + 30 s)` of its own clock. The
first call or alarm after `windowEnd + 30 s` writes `sealed_ms`. After that, the segment answers each append with
`sealed`, and the forwarder sends the group to the segment of the next window.

**Announcement.** A pointer learns of a segment only from the segment:

1. At its first commit, the segment writes one `notice` row of kind `announce` for each subscription that owns its
   window, from the config that it has, and sends `announce(segment, subIds)` to the pointer of its lane.
2. It deletes the rows when the pointer answers. Its alarm sends the call again until the pointer answers.
3. When the segment reads the subscriptions again, it announces itself to each new subscription that owns its
   window.
4. The segment reads the subscriptions at its seal, and again 5 minutes after its seal. The second read covers a
   clock difference of up to 5 minutes between the catalog and the segment (Section 4.12).

Thus each segment with a message is known to its pointer for each subscription that owns it. A segment that got no
message has no state, costs nothing, and is never named by a pointer.

**A segment with no state.** A segment with no row in any table and no commit in memory answers each delivery call
with `gone`. Only a deleted segment can get such a call, because a broker gets the name of a segment only from a
pointer, after the announcement.

**Preparation.** At `windowEnd - 60 s`, the alarm of a segment that got a message calls `prepare` on part 0 of the
next window of its lane, with the location hint and its config. The chain stops after a window with no message.
The first publish to an idle lane then pays the creation time (Requirement 2).

**The alarm.** A segment has one alarm. The alarm handler sets the alarm for the earliest next task, then runs each
due task: prepare, seal, config read, notices, due notices (Section 4.7), transfers (Section 4.6), checkpoints, and
deletion. It catches each error, so an error in a task cannot stop the alarm. The segment sets the alarm at most
once each 10 s while it has delivery work, because each `setAlarm()` is a row written.

**Memory.** A segment holds at most: 8 MB of cached entries, 4 MiB of appends that wait, 16 MiB of lease answers in
flight, and the bitmaps and leases of Section 4.7.

### 4.6 Delayed messages and transfers

A delayed message has `deliverAt = publishTime + delay`. The delay comes from the message or from the delivery
delay of the queue. A forwarder sends delayed messages in the same group as other messages, to a normal segment.

- When `delay <= 60 s`, the segment keeps the message, and does not lease it before `deliverAt`.
- When `delay > 60 s`, the segment moves the message to the delay slot
  `delay/<queueId>/<region>/<lane>/<hour>/<part>`, where `hour = floor(deliverAt / 1 h)`. The message is not in the
  delivery state of the segment.

**Transfers.** A segment has these transfers:

- Delayed messages to delay slots. Every 10 s, the segment sends one append for each delay slot that has messages,
  with the delayed messages of the entries after `moved_upto`. Each transfer has the ID `(segment, entry range)`.
  The delay slot stores the ID in `entry.src`, so a transfer sent again is not stored two times. After all delay
  slots answer, the segment writes `moved_upto`.
- Dead messages to the dead-letter queue (Section 4.7).

A segment with a transfer that is not done is not done (Section 4.12). Thus a message waits in the segment until its
transfer commits. A queue with a delivery delay for all messages writes each message two times. Section 4.15 counts
this.

**A delay slot** is a segment with these changes:

- It accepts transfers until its deletion. It accepts no append from a forwarder.
- Each transfer commit writes one `entry` row and one `due_index` row. The `due_index` row holds, for each due bucket
  of 10 s, the messages of the entry in that bucket.
- One minute before each 10-minute range of its hour, the slot reads the `due_index` rows and builds in memory the
  list of the messages that are due in that range. This list is small: a slot with 1.4 million messages for its hour
  has about 240,000 messages for each 10 minutes, about 4 MB.
- A message from a transfer that arrives after its `deliverAt` is due at once.
- A lease gives only messages with `deliverAt <= now` on the clock of the slot. It checks each message on its own
  `deliverAt` from `idx`, not on its bucket. Thus no message arrives early (Requirement 6).

**When a message is due.** A segment or a delay slot uses an in-memory timer for the next due time. When the object
restarts, its alarm, set at most each 10 s, does the same work. Section 4.7 gives what the object does when a message
is due. Thus a delayed message reaches a broker within 1 s of its `deliverAt` when the object is awake, and within
about 10 s after a restart.

**Restart of a normal segment.** The not-due list of a normal segment is in memory. After a restart, the segment
builds it again from the `idx` of the entries with `published_ms` in the last 60 s, and from the entries after
`moved_upto`.

### 4.7 Delivery state in the segment

Each segment holds, for each subscription that owns its window, the delivery state of its messages:

```sql
CREATE TABLE dlog (
    seq  INTEGER PRIMARY KEY,
    ops  BLOB    NOT NULL   -- the operations of one commit, for each subscription, in the order of arrival
) STRICT;
CREATE TABLE sub_state (
    sub_id     TEXT    PRIMARY KEY,
    done       INTEGER NOT NULL,   -- 1 when each message is acknowledged, expired, or dead
    upto_seq   INTEGER NOT NULL,   -- the last dlog row that the checkpoint includes
    checkpoint BLOB                -- at upto_seq: the bitmap as ranges, the attempts, the retries, the pull leases
) STRICT;
```

In memory, the segment keeps for each subscription a bitmap of the acknowledged messages as ranges, the attempt
numbers that are not 0, the leases, the retries, and a read position.

**Operations.** The delivery log has these operations. Each one names the subscription and the messages.

| Operation | Effect |
| --- | --- |
| `ack` | The message is done for the subscription. An ack is final: no later operation changes it. |
| `nack(leaseId, delayMs)` | The attempt number increases by one, and the message is due after the delay or the backoff. Only the current lease ID can nack. A second nack with the same lease ID has no effect. |
| `release(leaseId)` | The message is due at once with no change of its attempt number. Only the current lease ID can release. |
| `lease(leaseId, deadlineMs, attempt)` | A pull lease. Only pull subscriptions write it. |
| `extend(leaseId, deadlineMs)` | A new deadline for a pull lease. Only the current lease ID can extend. |
| `dead` | The attempt number is above `max_retries`. The message waits for a transfer to the dead-letter queue. |
| `dead_moved` | The transfer to the dead-letter queue committed. The message is done for the subscription. |

**The sync call.** A broker calls
`sync(subId, brokerId, ops, lease?: {maxMessages, maxBytes, leaseMs})`. The segment:

1. checks each operation on the current state, applies it to its memory, and adds it to the delivery log row of the
   next commit,
2. when the call asks for a lease, selects due messages of the subscription: due retries first, then due delayed
   messages, then new messages, at most `maxMessages`, at most 1,000 messages and 1 MiB,
3. reads their bodies from memory or from `entry`,
4. adds a `lease` operation for each message when the subscription is a pull subscription,
5. answers after the commit when steps 1 or 4 wrote to the log, else at once.

A sync call that writes is a writing call. A lease of a push subscription writes nothing.

**The watch call.** A broker calls `watch(subId, brokerId, waitMs)` to wait for due messages. The segment answers
with the count of due messages at once when it has some, else when a message becomes due or `waitMs` passes. The
watch call reads and writes nothing, and its answer has no messages. The broker then sends a sync call with a lease
for its free room. Thus a broker can watch many segments and never gets more messages than it has room for.

**Lessee slots.** For each subscription, an open segment gives the lease to at most 2 broker IDs, and a sealed
segment to at most 3. A broker keeps its slot while it asks for a lease at least each 10 s. Another broker that asks
for a lease gets `busy`, and the segment does not count that answer as a writing call. A sync call with no lease
is always accepted.

**Limits on writing sync calls.** A broker sends at most 2 writing sync calls to one segment each second. Thus, with
10 subscriptions, the lessee slots of an open segment send at most 40 writing sync calls each second. A broker that
lost its slot still sends its acknowledgements, but a slot moves only when its holder stops asking, so this is rare.

**Leases.** A push subscription keeps its leases in memory only, with a default of 30 s. A lease that a restart
loses is a duplicate delivery after the restart, never a lost message. The expiry of a push lease does not count
toward `max_retries` (Requirement 13). A pull subscription writes each lease to the delivery log, because its
visibility timeout can be 15 minutes. The expiry of a pull lease increases the attempt number (Requirement 13).

**Retries.** A `nack` or a failed push invocation increases the attempt number. The due time is the delay of the
nack, or an exponential backoff of 10 s to 600 s.

**Dead-letter queue.** When the attempt number of a message is above `max_retries`, the segment writes `dead`. Its
alarm sends the dead messages of each subscription to the dead-letter queue in batches, with the normal publish
call through a forwarder of the dead-letter queue. After the publish answers, the segment writes `dead_moved`. When
the publish fails, the segment tries again with backoff, and the messages stay in the segment until the retention
ends. The segment does this work for push and pull subscriptions, so no broker needs to be active.

**Due notices.** When a message of a subscription becomes due, and no broker leased from the segment for that
subscription in the last 1 s, the segment sends `due(segment, subId)` to its pointer. It sends the call again every
5 s while the subscription has due messages and no lease. The in-memory timer of Section 4.6 does this work, and the
alarm does it after a restart. Thus a retry or an expired lease in a sealed segment never waits until the retention.

**Checkpoints.** Each 10 minutes, the segment writes the checkpoint of one changed subscription in each commit, in
the same `transactionSync` as the `dlog` row whose `seq` it names. Thus one large checkpoint does not slow the
commits of the appends. The segment does not delete `dlog` rows, because `deleteAll()` removes them with the
segment for no cost.

**Recovery.** After a restart, the segment accepts appends at once, because an append needs no delivery state. It
answers sync calls after it rebuilds the state of each subscription:

1. It starts from the checkpoint of the subscription.
2. It applies each `dlog` row after `upto_seq`, in `seq` order, and each operation in a row in its order, with the
   rules of the table above.
3. A pull lease with a deadline in the past increases the attempt number, and the message is due.
4. A message with no operation, or with a released or expired push lease, is due at its `deliverAt`.

At 110 writing calls each second, 10 minutes of the log is at most 66,000 rows.

**Expiry and purge.** A lease skips a message that is older than the retention of the queue, counted from its
`deliverAt`. A lease treats each message published before the purge time of the subscription as acknowledged.

**Done.** A subscription is done in a segment when each message is acknowledged, expired, or moved to the
dead-letter queue. The segment then writes `done = 1` and a `notice` row of kind `done`, and sends
`done(segment, subId)` to the pointer until the pointer answers. A sync call of a subscription that is done answers
`done`.

**Memory.** The bitmaps are ranges, so a subscription that acknowledges in order uses a few bytes. The worst case is
random acknowledgements of 5.4 million messages, about 700 KB for each subscription. A segment holds at most 50,000
leased or due-retry messages for each subscription, and answers a lease above that with no messages.

### 4.8 Pointers

A pointer is `ptr/<queueId>/<region>/<lane>`, with the location hint of the region. It serves all subscriptions of
the lane. It has one table: the `(segment, subId)` pairs that were announced and are not done.

- `announce(segment, subIds)` adds rows. `done(segment, subId)` deletes a row. These are its only writes.
- `due(segment, subId)` makes the pointer send `ready(segment)` to brokers of the subscription.

**Which brokers.** The brokers of a subscription with at least one loop, in the order `h, h + 1, ...` from
`h = hash(region, lane) mod B`, where `B` is the count of brokers. The first two are the preferred brokers of the
lane. The pointer sends `ready` to the next 2 brokers in the order. A broker answers `accepted` when it has free
room and will lease, or `full`. When both answer `full`, the pointer tries the next 2, until a broker accepts or
each broker answered. Thus a lane does not wait for a full broker while another broker is idle.

**Restart.** After a restart, a pointer sends `ready` for each row. A broker that gets `gone` from a segment tells
the pointer, and the pointer deletes the rows of that segment.

A pointer is not on the path of a message. When a pointer is down, its brokers continue with the segments that they
watch, and the segments keep their notices until the pointer is back.

### 4.9 Brokers

A broker leases messages from segments and gives them to a consumer. A push subscription has brokers
`brk/<queueId>/<subId>/<index>`, with the location hint of its delivery region. Section 4.10 gives the count of
brokers and their loops. Section 4.11 gives the pull brokers. This section applies to both.

**Finding work.** A broker gets the names of segments only from `ready` calls. While it has free room, it keeps one
watch call open on each segment that it got from a `ready` call in the last 60 s. When a watch call ends three times
with no due message, the broker stops watching that segment, and the next `due` notice of the segment starts it
again. Thus the brokers and the segments of an idle queue go idle.

**The buffer.** The buffer of a push broker holds at most one batch for each free loop, and at most 16 MiB. A broker
asks for a lease only for its free room, from the segment with the most due messages first.

**The push loop.** Each loop has an invocation slot (Section 4.10), and does these steps:

1. It takes a batch from the buffer. It waits at most `max_batch_timeout`.
2. It writes the start of the invocation to its slot, and invokes the consumer Worker with the batch.
3. It adds the acknowledgements and the nacks of the result to the next sync call of each segment, and writes the end
   of the invocation to its slot.

The broker extends each lease that it holds every 10 s, also the leases of the buffer, in its sync calls. When an
extend fails, the broker drops those messages from its buffer. When a broker fails, its leases expire within 30 s,
and the messages become due again with no change of their attempt numbers. An acknowledgement that a broker did not
send before it failed makes a duplicate delivery.

**Flow control.** When the consumer fails or its latency increases, a loop waits before its next invocation, from
100 ms to 60 s, and halves the wait after each success.

**Liveness.** A broker sets an alarm every 30 s while it has a loop, a lease, or a slot that is in use. The alarm
starts the loops again after an eviction. A broker with no work sets no alarm. A `ready` call starts it again.

### 4.10 The concurrency limit of a push consumer

The rule: a broker starts an invocation only in a free invocation slot. The slots of the brokers add up to
`max_concurrency` (`m`), and each count of slots never decreases when `m` increases.

**Slots for each broker.** With `P = loopsPerBroker` (default 6, in the subscription item):

- Broker 0 has `min(P, ceil(m / 2))` slots.
- Broker 1 has `min(P, floor(m / 2))` slots.
- Broker `i >= 2` has `min(P, max(0, m - i * P))` slots.

The sum is `m`. A subscription with `m >= 2` has at least 2 brokers, so one broker failure does not stop it. At
`m = 1,000` and `P = 6`, a subscription has 167 brokers. Each count increases or stays when `m` increases, and
decreases or stays when `m` decreases. Thus, while some brokers use the old `m` and others use the new `m`, the sum
is at most the larger of the two values.

**Durable slots.** A broker stores its slots in one row: for each slot, the invocation ID, the start time, and the
deadline, or free. The deadline is the start time plus the invocation timeout of the subscription.

- A loop writes the start of an invocation before it invokes. The output gate holds the invocation until the write is
  durable.
- A loop writes the end of an invocation when the invocation returns. The end of one invocation and the start of the
  next one of the same loop go into one commit.
- The invocation carries the broker, the slot, and the invocation ID. When the consumer handler ends, the Queues
  runtime of the consumer sends `ended(slot, invocationId)` to the broker, also when the broker that started it was
  reset.

**After a restart.** A broker reads its slot row. A slot with a started invocation stays in use until `ended` arrives
for it or its deadline passes. Thus a deploy, an eviction, or a crash never makes the running invocations go above
`m` (Requirement 11). The cost: a slot that the deploy interrupted stays in use until its invocation ends.

**Fencing.** When a new instance of a broker exists, a write of the old instance fails. The old instance writes the
start of each invocation before it invokes, so it cannot start an invocation after the new instance starts. Its
running invocations are in the slot row, and the new instance waits for them.

**A change of `m`.** A broker learns the change from the push target at once, or from its consistent read within
60 s. After a decrease, it starts no new invocation above its new count, and the invocations that run finish. After
an increase, the push target Worker calls `prepare` on the new brokers.

**A change of `P`.** A change of `loopsPerBroker` moves slots between brokers, so it has two steps. The first step
writes the lower of the old and new counts for each broker. The second step writes the new `P` after 60 s.

**When the catalog is unavailable.** A broker keeps the last value that it read, from its own storage
(Requirement 12).

### 4.11 Pull delivery

Pull brokers `pbrk/<queueId>/<subId>/<region>/<index>` exist only in the publish regions of the queue, with at least
2 in each publish region. The pull API `pull(subscription, maxMessages, visibilityTimeoutMs, waitMs)` goes from the
API Worker of the colo of the caller to a pull broker of the nearest publish region. The API Worker picks one at
random, and tries another one and then the next publish region when a call fails. The lane controller of the region
sets more pull brokers from the pull call rate: one for each 300 calls each second. A pull broker writes no storage
for a pull call, so it has the budget of an object that answers from memory.

A pull broker finds work in the same way as a push broker. A pull broker with no waiting call answers `ready` with
`full`. It leases at most `maxMessages` of the waiting calls, and it holds a call for at most `waitMs`. When the
caller has gone before the broker can answer, the broker releases the leases.

Each message in the answer has a receipt: the message ID, the lease ID, the pull broker, and an HMAC of all of them
with the subscription. The HMAC key comes from a secret binding, and two keys are valid during a rotation.

`ack`, `nack`, and `extend` go to the pull broker that the receipt names. When that call fails, the API Worker sends
it to another pull broker of the subscription in the same region. Any pull broker can forward an operation, because
the segment checks the lease ID. The API Worker checks the HMAC, and checks that the subscription is the
subscription of the authenticated call. The pull broker adds the operation to its next sync call to the segment, and
answers after the segment answers. Thus the calls to a segment do not depend on the count of pull consumers or of
their regions.

### 4.12 Retention, deletion, and the backlog cap

**Ownership.** A subscription owns a window when it is in state `creating`, or when `windowEnd + 30 s > startMs`.
The segment of the window keeps its messages for each subscription that owns it. A subscription that owns the window
also gets the messages of the window that were published before its creation. That is more than Requirement 8 asks.

**Why a segment sees each owner.** Step 1 of the creation commits before `startMs` is set (Section 4.3). Thus a
subscription whose step 1 commits after the read at `sealed_ms + 5 min` has `startMs` after that read. With a clock
difference of less than 5 minutes, `startMs` is after `windowEnd + 30 s`, and the subscription does not own the
window.

**Deletion of a segment.** A segment deletes itself when one of these is true:

1. **Done.** The segment is sealed, `sealed_ms` is more than 5 minutes ago, each transfer is done, and each
   subscription that owns the window has `done = 1`. The segment reads the subscriptions with a consistent read at
   this time.
2. **Retention.** The time is after `sealed_ms + 120 s + retention` for a normal segment, or after
   `hourEnd + 120 s + retention` for a delay slot. The 120 s cover the delay of a message in a normal segment and the
   clock difference. The segment reads the retention again when the alarm fires.
3. **No owner.** A consistent read returns the `config` item with a version at or above the stored version, and the
   queue is deleted or no subscription owns the window. A read with no `config` item, or with an older version, is
   not evidence of anything, and the segment does not delete itself.

A deleted subscription is not in the read, so it does not hold a segment. A delay slot gets no transfer after its
deletion in the normal case, because each source segment is deleted only after its transfers are done. If a transfer
arrives after the deletion, it makes a new delay slot. That slot works as normal, and can deliver a duplicate.

To delete, the segment sends `done` to its pointer for each subscription that is not done, and then calls
`deleteAll()`.

**A deleted subscription or queue.** Its brokers delete themselves when they read the deleted state. Its pointer rows
go when the segments are deleted. A deleted queue stops each chain of preparation.

**The backlog cap.** Each queue has `maxBacklogBytes` in the config. Each segment sends its bytes to the lane
controller with its load report, one time when it seals, and one time when it is deleted. Each report has the
segment name, so a report sent again counts one time. While the sum is above the cap, the lane controller writes
`rejectPublishesUntilMs = now + 60 s`, again every 30 s, and sends the value with the counts. Forwarders answer
`backlog_full` until that time. The default is to accept. Thus a stale value or a controller that is down stops the
rejection within 60 s, and the cap starts again when the controller is back (Requirement 20). The cap is
approximate: it can go over by the publishes of some seconds.

**The offload to R2 (optional, later).** A sealed segment that is older than `offloadAfter` and not done writes its
entries to one R2 object in the bucket of its jurisdiction, reads it back to check it, and deletes its `entry` rows.
It serves leases from range reads of the object, and deletes the object before `deleteAll()`.

### 4.13 Regions and jurisdictions

Publishers are global. A queue can have more than one publish region, so that more publishers are near a publish
region:

- Each region has its own forwarders, lanes, pointers, pull brokers, and lane controller.
- A publisher uses the region nearest to its colo. When all tries in that region fail, it uses the next region.
- The forwarders, segments, pointers, and pull brokers of a region have the location hint of that region.
- The brokers of a subscription lease from the segments of all regions. Thus a consumer gets the messages of all
  regions, and one concurrency limit covers all regions.

The latency targets of Requirements 2 and 3 apply to a publisher and a consumer in a publish region. A publisher far
from all publish regions adds its round trip to the region.

A queue with a jurisdiction keeps all its data and metadata in that jurisdiction (Requirement 19):

- Its catalog items are in the catalog table of the jurisdiction. The queue ID holds the jurisdiction, so a caller
  that has the ID knows the table. The control plane resolves a queue name with a read in each catalog table. There
  are few jurisdictions.
- Each object of the queue comes from `namespace.jurisdiction(j)`, as `shared/do-stubs.ts` does in FokosDB.
- The queue uses only the regions of its jurisdiction, and the R2 bucket of its jurisdiction.
- Its dead-letter queue is in the same jurisdiction (Section 4.3).

### 4.14 Failures and their effect

| Failure | Effect |
| --- | --- |
| One forwarder | Its publishes that wait fail, and the publishers try another forwarder. No message is lost, because a forwarder answers only after the segment commits. |
| All forwarders of a region | Publishers use the next publish region, or the publishes fail. |
| One segment | Forwarders send groups to other lanes, with one more try. The messages in the segment wait until it is back. No message is lost. |
| One delay slot | The delayed messages of one lane and one hour are late until it is back. The source segments keep the transfers until it answers. |
| One pointer | The brokers continue with the segments that they watch. New segments of one lane wait for delivery. Their notices wait in the segments. |
| One broker | The other brokers continue with their slots. The leases of the broker expire within 30 s, and other brokers get the messages. Its slots stay in use until their invocations end. |
| The broker of a subscription with `max_concurrency = 1` | Push stops for that subscription until the broker is back. |
| One pull broker | The API Worker uses another pull broker of the region. |
| Lane controller | The counts do not change, and they travel with the traffic. A full part continues in the next part. The backlog cap stops within 60 s and starts again when the controller is back. |
| Catalog partition | Appends, preparation, and delivery continue with the stored config. Consistent reads wait, so announcements to new subscriptions and deletions are late. Config changes fail. |
| A region | Publishers use another region. Messages in the region wait. Brokers continue with the other regions. |
| Consumer Worker | Messages come back with backoff, and then go to the dead-letter queue. Other subscriptions continue. |
| Dead-letter queue | The messages stay in the segment with backoff until the retention ends. |

No row in this table stops a whole queue, except the loss of all lanes of all regions.

### 4.15 Capacity and cost

**The budget of a segment.** A segment refuses writing calls above 150 each second. The plan uses 110 writing calls
each second and 1.5 MB each second in. At the plan, with 10 push subscriptions:

| Calls each second | Writing | Count |
| --- | --- | --- |
| Appends from forwarders | yes | at most 70 |
| Sync calls with operations: 2 lessee slots, 2 calls each second, 10 subscriptions | yes | at most 40 |
| Push leases, watch calls, `busy` answers | no | about 100 |

The writing calls do not grow with the message rate, the batch size, the count of consumers, or the count of
regions. The appends do not grow with the count of publish calls. Each subscription reads each message, so a segment
sends about 10 times the bytes that it takes: 15 MB each second at 1.5 MB in. Section 6 has this question.

**The budget of a forwarder.** A forwarder writes no storage. The plan uses 500 calls each second and 8 MB each
second. It sends at most 50 appends each second.

**Counts for 100,000 messages each second.** The lane count is the larger of: the appends divided by 70, and the
bytes divided by 1.5 MB.

| Publish calls | Forwarders | Appends each second | Lanes |
| --- | --- | --- | --- |
| One message of 1 KB in each call | 200 (calls) | at most 10,000 | 143 (appends) |
| One message of 4 KB in each call | 200 (calls) | at most 10,000 | 267 (bytes) |
| `sendBatch` of 100 messages of 1 KB | 13 (bytes) | at most 650 | 67 (bytes) |
| `sendBatch` of 100 messages of 4 KB | 50 (bytes) | at most 2,500 | 267 (bytes) |

At 267 lanes, a queue has 267 pointers in each region, and 6,400 new segments each day.

**Rows written.** A segment writes about one row for each writing call: one `entry` row for each append, and at
most one `dlog` row for each commit. At high load, a commit joins the calls that arrive during the commit before it,
so the rows are fewer. A push broker writes about one row for each invocation. At `max_batch_size = 100`, a push
subscription at 100,000 messages each second has 1,000 invocations each second.

| Path | Rows written each second, at 67 to 267 lanes, 10 push subscriptions |
| --- | --- |
| Segments | 7,000 to 29,000 |
| Brokers | 10,000 |
| Checkpoints, notices, alarms, reports | under 2,000 |
| Delivery delay for all messages (transfers) | up to 2 more rows for each transfer, and the bytes written two times |
| Total | about 19,000 to 41,000 |

**Cost at list prices.** This is an upper bound. Section 6 asks whether internal requests have the list price.

| Item | Each day |
| --- | --- |
| Rows written: 19,000 to 41,000 each second | $1,650 to $3,500 |
| Requests at $0.15 for each million: the publish calls to forwarders, the appends, and about 140 other calls each second for each segment | $1,700 to $1,900 with one message in each publish call, $150 to $520 with `sendBatch` of 100 |
| Duration: about 2,400 objects that stay awake | about $330 |
| Total for 8.6 billion messages each day | about $2,100 to $5,700, or $0.25 to $0.66 for each million messages |

Deletion with `deleteAll()` writes no row for each message.

Storage in the normal case is about one hour of messages. When all consumers stop for 7 days at 100,000 messages
each second of 4 KB, the queue holds 242 TB. The backlog cap limits this.

### 4.16 Latency budget

The numbers are for a publisher and a consumer in the same publish region (Section 4.13). A commit is 5 ms to 20 ms.
Section 6 has the question of the p99.

Publish:

| Step | Time |
| --- | --- |
| Worker to forwarder | 2 ms to 20 ms |
| Wait for an append in the forwarder | 0 at low load, up to 20 ms at high load |
| Forwarder to segment | 2 ms to 5 ms |
| Wait for the commit in flight | 0 to one commit |
| Commit and `sync()` | 5 ms to 20 ms |
| Answers back to the Worker | 4 ms to 25 ms |
| Total | about 15 ms at low load, up to about 110 ms |

Push delivery, from the publish answer to the invocation of the consumer. The message is committed when the publish
answers.

| Step | Time |
| --- | --- |
| The watch call of a broker ends | under 1 ms after the commit |
| Lease: broker to segment and back | 4 ms to 10 ms |
| Broker batch window (`max_batch_timeout`) | the setting of the subscription; 0 when the batch is full |
| Write of the invocation slot | one commit of the broker, 5 ms to 20 ms |
| Broker to consumer Worker | under 10 ms |
| Total | about 10 ms to 40 ms, plus `max_batch_timeout` |

When no broker watches the segment, the `due` notice and the `ready` call add about 10 ms to 20 ms. When all brokers
are full, the consumer limits the latency. A delayed message reaches a broker within 1 s of its `deliverAt`, and
within about 10 s after a restart of its segment (Requirement 6).

### 4.17 Invariants

1. A segment answers an append only after the entry of the message is durable. A forwarder answers a publish only
   after the segment answers.
2. A segment answers a lease only with messages in durable entries.
3. A segment answers a sync call that wrote to the delivery log only after the commit of that row.
4. A segment that wrote `sealed_ms` never accepts an append again. A segment accepts no append after its window on
   its clock.
5. Each segment with a message announces itself to its pointer for each subscription that owns its window, and
   repeats the announcement until the pointer answers.
6. Each message has at most one current lease ID for each subscription. Only the current lease ID can nack, release,
   or extend. An ack is final.
7. A segment that has due messages with no lease sends a `due` notice at least each 5 s while it is awake, and at
   least each 10 s after a restart.
8. A segment is deleted only when each subscription that owns it is done and each transfer is done, after a
   consistent read of the subscriptions, or after its retention, or when a read with a current config version shows
   no owner.
9. A broker starts an invocation only after the start is durable in a free slot. In each mix of old and new values of
   `max_concurrency`, the sum of the slots is at most the larger value.
10. The expiry of a push lease does not change the attempt number. The expiry of a pull lease increases it.
11. A delivery of a delayed message never happens before its `deliverAt` on the clock of its segment.
12. No FokosDB item of the catalog changes its sort key.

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
  partition writes 2 rows for each message (E7): 200,000 rows each second, against about 30,000 for the segments.
- **A watch call** for new items.
- **A lane of its own.** Hash keys share a partition until a size split, so a hot lane slows the other lanes of its
  partition, and a split copies the data of all of them when the partition is hot (E8).
- **Deletion.** The TTL sweep deletes each item as a row written. `deleteAll()` of a segment costs nothing for each
  row, and no merge exists to remove the empty leaves after a peak.

The cost of segments is that this design adds its own routing outside `FokosShardingRuntime`. The routing is simple,
because a message has no key: any lane accepts any message, and a name comes from the clock.

### 5.2 Publishers that append directly to segments

Each publish call goes to a segment, with no forwarder. Rejected: at 110 writing calls each second for a segment, and
40 of them for sync calls, 100,000 publish calls of one message each need about 1,400 lanes. An earlier version kept
the direct append as a path for when forwarders fail. Rejected too: when segments are slow, the forwarders fill and
fail, and the direct appends then send the full publish rate to the slow segments.

### 5.3 Forwarders that write delayed messages to delay slots

A forwarder has one open group for each hour of delay. Rejected: with delays over 24 hours, a forwarder has up to
25 groups and 25 times the appends. The transfer from the segment sends one append for each delay slot each 10 s,
for all forwarders together.

### 5.4 Delayed messages in the normal segment

A segment keeps each delayed message, up to 24 hours, with a due index. This removes the delay slot. Not chosen: the
due index of a segment then covers 25 hours and does not fit in memory, and each segment lives 24 hours longer.

### 5.5 Cursors with their own copy of the index

An earlier version had a cursor for each subscription and lane. The cursor read the index of each segment, kept the
acknowledgements and the leases, and read the bodies back from the segment at each lease. Rejected: the index reads
were about 40 % of the calls to a segment, each lease had one more hop and one more commit, and the deletion and the
recovery needed protocols between two objects. With the state in the segment, a lease and a deletion are local.

### 5.6 A fixed count of partitions for each queue

This is the partitioned topic of Pulsar. The user chooses the count, and the count is hard to change. Lanes give the
same structure with a count that the lane controller changes, because a message has no key.

### 5.7 One subscription Durable Object for each subscription

One object holds all acknowledgements of a subscription. At 100,000 messages each second, it gets more calls than one
Durable Object can take.

### 5.8 A broker pool for each region, with loans of concurrency between regions

Rejected: a share rounds down to 0 for a small limit, a pull consumer in one region misses the other regions, and a
loan that expires does not stop an invocation that runs. One broker pool that leases from all regions has none of
these problems.

### 5.9 A global counter for `max_concurrency`

One Durable Object counts the running invocations. Each invocation needs two calls to it, and its failure stops all
push delivery. The slots of the brokers need no counter.

### 5.10 Two backends by rate

A queue below about 100 messages each second stays on one Durable Object, as today, and moves to lanes above that
rate. Not chosen now: it is two backends and a move between them. A queue with one lane costs little, and its idle
objects go idle (Section 4.9). The move is simple if it becomes necessary, because messages have no order.

### 5.11 K2 Streams as the storage of the segments

Rejected. K2 Streams has a slower end-to-end latency than a segment, a Worker cannot get a binding to a stream at run
time, and each stream must exist before a producer writes to it. This design creates each segment by name when it
gets its first message (Requirement 18).

## 6. Open questions

1. What is the write budget of one segment in production, with appends and sync calls together? What is its byte
   throughput in, and out to 10 subscriptions? The lane counts of Section 4.15 depend on them.
2. What is the call budget of one forwarder in production, with 50 outgoing appends each second?
3. What are the p99 and the p99.9 of a commit in production? The latency budget of Section 4.16 uses 5 ms to 20 ms.
4. Can the Queues runtime of the consumer send `ended` to the broker for each invocation (Section 4.10)? If not, a
   slot that a deploy interrupted stays in use until its deadline. When the platform cancels the consumer invocation
   when its caller resets, the slot can be free at once.
5. Does an RPC call from a Durable Object to a Worker or another Durable Object count toward the 6 connections? Local
   workerd ran 24 calls at the same time without a queue (E5). The default `loopsPerBroker` depends on the answer.
6. Does retention count from the publish time or from `deliverAt` for a delayed message? This RFC uses `deliverAt`.
7. How long does a delay slot need to read the `due_index` rows of 1.4 million messages?
8. Do internal requests and duration have the list price? The cost of Section 4.15 assumes so.

## 7. References

- [ATC 2023, Idziorek et al.](https://www.usenix.org/system/files/atc23-idziorek.pdf) and
  [ATC 2022, Elhemali et al.](https://www.usenix.org/system/files/atc22-elhemali.pdf): the DynamoDB papers that FokosDB
  follows.
- Apache Pulsar: managed ledgers, managed cursors, delayed message delivery, tiered storage.
- Google Cloud Pub/Sub: the architecture overview, publishing forwarders, push subscriptions, flow control, dead
  letter topics.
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
