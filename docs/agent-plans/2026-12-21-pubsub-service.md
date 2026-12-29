# RFC — A Pub/Sub service on Durable Objects and FokosDB

**State:** Draft. `examples/pubsub` is a local model of the design. Its README lists the differences and the local
benchmark results.
**Date:** 2026-12-21
**Author:** TODO: the author must supply the name.

## Table of contents

1. [Overview and context](#1-overview-and-context)
2. [Goals and requirements](#2-goals-and-requirements)
3. [Milestones](#3-milestones)
4. [Proposed solution](#4-proposed-solution)
5. [Alternative options](#5-alternative-options)
6. [Frequently asked questions](#6-frequently-asked-questions)
7. [References](#7-references)

## 1. Overview and context

The service has the model of Google Cloud Pub/Sub: publishers send messages to a topic, and each subscription of the
topic gets every message. It must run only on Workers, Workers Cache, Durable Objects, and FokosDB.

Three platform facts set the design:

- One Durable Object can do about 200 durable writes per second. Each write waits for the output gate.
- One Durable Object can do about 600 to 1,000 requests per second of in-memory work.
- A FokosDB item that changes its sort key in a range tree can move to another partition, which needs a two-phase
  transaction.

So each hot path must spread over many Durable Objects, and each storage commit must hold many messages. A queue of
messages as FokosDB items fails both: each message costs at least 2 rows written, and each lease changes a sort key.

### 1.1 Glossary

- **Log shard** — one numbered part of the log of a topic in a region. It is a chain of segments.
- **Segment** — one Durable Object that stores one epoch of a log shard. It is new, open, or sealed.
- **Anchor** — epoch 0 of a log shard. It knows the open epoch.
- **Block** — one row in a segment with the messages of one group commit, at most 4 MB.
- **Block table** — a SQLite table in a segment with the blocks of about 5 minutes.
- **Subscription shard** — a Durable Object that delivers one subscription from one log shard in one region.
- **Acked floor** — the block of a segment below which one subscription has acked every message.
- **Elastic tier** — interchangeable Durable Objects that callers pick by index below a width.
- **Slot** — the right to have one consumer call in flight.

## 2. Goals and requirements

### 2.1 In scope

| Requirement | Value |
| --- | --- |
| Throughput | 50,000 to 100,000 messages per second over all topics. One topic can take all of it. |
| Message size | 1 KB average, 100 KB p99, 500 KB maximum. About 200 MB/s at 100,000 messages per second. |
| Publish latency | Below 300 ms. The answer comes after the message is durable. |
| End-to-end latency | Below 1 s, target 500 ms, to the consumer call or to a waiting pull. |
| Push consumers | A Worker in a dispatch namespace. At most 20 calls in flight for each subscription shard. |
| Pull consumers | HTTP `pull`, `acknowledge`, `modifyAckDeadline`. A pull can read other regions. |
| Concurrency cap | One global cap for each push subscription. Pull has no cap. |
| Ack deadline | Up to 15 minutes. After N failed attempts, the message goes to a dead-letter topic. |
| Delayed messages | Up to 24 hours. |
| Retention | Up to 7 days. `retainAckedMessages` keeps acked messages until retention ends. |
| Subscriptions | Up to 10 for each topic. |
| Delivery | At least once. No deduplication. |
| Regions | Each caller publishes in its own region. A jurisdiction keeps all Durable Objects of a queue inside it. |

The priorities are, in this order: durability, availability, performance. A publish answer must mean that the
message survives a machine failure. No single Durable Object can stop a topic, and no Durable Object can be a
bottleneck on the scaling path.

### 2.2 Out of scope

- Ordering keys, exactly-once delivery, streaming pull, and messages larger than 500 KB.
- More than 10 subscriptions for each topic (section 4.3).

## 3. Milestones

1. Production benchmarks of the numbers that section 4.2.9 marks `TODO: measure`.
2. TODO: the author must supply the implementation milestones.

## 4. Proposed solution

### 4.1 High-level overview

Each region runs its own data plane:

```text
Publisher -> Ingress Worker -> log shard (segment) -> subscription shard -> push consumer
                  |                                        ^      |
                  +--> delay bucket --(when due)-----------+      +--> pull server <- Pull Worker <- HTTP puller
FokosDB catalog (through Workers Cache)       slot allocators lend slots to subscription shards
```

- **Log shards store the messages.** The ingress Worker sends a publish batch to one log shard. The segment writes
  the appends that arrive together as one block row, and answers when the output gate confirms the commit.
- **Subscription shards deliver the messages.** Log shard `i` feeds subscription shard `i` of each subscription. The
  subscription shard keeps one long-poll open to its log shard, and gets each new block from the memory of the
  segment. It keeps leases, acks, and retries in memory, and writes one checkpoint row about every second.
- **Push consumers get batches** of up to 100 messages. Each answer gives ack, retry, or ack later for each message.
- **Slot allocators hold the cap.** Each push subscription has 2 or 3 allocators. Each one lends slots from its share.
- **Pull servers serve pullers.** They lease chunks of messages from subscription shards, serve pulls from memory, and
  send acks to the subscription shards in batches.
- **FokosDB holds only the catalog**: topics, subscriptions, and caps. No state of the log is in FokosDB.

Callers scale the log shards, the delay buckets, and the pull servers by themselves (section 4.2.1). A new log shard
wakes its own subscription shards. No Durable Object decides the size of a topic, and no data moves.

Deletion is by block table. A segment starts a new block table about every 5 minutes. It drops a table when every
subscription has acked all of it, or when retention ends. So a message stays about 5 minutes plus its ack time when
consumers keep up.

### 4.2 Technical details

#### 4.2.1 Elastic tiers

The log shards, the delay buckets, and the pull servers of each subscription are elastic tiers. Each tier is an
`ElasticShardedDO` group of durable-utils. Shard `i` of the group `g` is `g-{i}`. A tier has `N0` root shards, and its
width is never less than `N0`. Index `i mod N0` is the root of the group of `i`. `N0` must not change after the topic
exists.

Each caller isolate keeps a recent width `W` for each tier:

1. Start at the width max(`N0`, ⌈`W` ÷ 2⌉). Pick a random shard below the width that the request did not try.
2. Ask the rate limiting binding for that shard. It is a hint only. A hot shard gets no request.
3. Send the request. A shard refuses the requests above its own rate, and a refused request changes nothing.
4. After a refusal, after 2 hot shards, or when the request tried each shard of the width, double the width. Pick only
   from the new shards.
5. After a timeout or an error, try another shard.
6. After 5 sends, or at the end of the time budget, fail.

The refusal of the shard is the authority. A timeout does not count as load. `W` halves in each second that does not
need it. No Durable Object stores the width, so a new isolate starts at `N0`.

#### 4.2.2 Publish

A message with a delay of more than 1 s goes to a delay bucket. The other messages go to the log tier with a budget of
300 ms. The ingress Worker sends the append to the open epoch of the log shard. It keeps the epoch in memory, or reads
the anchor through Workers Cache. A sealed segment answers `sealed` with the next epoch, and the batch goes to another
index. A segment refuses a request above 600 requests per second, or when more than one full block waits.

#### 4.2.3 Segments

Segment `e` of log shard `i` is `log/{topic}/{region}/{i}/{e}`. At most one segment of a log shard is open.

- **Group commit.** A segment buffers appends while the previous commit waits for the output gate, then writes the
  buffer as one block row in its current block table.
- **Rotation.** The segment starts a new block table every 5 minutes. An idle segment rotates on its alarm.
- **Drop.** On its alarm, the segment drops a table that is not its current table when one of these is true:
  - Retention ended for the last commit of the table.
  - `retainAckedMessages` is off, and every subscription needs nothing more from the table. The segment reads the
    subscriptions from FokosDB without the cache, later than the last commit of the table plus a clock-skew margin of
    2 s. Then it asks the subscription shard of each subscription for its acked floor. A subscription that was created
    after the last commit of the table does not need it. A subscription shard that does not answer keeps the table.
- **Seal.** A segment seals only when its tables reach the size cap of 1 GB, which happens when a subscription falls
  behind. It refuses new appends with `sealed`, records `sealed` and its last block, hands off to segment `e + 1`,
  and tells the anchor the new open epoch. Its alarm retries the handoff and the anchor update.
- **Tombstone.** A sealed segment keeps its state row after it drops its tables. It never calls `deleteAll()`. So
  empty storage at epoch 0 means a new log shard, and a late caller of an old epoch gets `sealed`.
- **Open.** Epoch 0 opens at its first append. Segment `e + 1` opens at the handoff. When an append comes first, it asks
  segment `e` if it sealed, and refuses the append with `unavailable` when the answer is no.
- **Wake.** With its first block, a new log shard records a wake for each subscription in the same commit. A segment
  that finds a new subscription records a wake from its creation time minus the margin. The segment calls
  `start(epoch, fromTime)` on each subscription shard in the background, and its alarm retries. A slow subscription
  shard never stops an append, and a subscription shard that did not start keeps all tables.

`DROP TABLE` of 1,000 rows costs 0 rows written in local workerd, and `DELETE` costs 1,000 (section 4.3).

#### 4.2.4 Subscription shards

Subscription shard `sub/{topic}/{subscription}/{region}/{i}` reads log shard `i` through all epochs. A sealed segment
names the next epoch in its last long-poll answer. The subscription shard keeps one record for each message that it
read and did not ack: the address (epoch, block, index), the state, the attempt count, and the lease generation. It
holds at most 5,000 messages and 8 MB (TODO: measure). At a limit, it stops the long-poll, and the blocks wait in
the log.

Its acked floor in a segment is the lowest block with an outstanding message, or its read position. It forgets a sealed
epoch when it has acked all of it.

Retries use exponential backoff. After N failed attempts, the subscription shard publishes the message to the
dead-letter topic, and then acks it. A message whose table retention dropped is expired.

#### 4.2.5 Push and the concurrency cap

The subscription shard calls the consumer Worker with a batch of the ready messages, up to 100, with one call in flight
for each slot it holds. A consumer error counts as a failed attempt. A platform error pauses the subscription.

The cap `C` is split into K shares, one for each allocator `alloc/{topic}/{subscription}/{k}`, K = 2 or 3. The shares
add up to `C`.

- A subscription shard asks for slots when it holds none and has backlog, or when 100 messages wait and all its slots
  are busy. It asks its home allocator `hash(shard) mod K` first, then the others, and then waits at home for up to 2 s.
- A subscription shard returns a slot after 1 s with no ready message.
- A slot moves only after it is free. When no slot is free and a request waits, the allocator recalls the slots of the
  largest holder above a fair split. When the fair split is below one slot, a requester with no slot gets one slot from
  the holder with the oldest turn. So the slots rotate, and no shard waits for the load to end.
- A free slot goes to waiting requests before a new request.
- Slots do not expire. Each allocator writes its loans as one row for each event-loop turn. A down allocator stops only
  its new loans.
- A change of K or of the cap is one catalog item. Allocators and subscription shards read it every 5 s. For about
  10 s after a change, the calls in flight can reach the sum of the larger shares.

#### 4.2.6 Pull

The Pull Worker sends each pull to a pull server `pull/{topic}/{subscription}/{region}-{j}`, an elastic tier. A pull
server writes nothing:

1. It serves a pull from its buffer.
2. When the buffer is empty, it leases a chunk of at least 100 messages from a subscription shard with backlog.
   Subscription shards report their backlog to their root, and the roots serve it as a hint through Workers Cache.
3. With no backlog, it waits at two random roots. A root answers with the first subscription shard that gets backlog.
4. After min(1 s, ack deadline ÷ 4), it gives back the messages that it did not hand out. No attempt counts.

An ack ID is signed, and names the region, the subscription shard, the pull server, the message address, and the lease
generation. An ack goes to its pull server, which sends acks to each subscription shard every 250 ms. A push ack ID
names no pull server and goes to its subscription shard.

#### 4.2.7 Delayed messages

A delay bucket is `delay/{topic}/{region}/{dueMinute}-{i}`, in an elastic tier, so a busy due minute spreads over many
buckets. It stores one row for each due second, and its alarm sends the due rows to the log, with at most 20 appends in
flight. It backs off when the log refuses or fails. An empty bucket calls `deleteAll()`.

#### 4.2.8 Invariants and failures

| Invariant | Mechanism |
| --- | --- |
| A publish answer means the message is durable. | The segment answers after the output gate confirms the commit. |
| Every stored message gets a reader in each subscription. | The wake is in the commit of the first block, and the alarm retries it. |
| A table drops only when no subscription needs it. | Floors from the subscription shards, after a FokosDB read without the cache. |
| A log shard has at most one open segment. | Only segment `e` opens `e + 1`. Storage is never deleted. |
| A crash causes duplicates, never a loss. | The log keeps unacked messages. Checkpoints are at most about 1 s old. |
| The calls in flight stay at or below the cap. | A slot moves only after its call ends. |

Each failure stops only its own part. A down segment stops the delivery of its messages, and ingress uses other log
shards. A down subscription shard stops one log shard for one subscription. A down pull server loses its unsent acks,
and those messages come again after their deadline. A FokosDB outage stops catalog changes and acked drops. Publish
and delivery continue on cached values.

#### 4.2.9 Capacity

- **Log shards.** 100,000 single-message publish calls per second need about 250 log shards at 400 calls each.
  Batched publishes need 50 to 100 log shards at 2 to 4 MB/s each (TODO: measure).
- **Storage.** When consumers keep up, about 60 to 120 GB at 200 MB/s. At most 7 days of traffic.
- **Rows written.** One block row for each commit, and one checkpoint row each second for each subscription shard.

#### 4.2.10 Deployment and testing

TODO: the author must supply the deployment plan and the test plan. The RPCs between these Durable Objects cross
releases, so they follow `docs/agent-plans/2026-12-09-wire-protocol-version.md`.

### 4.3 Open questions

- **Billing of `DROP TABLE`.** If production bills one row for each dropped row, a seal and `deleteAll()` is cheaper.
- **A few unacked messages hold a whole table.** A subscription shard can copy them out. The limit is not set.
- **An idle segment answers long-polls every 10 s.** It can stop them and wake its readers on the next commit.
- **Push stripes.** A subscription shard with a slow consumer can split its log shard by block number.
- **A cap that is too small.** With 4 slots for 8 busy subscription shards in local workerd, the delivery latency was
  0.9 s at p50 and 4.9 s at p99. A holder that has caught up keeps sending small batches.
- **More than 10 subscriptions.** Each one adds a long-poll answer for each commit. The options are a relay tree, or
  subscription shards that each serve some subscriptions.
- **Load thresholds.** 600 requests per second, 5 minutes for rotation, and 1 GB for a seal are placeholders.

## 5. Alternative options

| Option | Reason it is not chosen |
| --- | --- |
| Messages as FokosDB items | 2 or more rows written for each message, and a sort key change for each lease. |
| A scaler Durable Object, or a shard map in FokosDB | One object on the scaling path. The widths of the callers need no coordinator. |
| A segment registry in FokosDB | FokosDB on the path of seals and scale-out. The segments keep their own chain. |
| Permanent log shards with no epochs | A backlog fills them, and callers then add log shards for all subscriptions. |
| A seal every 5 minutes with `deleteAll()` | Thousands of small segments for a topic with little traffic. |
| Delete acked blocks row by row | One row written for each block. `DROP TABLE` costs none locally. |
| A concurrency quota for each region | Traffic is not even across regions. |
| Slots that expire | An allocator outage would stop every slot it lent. |
| Pull through subscription shards, or join pulls in an isolate | Pull calls follow pullers. Promises cannot cross requests. |

## 6. Frequently asked questions

**Can the service lose a published message?** Not after the publish answer, except when retention ends.

**Who deletes acked messages?** The segment, one block table at a time, when every subscription has acked it.

**How does a puller find messages?** It does not. Its pull server finds backlog through the root hints.

**What happens when FokosDB is down?** Catalog changes and acked drops stop. Publish, delivery, and seals continue.

## 7. References

- [Google Cloud Pub/Sub architecture](https://docs.cloud.google.com/pubsub/architecture)
- [Rules of Durable Objects](https://developers.cloudflare.com/durable-objects/best-practices/rules-of-durable-objects/)
- [Workers rate limiting binding](https://developers.cloudflare.com/workers/runtime-apis/bindings/rate-limit/)
- `docs/agent-plans/2026-12-09-wire-protocol-version.md`
- `examples/pubsub/README.md`
