# Pub/Sub on FokosDB (local example)

This package is a local model of a Pub/Sub service, similar to Google Cloud Pub/Sub. It runs on Workers, Durable Objects, the Workers Cache, and FokosDB. It follows the design in the [Pub/Sub service spec](../../docs/agent-plans/2026-12-21-pubsub-service.md).

The goal of the package is to test the design and measure its cost. It is not a product. It has no authentication, and it runs in one region.

## Parts

| Part                  | File                 | Function                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| --------------------- | -------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Elastic tiers         | `src/elastic.ts`     | The log shards, the delay buckets, and the pull servers of a subscription are `ElasticShardedDO` groups of [durable-utils](https://github.com/lambrospetrou/durable-utils) 0.4. Each shard limits its own rate with `WorkBudget`. A caller picks a random shard below its width, and skips a shard that the rate limiting binding calls hot. Hot or rejecting shards double the width. The width halves in each second that does not need it. No Durable Object keeps the width. |
| Ingress Worker        | `src/ingress.ts`     | Writes a publish call to one log shard, or to delay buckets. It reads the open epoch of the log shard from its anchor through the cache. Each call has a budget of 300 ms.                                                                                                                                                                                                                                                                                                       |
| `LogSegmentDO`        | `src/segment.ts`     | One epoch of one log shard. It writes each group commit as one block and answers after `storage.sync()`. It starts a new block table every `rotateMs`, and drops a table when every subscription acked it, or at the end of retention. It seals only when its tables reach `sealBytes`.                                                                                                                                                                                          |
| `SubscriptionShardDO` | `src/sub-shard.ts`   | One for each log shard and each subscription. Its log shard wakes it. It reads the blocks through all epochs, and keeps the leases, retries, and dead-letter state of each message. It sends push batches, and leases chunks to pull servers. A shard with an index below `n0` is also a root.                                                                                                                                                                                   |
| `SlotAllocatorDO`     | `src/allocator.ts`   | K allocators for each push subscription. Each holds one share of the concurrency cap and lends slots to subscription shards.                                                                                                                                                                                                                                                                                                                                                     |
| `DelayBucketDO`       | `src/delay.ts`       | Holds delayed messages in rows by due second. An alarm writes them to the log when they are due.                                                                                                                                                                                                                                                                                                                                                                                 |
| `PullServerDO`        | `src/pull-server.ts` | Serves pulls from a memory buffer of leased chunks. It finds shards with backlog through the root hints, or waits at two roots. It gives back what it did not hand out after a short hold, and sends acks to the shards in batches. It writes nothing.                                                                                                                                                                                                                           |
| Pull Worker           | `src/pull.ts`        | Sends a pull to a pull server, and an ack to the pull server that the ack ID names.                                                                                                                                                                                                                                                                                                                                                                                              |
| Catalog               | `src/catalog.ts`     | The topics and subscriptions are FokosDB items. `CatalogCache` serves them, the open epochs, and the root hints through the Workers Cache.                                                                                                                                                                                                                                                                                                                                       |
| Consumer              | `src/consumer.ts`    | A local stand-in for a consumer Worker in a dispatch namespace. It can be slow or fail on purpose.                                                                                                                                                                                                                                                                                                                                                                               |
| `StatsDO`             | `src/stats.ts`       | Counts deliveries and latency for the tests and the benchmark. The design does not have it.                                                                                                                                                                                                                                                                                                                                                                                      |

## Differences from the RFC

- One region. `?region=` selects a region, but all regions run in the same process.
- One subscription shard reads one log shard. Stripes are not in this package.
- No block cache in front of `readBlock`.
- A delay bucket has no size limit of 1 GB.
- An idle segment keeps answering long-polls every 10 s. It does not stop them.
- A subscription shard does not copy a few unacked messages out of a block table. They hold the table until they are acked or retention ends.
- Ack IDs use a fixed key from `wrangler.jsonc`.

## Commands

Run these commands from this directory. The package imports the built `fokosdb`, so run `pnpm build` at the repository root first.

```sh
pnpm test          # vitest in workerd
pnpm check         # tsc
pnpm dev           # wrangler dev
pnpm bench --duration 10 --concurrency 16 --batch 100 --persist-dir /dev/shm
OUT=/tmp/pubsub-bench bench/run-all.sh
```

`bench/bench.mjs` starts `wrangler dev` with empty storage. It creates a topic and subscriptions, publishes for a fixed time, and waits until each subscription has each message. Then it prints JSON. The comment at the top of the file gives the options. `bench/run-all.sh` runs all the scenarios of the table below into `$OUT`.

## HTTP API

| Method and path                                                 | Body                                                                                             |
| --------------------------------------------------------------- | ------------------------------------------------------------------------------------------------ |
| `PUT /v1/topics/{topic}`                                        | `{ n0?, maxShards?, retentionS?, retainAcked?, sealBytes?, rotateMs?, overloadRps? }`            |
| `PUT /v1/topics/{topic}/subscriptions/{sub}`                    | `{ type: "push" \| "pull", ackDeadlineS?, maxAttempts?, deadLetterTopic?, cap?, k?, consumer? }` |
| `POST /v1/topics/{topic}/subscriptions/{sub}/cap`               | `{ cap?, k? }`                                                                                   |
| `POST /v1/topics/{topic}/publish`                               | `{ messages: [{ data, attributes?, delaySeconds? }] }`, 1 to 1,000 messages                      |
| `POST /v1/topics/{topic}/subscriptions/{sub}/pull`              | `{ maxMessages, waitMs }`                                                                        |
| `POST /v1/topics/{topic}/subscriptions/{sub}/acknowledge`       | `{ ackIds }`                                                                                     |
| `POST /v1/topics/{topic}/subscriptions/{sub}/modifyAckDeadline` | `{ ackIds, ackDeadlineSeconds }`                                                                 |
| `GET /v1/topics/{topic}/stats`                                  |                                                                                                  |

## Benchmark results

These results are from an orb with 2 vCPUs. Locally, workerd runs all Workers and Durable Objects in one process, with no replication and no network. Thus the numbers show the CPU cost and the batching of the design. They do not show production latency or production throughput. `/dev/shm` storage is in memory. `batch100-disk` uses the disk.

| Scenario                                           | Publish rate                 | Publish latency in the server (p50 / p99) | Messages for each commit | Delivery latency (p50 / p99) | workerd CPU for each message |
| -------------------------------------------------- | ---------------------------- | ----------------------------------------- | ------------------------ | ---------------------------- | ---------------------------- |
| `single-1kb`: 64 callers, 1 message each call      | 385/s                        | 19 / 52 ms                                | 1.8                      | push 31 / 90 ms              | 2,388 µs                     |
| `batch100-1kb`: 16 callers, 100 messages each call | 17,820/s (18.2 MB/s)         | 13 / 36 ms                                | 109                      | push 22 / 53 ms              | 52 µs                        |
| `batch100-mix`: 1 KB, with 100 KB at p99           | 16,092/s (32.8 MB/s)         | 11 / 41 ms                                | 103                      | push 18 / 53 ms              | 61 µs                        |
| `batch100-disk`                                    | 12,061/s                     | 37 / 94 ms                                | 114                      | push 53 / 127 ms             | 52 µs                        |
| `fanout-10-push`: 10 push subscriptions            | 4,229/s, 42,290 deliveries/s | 8 / 86 ms                                 | 102                      | push 44 / 127 ms             | 256 µs                       |
| `pull-1`: 1 pull subscription, 8 pullers           | 17,130/s                     | 16 / 58 ms                                | 111                      | see below                    | 108 µs                       |
| `scale-out`: `n0` 2, `overloadRps` 50              | 3,518/s                      | 23 / 218 ms                               | 21.8                     | push 31 / 255 ms             | 260 µs                       |
| `slow-consumer`: cap 8, 50 ms for each call        | 3,041/s                      | 8 / 28 ms                                 | 10.9                     | push 37 / 90 ms              | 299 µs                       |

All scenarios delivered each message to each subscription, with no duplicate deliveries and no failed publish calls.

- **Batching sets the cost.** One message for each call costs about 2.4 ms of CPU. A call with 100 messages costs about 55 µs for each message, because a group commit holds about 110 messages.
- **The cost of fan-out increases with the number of subscriptions.** Each subscription has its own shards, and each shard reads each block.
- **The log grows only as far as the load needs.** In `scale-out`, 64 callers start at 2 log shards that take 50 requests per second each. The callers doubled the width to 16 log shards, the shards rejected 8 sends, and no publish call failed. The rate limiting binding finds most hot shards before a send. The width halves in each second that does not need it, and no Durable Object stores it.
- **The cap holds, and the slots rotate.** In `slow-consumer`, the highest number of consumer calls in flight was 8, which is the cap. When the shards with backlog are more than the slots, the allocators move slots between them one call at a time. With a cap of 4 for 8 busy shards, every message arrived, but the delivery latency was about 0.9 s at p50 and 4.9 s at p99, because the slots carry small batches.
- **Pull keeps up with the pullers.** In `pull-1`, the 8 pullers got 99 messages for each pull call, with a p50 call time of 42 ms. All 172,101 messages arrived 23 s after the publish started. The delivery latency (p50 8.5 s) is the backlog: the pullers ran slower than the publishers, on the same 2 CPUs.
