/**
 * Elastic tiers: the log shards, the delay buckets, and the pull servers of a subscription. Each tier is an
 * `ElasticShardedDO` group of durable-utils. A caller picks a random shard below the width of the group, and the
 * rate limiting binding tells it which shards are hot. A shard rejects the requests above its rate with
 * `WorkBudget`, and a rejection makes the caller double the width. No object decides the size of a tier.
 */
import { env } from "cloudflare:workers";
import { ElasticShardedDO, type ElasticResult, type ShardId } from "durable-utils/do-sharding";
import type { WorkResult } from "durable-utils/rate-limit";
import type { TopicConfig } from "./types.js";

/** An error with an HTTP status for the caller of the service. */
export class ServiceError extends Error {
	constructor(
		readonly status: number,
		message: string,
	) {
		super(message);
	}
}

/** The `simple.limit` of the `SHARD_CALLS` binding in `wrangler.jsonc`. */
const RATE_LIMIT = 50_000;
/** The largest number of sends for one request. */
const MAX_ATTEMPTS = 5;
/** A delay bucket rejects the requests above this rate. */
export const DELAY_BUCKET_RPS = 400;

/** Counters of this isolate, for the benchmark. */
export const elasticStats = { sends: 0, rejected: 0, failed: 0 };

function group<T extends Rpc.DurableObjectBranded | undefined>(
	namespace: DurableObjectNamespace<T>,
	name: string,
	topic: TopicConfig,
	maxUnitsPerSecond: number,
): ElasticShardedDO<T> {
	return new ElasticShardedDO(namespace, {
		shardGroupName: name,
		maxUnitsPerSecondPerShard: maxUnitsPerSecond,
		rateLimit: { binding: env.SHARD_CALLS, limit: RATE_LIMIT },
		// The shards below `n0` are the roots of the backlog hints, so the width never goes below them.
		minShards: topic.n0,
		maxShards: topic.maxShards,
		maxAttempts: MAX_ATTEMPTS,
	});
}

/**
 * The log shards of a topic in a region. A log shard is a chain of segments, so a caller sends to the segment of
 * the open epoch, and not to the stub that the group gives.
 */
export const logShards = (topic: TopicConfig, region: string) =>
	group(env.LOG_SEGMENT_DO, `log/${topic.name}/${region}`, topic, topic.overloadRps);

/** The delay buckets of one due minute. A busy minute spreads over more buckets. */
export const delayBuckets = (topic: TopicConfig, region: string, dueMinute: number) =>
	group(env.DELAY_BUCKET_DO, `delay/${topic.name}/${region}/${dueMinute}`, topic, DELAY_BUCKET_RPS);

/** The pull servers of a pull subscription in a region. */
export const pullServers = (topic: TopicConfig, sub: string, region: string) =>
	group(env.PULL_SERVER_DO, `pull/${topic.name}/${sub}/${region}`, topic, topic.overloadRps);

function withTimeout<T>(p: Promise<T>, ms: number): Promise<T> {
	let timer: ReturnType<typeof setTimeout> | undefined;
	const timeout = new Promise<never>((_, reject) => (timer = setTimeout(() => reject(new Error("timeout")), ms)));
	return Promise.race([p, timeout]).finally(() => clearTimeout(timer));
}

/**
 * Sends one request to a shard of a group before `deadline`. A rejection sends the request to another shard and can
 * grow the group. An error, for example `sealed` or a timeout, sends it to another shard while time is left.
 * A late success of an attempt that timed out is a duplicate, which delivery at least once allows.
 */
export async function callElastic<T extends Rpc.DurableObjectBranded | undefined, R>(
	shards: ElasticShardedDO<T>,
	deadline: number,
	send: (stub: DurableObjectStub<T>, shard: ShardId) => Promise<WorkResult<R>>,
): Promise<R> {
	let res: ElasticResult<R>;
	try {
		res = await shards.call(
			async (stub, shard) => {
				const left = deadline - Date.now();
				if (left <= 0) throw new Error("deadline");
				elasticStats.sends++;
				const result = await withTimeout(send(stub, shard), left);
				if (!result.ok) elasticStats.rejected++;
				return result;
			},
			{ shouldRetry: () => Date.now() < deadline },
		);
	} catch (err) {
		elasticStats.failed++;
		throw new ServiceError(503, `no shard took the request: ${String(err)}`);
	}
	if (res.ok) return res.value;
	elasticStats.failed++;
	throw new ServiceError(503, `no shard took the request: rejected by ${res.rejectedBy}${res.reason ? ` (${res.reason})` : ""}`);
}
