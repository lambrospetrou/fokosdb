/**
 * The control plane in FokosDB, and the cached reads of the data plane.
 *
 * The catalog table holds the topics and their subscriptions under the hash key `topic#{name}`. FokosDB
 * holds no state of the log: the segments keep it.
 *
 * The data plane reads through `CatalogCache`, a cached Worker entrypoint, and also keeps each answer in
 * isolate memory for `MEMO_MS`. Each answer is a hint, and a stale answer is safe.
 */
import { env, exports, WorkerEntrypoint } from "cloudflare:workers";
import { FokosDB, type ConditionExpression } from "fokosdb/client";
import { segmentStub, shardStub } from "./names.js";
import type { SubscriptionConfig, TopicConfig, TopicView } from "./types.js";

const MEMO_MS = 1_000;
const CATALOG_MAX_AGE_S = 5;
const HINT_MAX_AGE_S = 1;

let catalogDb: FokosDB | undefined;

export function catalogTable(): FokosDB {
	catalogDb ??= new FokosDB({
		table: { name: "pubsub-catalog", rootTreesN: 4, hashSplitN: 4 },
		rangeSplitN: 4,
		hashSplitConditions: { maxSizeMb: 500 },
		rangeSplitConditions: { maxSizeMb: 500 },
		namespaces: { partitions: env.FOKOS_PARTITION_DO, transactionCoordinators: env.FOKOS_COORDINATOR_DO, admin: env.FOKOS_ADMIN_DO },
		topologyEntrypoint: "FokosDBTopologyCache",
	});
	return catalogDb;
}

export const topicKey = (topic: string) => `topic#${topic}`;
export const absent: ConditionExpression = { op: "not_exists", args: [{ ref: "hashKey" }] };

/** Reads a topic and its subscriptions from FokosDB, without the cache. */
export async function readTopicFresh(topic: string): Promise<TopicView | undefined> {
	const page = await catalogTable().queryItems<TopicConfig | SubscriptionConfig>({ queries: [{ hashKey: topicKey(topic) }], limit: 100 });
	let config: TopicConfig | undefined;
	const subscriptions: SubscriptionConfig[] = [];
	for (const item of page.items) {
		if (item.kind !== "json") continue;
		if (item.sortKey === "meta") config = item.data as TopicConfig;
		else subscriptions.push(item.data as SubscriptionConfig);
	}
	return config ? { topic: config, subscriptions } : undefined;
}

// ─── The cached entrypoint ────────────────────────────────────────────────────

/**
 * Serves hints with a `max-age`, so that Workers Cache coalesces the reads of many callers. The paths are:
 *
 * - `/topic/{topic}`: the `TopicView`, or 404.
 * - `/epoch/{region}/{topic}/{index}`: the open epoch of a log shard, from its anchor (epoch 0).
 * - `/hints/{topic}/{sub}/{region}/{root}`: the backlog hint of one root subscription shard.
 */
export class CatalogCache extends WorkerEntrypoint<Env> {
	async fetch(request: Request): Promise<Response> {
		const parts = new URL(request.url).pathname.split("/").filter(Boolean).map(decodeURIComponent);
		const json = (body: unknown, maxAgeS: number, status = 200) =>
			new Response(JSON.stringify(body), {
				status,
				headers: { "content-type": "application/json", "cache-control": `max-age=${maxAgeS}, stale-while-revalidate=600` },
			});
		if (parts[0] === "topic" && parts.length === 2) {
			const view = await readTopicFresh(parts[1]!);
			return view ? json(view, CATALOG_MAX_AGE_S) : json(null, 1, 404);
		}
		if (parts[0] === "epoch" && parts.length === 4) {
			const anchor = { region: parts[1]!, topic: parts[2]!, index: Number(parts[3]), epoch: 0 };
			return json(await segmentStub(anchor).openEpoch(), CATALOG_MAX_AGE_S);
		}
		if (parts[0] === "hints" && parts.length === 5) {
			const [, topic, sub, region, root] = parts as [string, string, string, string, string];
			return json(await shardStub({ topic, sub, region, index: Number(root) }).hints(), HINT_MAX_AGE_S);
		}
		return new Response("not found", { status: 404 });
	}
}

const memo = new Map<string, { at: number; value: Promise<unknown> }>();

async function cachedJson<T>(path: string): Promise<T> {
	const now = Date.now();
	const hit = memo.get(path);
	if (hit && now - hit.at < MEMO_MS) return (await hit.value) as T;
	const value = (async () => {
		const res = await exports.CatalogCache.fetch(`https://catalog.internal${path}`);
		if (res.status === 404) return undefined;
		if (!res.ok) throw new Error(`catalog read ${path} failed with ${res.status}`);
		return await res.json();
	})();
	memo.set(path, { at: now, value });
	try {
		return (await value) as T;
	} catch (err) {
		memo.delete(path);
		throw err;
	}
}

export const readTopic = (topic: string) => cachedJson<TopicView | undefined>(`/topic/${encodeURIComponent(topic)}`);
export const readOpenEpoch = (region: string, topic: string, index: number) =>
	cachedJson<number>(`/epoch/${encodeURIComponent(region)}/${encodeURIComponent(topic)}/${index}`);
export type Hint = { index: number; backlog: number; oldestAgeMs: number };
export const readHints = (topic: string, sub: string, region: string, root: number) =>
	cachedJson<Hint[]>(`/hints/${encodeURIComponent(topic)}/${encodeURIComponent(sub)}/${encodeURIComponent(region)}/${root}`);

/** Drops the isolate memo of a topic. Admin calls use it, so that a local test sees its own change. */
export function forgetTopic(topic: string): void {
	memo.delete(`/topic/${encodeURIComponent(topic)}`);
}
