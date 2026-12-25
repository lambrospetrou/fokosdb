/**
 * The Worker of the Pub/Sub service: the ingress Worker, the Pull Worker, and the admin API, with no
 * authentication. This example runs locally only.
 *
 * - `PUT  /v1/topics/{topic}`                                  creates a topic.
 * - `PUT  /v1/topics/{topic}/subscriptions/{sub}`              creates a subscription.
 * - `POST /v1/topics/{topic}/subscriptions/{sub}/cap`          changes the cap and K of a push subscription.
 * - `POST /v1/topics/{topic}/publish`                          `{ messages: [{ data, attributes?, delaySeconds? }] }`
 * - `POST /v1/topics/{topic}/subscriptions/{sub}/pull`         `{ maxMessages, waitMs }`
 * - `POST /v1/topics/{topic}/subscriptions/{sub}/acknowledge`  `{ ackIds }`
 * - `POST /v1/topics/{topic}/subscriptions/{sub}/modifyAckDeadline` `{ ackIds, ackDeadlineSeconds }`
 * - `GET  /v1/topics/{topic}/stats`                            the counters of `StatsDO` and of this isolate.
 *
 * `?region=` names the region of a request. The default is `DEFAULT_REGION`.
 */
import { FokosDBAutoAdminDO, FokosDBPartitionDO, FokosDBTransactionCoordinatorDO } from "fokosdb/server";
import { absent, catalogTable, forgetTopic, readTopic, readTopicFresh, topicKey } from "./catalog.js";
import { elasticStats, logShards, ServiceError } from "./elastic.js";
import { publish, type PublishInput } from "./ingress.js";
import { statsStub } from "./names.js";
import { acknowledge, pullMessages } from "./pull.js";
import type { SubscriptionConfig, TopicConfig } from "./types.js";

export class PubSubPartitionDO extends FokosDBPartitionDO {}
export class PubSubTransactionCoordinatorDO extends FokosDBTransactionCoordinatorDO {}
export class PubSubAutoAdminDO extends FokosDBAutoAdminDO {}
export { FokosDBTopologyCache } from "fokosdb/server";
export { CatalogCache } from "./catalog.js";
export { ConsumerEntrypoint } from "./consumer.js";
export { LogSegmentDO } from "./segment.js";
export { SubscriptionShardDO } from "./sub-shard.js";
export { SlotAllocatorDO } from "./allocator.js";
export { DelayBucketDO } from "./delay.js";
export { PullServerDO } from "./pull-server.js";
export { StatsDO } from "./stats.js";

const json = (body: unknown, status = 200) =>
	new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });

async function createTopic(name: string, body: Partial<TopicConfig>): Promise<TopicConfig> {
	const topic: TopicConfig = {
		name,
		n0: body.n0 ?? 8,
		maxShards: body.maxShards ?? 512,
		retentionS: body.retentionS ?? 7 * 86_400,
		retainAcked: body.retainAcked ?? false,
		sealBytes: body.sealBytes ?? 1024 * 1024 * 1024,
		rotateMs: body.rotateMs ?? 5 * 60_000,
		overloadRps: body.overloadRps ?? 600,
		createdAt: Date.now(),
	};
	await catalogTable().putItem({ hashKey: topicKey(name), sortKey: "meta", data: topic, condition: absent });
	forgetTopic(name);
	return topic;
}

async function createSubscription(topic: string, name: string, body: Partial<SubscriptionConfig>): Promise<SubscriptionConfig> {
	const sub: SubscriptionConfig = {
		topic,
		name,
		type: body.type ?? "push",
		ackDeadlineS: body.ackDeadlineS ?? 60,
		maxAttempts: body.maxAttempts ?? 5,
		cap: body.cap ?? 1_000,
		k: body.k ?? 2,
		capVersion: 1,
		consumer: body.consumer ?? {},
		createdAt: Date.now(),
	};
	if (body.deadLetterTopic) sub.deadLetterTopic = body.deadLetterTopic;
	if (sub.k < 1 || sub.k > sub.cap) throw new ServiceError(400, "k must be from 1 to the cap");
	// One transaction checks that the topic exists and creates the subscription.
	await catalogTable().transactWriteItems({
		items: [
			{ operation: "check", hashKey: topicKey(topic), sortKey: "meta", condition: { op: "exists", args: [{ ref: "hashKey" }] } },
			{ operation: "put", hashKey: topicKey(topic), sortKey: `sub#${name}`, data: sub, condition: absent },
		],
	});
	forgetTopic(topic);
	return sub;
}

async function changeCap(topic: string, name: string, body: { cap?: number; k?: number }): Promise<SubscriptionConfig> {
	const view = await readTopicFresh(topic);
	const sub = view?.subscriptions.find((s) => s.name === name);
	if (!sub) throw new ServiceError(404, "subscription does not exist");
	const next: SubscriptionConfig = { ...sub, cap: body.cap ?? sub.cap, k: body.k ?? sub.k, capVersion: sub.capVersion + 1 };
	if (next.k < 1 || next.k > next.cap) throw new ServiceError(400, "k must be from 1 to the cap");
	await catalogTable().putItem({
		hashKey: topicKey(topic),
		sortKey: `sub#${name}`,
		data: next,
		condition: { op: "eq", args: [{ ref: "data", path: "$.capVersion" }, { val: sub.capVersion }] },
	});
	forgetTopic(topic);
	return next;
}

async function route(request: Request, env: Env): Promise<Response> {
	const url = new URL(request.url);
	const region = url.searchParams.get("region") ?? env.DEFAULT_REGION;
	const p = url.pathname.split("/").filter(Boolean).map(decodeURIComponent);
	const body = async <T>() => (request.method === "GET" ? ({} as T) : ((await request.json().catch(() => ({}))) as T));
	if (p[0] !== "v1" || p[1] !== "topics" || !p[2]) return json({ error: "not found" }, 404);
	const topic = p[2];

	if (p.length === 3 && request.method === "PUT") return json(await createTopic(topic, await body()));
	if (p.length === 4 && p[3] === "publish" && request.method === "POST") {
		const { messages } = await body<{ messages?: PublishInput[] }>();
		if (!Array.isArray(messages) || messages.length === 0 || messages.length > 1_000)
			throw new ServiceError(400, "messages must have 1 to 1000 items");
		const start = Date.now();
		const res = json({ messageIds: await publish(region, topic, messages) });
		res.headers.set("server-timing", `publish;dur=${Date.now() - start}`);
		return res;
	}
	if (p.length === 4 && p[3] === "stats") {
		const view = await readTopic(topic);
		const logWidth = view ? logShards(view.topic, region).width : undefined;
		return json({ ...(await statsStub(topic).snapshot()), elastic: { ...elasticStats, logWidth } });
	}
	if (p[3] === "subscriptions" && p[4]) {
		const sub = p[4];
		if (p.length === 5 && request.method === "PUT") return json(await createSubscription(topic, sub, await body()));
		if (p.length === 6 && p[5] === "cap") return json(await changeCap(topic, sub, await body()));
		if (p.length === 6 && p[5] === "pull") {
			const { maxMessages = 100, waitMs = 0 } = await body<{ maxMessages?: number; waitMs?: number }>();
			return json({ receivedMessages: await pullMessages(region, topic, sub, Math.min(maxMessages, 1_000), Math.min(waitMs, 60_000)) });
		}
		if (p.length === 6 && p[5] === "acknowledge") {
			const { ackIds = [] } = await body<{ ackIds?: string[] }>();
			return json({ acked: await acknowledge(topic, sub, ackIds) });
		}
		if (p.length === 6 && p[5] === "modifyAckDeadline") {
			const { ackIds = [], ackDeadlineSeconds = 0 } = await body<{ ackIds?: string[]; ackDeadlineSeconds?: number }>();
			return json({ modified: await acknowledge(topic, sub, ackIds, ackDeadlineSeconds) });
		}
	}
	return json({ error: "not found" }, 404);
}

export default {
	async fetch(request, env): Promise<Response> {
		try {
			return await route(request, env);
		} catch (err) {
			if (err instanceof ServiceError) return json({ error: err.message }, err.status);
			const message = String(err);
			if (message.includes("condition")) return json({ error: message }, 409);
			console.error({ message: "unexpected error", error: message });
			return json({ error: message }, 500);
		}
	},
} satisfies ExportedHandler<Env>;
