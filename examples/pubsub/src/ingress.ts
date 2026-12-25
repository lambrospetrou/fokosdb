/**
 * The publish path. Live messages go to the log tier, and delayed messages go to the delay bucket tier
 * (`elastic.ts`). To send an append to log shard `i`, the isolate needs its open epoch: it keeps the epoch
 * in memory, or reads the anchor of the log shard through the cache. A sealed segment answers with the next
 * epoch, so a stale epoch costs one attempt.
 */
import { readOpenEpoch, readTopic } from "./catalog.js";
import { callElastic, delayBuckets, logShards, ServiceError } from "./elastic.js";
import { segmentStub } from "./names.js";
import { MAX_BLOCK_BYTES } from "./segment.js";
import type { Message, TopicConfig } from "./types.js";

export type PublishInput = { data: string; attributes?: Record<string, string>; delaySeconds?: number };

const PUBLISH_BUDGET_MS = 300;
const MAX_DELAY_S = 86_400;
const MAX_MESSAGE_BYTES = 500 * 1024;

/** The open epoch of each log shard that this isolate knows. */
const epochs = new Map<string, number>();

function newMessageId(): string {
	const b = crypto.getRandomValues(new Uint8Array(10));
	return Date.now().toString(36) + Array.from(b, (x) => x.toString(16).padStart(2, "0")).join("");
}

/** Publishes messages and answers with their IDs after they are durable. */
export async function publish(region: string, topicName: string, inputs: PublishInput[], budgetMs = PUBLISH_BUDGET_MS): Promise<string[]> {
	const view = await readTopic(topicName);
	if (!view) throw new ServiceError(404, `topic ${topicName} does not exist`);
	const now = Date.now();
	const live: Message[] = [];
	const delayed: Message[] = [];
	let bytes = 0;
	const ids = inputs.map((input) => {
		if (typeof input.data !== "string") throw new ServiceError(400, "data must be a string");
		if (input.data.length > MAX_MESSAGE_BYTES) throw new ServiceError(400, "a message is larger than 500 KB");
		bytes += input.data.length;
		const delay = input.delaySeconds ?? 0;
		if (delay < 0 || delay > MAX_DELAY_S) throw new ServiceError(400, "delaySeconds must be from 0 to 86400");
		const msg: Message = { id: newMessageId(), data: input.data, publishTime: now };
		if (input.attributes) msg.attributes = input.attributes;
		// A message due within 1 s goes straight to the log.
		if (delay > 1) delayed.push({ ...msg, dueTime: now + delay * 1_000 });
		else live.push(msg);
		return msg.id;
	});
	if (bytes > MAX_BLOCK_BYTES / 2) throw new ServiceError(400, "a publish batch is larger than 2 MB");
	const deadline = now + budgetMs;
	await Promise.all([
		live.length > 0 ? appendToLog(region, view.topic, live, deadline) : undefined,
		...groupByMinute(delayed).map((group) => appendToDelayBucket(region, view.topic, group, deadline)),
	]);
	return ids;
}

function groupByMinute(msgs: Message[]): Message[][] {
	const groups = new Map<number, Message[]>();
	for (const m of msgs) {
		const minute = Math.floor(m.dueTime! / 60_000);
		groups.set(minute, [...(groups.get(minute) ?? []), m]);
	}
	return [...groups.values()];
}

/** Appends one batch to one log shard, and retries on other log shards within the budget. */
export async function appendToLog(region: string, topic: TopicConfig, msgs: Message[], deadline: number): Promise<void> {
	await callElastic(logShards(topic, region), deadline, async (_stub, index) => {
		const key = `${region}/${topic.name}/${index}`;
		const epoch = epochs.get(key) ?? (await readOpenEpoch(region, topic.name, index)) ?? 0;
		const id = { topic: topic.name, region, index, epoch };
		const reply = await segmentStub(id).append(id, msgs);
		if (!reply.ok) return reply;
		const res = reply.value;
		if (res.ok) {
			epochs.set(key, epoch);
			return reply;
		}
		if (res.error === "sealed") epochs.set(key, res.nextEpoch);
		else epochs.delete(key);
		// An error, not a rejection: `callElastic` sends the batch to another log shard while time is left.
		throw new Error(res.error);
	});
}

/** Appends delayed messages of one due minute to one delay bucket. */
async function appendToDelayBucket(region: string, topic: TopicConfig, msgs: Message[], deadline: number): Promise<void> {
	const dueMinute = Math.floor(msgs[0]!.dueTime! / 60_000);
	const id = { topic: topic.name, region };
	await callElastic(delayBuckets(topic, region, dueMinute), deadline, (stub) => stub.add(id, msgs));
}
