/**
 * The Pull Worker. A pull goes to a pull server of the subscription in the region, through the elastic
 * group (`elastic.ts`): a pull server that is above its request rate rejects the pull, and the Pull Worker
 * tries another one.
 *
 * An ack goes to the pull server that the ack ID names, which sends acks to the subscription shards in
 * batches. An ack ID of a push delivery names no pull server, so its ack goes straight to the shard.
 */
import { decodeAckId, type AckAddress } from "./ackid.js";
import { readTopic } from "./catalog.js";
import { callElastic, pullServers, ServiceError } from "./elastic.js";
import { shardStub } from "./names.js";
import type { DeliveredMessage, MessageAddress, ShardId } from "./types.js";

/** The time a pull can take after its wait, to lease a chunk from a subscription shard. */
const PULL_MARGIN_MS = 2_000;

export async function pullMessages(region: string, topic: string, sub: string, max: number, waitMs: number): Promise<DeliveredMessage[]> {
	const view = await readTopic(topic);
	const subCfg = view?.subscriptions.find((s) => s.name === sub);
	if (!view || !subCfg) throw new ServiceError(404, `subscription ${topic}/${sub} does not exist`);
	if (subCfg.type !== "pull") throw new ServiceError(400, `subscription ${topic}/${sub} is a push subscription`);
	return await callElastic(pullServers(view.topic, sub, region), Date.now() + waitMs + PULL_MARGIN_MS, (stub, index) =>
		stub.pull({ topic, sub, region, index }, max, waitMs),
	);
}

/**
 * Acks, or sets a new deadline when `deadlineS` is set. Answers with the number of valid ack IDs. An ack is
 * a request to the service: a lost ack gives the message again after its deadline.
 */
export async function acknowledge(topic: string, sub: string, ackIds: string[], deadlineS?: number): Promise<number> {
	const view = await readTopic(topic);
	if (!view) throw new ServiceError(404, `topic ${topic} does not exist`);
	const groups = new Map<string, { region: string; server: number; addrs: AckAddress[] }>();
	for (const ackId of ackIds) {
		const a = await decodeAckId(`${topic}/${sub}`, ackId);
		if (!a) continue;
		// A push ack ID goes to its shard, so its key holds the shard index.
		const key = a.server >= 0 ? `${a.region}/p${a.server}` : `${a.region}/s${a.index}`;
		const group = groups.get(key) ?? { region: a.region, server: a.server, addrs: [] };
		group.addrs.push(a);
		groups.set(key, group);
	}
	await Promise.all(
		[...groups.values()].map((g) => {
			if (g.server >= 0) {
				const id: ShardId = { topic, sub, region: g.region, index: g.server };
				return pullServers(view.topic, sub, g.region).stub(g.server).ack(id, g.addrs, deadlineS);
			}
			const id: ShardId = { topic, sub, region: g.region, index: g.addrs[0]!.index };
			const addrs: MessageAddress[] = g.addrs.map((a) => ({ epoch: a.epoch, block: a.block, idx: a.idx, gen: a.gen }));
			return deadlineS === undefined ? shardStub(id).ack(id, addrs) : shardStub(id).modifyAckDeadline(id, addrs, deadlineS);
		}),
	);
	return [...groups.values()].reduce((s, g) => s + g.addrs.length, 0);
}
