/**
 * `PullServerDO`: pull server `index` of one pull subscription in one region. Pull servers are an elastic
 * group (`elastic.ts`): the Pull Worker picks one, and a pull server rejects the pulls above its rate. A pull
 * server keeps all its state in memory and writes nothing.
 *
 * - It serves pulls from a buffer of leased messages. When the buffer is empty, it leases a chunk from a
 *   subscription shard with backlog, which the root hints name. With no backlog, it waits at two roots.
 * - It gives back the messages that it did not hand out after a short hold, so other pull servers get them.
 * - It collects acks and deadline changes, and sends them to each subscription shard every `ACK_FLUSH_MS`.
 *   When it stops, its unsent acks are lost, and those messages come again after their deadline.
 */
import { DurableObject } from "cloudflare:workers";
import { WorkBudget, type WorkResult } from "durable-utils/rate-limit";
import { encodeAckId, type AckAddress } from "./ackid.js";
import { readHints, readTopic, type Hint } from "./catalog.js";
import { shardStub } from "./names.js";
import type { DeliveredMessage, LeasedMessage, MessageAddress, ShardId, SubscriptionConfig, TopicConfig } from "./types.js";

const CHUNK = 100;
const MAX_HOLD_MS = 1_000;
const ACK_FLUSH_MS = 250;
const ROOT_WAIT_MS = 20_000;

type Buffered = LeasedMessage & { shard: number; at: number };
type AckGroup = { shard: number; seconds?: number; addrs: MessageAddress[] };

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const randomBelow = (n: number) => Math.floor(Math.random() * n);

function pickWeighted(hints: Hint[]): Hint | undefined {
	const weight = (h: Hint) => h.backlog * (1 + h.oldestAgeMs / 1_000);
	let r = Math.random() * hints.reduce((s, h) => s + weight(h), 0);
	for (const h of hints) if ((r -= weight(h)) <= 0) return h;
	return hints[hints.length - 1];
}

export class PullServerDO extends DurableObject<Env> {
	#id?: ShardId;
	#buffer: Buffered[] = [];
	#filling?: Promise<void>;
	#holdTimer?: ReturnType<typeof setTimeout>;
	#acks = new Map<string, AckGroup>();
	#flushTimer?: ReturnType<typeof setTimeout>;
	/** It rejects the pulls above the request rate of the topic. The first pull creates it. */
	#budget?: WorkBudget;

	async pull(id: ShardId, max: number, waitMs: number): Promise<WorkResult<DeliveredMessage[]>> {
		this.#id ??= id;
		const view = await readTopic(id.topic);
		const sub = view?.subscriptions.find((s) => s.name === id.sub);
		if (!view || !sub) return { ok: true, value: [], cost: 1 };
		this.#budget ??= new WorkBudget({ maxUnitsPerSecond: view.topic.overloadRps });
		return await this.#budget.run(async () => {
			const deadline = Date.now() + waitMs;
			for (let first = true; ; first = false) {
				if (this.#buffer.length > 0) return await this.#take(max);
				const left = deadline - Date.now();
				if (left <= 0 && !first) return [];
				this.#filling ??= this.#fill(view.topic, sub, Math.max(CHUNK, max), deadline).finally(() => (this.#filling = undefined));
				// Another pull can fill with a later deadline, so this pull waits at most for its own.
				await Promise.race([this.#filling, sleep(Math.max(0, left))]);
			}
		});
	}

	/** Leases one chunk into the buffer, from a shard with backlog, or from the first shard that gets backlog. */
	async #fill(topic: TopicConfig, sub: SubscriptionConfig, chunk: number, deadline: number): Promise<void> {
		const id = this.#id!;
		const hints = await Promise.all(
			Array.from({ length: topic.n0 }, (_, r) => readHints(id.topic, id.sub, id.region, r).catch(() => undefined)),
		);
		const candidates = hints.flatMap((h) => h ?? []);
		// A root whose hint is not available: try the root itself.
		hints.forEach((h, r) => h === undefined && candidates.push({ index: r, backlog: 1, oldestAgeMs: 0 }));
		const hinted = pickWeighted(candidates);
		if (hinted && (await this.#lease(hinted.index, chunk, sub))) return;
		const left = deadline - Date.now();
		if (left <= 0) return;
		// No known backlog: wait at two random roots. A root answers with the first shard that gets backlog.
		const roots = [...new Set([randomBelow(topic.n0), randomBelow(topic.n0)])];
		const waitMs = Math.min(left, ROOT_WAIT_MS);
		const index = await Promise.race(
			roots.map((r) =>
				shardStub({ ...id, index: r })
					.waitForBacklog({ ...id, index: r }, waitMs)
					.catch(() => sleep(waitMs).then(() => null)),
			),
		);
		if (index === null || !(await this.#lease(index, chunk, sub))) await sleep(Math.min(100, Math.max(0, deadline - Date.now())));
	}

	async #lease(shard: number, chunk: number, sub: SubscriptionConfig): Promise<boolean> {
		const sid = { ...this.#id!, index: shard };
		const leased = await shardStub(sid)
			.pull(sid, chunk)
			.catch(() => []);
		const at = Date.now();
		for (const m of leased) this.#buffer.push({ ...m, shard, at });
		if (leased.length > 0) this.#scheduleRelease(sub);
		return leased.length > 0;
	}

	async #take(max: number): Promise<DeliveredMessage[]> {
		const id = this.#id!;
		return await Promise.all(
			this.#buffer.splice(0, max).map(async (m) => ({
				ackId: await encodeAckId(`${id.topic}/${id.sub}`, {
					region: id.region,
					index: m.shard,
					epoch: m.epoch,
					block: m.block,
					idx: m.idx,
					gen: m.gen,
					server: id.index,
				}),
				deliveryAttempt: m.attempts,
				message: m.message,
			})),
		);
	}

	/**
	 * Gives back the buffered messages that are older than the hold: 1 s, or a quarter of the ack deadline
	 * when that is shorter. The ack deadline runs from the lease, so the hold takes time from it.
	 */
	#scheduleRelease(sub: SubscriptionConfig): void {
		if (this.#holdTimer) return;
		const holdMs = Math.min(MAX_HOLD_MS, sub.ackDeadlineS * 250);
		this.#holdTimer = setTimeout(() => {
			this.#holdTimer = undefined;
			const cutoff = Date.now() - holdMs;
			const old = new Map<number, MessageAddress[]>();
			this.#buffer = this.#buffer.filter((m) => {
				if (m.at > cutoff) return true;
				old.set(m.shard, [...(old.get(m.shard) ?? []), { epoch: m.epoch, block: m.block, idx: m.idx, gen: m.gen }]);
				return false;
			});
			for (const [shard, addrs] of old) {
				const sid = { ...this.#id!, index: shard };
				this.ctx.waitUntil(
					shardStub(sid)
						.release(sid, addrs)
						.catch(() => {}),
				);
			}
			if (this.#buffer.length > 0) this.#scheduleRelease(sub);
		}, holdMs);
	}

	/** Takes acks, or deadline changes when `seconds` is set, and sends them to the shards in batches. */
	async ack(id: ShardId, addrs: AckAddress[], seconds?: number): Promise<void> {
		this.#id ??= id;
		for (const a of addrs) {
			const key = seconds === undefined ? `${a.index}` : `${a.index}/${seconds}`;
			const group = this.#acks.get(key) ?? { shard: a.index, seconds, addrs: [] };
			group.addrs.push({ epoch: a.epoch, block: a.block, idx: a.idx, gen: a.gen });
			this.#acks.set(key, group);
		}
		this.#flushTimer ??= setTimeout(() => this.#flush(), ACK_FLUSH_MS);
	}

	#flush(): void {
		this.#flushTimer = undefined;
		for (const g of this.#acks.values()) {
			const sid = { ...this.#id!, index: g.shard };
			const stub = shardStub(sid);
			const sent = g.seconds === undefined ? stub.ack(sid, g.addrs) : stub.modifyAckDeadline(sid, g.addrs, g.seconds);
			this.ctx.waitUntil(sent.catch(() => {}));
		}
		this.#acks.clear();
	}
}
