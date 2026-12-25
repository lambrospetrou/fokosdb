/**
 * `SlotAllocatorDO`: allocator `k` of a push subscription. It owns a share of the concurrency cap and lends
 * slots to the subscription shards that have backlog. It is never on the message path.
 *
 * - It writes the loans as one row for each turn of the event loop, so a restart never lends a slot twice.
 * - A slot moves only after its holder gives it back. With no free slot, it asks one holder to give some
 *   back, and the waiting request gets the slot when it returns. When shards with backlog are more than the
 *   slots, the slots rotate among them, one call at a time.
 * - It reads the cap and K from the catalog every 5 s. An allocator with an index of K or more lends nothing.
 */
import { DurableObject } from "cloudflare:workers";
import { readTopic } from "./catalog.js";
import { shardStub } from "./names.js";
import { MAX_SLOTS, shareOf } from "./sub-shard.js";
import type { ShardId } from "./types.js";

type AllocatorId = { topic: string; sub: string; k: number };
/** `holding` is the slots of this allocator that the shard holds, and `held` its slots of all allocators. */
type Request = { want: number; holding: number; held: number; backlog: number; oldestAgeMs: number; waitMs: number };
type Grant = { granted: number; share: number; version: number };
type Waiter = { shard: ShardId; req: Request; resolve: (g: Grant) => void };
/** `turnAt` is the start of the turn of the holder: its first grant, or the last recall that it got. */
type Loan = { shard: ShardId; count: number; turnAt: number };

const CONFIG_POLL_MS = 5_000;

export class SlotAllocatorDO extends DurableObject<Env> {
	#id?: AllocatorId;
	#lent = new Map<string, Loan>();
	#waiters: Waiter[] = [];
	#config?: { at: number; share: number; version: number };
	#writeQueued = false;

	constructor(ctx: DurableObjectState, env: Env) {
		super(ctx, env);
		ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT)");
		for (const row of ctx.storage.sql.exec<{ k: string; v: string }>("SELECT k, v FROM meta")) {
			if (row.k === "lent") this.#lent = new Map(JSON.parse(row.v));
			if (row.k === "id") this.#id = JSON.parse(row.v);
		}
	}

	/** The share and the version of the cap. The first read happens before the first loan. */
	async #share(): Promise<{ share: number; version: number }> {
		const now = Date.now();
		if (!this.#config || now - this.#config.at > CONFIG_POLL_MS) {
			const sub = (await readTopic(this.#id!.topic))?.subscriptions.find((s) => s.name === this.#id!.sub);
			if (!sub) throw new Error("subscription does not exist");
			this.#config = { at: now, share: shareOf(sub.cap, sub.k, this.#id!.k), version: sub.capVersion };
		}
		return this.#config;
	}

	#lentTotal(): number {
		let n = 0;
		for (const l of this.#lent.values()) n += l.count;
		return n;
	}

	/** Writes the loans once for each turn of the event loop. The output gate holds each answer until then. */
	#persist(): void {
		if (this.#writeQueued) return;
		this.#writeQueued = true;
		queueMicrotask(() => {
			this.#writeQueued = false;
			this.ctx.storage.sql.exec("INSERT OR REPLACE INTO meta (k, v) VALUES ('lent', ?)", JSON.stringify([...this.#lent]));
		});
	}

	async acquire(id: AllocatorId, shard: ShardId, req: Request): Promise<Grant> {
		if (!this.#id) {
			this.#id = id;
			this.ctx.storage.sql.exec("INSERT OR REPLACE INTO meta (k, v) VALUES ('id', ?)", JSON.stringify(id));
		}
		const { share, version } = await this.#share();
		const key = `${shard.region}/${shard.index}`;
		// The holding that the shard reports corrects the count of this allocator.
		const known = this.#lent.get(key)?.count ?? 0;
		if (known !== req.holding) {
			if (req.holding > 0) this.#lent.set(key, { shard, count: req.holding, turnAt: this.#lent.get(key)?.turnAt ?? Date.now() });
			else this.#lent.delete(key);
			this.#persist();
		}
		const free = share - this.#lentTotal();
		// A free slot goes to the waiters first, so a shard that just gave a slot back cannot take it again.
		if (free > 0 && this.#waiters.length === 0)
			return this.#grant(key, shard, Math.min(req.want, free, MAX_SLOTS - req.holding), share, version);
		if (req.waitMs <= 0 || share === 0) return { granted: 0, share, version };
		if (free <= 0) this.#recall(key, req.held, share);
		return await new Promise<Grant>((resolve) => {
			const waiter: Waiter = { shard, req, resolve };
			this.#waiters.push(waiter);
			setTimeout(() => {
				const i = this.#waiters.indexOf(waiter);
				if (i >= 0) {
					this.#waiters.splice(i, 1);
					resolve({ granted: 0, share, version });
				}
			}, req.waitMs);
			this.#serveWaiters();
		});
	}

	#grant(key: string, shard: ShardId, n: number, share: number, version: number): Grant {
		if (n <= 0) return { granted: 0, share, version };
		const l = this.#lent.get(key) ?? { shard, count: 0, turnAt: Date.now() };
		l.count += n;
		this.#lent.set(key, l);
		this.#persist();
		return { granted: n, share, version };
	}

	/**
	 * Asks the holder with the most slots to give back the slots above a fair split among the holders and the
	 * waiters. When the split is less than one slot, a requester with no slot gets one slot back from a
	 * holder, and among equal holders the one with the oldest turn goes first. So the slots rotate among the
	 * shards with backlog, and no shard waits for the load to end.
	 */
	#recall(requester: string, requesterHeld: number, share: number): void {
		let victim: Loan | undefined;
		for (const [key, l] of this.#lent) {
			if (key === requester) continue;
			if (!victim || l.count > victim.count || (l.count === victim.count && l.turnAt < victim.turnAt)) victim = l;
		}
		if (!victim) return;
		const fair = Math.floor(share / (this.#lent.size + this.#waiters.length + 1));
		const n = fair > 0 ? victim.count - fair : requesterHeld === 0 ? 1 : 0;
		if (n <= 0) return;
		victim.turnAt = Date.now();
		const shard = victim.shard;
		this.ctx.waitUntil(
			shardStub(shard)
				.recall(shard, this.#id!.k, n)
				.catch(() => {}),
		);
	}

	async release(id: AllocatorId, shard: ShardId, n: number): Promise<void> {
		this.#id ??= id;
		const key = `${shard.region}/${shard.index}`;
		const l = this.#lent.get(key);
		if (l) {
			l.count = Math.max(0, l.count - n);
			if (l.count === 0) this.#lent.delete(key);
			this.#persist();
		}
		this.#serveWaiters();
	}

	/** Lends freed slots to the waiters, oldest backlog first. It has no await, so no other call takes the slots first. */
	#serveWaiters(): void {
		// A waiter exists only after `acquire` read the config.
		if (this.#waiters.length === 0 || !this.#config) return;
		const { share, version } = this.#config;
		this.#waiters.sort((a, b) => b.req.oldestAgeMs * b.req.backlog - a.req.oldestAgeMs * a.req.backlog);
		while (this.#waiters.length > 0) {
			const free = share - this.#lentTotal();
			if (free <= 0) return;
			const w = this.#waiters.shift()!;
			const key = `${w.shard.region}/${w.shard.index}`;
			w.resolve(this.#grant(key, w.shard, Math.min(w.req.want, free, MAX_SLOTS - (this.#lent.get(key)?.count ?? 0)), share, version));
		}
	}
}
