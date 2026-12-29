/**
 * `SubscriptionShardDO`: delivers the messages of one subscription from log shard `index` of one region.
 *
 * - The first segment of log shard `index` wakes it in the background. A segment that finds a new
 *   subscription wakes it too, from the creation time of the subscription.
 * - It reads its log shard through all epochs with one `poll` long-poll at a time. A sealed segment names
 *   the next epoch.
 * - It keeps leases, acks, attempts, and retry timers in memory, and writes one checkpoint row about every
 *   second. After a crash it delivers the messages of the last interval again: a duplicate, never a loss.
 * - Push: it calls the consumer with batches, with at most one call in flight for each slot it holds.
 * - Pull: it leases chunks to pull servers, and takes their acks in batches. A shard with an index below
 *   `n0` is also the root of its group: it collects the backlog hints of the group and holds the waits of
 *   pull servers.
 */
import { DurableObject, exports } from "cloudflare:workers";
import { encodeAckId } from "./ackid.js";
import { readTopic, type Hint } from "./catalog.js";
import { publish } from "./ingress.js";
import { allocatorStub, rootOf, segmentStub, shardName, shardStub } from "./names.js";
import { MAX_BLOCK_BYTES } from "./segment.js";
import type {
	DeliveredMessage,
	LeasedMessage,
	Message,
	MessageAddress,
	PushOutcome,
	SegmentId,
	ShardId,
	SubscriptionConfig,
	TopicView,
	WireBlock,
} from "./types.js";

/** The limits of the work that a shard holds. They bound its memory and its checkpoint. */
const MAX_OUTSTANDING = 5_000;
const MAX_OUTSTANDING_BYTES = 8 * 1024 * 1024;
const MAX_BATCH_MESSAGES = 100;
/** A shard holds at most this many slots. */
export const MAX_SLOTS = 20;
const CHECKPOINT_MS = 1_000;
const TICK_MS = 100;
const SLOT_IDLE_MS = 1_000;
const CONFIG_POLL_MS = 5_000;
const HINT_REPORT_MS = 1_000;
const HINT_TTL_MS = 3_000;
const KEEPALIVE_MS = 30_000;

type Out = {
	epoch: number;
	n: number;
	idx: number;
	/** The message. It is absent after a restart until the shard reads its block again. */
	msg?: Message;
	state: "ready" | "leased" | "wait";
	deadline: number;
	nextTry: number;
	attempts: number;
	gen: number;
};
type Reader = { epoch: number; afterBlock: number; fromTime: number };
type Loan = { count: number; target: number; share: number; version: number };
type Checkpoint = {
	reader?: Reader;
	startEpoch: number;
	sealed: [number, number][];
	outs: [string, Out["state"], number, number, number, number][];
	loans: [number, Loan][];
};

const outKey = (epoch: number, n: number, idx: number) => `${epoch}:${n}:${idx}`;
const blockKey = (epoch: number, n: number) => `${epoch}:${n}`;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** The share of the cap that allocator `k` owns. The shares add up to the cap. */
export function shareOf(cap: number, kCount: number, k: number): number {
	if (k >= kCount) return 0;
	return Math.floor(cap / kCount) + (k < cap % kCount ? 1 : 0);
}

export class SubscriptionShardDO extends DurableObject<Env> {
	#id?: ShardId;
	#reader?: Reader;
	#startEpoch = 0;
	/** Epochs read to their end that still have unacked messages, with their last block. */
	#sealed = new Map<number, number>();
	#outs = new Map<string, Out>();
	#ready: string[] = [];
	#blockCounts = new Map<string, number>();
	#bytes = 0;
	#running = false;
	#capacityWaiter?: () => void;
	#dirty = false;
	#checkpointTimer?: ReturnType<typeof setTimeout>;
	#ticker?: ReturnType<typeof setInterval>;
	#view?: { at: number; view: TopicView; sub: SubscriptionConfig };
	#loans = new Map<number, Loan>();
	#inFlight = 0;
	#acquiring = false;
	#lastAcquireEmpty = 0;
	#idleSince = 0;
	#hintTimer?: ReturnType<typeof setTimeout>;
	#hadBacklog = false;
	// Root state.
	#hints = new Map<number, Hint & { at: number }>();
	#lastError?: string;
	#rootWaiters: ((index: number | null) => void)[] = [];

	constructor(ctx: DurableObjectState, env: Env) {
		super(ctx, env);
		const sql = ctx.storage.sql;
		sql.exec("CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT)");
		for (const row of sql.exec<{ k: string; v: string }>("SELECT k, v FROM meta")) {
			if (row.k === "id") this.#id = JSON.parse(row.v);
			if (row.k === "cp") this.#restore(JSON.parse(row.v) as Checkpoint);
		}
		if (this.#reader) ctx.waitUntil(Promise.resolve().then(() => this.#ensureRunning()));
	}

	// ─── Identity, config, checkpoint ───────────────────────────────────────

	#identify(id: ShardId): void {
		if (this.#id) return;
		this.#id = id;
		this.ctx.storage.sql.exec("INSERT OR REPLACE INTO meta (k, v) VALUES ('id', ?)", JSON.stringify(id));
	}

	async #config(): Promise<SubscriptionConfig> {
		const now = Date.now();
		if (!this.#view || now - this.#view.at > CONFIG_POLL_MS) {
			const view = await readTopic(this.#id!.topic);
			const sub = view?.subscriptions.find((s) => s.name === this.#id!.sub);
			if (!view || !sub) throw new Error(`subscription ${this.#id!.topic}/${this.#id!.sub} does not exist`);
			const old = this.#view?.sub;
			this.#view = { at: now, view, sub };
			if (old && old.capVersion !== sub.capVersion) this.#applyCapChange(sub);
		}
		return this.#view.sub;
	}

	#restore(cp: Checkpoint): void {
		this.#reader = cp.reader;
		this.#startEpoch = cp.startEpoch;
		this.#sealed = new Map(cp.sealed);
		this.#loans = new Map(cp.loans);
		for (const [key, state, deadline, nextTry, attempts, gen] of cp.outs) {
			const [epoch, n, idx] = key.split(":").map(Number) as [number, number, number];
			const out: Out = { epoch, n, idx, state, deadline, nextTry, attempts, gen };
			this.#outs.set(key, out);
			this.#blockCounts.set(blockKey(epoch, n), (this.#blockCounts.get(blockKey(epoch, n)) ?? 0) + 1);
			if (state === "ready") this.#ready.push(key);
		}
		if (this.#outs.size > 0) this.#startTicker();
	}

	#markDirty(): void {
		this.#dirty = true;
		this.#checkpointTimer ??= setTimeout(() => {
			this.#checkpointTimer = undefined;
			this.#checkpoint();
		}, CHECKPOINT_MS);
	}

	/** Writes the state as one row. It holds addresses, not message bytes. */
	#checkpoint(): void {
		if (!this.#dirty) return;
		this.#dirty = false;
		const cp: Checkpoint = {
			reader: this.#reader,
			startEpoch: this.#startEpoch,
			sealed: [...this.#sealed],
			outs: [...this.#outs].map(([k, o]) => [k, o.state, o.deadline, o.nextTry, o.attempts, o.gen]),
			loans: [...this.#loans],
		};
		this.ctx.storage.sql.exec("INSERT OR REPLACE INTO meta (k, v) VALUES ('cp', ?)", JSON.stringify(cp));
	}

	async alarm(): Promise<void> {
		this.#checkpoint();
		if (this.#reader) {
			this.#ensureRunning();
			await this.ctx.storage.setAlarm(Date.now() + KEEPALIVE_MS);
		}
	}

	/** The state of the shard, for tests and the benchmark. */
	async inspect() {
		return {
			reader: this.#reader,
			startEpoch: this.#startEpoch,
			outstanding: this.#outs.size,
			ready: this.#readyCount(),
			inFlight: this.#inFlight,
			heldSlots: this.#heldSlots(),
			sealedEpochs: [...this.#sealed],
			lastError: this.#lastError,
		};
	}

	// ─── Start and read ─────────────────────────────────────────────────────

	/**
	 * A segment of log shard `index` wakes the shard. The first call starts to read at `epoch`, from the
	 * first block committed at or after `fromTime`. A later call only makes sure that the read runs.
	 */
	async start(id: ShardId, epoch: number, fromTime: number): Promise<void> {
		this.#identify(id);
		if (this.#reader) {
			this.#ensureRunning();
			return;
		}
		this.#startEpoch = epoch;
		this.#reader = { epoch, afterBlock: -1, fromTime };
		this.#dirty = true;
		// The row must be durable before the log shard accepts a message: the output gate holds the answer.
		this.#checkpoint();
		await this.ctx.storage.setAlarm(Date.now() + KEEPALIVE_MS);
		this.#ensureRunning();
	}

	/**
	 * The acked floor of this subscription in `epoch`, for a segment that decides to drop a table.
	 * `Number.MAX_SAFE_INTEGER` means the shard needs nothing more from that epoch. -1 means it needs it all.
	 */
	async floorOf(epoch: number): Promise<number> {
		if (!this.#reader) return -1;
		if (epoch < this.#startEpoch) return Number.MAX_SAFE_INTEGER;
		if (epoch < this.#reader.epoch) return this.#sealed.has(epoch) ? this.#floor(epoch) : Number.MAX_SAFE_INTEGER;
		if (epoch === this.#reader.epoch) return this.#floor(epoch);
		return -1;
	}

	#floor(epoch: number): number {
		let floor = Number.POSITIVE_INFINITY;
		for (const [key] of this.#blockCounts) {
			const [e, n] = key.split(":").map(Number) as [number, number];
			if (e === epoch && n < floor) floor = n;
		}
		if (floor !== Number.POSITIVE_INFINITY) return floor;
		if (this.#reader && epoch === this.#reader.epoch) return this.#reader.afterBlock + 1;
		return (this.#sealed.get(epoch) ?? -1) + 1;
	}

	#ensureRunning(): void {
		if (this.#running || !this.#reader) return;
		this.#running = true;
		this.ctx.waitUntil(this.#readLoop().finally(() => (this.#running = false)));
	}

	async #readLoop(): Promise<void> {
		const id = this.#id!;
		let backoff = 50;
		while (this.#reader) {
			if (this.#outs.size >= MAX_OUTSTANDING || this.#bytes >= MAX_OUTSTANDING_BYTES) {
				await new Promise<void>((resolve) => (this.#capacityWaiter = resolve));
				continue;
			}
			const reader = this.#reader;
			const segId: SegmentId = { topic: id.topic, region: id.region, index: id.index, epoch: reader.epoch };
			let res;
			try {
				res = await segmentStub(segId).poll(segId, {
					afterBlock: reader.afterBlock,
					fromTime: reader.fromTime,
					maxBytes: Math.max(MAX_BLOCK_BYTES, MAX_OUTSTANDING_BYTES - this.#bytes),
				});
				backoff = 50;
			} catch (err) {
				this.#lastError = String(err);
				await sleep(backoff);
				backoff = Math.min(backoff * 2, 2_000);
				continue;
			}
			const subCfg = await this.#config().catch(() => undefined);
			for (const block of res.blocks) this.#addBlock(reader.epoch, block);
			if (res.blocks.length > 0) reader.afterBlock = res.blocks[res.blocks.length - 1]!.n;
			if (res.sealed) {
				this.#sealed.set(reader.epoch, res.sealed.lastBlock);
				this.#reader = { epoch: res.sealed.nextEpoch, afterBlock: -1, fromTime: 0 };
				this.#forgetIfAcked(reader.epoch);
			}
			if (res.blocks.length > 0 || res.sealed) {
				this.#markDirty();
				if (subCfg) this.#pump(subCfg);
			}
		}
	}

	#addBlock(epoch: number, block: WireBlock): void {
		const msgs = JSON.parse(block.body) as Message[];
		let added = 0;
		msgs.forEach((msg, idx) => {
			const key = outKey(epoch, block.n, idx);
			if (this.#outs.has(key)) return;
			this.#outs.set(key, { epoch, n: block.n, idx, msg, state: "ready", deadline: 0, nextTry: 0, attempts: 0, gen: 0 });
			this.#ready.push(key);
			this.#bytes += msg.data.length;
			added++;
		});
		if (added > 0) this.#blockCounts.set(blockKey(epoch, block.n), (this.#blockCounts.get(blockKey(epoch, block.n)) ?? 0) + added);
		this.#startTicker();
		this.#reportBacklogSoon();
	}

	/** Forgets a sealed epoch when every message of it is acked. Then `floorOf` answers that it needs none of it. */
	#forgetIfAcked(epoch: number): void {
		if (!this.#sealed.has(epoch)) return;
		for (const key of this.#blockCounts.keys()) if (key.startsWith(`${epoch}:`)) return;
		this.#sealed.delete(epoch);
		this.#markDirty();
	}

	#remove(key: string, out: Out): void {
		this.#outs.delete(key);
		if (out.msg) this.#bytes -= out.msg.data.length;
		const bk = blockKey(out.epoch, out.n);
		const left = (this.#blockCounts.get(bk) ?? 1) - 1;
		if (left > 0) this.#blockCounts.set(bk, left);
		else this.#blockCounts.delete(bk);
		this.#markDirty();
		if (left <= 0) this.#forgetIfAcked(out.epoch);
		if (this.#capacityWaiter && this.#outs.size < MAX_OUTSTANDING && this.#bytes < MAX_OUTSTANDING_BYTES) {
			const w = this.#capacityWaiter;
			this.#capacityWaiter = undefined;
			w();
		}
	}

	/** Reads the blocks of messages that lost their bytes in a restart. A dropped block expires them. */
	async #hydrate(outs: Out[]): Promise<Out[]> {
		const id = this.#id!;
		const missing = new Map<string, Out[]>();
		for (const o of outs) {
			if (o.msg) continue;
			const bk = blockKey(o.epoch, o.n);
			missing.set(bk, [...(missing.get(bk) ?? []), o]);
		}
		for (const group of missing.values()) {
			const { epoch, n } = group[0]!;
			const segId: SegmentId = { topic: id.topic, region: id.region, index: id.index, epoch };
			const block = await segmentStub(segId).readBlock(segId, n);
			const msgs = block ? (JSON.parse(block.body) as Message[]) : [];
			for (const o of group) {
				o.msg = msgs[o.idx];
				if (o.msg) this.#bytes += o.msg.data.length;
			}
		}
		const live: Out[] = [];
		for (const o of outs) {
			if (o.msg) live.push(o);
			else this.#remove(outKey(o.epoch, o.n, o.idx), o);
		}
		return live;
	}

	// ─── Leases, acks, retries ──────────────────────────────────────────────

	#takeReady(max: number, maxBytes: number): Out[] {
		const out: Out[] = [];
		let bytes = 0;
		while (out.length < max && this.#ready.length > 0) {
			const key = this.#ready[0]!;
			const o = this.#outs.get(key);
			if (!o || o.state !== "ready") {
				this.#ready.shift();
				continue;
			}
			const size = o.msg?.data.length ?? 0;
			if (out.length > 0 && bytes + size > maxBytes) break;
			this.#ready.shift();
			out.push(o);
			bytes += size;
		}
		return out;
	}

	#lease(o: Out, ackDeadlineS: number): void {
		o.state = "leased";
		o.attempts++;
		o.gen++;
		o.deadline = Date.now() + ackDeadlineS * 1_000;
		this.#markDirty();
	}

	async #ackIdOf(o: Out): Promise<string> {
		const id = this.#id!;
		return await encodeAckId(`${id.topic}/${id.sub}`, {
			region: id.region,
			index: id.index,
			epoch: o.epoch,
			block: o.n,
			idx: o.idx,
			gen: o.gen,
			server: -1,
		});
	}

	#ackKey(key: string): void {
		const o = this.#outs.get(key);
		if (o) this.#remove(key, o);
	}

	#retry(o: Out, sub: SubscriptionConfig): void {
		if (sub.deadLetterTopic && o.attempts >= sub.maxAttempts) {
			void this.#deadLetter(o, sub);
			return;
		}
		o.state = "wait";
		o.nextTry = Date.now() + Math.min(100 * 2 ** Math.max(0, o.attempts - 1), 60_000);
		this.#markDirty();
		this.#startTicker();
	}

	/** Publishes the message to the dead-letter topic, and then acks it. */
	async #deadLetter(o: Out, sub: SubscriptionConfig): Promise<void> {
		o.state = "leased";
		o.deadline = Date.now() + 60_000;
		try {
			const [live] = await this.#hydrate([o]);
			if (!live) return;
			const msg = live.msg!;
			await publish(this.#id!.region, sub.deadLetterTopic!, [
				{ data: msg.data, attributes: { ...msg.attributes, deadLetterSource: `${sub.topic}/${sub.name}`, sourceMessageId: msg.id } },
			]);
			this.#ackKey(outKey(o.epoch, o.n, o.idx));
		} catch {
			o.state = "wait";
			o.nextTry = Date.now() + 1_000;
		}
	}

	#startTicker(): void {
		this.#ticker ??= setInterval(() => void this.#tick(), TICK_MS);
	}

	/** Moves expired leases and due retries back to ready, and returns idle slots. */
	async #tick(): Promise<void> {
		const now = Date.now();
		let moved = false;
		const sub = this.#view?.sub;
		for (const [key, o] of this.#outs) {
			if ((o.state === "leased" && o.deadline <= now) || (o.state === "wait" && o.nextTry <= now)) {
				if (o.state === "leased" && sub?.deadLetterTopic && o.attempts >= sub.maxAttempts) {
					void this.#deadLetter(o, sub);
					continue;
				}
				o.state = "ready";
				this.#ready.push(key);
				moved = true;
			}
		}
		if (moved) this.#markDirty();
		const cfg = await this.#config().catch(() => undefined);
		if (cfg) this.#pump(cfg);
		// Messages can become ready here, after a release, or after a restart. Tell the root about them.
		if (this.#ready.length > 0) this.#reportBacklogSoon();
		this.#returnIdleSlots(now);
		if (this.#outs.size === 0 && this.#heldSlots() === 0 && this.#ticker) {
			clearInterval(this.#ticker);
			this.#ticker = undefined;
		}
	}

	// ─── Push ───────────────────────────────────────────────────────────────

	#heldSlots(): number {
		let n = 0;
		for (const loan of this.#loans.values()) n += loan.count;
		return n;
	}

	#usableSlots(): number {
		let n = 0;
		for (const loan of this.#loans.values()) n += Math.min(loan.count, loan.target);
		return n;
	}

	#readyCount(): number {
		let n = 0;
		for (const key of this.#ready) if (this.#outs.get(key)?.state === "ready") n++;
		return n;
	}

	#pump(sub: SubscriptionConfig): void {
		if (sub.type !== "push") return;
		while (this.#inFlight < this.#usableSlots()) {
			const batch = this.#takeReady(MAX_BATCH_MESSAGES, MAX_BLOCK_BYTES);
			if (batch.length === 0) break;
			for (const o of batch) this.#lease(o, sub.ackDeadlineS);
			this.#inFlight++;
			this.#idleSince = 0;
			this.ctx.waitUntil(this.#deliver(batch, sub));
		}
		// More slots only for a shard with no slot, or with a full batch that waits: a shard with fewer
		// waiting messages sends them in the next batch of a slot it holds. A shard that gives back a recalled
		// slot holds it until its call ends, and does not ask again before that.
		const waiting = this.#ready.length > 0 && this.#inFlight >= this.#usableSlots();
		if (waiting && (this.#heldSlots() === 0 || this.#readyCount() >= MAX_BATCH_MESSAGES)) {
			this.#requestSlots(sub);
		}
	}

	async #deliver(leased: Out[], sub: SubscriptionConfig): Promise<void> {
		const id = this.#id!;
		try {
			const batch = await this.#hydrate(leased);
			if (batch.length === 0) return;
			const messages: DeliveredMessage[] = await Promise.all(
				batch.map(async (o) => ({ ackId: await this.#ackIdOf(o), deliveryAttempt: o.attempts, message: o.msg! })),
			);
			let outcomes: PushOutcome[];
			try {
				outcomes = await exports.ConsumerEntrypoint({ props: { topic: id.topic, sub: id.sub, behavior: sub.consumer } }).deliver(messages);
			} catch {
				// A consumer error counts as a failed attempt for each message of the call.
				outcomes = batch.map(() => "retry");
			}
			batch.forEach((o, i) => {
				const outcome = outcomes[i] ?? "retry";
				if (outcome === "ack") this.#ackKey(outKey(o.epoch, o.n, o.idx));
				else if (outcome === "retry") this.#retry(o, sub);
			});
		} finally {
			this.#inFlight--;
			this.#returnRecalledSlot();
			this.#pump(sub);
		}
	}

	// ─── Slots ──────────────────────────────────────────────────────────────

	/** Asks the home allocator, then the others. When none has a slot, keeps one open request at home. */
	#requestSlots(sub: SubscriptionConfig): void {
		if (this.#acquiring || this.#heldSlots() >= MAX_SLOTS) return;
		if (Date.now() - this.#lastAcquireEmpty < 200) return;
		this.#acquiring = true;
		const id = this.#id!;
		const name = shardName(id);
		let hash = 0;
		for (let i = 0; i < name.length; i++) hash = (hash * 31 + name.charCodeAt(i)) >>> 0;
		const home = hash % sub.k;
		this.ctx.waitUntil(
			(async () => {
				const order = Array.from({ length: sub.k }, (_, i) => (home + i) % sub.k);
				for (const [i, k] of [...order, home].entries()) {
					const want = Math.min(MAX_SLOTS - this.#heldSlots(), Math.ceil(this.#readyCount() / MAX_BATCH_MESSAGES) || 1);
					if (want <= 0) return;
					const waitMs = i === order.length ? 2_000 : 0;
					const oldest = this.#ready.length > 0 ? this.#outs.get(this.#ready[0]!)?.msg?.publishTime : undefined;
					const res = await allocatorStub(id.topic, id.sub, k)
						.acquire({ topic: id.topic, sub: id.sub, k }, id, {
							want,
							holding: this.#loans.get(k)?.count ?? 0,
							held: this.#heldSlots(),
							backlog: this.#ready.length,
							oldestAgeMs: oldest ? Date.now() - oldest : 0,
							waitMs,
						})
						.catch(() => undefined);
					if (res && res.granted > 0) {
						const loan = this.#loans.get(k) ?? { count: 0, target: 0, share: res.share, version: res.version };
						loan.count += res.granted;
						loan.target = loan.count;
						loan.share = res.share;
						loan.version = res.version;
						this.#loans.set(k, loan);
						this.#markDirty();
						return;
					}
				}
				this.#lastAcquireEmpty = Date.now();
			})().finally(() => {
				this.#acquiring = false;
				if (this.#view) this.#pump(this.#view.sub);
			}),
		);
	}

	#release(k: number, n: number): void {
		const loan = this.#loans.get(k);
		if (!loan || n <= 0) return;
		loan.count -= n;
		loan.target = Math.min(loan.target, loan.count);
		if (loan.count === 0) this.#loans.delete(k);
		this.#markDirty();
		const id = this.#id!;
		this.ctx.waitUntil(
			allocatorStub(id.topic, id.sub, k)
				.release({ topic: id.topic, sub: id.sub, k }, id, n)
				.catch(() => {}),
		);
	}

	/** After a call ends, gives back one slot of a loan that is above its target. */
	#returnRecalledSlot(): void {
		if (this.#inFlight >= this.#heldSlots()) return;
		for (const [k, loan] of this.#loans) {
			if (loan.count > loan.target) {
				this.#release(k, 1);
				return;
			}
		}
	}

	#returnIdleSlots(now: number): void {
		const free = this.#heldSlots() - this.#inFlight;
		if (free <= 0 || this.#readyCount() > 0) {
			this.#idleSince = 0;
			return;
		}
		if (this.#idleSince === 0) this.#idleSince = now;
		if (now - this.#idleSince < SLOT_IDLE_MS) return;
		let left = free;
		for (const [k, loan] of [...this.#loans]) {
			const n = Math.min(left, loan.count);
			this.#release(k, n);
			left -= n;
			if (left === 0) break;
		}
	}

	/** An allocator asks for `n` of its slots back. Free slots go back now, busy ones when their call ends. */
	async recall(id: ShardId, k: number, n: number): Promise<void> {
		this.#identify(id);
		const loan = this.#loans.get(k);
		if (!loan) return;
		loan.target = Math.max(0, loan.count - n);
		const free = Math.min(this.#heldSlots() - this.#inFlight, loan.count - loan.target);
		this.#release(k, free);
	}

	/** A change of the cap or of K: the shard drops the slots of a shrunk share itself. */
	#applyCapChange(sub: SubscriptionConfig): void {
		for (const [k, loan] of this.#loans) {
			const share = shareOf(sub.cap, sub.k, k);
			if (share < loan.share) loan.target = share === 0 ? 0 : Math.floor((loan.count * share) / loan.share);
			loan.share = share;
			loan.version = sub.capVersion;
		}
		for (let i = 0; i < MAX_SLOTS; i++) this.#returnRecalledSlot();
	}

	// ─── Pull ───────────────────────────────────────────────────────────────

	/** A pull server leases a chunk of up to `max` ready messages. It answers at once, also with no message. */
	async pull(id: ShardId, max: number): Promise<LeasedMessage[]> {
		this.#identify(id);
		const sub = await this.#config();
		const taken = this.#takeReady(max, MAX_BLOCK_BYTES);
		if (taken.length === 0) return [];
		for (const o of taken) this.#lease(o, sub.ackDeadlineS);
		this.#startTicker();
		const live = await this.#hydrate(taken);
		this.#reportBacklogSoon();
		return live.map((o) => ({ epoch: o.epoch, block: o.n, idx: o.idx, gen: o.gen, attempts: o.attempts, message: o.msg! }));
	}

	/** Acks messages. An ack of an older lease generation also acks: delivery is at least once. */
	async ack(id: ShardId, addrs: MessageAddress[]): Promise<void> {
		this.#identify(id);
		for (const a of addrs) this.#ackKey(outKey(a.epoch, a.block, a.idx));
	}

	/** Sets a new deadline for leased messages. 0 makes them ready now, and the attempt counts. */
	async modifyAckDeadline(id: ShardId, addrs: MessageAddress[], seconds: number): Promise<void> {
		this.#identify(id);
		for (const a of addrs) {
			const o = this.#outs.get(outKey(a.epoch, a.block, a.idx));
			if (!o || o.state !== "leased" || o.gen !== a.gen) continue;
			o.deadline = Date.now() + seconds * 1_000;
		}
		this.#markDirty();
		if (seconds === 0) await this.#tick();
	}

	/** A pull server gives back leased messages that it did not hand out. The attempt does not count. */
	async release(id: ShardId, addrs: MessageAddress[]): Promise<void> {
		this.#identify(id);
		for (const a of addrs) {
			const key = outKey(a.epoch, a.block, a.idx);
			const o = this.#outs.get(key);
			if (!o || o.state !== "leased" || o.gen !== a.gen) continue;
			o.state = "ready";
			o.attempts--;
			this.#ready.unshift(key);
		}
		this.#markDirty();
		this.#reportBacklogSoon();
	}

	// ─── Backlog hints (pull subscriptions) ─────────────────────────────────

	#reportBacklogSoon(): void {
		const sub = this.#view?.sub;
		if (!sub || sub.type !== "pull" || this.#hintTimer) return;
		const backlog = this.#readyCount();
		const becameNonEmpty = backlog > 0 && !this.#hadBacklog;
		const send = () => {
			const id = this.#id!;
			const n0 = this.#view!.view.topic.n0;
			const now = this.#readyCount();
			const oldest = this.#ready.length > 0 ? this.#outs.get(this.#ready[0]!)?.msg?.publishTime : undefined;
			const hint: Hint = { index: id.index, backlog: now, oldestAgeMs: oldest ? Date.now() - oldest : 0 };
			const root = { ...id, index: rootOf(n0, id.index) };
			this.#hadBacklog = now > 0;
			return shardStub(root)
				.report(root, hint, becameNonEmpty)
				.catch(() => {});
		};
		if (becameNonEmpty) this.ctx.waitUntil(send());
		this.#hintTimer = setTimeout(() => {
			this.#hintTimer = undefined;
			if (this.#readyCount() > 0 || this.#hadBacklog) {
				this.ctx.waitUntil(send());
				this.#reportBacklogSoon();
			}
		}, HINT_REPORT_MS);
	}

	/** Root only. A shard of the group reports its backlog. `notify` marks a change from empty to not empty. */
	async report(id: ShardId, hint: Hint, notify: boolean): Promise<void> {
		this.#identify(id);
		if (hint.backlog > 0) this.#hints.set(hint.index, { ...hint, at: Date.now() });
		else this.#hints.delete(hint.index);
		if (notify) await this.notifyBacklog(id, hint.index, 0);
	}

	/**
	 * Root only. Gives the index of a shard with new backlog to all waiting pull servers. A waiter can be gone
	 * already, so the root does not give the notice to one waiter only. A root with no waiter passes the
	 * notice to the next root, at most once around.
	 */
	async notifyBacklog(id: ShardId, index: number, hops: number): Promise<void> {
		this.#identify(id);
		const waiters = this.#rootWaiters.splice(0);
		if (waiters.length > 0) return waiters.forEach((w) => w(index));
		const n0 = this.#view?.view.topic.n0 ?? (await readTopic(id.topic))?.topic.n0 ?? 1;
		if (hops + 1 >= n0) return;
		const next = { ...id, index: (id.index + 1) % n0 };
		await shardStub(next).notifyBacklog(next, index, hops + 1);
	}

	/** Root only. The shards of the group that have backlog. */
	async hints(): Promise<Hint[]> {
		const now = Date.now();
		const out: Hint[] = [];
		for (const [index, h] of this.#hints) {
			if (now - h.at > HINT_TTL_MS) this.#hints.delete(index);
			else out.push({ index, backlog: h.backlog, oldestAgeMs: h.oldestAgeMs + (now - h.at) });
		}
		return out;
	}

	/** Root only. A pull server waits for a shard of any group to get backlog. Answers with its index. */
	async waitForBacklog(id: ShardId, waitMs: number): Promise<number | null> {
		this.#identify(id);
		return await new Promise<number | null>((resolve) => {
			const timer = setTimeout(() => {
				this.#rootWaiters = this.#rootWaiters.filter((w) => w !== done);
				resolve(null);
			}, waitMs);
			const done = (index: number | null) => {
				clearTimeout(timer);
				resolve(index);
			};
			this.#rootWaiters.push(done);
		});
	}
}
