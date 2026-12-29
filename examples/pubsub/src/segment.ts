/**
 * `LogSegmentDO`: one epoch of one log shard of a topic in a region.
 *
 * - It group-commits appends: while one commit waits for durability, new appends collect in memory, and
 *   the next commit writes all of them as one block row.
 * - It answers `poll` long-polls from its in-memory tail, so delivery reads no storage.
 * - It writes blocks to a block table `blocks_{first block}`, and starts a new table every `rotateMs`. Its
 *   alarm drops a table when every subscription has acked it, or when retention ends.
 * - It seals only when the tables it holds reach `sealBytes`. Then it hands off to the next epoch, and keeps
 *   its state row as a tombstone. It never deletes its storage, so a new segment at epoch 0 is a new log shard.
 * - Epoch 0 is the anchor of the log shard: it knows the open epoch.
 * - It wakes the subscription shards in the background: for the first block of a new log shard, and for a
 *   new subscription. A subscription shard that did not start has no floor, so no table that it needs drops.
 */
import { DurableObject } from "cloudflare:workers";
import { WorkBudget, type WorkResult } from "durable-utils/rate-limit";
import { readTopic, readTopicFresh } from "./catalog.js";
import { segmentStub, shardStub, statsStub } from "./names.js";
import type { AppendResult, Message, SegmentId, TailResult, TopicConfig, TopicView, WireBlock } from "./types.js";

/** A block holds at most this many bytes. The segment rejects an append when more than one block waits. */
export const MAX_BLOCK_BYTES = 4 * 1024 * 1024;
/**
 * The newest blocks that the segment keeps in memory for `poll`: at most this many bytes, and blocks younger
 * than `TAIL_MEMORY_MS`. Durable Objects can share an isolate of 128 MB, so the budget stays small.
 */
const TAIL_MEMORY_BYTES = 8 * 1024 * 1024;
const TAIL_MEMORY_MS = 30_000;
const TAIL_WAIT_MS = 10_000;
/** A new subscription starts this long before its creation time, for clock skew. */
const CLOCK_SKEW_MS = 2_000;
/** The longest time between two alarms of a segment that holds blocks or has work to retry. */
const MAX_ALARM_MS = 30_000;
const STATS_REPORT_MS = 1_000;

type Status = "new" | "open" | "sealed";
type Wake = { epoch: number; fromTime: number };
/** The state row. It changes only on open, seal, handoff, and wake, never on a plain commit. */
type State = {
	status: Status;
	openedAt?: number;
	/** Sealed only: the last block. */
	lastBlock?: number;
	/** The subscriptions whose shard for this log shard is known to read. */
	woken: string[];
	/** The subscriptions whose shard this segment must still wake. */
	toWake: Record<string, Wake>;
	handedOff?: boolean;
	anchorTold?: boolean;
	/** Anchor only: the open epoch of the log shard. */
	openEpoch?: number;
};
type Table = { first: number; last: number; openedAt: number; lastCommit: number; bytes: number };
type Pending = { msgs: Message[]; bytes: number; resolve: (r: AppendResult) => void };

const tableName = (first: number) => `blocks_${first}`;

export class LogSegmentDO extends DurableObject<Env> {
	#id?: SegmentId;
	#state: State = { status: "new", woken: [], toWake: {} };
	#stateDirty = false;
	#opening?: Promise<AppendResult | undefined>;
	/** The block tables, oldest first. The last one is the current table. */
	#tables: Table[] = [];
	#nextBlock = 0;
	#tail: WireBlock[] = [];
	#tailBytes = 0;
	#pending: Pending[] = [];
	#pendingBytes = 0;
	#committing = false;
	#waiters = new Set<() => void>();
	#waking = false;
	#alarmSet = false;
	#dropping = false;
	/** It rejects the appends above the request rate of the topic. The first append creates it. */
	#budget?: WorkBudget;
	#stats = { commits: 0, messages: 0, bytes: 0, tablesDropped: 0, seals: 0 };
	#statsTimer?: ReturnType<typeof setTimeout>;

	constructor(ctx: DurableObjectState, env: Env) {
		super(ctx, env);
		const sql = ctx.storage.sql;
		sql.exec("CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT)");
		for (const row of sql.exec<{ k: string; v: string }>("SELECT k, v FROM meta")) {
			if (row.k === "id") this.#id = JSON.parse(row.v);
			if (row.k === "state") this.#state = JSON.parse(row.v);
		}
		// The tables, their block ranges, and their sizes come from SQLite, so a commit writes no extra row.
		const names = sql.exec<{ name: string }>("SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'blocks_%'").toArray();
		for (const first of names.map((r) => Number(r.name.slice("blocks_".length))).sort((a, b) => a - b)) {
			const r = sql
				.exec<{
					last: number | null;
					opened: number | null;
					lastCommit: number | null;
					bytes: number | null;
				}>(
					`SELECT max(n) AS last, min(commit_time) AS opened, max(commit_time) AS lastCommit, sum(bytes) AS bytes FROM ${tableName(first)}`,
				)
				.one();
			this.#tables.push({
				first,
				last: r.last ?? first - 1,
				openedAt: r.opened ?? Date.now(),
				lastCommit: r.lastCommit ?? 0,
				bytes: r.bytes ?? 0,
			});
		}
		const current = this.#tables[this.#tables.length - 1];
		this.#nextBlock = current ? current.last + 1 : (this.#state.lastBlock ?? -1) + 1;
	}

	#identify(id: SegmentId): void {
		if (this.#id) return;
		this.#id = id;
		this.ctx.storage.sql.exec("INSERT OR REPLACE INTO meta (k, v) VALUES ('id', ?)", JSON.stringify(id));
	}

	#writeState(): void {
		this.#stateDirty = false;
		this.ctx.storage.sql.exec("INSERT OR REPLACE INTO meta (k, v) VALUES ('state', ?)", JSON.stringify(this.#state));
	}

	#storedBytes(): number {
		return this.#tables.reduce((s, t) => s + t.bytes, 0);
	}

	// ─── Open, anchor, handoff ──────────────────────────────────────────────

	/** Anchor only: the open epoch of the log shard that this anchor knows. A hint. */
	async openEpoch(): Promise<number> {
		return this.#state.openEpoch ?? 0;
	}

	/** Anchor only: a seal tells the anchor the new open epoch. */
	async setOpenEpoch(id: SegmentId, epoch: number): Promise<void> {
		this.#identify(id);
		if (epoch > (this.#state.openEpoch ?? 0)) {
			this.#state.openEpoch = epoch;
			this.#writeState();
		}
	}

	/** Segment `e - 1` calls this after it sealed. `woken` is the subscriptions that already read the log shard. */
	async handoff(id: SegmentId, woken: string[]): Promise<void> {
		this.#identify(id);
		if (this.#state.status === "new") this.#becomeOpen(woken);
	}

	/** Segment `e + 1` asks this when an append comes before the handoff. Answers the woken subscriptions, or nothing. */
	async sealedInto(next: number): Promise<string[] | undefined> {
		if (this.#state.status !== "sealed" || !this.#id || next !== this.#id.epoch + 1) return undefined;
		return [...this.#state.woken, ...Object.keys(this.#state.toWake)];
	}

	#becomeOpen(woken: string[]): void {
		this.#state = { ...this.#state, status: "open", openedAt: Date.now(), woken };
		this.#writeState();
		if (this.#tables.length === 0) this.#rotate();
	}

	/** Epoch 0 opens at its first append. A later epoch opens with the handoff, or asks its predecessor. */
	async #open(): Promise<AppendResult | undefined> {
		const id = this.#id!;
		if (id.epoch > 0) {
			const prev = { ...id, epoch: id.epoch - 1 };
			const woken = await segmentStub(prev)
				.sealedInto(id.epoch)
				.catch(() => undefined);
			if (this.#state.status !== "new") return undefined;
			if (!woken) return { ok: false, error: "unavailable", reason: "epoch_not_opened" };
			this.#becomeOpen(woken);
			return undefined;
		}
		this.#becomeOpen([]);
		return undefined;
	}

	// ─── Append ─────────────────────────────────────────────────────────────

	async append(id: SegmentId, msgs: Message[]): Promise<WorkResult<AppendResult>> {
		this.#identify(id);
		const topic = (await readTopic(id.topic))?.topic;
		if (!topic) return { ok: true, value: { ok: false, error: "unavailable", reason: "no_topic" }, cost: 1 };
		this.#budget ??= new WorkBudget({ maxUnitsPerSecond: topic.overloadRps });
		return await this.#budget.run(async (work) => {
			if (this.#state.status === "new") {
				this.#opening ??= this.#open().finally(() => (this.#opening = undefined));
				const refused = await this.#opening;
				if (refused) return refused;
			}
			// No await from here to the push into #pending: a seal cannot start between the check and the push.
			if (this.#state.status !== "open") return { ok: false, error: "sealed", nextEpoch: id.epoch + 1 };
			const bytes = msgs.reduce((sum, m) => sum + m.data.length + 64, 0);
			if (this.#pendingBytes + bytes > MAX_BLOCK_BYTES) work.reject("a full block waits for the next commit");
			return await new Promise<AppendResult>((resolve) => {
				this.#pending.push({ msgs, bytes, resolve });
				this.#pendingBytes += bytes;
				if (!this.#committing) void this.#commitLoop();
			});
		});
	}

	async #commitLoop(): Promise<void> {
		this.#committing = true;
		try {
			while (this.#pending.length > 0) {
				const view = await readTopic(this.#id!.topic);
				if (view) this.#planWakes(view);
				const batch = this.#pending;
				this.#pending = [];
				this.#pendingBytes = 0;
				const msgs = batch.flatMap((p) => p.msgs);
				const body = JSON.stringify(msgs);
				const n = this.#nextBlock++;
				const commitTime = Date.now();
				if (view && commitTime - this.#current().openedAt >= view.topic.rotateMs && this.#current().last >= this.#current().first) {
					this.#rotate();
				}
				const table = this.#current();
				this.ctx.storage.sql.exec(
					`INSERT INTO ${tableName(table.first)} (n, commit_time, count, bytes, body) VALUES (?, ?, ?, ?, ?)`,
					n,
					commitTime,
					msgs.length,
					body.length,
					body,
				);
				// A new wake is in the same commit as the block, so a crash after the answer cannot lose it.
				if (this.#stateDirty) this.#writeState();
				// The answer waits for durability: the output gate also holds it until the write is confirmed.
				await this.ctx.storage.sync();
				table.last = n;
				table.lastCommit = commitTime;
				table.bytes += body.length;
				this.#stats.commits++;
				this.#stats.messages += msgs.length;
				this.#stats.bytes += body.length;
				this.#pushTail({ n, commitTime, count: msgs.length, body });
				for (const p of batch) p.resolve({ ok: true, block: n });
				this.#wake();
				this.#reportStats();
				this.#sendWakes();
				await this.#ensureAlarm();
				if (this.#pending.length > 0) continue;
				if (view && this.#storedBytes() >= view.topic.sealBytes) this.#seal();
			}
		} finally {
			this.#committing = false;
		}
	}

	#current(): Table {
		return this.#tables[this.#tables.length - 1]!;
	}

	/** Starts a new block table. Its name holds its first block, so the block numbers survive a drop. */
	#rotate(): void {
		const first = this.#nextBlock;
		this.ctx.storage.sql.exec(
			`CREATE TABLE IF NOT EXISTS ${tableName(first)} (n INTEGER PRIMARY KEY, commit_time INTEGER, count INTEGER, bytes INTEGER, body TEXT)`,
		);
		this.#tables.push({ first, last: first - 1, openedAt: Date.now(), lastCommit: 0, bytes: 0 });
	}

	#pushTail(block: WireBlock): void {
		this.#tail.push(block);
		this.#tailBytes += block.body.length;
		const oldest = block.commitTime - TAIL_MEMORY_MS;
		while (this.#tail.length > 1 && (this.#tailBytes > TAIL_MEMORY_BYTES || this.#tail[0]!.commitTime < oldest)) {
			this.#tailBytes -= this.#tail.shift()!.body.length;
		}
	}

	// ─── Seal ───────────────────────────────────────────────────────────────

	/**
	 * Seals this epoch. The commit loop calls it when no append is pending, and it has no await, so every
	 * accepted append is in this epoch, and every later append gets `sealed`.
	 */
	#seal(): void {
		this.#state = { ...this.#state, status: "sealed", lastBlock: this.#nextBlock - 1 };
		this.#writeState();
		this.#stats.seals++;
		this.#reportStats();
		this.#wake();
		this.ctx.waitUntil(this.#finishSeal());
	}

	/** Hands off to the next epoch and tells the anchor. The alarm retries until both succeed. */
	async #finishSeal(): Promise<void> {
		const id = this.#id!;
		const next = { ...id, epoch: id.epoch + 1 };
		try {
			if (!this.#state.handedOff) {
				await segmentStub(next).handoff(next, [...this.#state.woken, ...Object.keys(this.#state.toWake)]);
				this.#state.handedOff = true;
				this.#writeState();
			}
			if (!this.#state.anchorTold) {
				if (id.epoch === 0) await this.setOpenEpoch(id, next.epoch);
				else await segmentStub({ ...id, epoch: 0 }).setOpenEpoch({ ...id, epoch: 0 }, next.epoch);
				this.#state.anchorTold = true;
				this.#writeState();
			}
		} catch {
			// The alarm retries.
		}
		await this.#ensureAlarm();
	}

	// ─── Wakes ──────────────────────────────────────────────────────────────

	/** Records a wake for each subscription that no shard of this log shard reads yet. */
	#planWakes(view: TopicView): void {
		const id = this.#id!;
		const { woken, toWake } = this.#state;
		for (const sub of view.subscriptions) {
			if (woken.includes(sub.name) || toWake[sub.name]) continue;
			const fromTime = sub.createdAt - CLOCK_SKEW_MS;
			// A subscription older than this segment can need messages of the previous epoch. Epochs last
			// minutes and the margin is seconds, so one step back is enough.
			const epoch = id.epoch > 0 && fromTime < (this.#state.openedAt ?? 0) ? id.epoch - 1 : id.epoch;
			toWake[sub.name] = { epoch, fromTime };
			this.#stateDirty = true;
		}
	}

	/** Starts the subscription shards to wake, in the background. The alarm retries the failures. */
	#sendWakes(): void {
		if (this.#waking || Object.keys(this.#state.toWake).length === 0) return;
		this.#waking = true;
		const id = this.#id!;
		this.ctx.waitUntil(
			(async () => {
				for (const [sub, wake] of Object.entries(this.#state.toWake)) {
					const shard = { topic: id.topic, sub, region: id.region, index: id.index };
					try {
						await shardStub(shard).start(shard, wake.epoch, wake.fromTime);
					} catch {
						continue;
					}
					delete this.#state.toWake[sub];
					this.#state.woken.push(sub);
					this.#writeState();
				}
			})().finally(() => (this.#waking = false)),
		);
	}

	// ─── Alarm ──────────────────────────────────────────────────────────────

	/** A segment with blocks or with work to retry keeps an alarm. One with neither sets none, and costs nothing. */
	async #ensureAlarm(): Promise<void> {
		if (this.#alarmSet || !this.#hasWork()) return;
		const topic = (await readTopic(this.#id!.topic))?.topic;
		if (!topic) return;
		this.#alarmSet = true;
		if ((await this.ctx.storage.getAlarm()) === null) await this.ctx.storage.setAlarm(Date.now() + Math.min(MAX_ALARM_MS, topic.rotateMs));
	}

	#hasWork(): boolean {
		const s = this.#state;
		const sealedWork = s.status === "sealed" && (!s.handedOff || !s.anchorTold);
		return this.#tables.some((t) => t.last >= t.first) || Object.keys(s.toWake).length > 0 || sealedWork;
	}

	async alarm(): Promise<void> {
		this.#alarmSet = false;
		if (!this.#id) return;
		const topic = (await readTopic(this.#id.topic))?.topic;
		if (!topic) return;
		if (this.#state.status === "sealed") await this.#finishSeal();
		this.#sendWakes();
		// An idle segment rotates, so that the blocks of its current table can drop.
		if (this.#state.status === "open" && !this.#committing && Date.now() - this.#current().openedAt >= topic.rotateMs) {
			if (this.#current().last >= this.#current().first) this.#rotate();
		}
		await this.#dropTables(topic);
		if (this.#hasWork()) {
			this.#alarmSet = true;
			await this.ctx.storage.setAlarm(Date.now() + Math.min(MAX_ALARM_MS, topic.rotateMs));
		}
	}

	// ─── Tail ───────────────────────────────────────────────────────────────

	/**
	 * A long-poll. It answers with the blocks after `afterBlock`, or with the blocks committed at or after
	 * `fromTime` when `afterBlock` is -1. It waits up to `waitMs` for a new commit.
	 */
	async poll(id: SegmentId, args: { afterBlock: number; fromTime?: number; maxBytes: number; waitMs?: number }): Promise<TailResult> {
		this.#identify(id);
		let after = args.afterBlock;
		if (after < 0 && args.fromTime) after = this.#firstBlockAt(args.fromTime) - 1;
		if (this.#nextBlock - 1 <= after && this.#state.status !== "sealed") {
			await new Promise<void>((resolve) => {
				const waiter = () => {
					clearTimeout(timer);
					this.#waiters.delete(waiter);
					resolve();
				};
				const timer = setTimeout(waiter, args.waitMs ?? TAIL_WAIT_MS);
				this.#waiters.add(waiter);
			});
		}
		const blocks = this.#blocksAfter(after, args.maxBytes);
		const result: TailResult = { blocks };
		const last = blocks.length > 0 ? blocks[blocks.length - 1]!.n : after;
		// `#blocksAfter` gives at least one block when one exists, so no blocks means the end.
		if (this.#state.status === "sealed" && (blocks.length === 0 || last >= this.#state.lastBlock!)) {
			result.sealed = { lastBlock: this.#state.lastBlock!, nextEpoch: id.epoch + 1 };
		}
		return result;
	}

	#firstBlockAt(fromTime: number): number {
		for (const t of this.#tables) {
			const n = this.ctx.storage.sql
				.exec<{ n: number | null }>(`SELECT min(n) AS n FROM ${tableName(t.first)} WHERE commit_time >= ?`, fromTime)
				.one().n;
			if (n !== null) return n;
		}
		return this.#nextBlock;
	}

	#blocksAfter(after: number, maxBytes: number): WireBlock[] {
		const out: WireBlock[] = [];
		let bytes = 0;
		const firstInMemory = this.#tail[0]?.n ?? this.#nextBlock;
		if (after + 1 >= firstInMemory) {
			for (const b of this.#tail) {
				if (b.n <= after) continue;
				if (out.length > 0 && bytes + b.body.length > maxBytes) break;
				out.push(b);
				bytes += b.body.length;
			}
			return out;
		}
		for (const t of this.#tables) {
			if (t.last <= after) continue;
			const rows = this.ctx.storage.sql.exec<{ n: number; commit_time: number; count: number; body: string }>(
				`SELECT n, commit_time, count, body FROM ${tableName(t.first)} WHERE n > ? ORDER BY n LIMIT 256`,
				after,
			);
			for (const r of rows) {
				if (out.length > 0 && bytes + r.body.length > maxBytes) return out;
				out.push({ n: r.n, commitTime: r.commit_time, count: r.count, body: r.body });
				bytes += r.body.length;
			}
			if (out.length > 0) return out;
		}
		return out;
	}

	#wake(): void {
		for (const w of this.#waiters) w();
		this.#waiters.clear();
	}

	/** Reads one block by its number. A retry and a restarted subscription shard use it. */
	async readBlock(id: SegmentId, n: number): Promise<WireBlock | undefined> {
		this.#identify(id);
		const t = this.#tables.find((t) => t.first <= n && n <= t.last);
		if (!t) return undefined;
		const row = this.ctx.storage.sql
			.exec<{
				n: number;
				commit_time: number;
				count: number;
				body: string;
			}>(`SELECT n, commit_time, count, body FROM ${tableName(t.first)} WHERE n = ?`, n)
			.toArray()[0];
		return row && { n: row.n, commitTime: row.commit_time, count: row.count, body: row.body };
	}

	// ─── Drop ───────────────────────────────────────────────────────────────

	/**
	 * Drops each table that no subscription needs, or whose retention ended. A subscription needs a table
	 * when its acked floor is not past the last block of the table, and it existed before the last commit
	 * of the table. An open segment keeps its current table. The subscription list comes from FokosDB
	 * without the cache, after the last commit of the table plus the clock-skew margin, so a new subscription
	 * that the cache did not show yet cannot lose messages.
	 */
	async #dropTables(topic: TopicConfig): Promise<void> {
		if (this.#dropping) return;
		this.#dropping = true;
		try {
			const now = Date.now();
			const done = (t: Table) => t.last < t.first || now >= t.lastCommit + topic.retentionS * 1_000;
			const candidates = this.#tables.filter((t) => this.#state.status === "sealed" || t !== this.#current());
			let drop = candidates.filter(done);
			const acked = candidates.filter((t) => !done(t) && now >= t.lastCommit + CLOCK_SKEW_MS);
			if (!topic.retainAcked && acked.length > 0) {
				const fresh = await readTopicFresh(topic.name);
				const subs = fresh?.subscriptions ?? [];
				const floors = await Promise.all(subs.map((s) => this.#floorOf(s.name)));
				const needs = (t: Table, i: number) => subs[i]!.createdAt - CLOCK_SKEW_MS <= t.lastCommit && floors[i]! <= t.last;
				if (fresh) drop = drop.concat(acked.filter((t) => !subs.some((_, i) => needs(t, i))));
			}
			for (const t of drop) {
				this.ctx.storage.sql.exec(`DROP TABLE IF EXISTS ${tableName(t.first)}`);
				this.#tables = this.#tables.filter((x) => x !== t);
				this.#stats.tablesDropped++;
			}
			if (drop.length > 0) this.#reportStats();
		} finally {
			this.#dropping = false;
		}
	}

	/** The acked floor of a subscription in this segment, from its shard. -1 when the shard does not answer. */
	async #floorOf(sub: string): Promise<number> {
		const id = this.#id!;
		const shard = { topic: id.topic, sub, region: id.region, index: id.index };
		return await shardStub(shard)
			.floorOf(id.epoch)
			.catch(() => -1);
	}

	#reportStats(): void {
		if (this.#statsTimer) return;
		this.#statsTimer = setTimeout(() => {
			this.#statsTimer = undefined;
			const s = this.#stats;
			this.#stats = { commits: 0, messages: 0, bytes: 0, tablesDropped: 0, seals: 0 };
			const id = this.#id!;
			this.ctx.waitUntil(
				statsStub(id.topic)
					.segment({ ...s, shard: `${id.region}/${id.index}` })
					.catch(() => {}),
			);
		}, STATS_REPORT_MS);
	}
}
