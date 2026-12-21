/**
 * `DelayBucketDO`: delayed messages of one topic, region, due minute, and index. The minute sets the alarm,
 * not the capacity: the buckets of one minute are an elastic group (`elastic.ts`), so callers spread a busy
 * minute over more buckets.
 *
 * It group-commits one row for each due second, and its alarm sends the due rows to the log. When it is
 * empty, it deletes itself. A later write creates it again, and its alarm fires at once.
 */
import { DurableObject } from "cloudflare:workers";
import { WorkBudget, type WorkResult } from "durable-utils/rate-limit";
import { readTopic } from "./catalog.js";
import { DELAY_BUCKET_RPS } from "./elastic.js";
import { appendToLog } from "./ingress.js";
import { MAX_BLOCK_BYTES } from "./segment.js";
import type { Message } from "./types.js";

type BucketId = { topic: string; region: string };
type Pending = { msgs: Message[]; resolve: () => void };

const MAX_IN_FLIGHT = 20;
const FIRE_BUDGET_MS = 5_000;

export class DelayBucketDO extends DurableObject<Env> {
	#id?: BucketId;
	#pending: Pending[] = [];
	#pendingBytes = 0;
	#committing = false;
	#budget = new WorkBudget({ maxUnitsPerSecond: DELAY_BUCKET_RPS });

	constructor(ctx: DurableObjectState, env: Env) {
		super(ctx, env);
		ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS due (rowid INTEGER PRIMARY KEY, due_s INTEGER, body TEXT)");
		ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT)");
		const row = ctx.storage.sql.exec<{ v: string }>("SELECT v FROM meta WHERE k = 'id'").toArray()[0];
		if (row) this.#id = JSON.parse(row.v);
	}

	async add(id: BucketId, msgs: Message[]): Promise<WorkResult<void>> {
		return await this.#budget.run(async (work) => {
			const bytes = msgs.reduce((s, m) => s + m.data.length + 64, 0);
			if (this.#pendingBytes + bytes > MAX_BLOCK_BYTES) work.reject("a full block waits for the next commit");
			if (!this.#id) {
				this.#id = id;
				this.ctx.storage.sql.exec("INSERT OR REPLACE INTO meta (k, v) VALUES ('id', ?)", JSON.stringify(id));
			}
			await new Promise<void>((resolve) => {
				this.#pending.push({ msgs, resolve });
				this.#pendingBytes += bytes;
				if (!this.#committing) void this.#commitLoop();
			});
		});
	}

	async #commitLoop(): Promise<void> {
		this.#committing = true;
		try {
			while (this.#pending.length > 0) {
				const batch = this.#pending;
				this.#pending = [];
				this.#pendingBytes = 0;
				const bySecond = new Map<number, Message[]>();
				for (const m of batch.flatMap((p) => p.msgs)) {
					// The row fires at the end of the due second, so no message arrives before its due time.
					const s = Math.ceil(m.dueTime! / 1_000);
					bySecond.set(s, [...(bySecond.get(s) ?? []), m]);
				}
				for (const [s, msgs] of bySecond) this.ctx.storage.sql.exec("INSERT INTO due (due_s, body) VALUES (?, ?)", s, JSON.stringify(msgs));
				const first = Math.min(...bySecond.keys()) * 1_000;
				const alarm = await this.ctx.storage.getAlarm();
				if (alarm === null || first < alarm) await this.ctx.storage.setAlarm(first);
				await this.ctx.storage.sync();
				for (const p of batch) p.resolve();
			}
		} finally {
			this.#committing = false;
		}
	}

	/** Sends the due rows to the log, with at most 20 appends in flight, and sets the next alarm. */
	async alarm(): Promise<void> {
		const id = this.#id;
		if (!id) return;
		const topic = (await readTopic(id.topic))?.topic;
		if (!topic) return;
		const nowS = Math.floor(Date.now() / 1_000);
		const rows = this.ctx.storage.sql
			.exec<{ rowid: number; body: string }>("SELECT rowid, body FROM due WHERE due_s <= ? ORDER BY due_s", nowS)
			.toArray();
		let failed = false;
		for (let i = 0; i < rows.length; i += MAX_IN_FLIGHT) {
			await Promise.all(
				rows.slice(i, i + MAX_IN_FLIGHT).map(async (row) => {
					try {
						await appendToLog(id.region, topic, JSON.parse(row.body) as Message[], Date.now() + FIRE_BUDGET_MS);
						this.ctx.storage.sql.exec("DELETE FROM due WHERE rowid = ?", row.rowid);
					} catch {
						// The log is overloaded or unavailable: back off, so live publishes keep their latency.
						failed = true;
					}
				}),
			);
		}
		const next = this.ctx.storage.sql.exec<{ s: number | null }>("SELECT min(due_s) AS s FROM due").one().s;
		if (failed) await this.ctx.storage.setAlarm(Date.now() + 1_000);
		else if (next !== null) await this.ctx.storage.setAlarm(next * 1_000);
		else if (!this.#committing && this.#pending.length === 0) await this.ctx.storage.deleteAll();
	}
}
