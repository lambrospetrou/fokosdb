/**
 * The Durable Object classes of the write batching benchmark.
 *
 * `BenchRawWriteDO` is a plain SQLite Durable Object with no FokosDB code. It is the floor of the cost of
 * one write.
 *
 * `GroupCommitPartitionDO` is a FokosDB partition with extra RPC methods that hold each write in a group,
 * and then apply the writes of the group together. It is a prototype of server-side batching for the
 * benchmark only. `GroupConfig` selects when a group flushes and how it applies its writes.
 */
import { DurableObject } from "cloudflare:workers";
import { FokosDBPartitionDO } from "../../src/server/do-partition.js";
import type { FokosCustomOperations } from "../../src/shared/custom-operation-types.js";
import type { FokosDBRouteContext } from "../../src/protocol/fokosdb/policy.js";
import type { BatchWriteRpcItem, GetItemRpcRequest, PutItemRpcRequest, UpdateItemRpcRequest } from "../../src/protocol/fokosdb/items.js";
import type { UpdateItemOptions } from "../../src/shared/types.js";

export type BenchOps = {
	/** Applies each update in the order of the request. A failed update gives its error code. */
	benchUpdates: { req: { ops: UpdateItemOptions[] }; res: { results: Array<{ version: number } | { error: string }> } };
	/** Puts each item in the order of the request. */
	benchPuts: { req: { ops: Array<{ hashKey: string; sortKey: string; data: unknown }> }; res: { versions: number[] } };
};

export function benchCustomOperations(): FokosCustomOperations<BenchOps> {
	return {
		benchUpdates: {
			readOnly: false,
			handle: (req, opCtx) => ({
				results: req.ops.map((op) => {
					try {
						return { version: opCtx.local.updateItem(op).version };
					} catch (e) {
						return { error: String((e as { code?: string }).code ?? e) };
					}
				}),
			}),
		},
		benchPuts: {
			readOnly: false,
			handle: (req, opCtx) => ({
				versions: req.ops.map((op) => opCtx.local.putItem({ hashKey: op.hashKey, sortKey: op.sortKey, data: op.data as string }).version),
			}),
		},
	};
}

/**
 * When a group flushes its held writes.
 *
 * - `timeout`: a timer of `windowMs` (0: the next turn of the event loop) starts at the first held write.
 * - `microtask`: the flush runs after the microtasks of the current turn.
 * - `sync`: no timer. The first write of an idle group flushes at once. While a flush runs, and until
 *   `storage.sync()` confirms its writes, new writes wait. Then they flush together.
 */
export type GroupTrigger = "timeout" | "microtask" | "sync";

/** The flush of a group. `batch`: one operation for all the held writes. `per_item`: one operation for each held write, all started in one turn. */
export type GroupApply = "batch" | "per_item";

export type GroupConfig = { trigger: GroupTrigger; apply: GroupApply; windowMs?: number; maxBatch?: number };

export type GroupStats = { flushes: number; items: number; maxBatch: number };

type Held<Req, Res> = { req: Req; resolve: (res: Res) => void; reject: (e: unknown) => void };

/** Holds requests, and gives them to `flush` in groups, as `config` tells. */
class ServerGroup<Req, Res> {
	#held: Held<Req, Res>[] = [];
	#scheduled = false;
	#running = false;
	readonly stats: GroupStats = { flushes: 0, items: 0, maxBatch: 0 };

	constructor(
		private readonly config: GroupConfig,
		private readonly flush: (reqs: Req[]) => Promise<Array<PromiseSettledResult<Res>>>,
		private readonly sync: () => Promise<void>,
	) {}

	add(req: Req): Promise<Res> {
		return new Promise<Res>((resolve, reject) => {
			this.#held.push({ req, resolve, reject });
			const { trigger, windowMs = 0, maxBatch = 256 } = this.config;
			if (trigger === "sync") {
				if (!this.#running) {
					this.#running = true;
					void this.#loop();
				}
				return;
			}
			if (this.#held.length >= maxBatch) {
				void this.#run();
			} else if (!this.#scheduled) {
				this.#scheduled = true;
				const go = () => {
					this.#scheduled = false;
					void this.#run();
				};
				if (trigger === "microtask") {
					queueMicrotask(go);
				} else {
					setTimeout(go, windowMs);
				}
			}
		});
	}

	async #loop(): Promise<void> {
		try {
			while (this.#held.length > 0) {
				await this.#run();
				await this.sync();
			}
		} finally {
			this.#running = false;
		}
	}

	async #run(): Promise<void> {
		const held = this.#held.splice(0, this.config.maxBatch ?? 256);
		if (held.length === 0) {
			return;
		}
		this.stats.flushes++;
		this.stats.items += held.length;
		this.stats.maxBatch = Math.max(this.stats.maxBatch, held.length);
		try {
			const results = await this.flush(held.map((h) => h.req));
			held.forEach((h, i) => {
				const r = results[i];
				if (r.status === "fulfilled") {
					h.resolve(r.value);
				} else {
					h.reject(r.reason);
				}
			});
		} catch (e) {
			for (const h of held) {
				h.reject(e);
			}
		}
	}
}

const fulfilled = <T>(value: T): PromiseSettledResult<T> => ({ status: "fulfilled", value });

/** The groups of one Durable Object, one for each kind of write and each config. */
class Groups {
	#groups = new Map<string, ServerGroup<unknown, unknown>>();

	constructor(private readonly sync: () => Promise<void>) {}

	of<Req, Res>(
		kind: string,
		config: GroupConfig,
		flush: (reqs: Req[]) => Promise<Array<PromiseSettledResult<Res>>>,
	): ServerGroup<Req, Res> {
		const key = `${kind}:${JSON.stringify(config)}`;
		let group = this.#groups.get(key);
		if (group === undefined) {
			group = new ServerGroup<Req, Res>(config, flush, this.sync) as ServerGroup<unknown, unknown>;
			this.#groups.set(key, group);
		}
		return group as ServerGroup<Req, Res>;
	}

	/** The sum of the stats of each group. It resets them. */
	take(): GroupStats {
		const sum: GroupStats = { flushes: 0, items: 0, maxBatch: 0 };
		for (const group of this.#groups.values()) {
			sum.flushes += group.stats.flushes;
			sum.items += group.stats.items;
			sum.maxBatch = Math.max(sum.maxBatch, group.stats.maxBatch);
			Object.assign(group.stats, { flushes: 0, items: 0, maxBatch: 0 });
		}
		return sum;
	}
}

export class BenchRawWriteDO extends DurableObject {
	#groups = new Groups(async () => await this.ctx.storage.sync());

	constructor(ctx: DurableObjectState, env: unknown) {
		super(ctx, env as never);
		ctx.storage.sql.exec(`CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT NOT NULL, version INTEGER NOT NULL)`);
	}

	#put(k: string, v: string): number {
		const row = this.ctx.storage.sql
			.exec<{ version: number }>(
				`INSERT INTO kv (k, v, version) VALUES (?, ?, 1)
				 ON CONFLICT (k) DO UPDATE SET v = excluded.v, version = version + 1 RETURNING version`,
				k,
				v,
			)
			.one();
		return row.version;
	}

	#inc(k: string): number {
		const row = this.ctx.storage.sql
			.exec<{ version: number }>(
				`INSERT INTO kv (k, v, version) VALUES (?, json_object('n', 1), 1)
				 ON CONFLICT (k) DO UPDATE SET v = json_set(v, '$.n', coalesce(json_extract(v, '$.n'), 0) + 1), version = version + 1
				 RETURNING version`,
				k,
			)
			.one();
		return row.version;
	}

	get(k: string): string | undefined {
		return this.ctx.storage.sql.exec<{ v: string }>(`SELECT v FROM kv WHERE k = ?`, k).toArray()[0]?.v;
	}

	/** An RPC that writes nothing: the floor of the cost of one call. */
	noop(k: string, v: string): number {
		return k.length + v.length;
	}

	put(k: string, v: string): number {
		return this.#put(k, v);
	}

	inc(k: string): number {
		return this.#inc(k);
	}

	putMany(items: Array<{ k: string; v: string }>): number[] {
		return this.ctx.storage.transactionSync(() => items.map(({ k, v }) => this.#put(k, v)));
	}

	incMany(keys: string[]): number[] {
		return this.ctx.storage.transactionSync(() => keys.map((k) => this.#inc(k)));
	}

	async putGrouped(k: string, v: string, config: GroupConfig): Promise<number> {
		const group = this.#groups.of<{ k: string; v: string }, number>("put", config, async (reqs) =>
			config.apply === "batch"
				? this.putMany(reqs).map(fulfilled)
				: reqs.map(({ k, v }) => fulfilled(this.ctx.storage.transactionSync(() => this.#put(k, v)))),
		);
		return await group.add({ k, v });
	}

	groupStats(): GroupStats {
		return this.#groups.take();
	}
}

/** A grouped update: the request of the partition RPC, and the same update as options of the local API. */
export type GroupedUpdate = { rpc: UpdateItemRpcRequest; opts: UpdateItemOptions };

/** A FokosDB partition with server-side group commit, for the benchmark. */
export class GroupCommitPartitionDO extends FokosDBPartitionDO {
	#groups = new Groups(async () => await this.ctx.storage.sync());
	#tick: { promise: Promise<void>; waiters: number } | undefined;
	#tickStats: GroupStats = { flushes: 0, items: 0, maxBatch: 0 };

	/**
	 * The next turn of the event loop that writes may start in. A write that arrives while a turn is
	 * pending waits for the same turn, unless `max` writes wait for it already. Then the writes of one turn
	 * resume in the order they arrived, in one macrotask, so their local writes share one implicit
	 * transaction.
	 */
	#writeTurn(max: number): Promise<void> {
		let tick = this.#tick;
		if (tick === undefined || tick.waiters >= max) {
			const next = { promise: new Promise<void>((resolve) => setTimeout(resolve, 0)), waiters: 0 };
			void next.promise.then(() => {
				if (this.#tick === next) {
					this.#tick = undefined;
				}
				this.#tickStats.flushes++;
				this.#tickStats.items += next.waiters;
				this.#tickStats.maxBatch = Math.max(this.#tickStats.maxBatch, next.waiters);
			});
			this.#tick = tick = next;
		}
		tick.waiters++;
		return tick.promise;
	}

	/** A put that waits for the write turn, and then runs as `apiPutItem`. */
	async apiPutItemTurn(ctx: FokosDBRouteContext, req: PutItemRpcRequest, max: number) {
		await this.#writeTurn(max);
		return await this.apiPutItem(ctx, req);
	}

	async apiUpdateItemTurn(ctx: FokosDBRouteContext, req: UpdateItemRpcRequest, max: number) {
		await this.#writeTurn(max);
		return await this.apiUpdateItem(ctx, req);
	}

	/**
	 * Starts every write in one macrotask, so that all of them wait for the same write turn, and gives the
	 * result or the error of each write. An error is a plain object, so that it crosses the RPC boundary
	 * with its code and attributes.
	 */
	async turnMany(
		ctx: FokosDBRouteContext,
		writes: Array<{ op: "put"; req: PutItemRpcRequest } | { op: "update"; req: UpdateItemRpcRequest }>,
		max: number,
	): Promise<Array<{ ok: object } | { err: { code: unknown; attributes: unknown; _tag: unknown } }>> {
		const calls = writes.map((w) => (w.op === "put" ? this.apiPutItemTurn(ctx, w.req, max) : this.apiUpdateItemTurn(ctx, w.req, max)));
		return (await Promise.allSettled(calls)).map((r) => {
			if (r.status === "fulfilled") {
				return { ok: r.value.value };
			}
			const e = r.reason as { code?: unknown; attributes?: unknown; _tag?: unknown };
			return { err: { code: e.code, attributes: e.attributes, _tag: e._tag } };
		});
	}

	/** A read that runs after the writes that arrived before it, as `apiGetItem` runs without a write turn. */
	async apiGetItemAfterWrites(ctx: FokosDBRouteContext, req: GetItemRpcRequest) {
		if (this.#tick !== undefined) {
			await this.#tick.promise;
		}
		return await this.apiGetItem(ctx, req);
	}

	protected fokosCustomOperations() {
		return benchCustomOperations();
	}

	/** An RPC with the payload of `apiPutItem` that does nothing: the floor of the cost of one call. */
	async apiNoop(_ctx: FokosDBRouteContext, req: PutItemRpcRequest): Promise<number> {
		return await Promise.resolve(req.hashKey.byteLength);
	}

	async apiPutItemGrouped(ctx: FokosDBRouteContext, req: PutItemRpcRequest, config: GroupConfig): Promise<number> {
		const group = this.#groups.of<{ ctx: FokosDBRouteContext; req: PutItemRpcRequest }, number>("put", config, async (held) => {
			if (config.apply === "per_item") {
				// Each write takes its own dispatch with its own route context. Each local handler writes
				// before its first await, so all the writes of the group are in the same turn.
				return await Promise.allSettled(
					held.map(async (h) => {
						const { value } = await this.apiPutItem(h.ctx, h.req);
						if (value.outcome !== "ok") {
							throw new Error("put rejected");
						}
						return value.version;
					}),
				);
			}
			const items: BatchWriteRpcItem[] = held.map(({ req }, opIndex) => ({
				opIndex,
				operation: "put",
				hashKey: req.hashKey,
				sortKey: req.sortKey,
				data: req.data,
				kind: req.kind,
			}));
			const { value } = await this.apiBatchWriteItems(held[0].ctx, { items });
			const out: Array<PromiseSettledResult<number>> = held.map(() => ({ status: "rejected", reason: new Error("no answer") }));
			for (const { opIndex, version } of value.appliedPuts) {
				out[opIndex] = fulfilled(version);
			}
			for (const failure of value.failed) {
				for (const opIndex of failure.opIndexes) {
					out[opIndex] = { status: "rejected", reason: new Error(failure.code) };
				}
			}
			return out;
		});
		return await group.add({ ctx, req });
	}

	async apiUpdateItemGrouped(ctx: FokosDBRouteContext, update: GroupedUpdate, config: GroupConfig): Promise<number> {
		const group = this.#groups.of<{ ctx: FokosDBRouteContext; update: GroupedUpdate }, number>("update", config, async (held) => {
			if (config.apply === "per_item") {
				return await Promise.allSettled(
					held.map(async (h) => {
						const { value } = await this.apiUpdateItem(h.ctx, h.update.rpc);
						if (value.outcome !== "ok") {
							throw new Error("update rejected");
						}
						return value.version;
					}),
				);
			}
			const first = held[0].update.rpc;
			const { value } = await this.apiCustom(held[0].ctx, {
				name: "benchUpdates",
				route: { kind: "key", hashKey: first.hashKey, sortKey: first.sortKey },
				req: { ops: held.map((h) => h.update.opts) },
			});
			return (value as { value: BenchOps["benchUpdates"]["res"] }).value.results.map(
				(r): PromiseSettledResult<number> => ("error" in r ? { status: "rejected", reason: new Error(r.error) } : fulfilled(r.version)),
			);
		});
		return await group.add({ ctx, update });
	}

	groupStats(): GroupStats {
		const sum = this.#groups.take();
		const t = this.#tickStats;
		this.#tickStats = { flushes: 0, items: 0, maxBatch: 0 };
		return { flushes: sum.flushes + t.flushes, items: sum.items + t.items, maxBatch: Math.max(sum.maxBatch, t.maxBatch) };
	}
}
