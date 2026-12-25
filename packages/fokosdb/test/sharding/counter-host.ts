import { DurableObject } from "cloudflare:workers";
import {
	FokosShardingRuntime,
	KeyCodec,
	routedError,
	type FokosOperations,
	type FokosShardingAction,
	type FokosShardingActions,
	type FokosShardingHooks,
	type FokosShardingRpc,
	type FokosSpan,
	type FokosStorageInterval,
	type FokosStoragePosition,
	fokosTopologyEntrypointFetch,
} from "../../src/sharding/index-server.js";
import { defaultRoutingHashSeedResolver, routingHashOf } from "../../src/sharding/hash-primitives.js";
import type { FokosEnvelope } from "../../src/protocol/sharding/envelope.js";
import type { FokosRouteContext } from "../../src/protocol/sharding/route-context.js";
import type { KeyBytes } from "../../src/protocol/sharding/keys.js";
import { FOKOS_PROTOCOL_LEVEL } from "../../src/protocol/sharding/level.js";

/** The admin Durable Object of a counter shard group. The generic library leaves this name to its host. */
export function counterAdminName(shardGroup: string): string {
	return `counter.topo.${shardGroup}`;
}

/**
 * An example host of `FokosShardingRuntime` that uses no FokosDB module. It imports only the
 * sharding entry, so its tests prove that the runtime operates without FokosDB.
 *
 * Each hash key is one counter in one SQL table. A partition counts its local writes, and it splits
 * when the count gets to the threshold of its policy. The host chooses this split rule, not the runtime.
 */

export type CounterPolicy = {
	/** A partition that holds more than one key splits after this number of local writes. */
	maxRequests: number;
};

export type CounterOps = {
	increment: {
		req: { hashKey: KeyBytes; amount: number };
		res: { key: string; val: number };
	};
	/**
	 * Answers the end of the owned slice of a position in the storage order, so a test can see which
	 * partition owns it and where its slice ends. Admission refuses it when it gets a key, because a position names no item.
	 */
	locate: {
		req: { routingHash: Uint8Array };
		res: FokosStoragePosition | null;
	};
	/**
	 * Answers `call.owns` for each key in the scope of the call. It routes by `hashKey` and reads through
	 * the source while its owner imports. `beforeForwardThrew` tells whether `call.owns` threw in
	 * `beforeForward` of the same request.
	 */
	ownsKeys: {
		req: { hashKey: KeyBytes; keys: KeyBytes[] };
		res: { owns: boolean[]; beforeForwardThrew: boolean };
	};
	/**
	 * Increments many counters with the failure policy `collect`. Admission refuses a part with a key
	 * that starts with `refuse-`, and the local handler throws, before any write, for a part with a key
	 * that starts with `throw-`.
	 */
	incrementMany: {
		req: { items: Array<{ hashKey: KeyBytes; amount: number }> };
		res: { applied: CounterRow[]; failed: CounterFailure[] };
	};
	/**
	 * A walk that writes: deletes the counters of an interval, and answers their keys. With
	 * `afterSplit`, the walk waits before its first visit until this partition completed a split, so the
	 * cutover comes between the plan and the visit.
	 */
	clear: {
		req: { interval: FokosStorageInterval; afterSplit?: boolean };
		res: { cleared: string[] };
	};
};

/** One failed part of `incrementMany`: its target, its keys, and the partition that raised the error. */
export type CounterFailure = { target: string; keys: string[]; message: string; raiser: string | null };

/** What a test reads from one partition. */
export type CounterStats = {
	role: "owner" | "router";
	importState: string | null;
	repartitionState: string | null;
	requestCount: number;
	rows: CounterRow[];
};

type CounterRow = { key: string; val: number };

/** A hash-only host uses no sort key. */
const NO_SORT_KEY = KeyCodec.asKeyBytes(new Uint8Array());

/** The interval of the one span of a walk. The tests cut each interval at a routingHash, never inside one. */
function intervalOf(span: FokosSpan): FokosStorageInterval {
	if (span.kind !== "interval") {
		throw new Error("counter host: the span of a walk is an interval");
	}
	return span.interval;
}

/** Two rows in each migration page, so that a small split takes more than one page. */
const PAGE_ROWS = 2;

export class CounterPartitionDO extends DurableObject<Env> implements FokosShardingRpc {
	readonly fokos: FokosShardingRuntime<CounterPolicy, CounterOps>;
	private requestCount = 0;
	/** The answer of the last `beforeForward` of `ownsKeys`. The tests send one request at a time. */
	private beforeForwardThrew = false;

	constructor(ctx: DurableObjectState, env: Env) {
		super(ctx, env);
		ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS counters (key TEXT PRIMARY KEY, val INTEGER NOT NULL)");
		ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS counter_meta (key TEXT PRIMARY KEY, val INTEGER NOT NULL)");
		this.requestCount = this.readMeta("requestCount");
		this.fokos = new FokosShardingRuntime<CounterPolicy, CounterOps>({
			ctx,
			stub: (_routeCtx, doName) => env.COUNTER_PARTITION_DO.getByName(doName),
			hooks: this.hooks(),
			operations: this.operations(),
			// The constructor reads the test control, so a restart can remove the hook.
			...(this.readMeta("outboxDisabled") === 1 ? {} : { adminOutbox: () => ({ send: (entry) => this.sendToAdmin(entry) }) }),
			...(this.readMeta("topologyCacheEnabled") === 1 ? { topologyCache: () => this.topologyCacheOptions } : {}),
		});
	}

	/**
	 * Sends a topology report to the admin of the shard group. The test control `outboxFailures` makes
	 * the next sends throw.
	 */
	private async sendToAdmin(entry: { eventType: string; id: string; event: unknown }): Promise<void> {
		this.writeMeta("outboxSends", this.readMeta("outboxSends") + 1);
		const failures = this.readMeta("outboxFailures");
		if (failures > 0) {
			this.writeMeta("outboxFailures", failures - 1);
			throw new Error("counter host: the admin outbox send fails");
		}
		const shardGroup = this.fokos.routeContext().topology.shardGroup;
		await this.env.TOPOLOGY_ADMIN_DO.getByName(counterAdminName(shardGroup)).registerRepartition(
			{ protocol: FOKOS_PROTOCOL_LEVEL },
			entry.event,
		);
	}

	/** The topology cache through the entrypoint helper. A short refresh, so a test waits little for a new topology. */
	private readonly topologyCacheOptions = {
		fetch: (path: string, signal: AbortSignal) =>
			fokosTopologyEntrypointFetch(new Request(`http://topology${path}`, { signal }), {
				admin: (shardGroup) => this.env.TOPOLOGY_ADMIN_DO.getByName(counterAdminName(shardGroup)),
				maxAgeS: 0,
				staleWhileRevalidateS: 0,
			}),
		waitUntil: (promise: Promise<unknown>) => this.ctx.waitUntil(promise),
		refreshMs: 50,
	};

	async increment(
		ctx: FokosRouteContext<CounterPolicy>,
		req: CounterOps["increment"]["req"],
	): Promise<FokosEnvelope<CounterOps["increment"]["res"]>> {
		return await this.fokos.dispatch("increment", ctx, req);
	}

	async locate(
		ctx: FokosRouteContext<CounterPolicy>,
		req: CounterOps["locate"]["req"],
	): Promise<FokosEnvelope<CounterOps["locate"]["res"]>> {
		return await this.fokos.dispatch("locate", ctx, req);
	}

	async ownsKeys(
		ctx: FokosRouteContext<CounterPolicy>,
		req: CounterOps["ownsKeys"]["req"],
	): Promise<FokosEnvelope<CounterOps["ownsKeys"]["res"]>> {
		return await this.fokos.dispatch("ownsKeys", ctx, req);
	}

	async incrementMany(
		ctx: FokosRouteContext<CounterPolicy>,
		req: CounterOps["incrementMany"]["req"],
	): Promise<FokosEnvelope<CounterOps["incrementMany"]["res"]>> {
		return await this.fokos.dispatch("incrementMany", ctx, req);
	}

	async clear(ctx: FokosRouteContext<CounterPolicy>, req: CounterOps["clear"]["req"]): Promise<FokosEnvelope<CounterOps["clear"]["res"]>> {
		return await this.fokos.dispatch("clear", ctx, req);
	}

	// ── The runtime RPCs ──────────────────────────────────────────────────────
	// The runtime calls `fokosRpc` on the other partitions of this class.

	async fokosRpc<A extends FokosShardingAction>(action: A, req: FokosShardingActions[A]["req"]): Promise<FokosShardingActions[A]["res"]> {
		return await this.fokos.fokosRpc(action, req);
	}

	async alarm(info: AlarmInvocationInfo): Promise<void> {
		return await this.fokos.alarm(info);
	}

	// ── Test controls ─────────────────────────────────────────────────────────

	/** Evicts this instance, as a crash does. The storage stays, and an interrupted alarm runs again. */
	async debugAbort(): Promise<void> {
		this.ctx.abort("test kill");
	}

	/**
	 * `disabled` and `topologyCache` take effect at the next start of the instance. `failures` is the
	 * number of the next outbox sends that throw.
	 */
	async debugSetOutbox(opts: { disabled?: boolean; failures?: number; topologyCache?: boolean }): Promise<void> {
		if (opts.topologyCache !== undefined) {
			this.writeMeta("topologyCacheEnabled", opts.topologyCache ? 1 : 0);
		}
		if (opts.disabled !== undefined) {
			this.writeMeta("outboxDisabled", opts.disabled ? 1 : 0);
		}
		if (opts.failures !== undefined) {
			this.writeMeta("outboxFailures", opts.failures);
		}
	}

	/** The rows of the admin outbox, and the number of sends that the hook received. */
	async debugOutbox(): Promise<{ rows: Array<{ id: string; attempt: number; event: string }>; sends: number }> {
		return {
			rows: this.ctx.storage.sql
				.exec<{ id: string; attempt: number; event: string }>("SELECT id, attempt, json(event) AS event FROM fokos_admin_outbox")
				.toArray(),
			sends: this.readMeta("outboxSends"),
		};
	}

	async getCounterStats(): Promise<CounterStats> {
		const lifecycle = this.fokos.initialized() ? this.fokos.lifecycle() : null;
		return {
			role: lifecycle?.role ?? "owner",
			importState: lifecycle?.import?.state ?? null,
			repartitionState: lifecycle?.activeRepartition?.state ?? null,
			requestCount: this.requestCount,
			rows: this.ctx.storage.sql.exec<CounterRow>("SELECT key, val FROM counters").toArray(),
		};
	}

	// ── Storage helpers ───────────────────────────────────────────────────────

	private readMeta(key: string): number {
		return this.ctx.storage.sql.exec<{ val: number }>("SELECT val FROM counter_meta WHERE key = ?", key).toArray()[0]?.val ?? 0;
	}

	private writeMeta(key: string, val: number): void {
		this.ctx.storage.sql.exec("INSERT OR REPLACE INTO counter_meta (key, val) VALUES (?, ?)", key, val);
	}

	/** True when this partition is a router and all its children have their rows. */
	private completedSplit(): boolean {
		const { role, activeRepartition } = this.fokos.lifecycle();
		return role === "router" && !activeRepartition;
	}

	private routingHashOf(key: string): Uint8Array {
		return routingHashOf(KeyCodec.encode(key), this.fokos.routeContext().topology.shardGroup, defaultRoutingHashSeedResolver);
	}

	private keyCount(): number {
		return this.ctx.storage.sql.exec<{ n: number }>("SELECT COUNT(*) AS n FROM counters").one().n;
	}

	// ── Runtime wiring ────────────────────────────────────────────────────────

	private operations(): FokosOperations<CounterOps> {
		const sql = this.ctx.storage.sql;
		return {
			increment: {
				footprint: (req) => [{ kind: "item", key: { hashKey: req.hashKey, sortKey: NO_SORT_KEY } }],
				execution: { kind: "one_owner" },
				whileMigrating: "throw",
				local: (req, call) => {
					const key = KeyCodec.decode(req.hashKey) as string;
					const current = sql.exec<{ val: number }>("SELECT val FROM counters WHERE key = ?", key).toArray()[0]?.val ?? 0;
					const val = current + req.amount;
					sql.exec("INSERT OR REPLACE INTO counters (key, val) VALUES (?, ?)", key, val);
					this.requestCount += 1;
					this.writeMeta("requestCount", this.requestCount);
					call.signal({ evaluateSplit: true });
					return { key, val };
				},
			},
			locate: {
				footprint: (req) => [{ kind: "position", position: { routingHash: req.routingHash } }],
				execution: { kind: "one_owner" },
				whileMigrating: "throw",
				admissionTag: "locate",
				local: (req, call) => call.ownedSliceEnd({ routingHash: req.routingHash }),
			},
			ownsKeys: {
				footprint: (req) => [{ kind: "item", key: { hashKey: req.hashKey, sortKey: NO_SORT_KEY } }],
				execution: { kind: "one_owner" },
				whileMigrating: "read_source",
				readOnly: true,
				beforeForward: (req, call) => {
					try {
						call.owns({ hashKey: req.hashKey, sortKey: NO_SORT_KEY });
						this.beforeForwardThrew = false;
					} catch {
						this.beforeForwardThrew = true;
					}
				},
				local: (req, call) => ({
					owns: req.keys.map((hashKey) => call.owns({ hashKey, sortKey: NO_SORT_KEY })),
					beforeForwardThrew: this.beforeForwardThrew,
				}),
			},
			incrementMany: {
				footprint: (req) => req.items.map((item) => ({ kind: "item", key: { hashKey: item.hashKey, sortKey: NO_SORT_KEY } })),
				execution: {
					kind: "fan_out",
					failurePolicy: "collect",
					split: (req, _spans, footprintIndexes) => ({ items: footprintIndexes.map((i) => req.items[i]) }),
					merge: (parts) => {
						const out: CounterOps["incrementMany"]["res"] = { applied: [], failed: [] };
						for (const part of parts) {
							if ("result" in part) {
								out.applied.push(...part.result.applied);
								out.failed.push(...part.result.failed);
								continue;
							}
							out.failed.push({
								target: part.target === "local" ? "local" : part.target.doName,
								keys: part.request.items.map((item) => KeyCodec.decode(item.hashKey) as string),
								message: String((part.error as Error | undefined)?.message),
								raiser: routedError(part.error)?.routing.servedBy[0]?.ref.doName ?? null,
							});
						}
						return out;
					},
				},
				whileMigrating: "throw",
				admissionTag: "increment_many",
				local: (req) => {
					const keys = req.items.map((item) => KeyCodec.decode(item.hashKey) as string);
					if (keys.some((key) => key.startsWith("throw-"))) {
						throw new Error("counter host: the local handler throws");
					}
					const applied = req.items.map((item, i) => {
						const val = (sql.exec<{ val: number }>("SELECT val FROM counters WHERE key = ?", keys[i]).toArray()[0]?.val ?? 0) + item.amount;
						sql.exec("INSERT OR REPLACE INTO counters (key, val) VALUES (?, ?)", keys[i], val);
						return { key: keys[i], val };
					});
					return { applied, failed: [] };
				},
			},
			clear: {
				footprint: (req) => [{ kind: "interval", interval: req.interval }],
				execution: {
					kind: "walk",
					order: () => "asc",
					split: (req, spans) => ({ ...req, interval: intervalOf(spans[0]) }),
					walk: async ({ request, visits, local, forward }) => {
						while (request.afterSplit && !this.completedSplit()) {
							await scheduler.wait(10);
						}
						const cleared: string[] = [];
						for (const visit of visits) {
							const part = { interval: intervalOf(visit.spans[0]) };
							cleared.push(...(visit.target === "local" ? await local(part) : await forward(visit, part)).cleared);
						}
						return { cleared };
					},
				},
				whileMigrating: "throw",
				local: (req) => {
					const { start, end } = req.interval;
					const keys = sql
						.exec<CounterRow>("SELECT key, val FROM counters ORDER BY key")
						.toArray()
						.map((row) => row.key)
						.filter((key) => {
							const at = this.routingHashOf(key).toHex();
							return at >= start.routingHash.toHex() && (end === null || at < end.routingHash.toHex());
						});
					for (const key of keys) {
						sql.exec("DELETE FROM counters WHERE key = ?", key);
					}
					return { cleared: keys };
				},
			},
		};
	}

	private hooks(): FokosShardingHooks<CounterPolicy> {
		const sql = this.ctx.storage.sql;
		return {
			// A hash split cannot divide one key, so a partition with one hot key does not split.
			evaluateSplit: ({ policy }) => (this.requestCount >= policy.maxRequests && this.keyCount() > 1 ? {} : false),
			migration: {
				buildPage: (cursor, _slice, belongsToTarget) => {
					const rows = sql
						.exec<CounterRow>(
							"SELECT key, val FROM counters WHERE key > ? ORDER BY key LIMIT ?",
							(cursor as string | null) ?? "",
							PAGE_ROWS + 1,
						)
						.toArray();
					const page = rows.slice(0, PAGE_ROWS);
					return {
						page: page.filter((r) => belongsToTarget({ hashKey: KeyCodec.encode(r.key), sortKey: NO_SORT_KEY })),
						nextCursor: rows.length > PAGE_ROWS ? page[PAGE_ROWS - 1].key : null,
					};
				},
				applyPage: (page) => {
					for (const r of page as CounterRow[]) {
						sql.exec("INSERT OR REPLACE INTO counters (key, val) VALUES (?, ?)", r.key, r.val);
					}
				},
				validatePage: (_cursor, page) => {
					if (!Array.isArray(page)) {
						throw new Error("counter migration page must be an array");
					}
				},
			},
			admit: ({ admissionTag, spans }) => {
				if (admissionTag === "locate" && spans.some((span) => span.kind !== "position")) {
					return { reject: new Error("counter host: admission got a key for a position") };
				}
				return admissionTag === "increment_many" &&
					spans.some((span) => span.kind === "item" && (KeyCodec.decode(span.key.hashKey) as string).startsWith("refuse-"))
					? { reject: new Error("counter host: admission refuses the part") }
					: "allow";
			},
			// Every child has acknowledged its import, so the rows of this router are old copies.
			cleanupSourceStep: () => {
				sql.exec("DELETE FROM counters");
				return true;
			},
		};
	}
}
