/**
 * The entry of the `fokos-batching-bench` Worker (`wrangler.bench.jsonc`). It serves the http-api
 * example unchanged, and adds:
 *
 * - `TurnPartitionDO`: a `PlainPartitionDO` whose single-item writes wait for a shared write turn before
 *   they dispatch. The writes that arrive before the turn starts resume in one macrotask, so their
 *   local writes share one implicit transaction. A read waits for a pending turn, so that it runs after
 *   the writes that arrived before it.
 * - `POST /api/bench/run`: closed-loop writers inside one invocation, against `PLAIN_PARTITION_DO` (no turn)
 *   or `TURN_PARTITION_DO`.
 * - `PlainPartitionDO`: the partition class without the turn. Both classes have `benchProbe`.
 * - `POST /api/bench/seed`, `/stats`, `/probe`, and `/configure`, which turns the write turn of one
 *   `TurnPartitionDO` on or off.
 * - `POST /api/bench/errors`: writes that succeed and writes that fail, sent at the same time through the
 *   client, with the result of each write and the state that the writes leave.
 *
 * - `BenchDriverDO`: runs the writers of `/api/bench/run` when the request names a `region`. The driver and
 *   the partition get the same location hint, so that the writers run near the partition.
 *
 * It is a benchmark prototype. It is not part of the example.
 */
import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";
import { FokosDB } from "fokosdb/client";
import example, { AppPartitionDO } from "../src/index.js";

export * from "../src/index.js";

/** The most writes that one turn holds. A write after them waits for the next turn. */
const MAX_TURN_WRITES = 64;

type GroupStats = { turns: number; writes: number; maxTurn: number };

/** A random ID of this isolate, so that a report tells which invocations shared an isolate. Workers refuse random values in global scope. */
let isolate: string | undefined;
const isolateId = () => (isolate ??= crypto.randomUUID().slice(0, 8));

/** The printable characters of an encoded key, for a report. */
const keyText = (key: Uint8Array | null | undefined) => (key ? new TextDecoder().decode(key).replace(/[^\x20-\x7e]/g, "") : "");

const avg = (xs: number[]) => xs.reduce((a, b) => a + b, 0) / xs.length;

/** The partition class of the benchmark without the write turn. It adds `benchProbe` only. */
export class PlainPartitionDO extends AppPartitionDO {
	/**
	 * The colo of this Durable Object, and the ms of `setTimeout(0)` when idle and after a write, and of
	 * `storage.sync()` after a write. It writes to its own table, not to a FokosDB table.
	 */
	async benchProbe(n: number) {
		const sql = this.ctx.storage.sql;
		sql.exec(`CREATE TABLE IF NOT EXISTS bench_probe (k INTEGER PRIMARY KEY, v INTEGER)`);
		const timeout0 = () => new Promise<void>((resolve) => setTimeout(resolve, 0));
		const idle: number[] = [];
		const afterWrite: number[] = [];
		const sync: number[] = [];
		for (let i = 0; i < n; i++) {
			let t = Date.now();
			await timeout0();
			idle.push(Date.now() - t);
			sql.exec(`INSERT OR REPLACE INTO bench_probe VALUES (1, ?)`, i);
			t = Date.now();
			await timeout0();
			afterWrite.push(Date.now() - t);
			sql.exec(`INSERT OR REPLACE INTO bench_probe VALUES (2, ?)`, i);
			t = Date.now();
			await this.ctx.storage.sync();
			sync.push(Date.now() - t);
		}
		return {
			colo: await coloOf(),
			timeout0IdleMs: avg(idle),
			timeout0AfterWriteMs: avg(afterWrite),
			syncAfterWriteMs: avg(sync),
			syncMaxMs: Math.max(...sync),
		};
	}
}

export class TurnPartitionDO extends PlainPartitionDO {
	/** Does nothing: a caller times it to get its round trip to this Durable Object. */
	benchNoop() {
		return 0;
	}

	#turn: { promise: Promise<void>; waiters: number } | undefined;
	#stats: GroupStats = { turns: 0, writes: 0, maxTurn: 0 };
	#config = { enabled: true, maxTurnWrites: MAX_TURN_WRITES, windowMs: 0 };
	/** The keys of the writes in the order they arrived, and in the order they ran, since the last `benchStats`. */
	#order: { arrived: string[]; ran: string[] } = { arrived: [], ran: [] };

	/**
	 * Turns the write turn on or off, so that one Durable Object can run both arms of the benchmark.
	 * `windowMs` keeps a turn open for longer, so that writes that arrive in separate RPCs share it.
	 */
	benchConfigure(config: { enabled: boolean; maxTurnWrites?: number; windowMs?: number }) {
		this.#config = { enabled: config.enabled, maxTurnWrites: config.maxTurnWrites ?? MAX_TURN_WRITES, windowMs: config.windowMs ?? 0 };
		return this.#config;
	}

	#writeTurn(): Promise<void> | undefined {
		if (!this.#config.enabled) {
			return undefined;
		}
		let turn = this.#turn;
		if (turn === undefined || turn.waiters >= this.#config.maxTurnWrites) {
			const next = { promise: new Promise<void>((resolve) => setTimeout(resolve, this.#config.windowMs)), waiters: 0 };
			void next.promise.then(() => {
				if (this.#turn === next) {
					this.#turn = undefined;
				}
				this.#stats.turns++;
				this.#stats.writes += next.waiters;
				this.#stats.maxTurn = Math.max(this.#stats.maxTurn, next.waiters);
			});
			this.#turn = turn = next;
		}
		turn.waiters++;
		return turn.promise;
	}

	override async apiPutItem(...args: Parameters<AppPartitionDO["apiPutItem"]>) {
		const data = args[1].data;
		const key = `${keyText(args[1].hashKey)} ${typeof data === "string" ? data : ""}`;
		this.#order.arrived.push(key);
		const turn = this.#writeTurn();
		if (turn !== undefined) {
			await turn;
		}
		this.#order.ran.push(key);
		return await super.apiPutItem(...args);
	}

	override async apiUpdateItem(...args: Parameters<AppPartitionDO["apiUpdateItem"]>) {
		const key = keyText(args[1].hashKey);
		this.#order.arrived.push(key);
		const turn = this.#writeTurn();
		if (turn !== undefined) {
			await turn;
		}
		this.#order.ran.push(key);
		return await super.apiUpdateItem(...args);
	}

	override async apiGetItem(...args: Parameters<AppPartitionDO["apiGetItem"]>) {
		if (this.#turn !== undefined) {
			await this.#turn.promise;
		}
		return await super.apiGetItem(...args);
	}

	/** The stats of the turns since the last call. */
	benchStats() {
		const stats = { ...this.#stats, order: this.#order };
		this.#stats = { turns: 0, writes: 0, maxTurn: 0 };
		this.#order = { arrived: [], ran: [] };
		return stats;
	}
}

type BenchEnv = Env & {
	PLAIN_PARTITION_DO: DurableObjectNamespace<PlainPartitionDO>;
	TURN_PARTITION_DO: DurableObjectNamespace<TurnPartitionDO>;
	BENCH_DRIVER_DO: DurableObjectNamespace<BenchDriverDO>;
};

/** The colo of the code that calls it, from the trace endpoint. */
async function coloOf(): Promise<string | undefined> {
	const trace = await (await fetch("https://cloudflare.com/cdn-cgi/trace")).text();
	return /^colo=(.*)$/m.exec(trace)?.[1];
}

/** Runs the writers of one `/api/bench/run` request as a Worker invocation in the colo of its caller. */
export class BenchRunner extends WorkerEntrypoint<BenchEnv> {
	async run(req: RunRequest) {
		return { ...(await run(this.env, req)), colo: await coloOf(), isolate: isolateId() };
	}
}

/** Runs the writers of one `/api/bench/run` request in the region of its location hint. */
export class BenchDriverDO extends DurableObject<BenchEnv> {
	/** The median ms of a call to the `TurnPartitionDO` named `doName`, over `n` calls. */
	async rtt(doName: string, n: number) {
		const stub = this.env.TURN_PARTITION_DO.getByName(doName);
		const ms: number[] = [];
		for (let i = 0; i < n; i++) {
			const t = Date.now();
			await stub.benchNoop();
			ms.push(Date.now() - t);
		}
		ms.sort((a, b) => a - b);
		return ms[Math.floor(ms.length / 2)];
	}

	async run(req: RunRequest) {
		if (req.via === "worker") {
			const runner = (this.ctx.exports as unknown as { BenchRunner: { run(r: RunRequest): Promise<unknown> } }).BenchRunner;
			return await runner.run(req);
		}
		return { ...(await run(this.env, req)), colo: await coloOf(), isolate: isolateId() };
	}
}

type RunRequest = {
	table: string;
	turn: boolean;
	op: "put" | "update";
	writes: number;
	concurrency: number;
	/** The index of the first write, so that parallel invocations write different keys. */
	offset?: number;
	/** The location hint of the partition and of the driver. Without it, the writers run in the Worker. */
	region?: DurableObjectLocationHint;
	/** The name of the driver, so that a caller can pick drivers in the colo of the partition. */
	driver?: string;
	/** With `worker`, the driver starts a Worker invocation in its colo, and the writers run there. */
	via?: "worker";
	/** With `true`, the writers run in this Worker invocation, also when the request names a `region`. */
	inWorker?: boolean;
	/** The length of the string field of each item. The default is 80. */
	payloadBytes?: number;
	/** When set, the writers run for this many ms, and `writes` is ignored. */
	durationMs?: number;
};

const KEYS = 5_000;
const DATA = { n: 0, payload: "x".repeat(80) };
const N = { ref: "data", path: "$.n" } as const;
const INC = [{ action: "set", target: N, value: { fn: "+", args: [N, { val: 1 }] } }] as const;
const keyOf = (i: number) => `k${String(i % KEYS).padStart(5, "0")}`;

function benchDB(env: BenchEnv, table: string, turn: boolean, region?: DurableObjectLocationHint): FokosDB {
	return new FokosDB({
		// One root partition: every write of the table goes to one Durable Object.
		table: { name: table, rootTreesN: 1, hashSplitN: 2 },
		...(region === undefined ? {} : { locationHint: region }),
		hashSplitConditions: { maxSizeMb: 500 },
		rangeSplitConditions: { maxSizeMb: 500 },
		namespaces: {
			partitions: (turn ? env.TURN_PARTITION_DO : env.PLAIN_PARTITION_DO) as unknown as Env["PARTITION_DO"],
			transactionCoordinators: env.TRANSACTION_COORDINATOR_DO,
			admin: env.FOKOS_ADMIN_DO,
		},
		topologyEntrypoint: "FokosDBTopologyCache",
	});
}

/** The error, its cause, and its attributes, for the report. */
function describe(e: unknown): string {
	const err = e as { cause?: unknown; attributes?: unknown };
	return JSON.stringify({ error: String(e), cause: err.cause === undefined ? undefined : String(err.cause), attributes: err.attributes });
}

const pct = (sorted: number[], p: number) => sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * p))] ?? null;

async function run(env: BenchEnv, req: RunRequest) {
	const db = benchDB(env, req.table, req.turn, req.region);
	const offset = req.offset ?? 0;
	let next = 0;
	let errors = 0;
	let firstError: string | undefined;
	let doName: string | undefined;
	const latencies: number[] = [];
	const data = req.payloadBytes === undefined ? DATA : { n: 0, payload: "x".repeat(req.payloadBytes) };
	const write = async (i: number) => {
		const key = { hashKey: keyOf(offset + i), sortKey: "s" };
		const res = req.op === "put" ? await db.putItem({ ...key, data }) : await db.updateItem({ ...key, update: INC as never });
		doName ??= res.meta.partitions[0]?.servedByActorName;
	};
	const start = Date.now();
	/** The writes that completed in each second since the start. */
	const perSecond: number[] = [];
	await Promise.all(
		Array.from({ length: req.concurrency }, async () => {
			for (;;) {
				const i = next++;
				if (req.durationMs === undefined ? i >= req.writes : Date.now() - start >= req.durationMs) {
					return;
				}
				const t = Date.now();
				try {
					await write(i);
				} catch (e) {
					errors++;
					firstError ??= describe(e);
				}
				const end = Date.now();
				latencies.push(end - t);
				const second = Math.floor((end - start) / 1000);
				perSecond[second] = (perSecond[second] ?? 0) + 1;
			}
		}),
	);
	const ms = Date.now() - start;
	latencies.sort((a, b) => a - b);
	return {
		ms,
		writes: latencies.length,
		perSecond: Array.from(perSecond, (n) => n ?? 0),
		errors,
		firstError,
		p50: pct(latencies, 0.5),
		p99: pct(latencies, 0.99),
		doName,
	};
}

/** The outcome of one call: its result, or the code of the error that it threw. */
async function settle(call: () => Promise<unknown>): Promise<{ ok: unknown } | { code: unknown; attributes?: unknown; error: string }> {
	try {
		return { ok: await call() };
	} catch (e) {
		const err = e as { code?: unknown; attributes?: unknown };
		return { code: err.code, attributes: err.attributes, error: String(e) };
	}
}

const NOT_EXISTS = { op: "not_exists", args: [{ ref: "hashKey" }] } as const;

/**
 * Sends writes that succeed and writes that fail to one `TurnPartitionDO` at the same time, and gives
 * the result of each write, the turns that held them, and the items after the writes.
 */
async function errors(env: BenchEnv, table: string, windowMs: number) {
	const db = benchDB(env, table, true);
	const key = (name: string) => ({ hashKey: name, sortKey: "s" });
	await db.putItem({ ...key("cond"), data: { n: 1 } });
	await db.putItem({ ...key("text"), data: "raw" });
	const first = await db.putItem({ ...key("inc"), data: { n: 1 } });
	const doName = String(first.meta.partitions[0]?.servedByActorName);
	const stub = env.TURN_PARTITION_DO.getByName(doName);
	await stub.benchConfigure({ enabled: true, windowMs });
	await stub.benchStats();

	// All the calls start before the first await, so they can share one write turn.
	const calls: Record<string, () => Promise<unknown>> = {
		"ok-1": () => db.putItem({ ...key("ok-1"), data: { n: 1 } }),
		cond: () => db.putItem({ ...key("cond"), data: { n: 9 }, condition: NOT_EXISTS }),
		text: () => db.updateItem({ ...key("text"), update: INC as never }),
		inc: () => db.updateItem({ ...key("inc"), update: INC as never }),
		"dup-1": () => db.putItem({ ...key("dup"), data: { n: 1 }, condition: NOT_EXISTS }),
		"dup-2": () => db.putItem({ ...key("dup"), data: { n: 2 }, condition: NOT_EXISTS }),
		absent: () => db.updateItem({ ...key("absent"), update: INC as never }),
		"ok-2": () => db.putItem({ ...key("ok-2"), data: { n: 2 } }),
		"read-dup": () => db.getItem(key("dup")),
	};
	const names = Object.keys(calls);
	const settled = await Promise.all(names.map(async (name) => await settle(calls[name])));
	const results = Object.fromEntries(names.map((name, i) => [name, settled[i]]));
	const stats = await stub.benchStats();
	await stub.benchConfigure({ enabled: true });

	const after: Record<string, unknown> = {};
	for (const name of ["ok-1", "cond", "text", "inc", "dup", "absent", "ok-2"]) {
		const res = await db.getItem(key(name));
		after[name] = res.item === undefined ? null : { data: res.item.data, kind: res.item.kind, version: res.item.version };
	}
	return { doName, windowMs, stats, results, after };
}

async function seed(env: BenchEnv, table: string, turn: boolean) {
	const db = benchDB(env, table, turn);
	for (let i = 0; i < KEYS; i += 500) {
		const items = Array.from({ length: 500 }, (_, j) => ({ operation: "put" as const, hashKey: keyOf(i + j), sortKey: "s", data: DATA }));
		const res = await db.batchWriteItems({ items });
		if (res.unprocessedItems.length > 0) {
			throw new Error(`seed: ${res.unprocessedItems.length} items not processed`);
		}
	}
	return { seeded: KEYS };
}

function authorized(request: Request, env: BenchEnv): boolean {
	const token = request.headers.get("x-fokos-secret-token");
	return (
		token !== null &&
		env.FOKOS_API_TOKENS.split(",")
			.map((t) => t.trim())
			.includes(token)
	);
}

export default {
	async fetch(request, env, ctx): Promise<Response> {
		const url = new URL(request.url);
		if (!url.pathname.startsWith("/api/bench/")) {
			return await example.fetch(request, env, ctx);
		}
		const benchEnv = env as BenchEnv;
		if (request.method !== "POST" || !authorized(request, benchEnv)) {
			return new Response("unauthorized", { status: 401 });
		}
		const body = await request.json<Record<string, unknown>>();
		const colo = (request.cf as { colo?: string } | undefined)?.colo;
		try {
			switch (url.pathname) {
				case "/api/bench/run": {
					const req = body as RunRequest;
					if (req.region !== undefined && req.inWorker !== true) {
						const driver = benchEnv.BENCH_DRIVER_DO.getByName(`${req.region}.${req.table}.${req.offset ?? 0}`, {
							locationHint: req.region,
						});
						return Response.json(await driver.run(req));
					}
					return Response.json({ ...(await run(benchEnv, req)), colo, isolate: isolateId() });
				}
				case "/api/bench/seed":
					return Response.json(await seed(benchEnv, String(body.table), Boolean(body.turn)));
				case "/api/bench/probe": {
					const ns = body.turn ? benchEnv.TURN_PARTITION_DO : benchEnv.PLAIN_PARTITION_DO;
					return Response.json(await ns.getByName(String(body.doName)).benchProbe(Number(body.n ?? 20)));
				}
				case "/api/bench/configure": {
					const stub = benchEnv.TURN_PARTITION_DO.getByName(String(body.doName));
					return Response.json(
						await stub.benchConfigure({ enabled: Boolean(body.enabled), maxTurnWrites: body.maxTurnWrites as number | undefined }),
					);
				}
				case "/api/bench/errors":
					return Response.json(await errors(benchEnv, String(body.table), Number(body.windowMs ?? 0)));
				case "/api/bench/driver-rtt": {
					const region = body.region as DurableObjectLocationHint;
					const driver = benchEnv.BENCH_DRIVER_DO.getByName(String(body.driver), { locationHint: region });
					return Response.json({ rttMs: await driver.rtt(String(body.doName), Number(body.n ?? 10)) });
				}
				case "/api/bench/stats": {
					const stub = benchEnv.TURN_PARTITION_DO.getByName(String(body.doName));
					return Response.json(await stub.benchStats());
				}
				default:
					return new Response("not found", { status: 404 });
			}
		} catch (e) {
			return Response.json({ error: String(e) }, { status: 500 });
		}
	},
} satisfies ExportedHandler<Env>;
