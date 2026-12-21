/**
 * Measures the throughput and the latency of single-item writes to one partition, with and without
 * batching. Run it with `pnpm --filter fokosdb bench:workerd test/write-batching-bench`.
 *
 * The numbers are from the local runtime, not from production. The test worker, the client, and each
 * Durable Object share one workerd process, so a client cost and a server cost add up. Local storage
 * does not replicate a commit, so the commit cost is lower than in production.
 *
 * Each case runs `CONCURRENCY` closed-loop writers: each writer sends its next write when the previous
 * write returns.
 */
import { env, runInDurableObject } from "cloudflare:test";
import { expect, it } from "vitest";
import { FokosDB } from "../../src/client/db.js";
import { putItemRequest, updateItemRequest } from "../../src/shared/item-api.js";
import { DEFAULT_LIMITS } from "../../src/shared/transaction-limits.js";
import type { UpdateExpression } from "../../src/protocol/fokosdb/expressions.js";
import type { BatchWriteItem } from "../../src/shared/batch-api-types.js";
import type { UpdateItemOptions } from "../../src/shared/types.js";
import { makeStub } from "../partition-do/helpers.js";
import { testNamespaces } from "../namespaces.js";
import type { BenchOps, BenchRawWriteDO, GroupCommitPartitionDO } from "./bench-dos.js";

const KEYS = 5_000;
// VITE_BENCH_OPS, VITE_BENCH_CONCURRENCY and VITE_BENCH_FILTER of the environment change the run.
const BENCH_ENV = (import.meta as unknown as { env: Record<string, string | undefined> }).env;
const OPS = Number(BENCH_ENV.VITE_BENCH_OPS ?? 4_000);
const WARMUP_OPS = 300;
const CONCURRENCY = (BENCH_ENV.VITE_BENCH_CONCURRENCY ?? "1,16,128").split(",").map(Number);
const WINDOWS_MS = [0, 5, 10];
const MAX_BATCH = 256;
const DATA = { n: 0, payload: "x".repeat(80) };
/** The raw Durable Object stores the same JSON text that FokosDB stores for `DATA`. */
const VALUE = JSON.stringify(DATA);

const N = { ref: "data", path: "$.n" } as const;
const INC: UpdateExpression = [{ action: "set", target: N, value: { fn: "+", args: [N, { val: 1 }] } }];

const keyOf = (i: number) => `k${String(i % KEYS).padStart(5, "0")}`;

type Op = (i: number) => Promise<unknown>;

/**
 * Holds the requests of the client for `windowMs` (0: until the current microtasks end), and sends them
 * in one call. A batch ends early at `MAX_BATCH` requests, or before a second request for one key, because
 * `batchWriteItems` refuses two operations on one item.
 */
class ClientBatcher<Req, Res> {
	#held: Array<{ req: Req; resolve: (r: Res) => void; reject: (e: unknown) => void }> = [];
	#keys = new Set<string>();
	#generation = 0;
	#timer: ReturnType<typeof setTimeout> | undefined;
	sizes: number[] = [];

	constructor(
		private readonly windowMs: number,
		private readonly keyOfReq: (req: Req) => string,
		private readonly flush: (reqs: Req[]) => Promise<Res[]>,
	) {}

	add(req: Req): Promise<Res> {
		const key = this.keyOfReq(req);
		if (this.#keys.has(key)) {
			this.#send();
		}
		return new Promise<Res>((resolve, reject) => {
			this.#held.push({ req, resolve, reject });
			this.#keys.add(key);
			if (this.#held.length >= MAX_BATCH) {
				this.#send();
			} else if (this.#held.length === 1) {
				const generation = this.#generation;
				if (this.windowMs === 0) {
					queueMicrotask(() => generation === this.#generation && this.#send());
				} else {
					this.#timer = setTimeout(() => generation === this.#generation && this.#send(), this.windowMs);
				}
			}
		});
	}

	#send(): void {
		const held = this.#held;
		this.#held = [];
		this.#keys = new Set();
		this.#generation++;
		clearTimeout(this.#timer);
		if (held.length === 0) {
			return;
		}
		this.sizes.push(held.length);
		this.flush(held.map((h) => h.req)).then(
			(results) => held.forEach((h, i) => h.resolve(results[i])),
			(e: unknown) => held.forEach((h) => h.reject(e)),
		);
	}
}

type Case = { name: string; kind: "put" | "update"; setup: () => Promise<{ op: Op; batcher?: ClientBatcher<never, never> }> };

const tableName = () => `bench.${crypto.randomUUID().replaceAll("-", "")}`;
const rawStub = () => (env.BENCH_RAW_WRITE_DO as DurableObjectNamespace<BenchRawWriteDO>).getByName(tableName());
const fokosDB = (name = tableName()) =>
	new FokosDB<BenchOps>({
		table: { name, rootTreesN: 1, hashSplitN: 2 },
		namespaces: testNamespaces("GROUP_COMMIT_PARTITION_DO" as never),
	});
const groupStub = (name = tableName()) => {
	const { ctx, stub } = makeStub({ tableName: name, ns: "GROUP_COMMIT_PARTITION_DO" as never });
	return { ctx, stub: stub as unknown as DurableObjectStub<GroupCommitPartitionDO> };
};

/** Puts every key once, so that each update finds its item. */
async function seedFokos(db: FokosDB<BenchOps>): Promise<void> {
	for (let i = 0; i < KEYS; i += 500) {
		const items: BatchWriteItem[] = Array.from({ length: 500 }, (_, j) => ({
			operation: "put",
			hashKey: keyOf(i + j),
			sortKey: "s",
			data: DATA,
		}));
		const res = await db.batchWriteItems({ items });
		expect(res.unprocessedItems).toEqual([]);
	}
}

function fokosPutBatcher(db: FokosDB<BenchOps>, windowMs: number) {
	return new ClientBatcher<BatchWriteItem, number>(
		windowMs,
		(r) => String(r.hashKey),
		async (items) => {
			const res = await db.batchWriteItems({ items });
			return res.results.map((r) => {
				if (r.outcome !== "ok" || r.operation !== "put") {
					throw new Error(`batch put failed: ${JSON.stringify(r)}`);
				}
				return r.version;
			});
		},
	);
}

function fokosUpdateBatcher(db: FokosDB<BenchOps>, windowMs: number) {
	return new ClientBatcher<UpdateItemOptions, unknown>(
		windowMs,
		(r) => String(r.hashKey),
		async (ops) => {
			const res = await db.callPartition({ operation: "benchUpdates", hashKey: ops[0].hashKey, sortKey: ops[0].sortKey, request: { ops } });
			return res.value.results.map((r) => {
				if ("error" in r) {
					throw new Error(`batch update failed: ${r.error}`);
				}
				return r.version;
			});
		},
	);
}

const CASES: Case[] = [
	// ─── plain SQLite Durable Object ───
	{
		name: "raw DO: 1 RPC per call, no write",
		kind: "put",
		setup: async () => ({
			op: (
				(s) => (i) =>
					s.noop(keyOf(i), VALUE)
			)(rawStub()),
		}),
	},
	{
		name: "raw DO: 1 RPC per put",
		kind: "put",
		setup: async () => ({
			op: (
				(s) => (i) =>
					s.put(keyOf(i), VALUE)
			)(rawStub()),
		}),
	},
	...WINDOWS_MS.map(
		(w): Case => ({
			name: `raw DO: server group commit ${w}ms`,
			kind: "put",
			setup: async () => ({
				op: (
					(s) => (i) =>
						s.putGrouped(keyOf(i), VALUE, { trigger: "timeout", apply: "batch", windowMs: w })
				)(rawStub()),
			}),
		}),
	),
	...WINDOWS_MS.map(
		(w): Case => ({
			name: `raw DO: client batch ${w}ms`,
			kind: "put",
			setup: async () => {
				const s = rawStub();
				const batcher = new ClientBatcher<{ k: string; v: string }, number>(
					w,
					(r) => r.k,
					async (items) => await s.putMany(items),
				);
				return { op: (i) => batcher.add({ k: keyOf(i), v: VALUE }), batcher: batcher as never };
			},
		}),
	),
	{
		name: "raw DO: 1 RPC per update",
		kind: "update",
		setup: async () => ({
			op: (
				(s) => (i) =>
					s.inc(keyOf(i))
			)(rawStub()),
		}),
	},
	{
		name: "raw DO: client batch 5ms (update)",
		kind: "update",
		setup: async () => {
			const s = rawStub();
			const batcher = new ClientBatcher<string, number>(
				5,
				(k) => k,
				async (keys) => await s.incMany(keys),
			);
			return { op: (i) => batcher.add(keyOf(i)), batcher: batcher as never };
		},
	},

	// ─── FokosDB client ───
	{
		name: "fokos: putItem",
		kind: "put",
		setup: async () => ({
			op: (
				(db) => (i) =>
					db.putItem({ hashKey: keyOf(i), sortKey: "s", data: DATA })
			)(fokosDB()),
		}),
	},
	...WINDOWS_MS.map(
		(w): Case => ({
			name: `fokos: putItem client batch ${w}ms (batchWriteItems)`,
			kind: "put",
			setup: async () => {
				const batcher = fokosPutBatcher(fokosDB(), w);
				return { op: (i) => batcher.add({ operation: "put", hashKey: keyOf(i), sortKey: "s", data: DATA }), batcher: batcher as never };
			},
		}),
	),
	{
		name: "fokos: updateItem",
		kind: "update",
		setup: async () => {
			const db = fokosDB();
			await seedFokos(db);
			return { op: (i) => db.updateItem({ hashKey: keyOf(i), sortKey: "s", update: INC }) };
		},
	},
	...WINDOWS_MS.map(
		(w): Case => ({
			name: `fokos: updateItem client batch ${w}ms (custom op)`,
			kind: "update",
			setup: async () => {
				const db = fokosDB();
				await seedFokos(db);
				const batcher = fokosUpdateBatcher(db, w);
				return { op: (i) => batcher.add({ hashKey: keyOf(i), sortKey: "s", update: INC }), batcher: batcher as never };
			},
		}),
	),

	// ─── FokosDB partition RPC without the client, and server-side group commit ───
	{
		name: "fokos stub: apiPutItem (no client)",
		kind: "put",
		setup: async () => {
			const { ctx, stub } = groupStub();
			return { op: (i) => stub.apiPutItem(ctx, putItemRequest({ hashKey: keyOf(i), sortKey: "s", data: DATA }, DEFAULT_LIMITS)) };
		},
	},
	...WINDOWS_MS.map(
		(w): Case => ({
			name: `fokos stub: put server group commit ${w}ms`,
			kind: "put",
			setup: async () => {
				const { ctx, stub } = groupStub();
				return {
					op: (i) =>
						stub.apiPutItemGrouped(ctx, putItemRequest({ hashKey: keyOf(i), sortKey: "s", data: DATA }, DEFAULT_LIMITS), {
							trigger: "timeout",
							apply: "batch",
							windowMs: w,
						}),
				};
			},
		}),
	),
	...[0, 5].map(
		(w): Case => ({
			name: `fokos stub: update server group commit ${w}ms`,
			kind: "update",
			setup: async () => {
				const name = tableName();
				await seedFokos(fokosDB(name));
				const { ctx, stub } = groupStub(name);
				return {
					op: (i) => {
						const opts: UpdateItemOptions = { hashKey: keyOf(i), sortKey: "s", update: INC };
						return stub.apiUpdateItemGrouped(
							ctx,
							{ rpc: updateItemRequest(opts, DEFAULT_LIMITS), opts },
							{ trigger: "timeout", apply: "batch", windowMs: w },
						);
					},
				};
			},
		}),
	),
];

type Stats = { opsPerSec: number; p50: number; p99: number; avgBatch?: number };

async function drive(total: number, concurrency: number, op: Op, offset: number): Promise<Stats> {
	let next = 0;
	const latencies: number[] = [];
	const start = performance.now();
	await Promise.all(
		Array.from({ length: concurrency }, async () => {
			for (;;) {
				const i = next++;
				if (i >= total) {
					return;
				}
				const t = performance.now();
				await op(offset + i);
				latencies.push(performance.now() - t);
			}
		}),
	);
	const ms = performance.now() - start;
	latencies.sort((a, b) => a - b);
	return { opsPerSec: (total * 1000) / ms, p50: latencies[Math.floor(total * 0.5)], p99: latencies[Math.floor(total * 0.99)] };
}

it("write batching", async () => {
	const filter = BENCH_ENV.VITE_BENCH_FILTER;
	const rows: string[] = [];
	for (const concurrency of CONCURRENCY) {
		for (const c of CASES) {
			if (filter && !c.name.includes(filter)) {
				continue;
			}
			// A closed loop of 1 writer cannot fill a batch, so the measure needs fewer writes.
			const total = concurrency === 1 ? Math.min(OPS, 400) : OPS;
			const { op, batcher } = await c.setup();
			await drive(WARMUP_OPS, Math.min(concurrency, 16), op, 0);
			if (batcher) {
				batcher.sizes = [];
			}
			const s = await drive(total, concurrency, op, WARMUP_OPS);
			const sizes = batcher?.sizes ?? [];
			const avgBatch = sizes.length ? sizes.reduce((a, b) => a + b, 0) / sizes.length : undefined;
			const row = `| ${concurrency} | ${c.name} | ${s.opsPerSec.toFixed(0)} | ${s.p50.toFixed(1)} | ${s.p99.toFixed(1)} | ${avgBatch?.toFixed(1) ?? "-"} |`;
			console.log(row);
			rows.push(row);
		}
	}
	console.log(
		[
			`workerd, ${OPS} writes per case (400 at concurrency 1), ${KEYS} keys`,
			"| Writers | Case | ops/s | p50 ms | p99 ms | avg client batch |",
			"| ---: | --- | ---: | ---: | ---: | ---: |",
			...rows,
		].join("\n"),
	);
});

const LOCAL_OPS = 2_000;
const LOCAL_BATCH = 100;

/** The ms of `fn`, and of `LOCAL_OPS` writes, as µs per write. */
async function usPerWrite(fn: () => unknown): Promise<number> {
	const start = performance.now();
	await fn();
	return ((performance.now() - start) * 1000) / LOCAL_OPS;
}

/**
 * The cost of a write inside the Durable Object, with no RPC: each call runs in the instance. It is the
 * CPU work that one partition does for each write, so it limits the throughput of one partition.
 */
it("in-DO cost per write", async () => {
	const rows: string[] = [];
	const row = (name: string, us: number) => {
		const line = `| ${name} | ${us.toFixed(1)} | ${(1e6 / us).toFixed(0)} |`;
		console.log(line);
		rows.push(line);
	};
	const batches = (f: (b: number) => unknown) => async () => {
		for (let b = 0; b < LOCAL_OPS / LOCAL_BATCH; b++) {
			await f(b);
		}
	};
	const range = (b: number) => Array.from({ length: LOCAL_BATCH }, (_, j) => b * LOCAL_BATCH + j);

	const raw = rawStub();
	await raw.noop("", "");
	await runInDurableObject(raw, async (inst: BenchRawWriteDO) => {
		for (let round = 0; round < 2; round++) {
			row(
				`raw: put, one call each (round ${round})`,
				await usPerWrite(() => {
					for (let i = 0; i < LOCAL_OPS; i++) {
						inst.put(keyOf(i), VALUE);
					}
				}),
			);
			row(
				`raw: putMany ${LOCAL_BATCH} (round ${round})`,
				await usPerWrite(batches((b) => inst.putMany(range(b).map((i) => ({ k: keyOf(i), v: VALUE }))))),
			);
			row(
				`raw: inc, one call each (round ${round})`,
				await usPerWrite(() => {
					for (let i = 0; i < LOCAL_OPS; i++) {
						inst.inc(keyOf(i));
					}
				}),
			);
			row(`raw: incMany ${LOCAL_BATCH} (round ${round})`, await usPerWrite(batches((b) => inst.incMany(range(b).map(keyOf)))));
		}
	});

	const name = tableName();
	await seedFokos(fokosDB(name));
	const { ctx, stub } = groupStub(name);
	const putReq = (i: number) => putItemRequest({ hashKey: keyOf(i), sortKey: "s", data: DATA }, DEFAULT_LIMITS);
	const updOpts = (i: number): UpdateItemOptions => ({ hashKey: keyOf(i), sortKey: "s", update: INC });
	await runInDurableObject(stub, async (inst: GroupCommitPartitionDO) => {
		for (let round = 0; round < 2; round++) {
			row(
				`fokos: apiPutItem, one call each (round ${round})`,
				await usPerWrite(async () => {
					for (let i = 0; i < LOCAL_OPS; i++) {
						await inst.apiPutItem(ctx, putReq(i));
					}
				}),
			);
			row(
				`fokos: apiBatchWriteItems ${LOCAL_BATCH} (round ${round})`,
				await usPerWrite(
					batches((b) =>
						inst.apiBatchWriteItems(ctx, { items: range(b).map((i, opIndex) => ({ ...putReq(i), operation: "put" as const, opIndex })) }),
					),
				),
			);
			row(
				`fokos: custom op, ${LOCAL_BATCH} putItem (round ${round})`,
				await usPerWrite(
					batches((b) =>
						inst.apiCustom(ctx, {
							name: "benchPuts",
							route: { kind: "key", hashKey: putReq(0).hashKey, sortKey: putReq(0).sortKey },
							req: { ops: range(b).map((i) => ({ hashKey: keyOf(i), sortKey: "s", data: DATA })) },
						}),
					),
				),
			);
			row(
				`fokos: apiUpdateItem, one call each (round ${round})`,
				await usPerWrite(async () => {
					for (let i = 0; i < LOCAL_OPS; i++) {
						await inst.apiUpdateItem(ctx, updateItemRequest(updOpts(i), DEFAULT_LIMITS));
					}
				}),
			);
			row(
				`fokos: custom op, ${LOCAL_BATCH} updateItem (round ${round})`,
				await usPerWrite(
					batches((b) =>
						inst.apiCustom(ctx, {
							name: "benchUpdates",
							route: { kind: "key", hashKey: putReq(0).hashKey, sortKey: putReq(0).sortKey },
							req: { ops: range(b).map(updOpts) },
						}),
					),
				),
			);
		}
	});
	console.log(
		[
			`workerd, in the Durable Object, ${LOCAL_OPS} writes per case`,
			"| Case | µs per write | writes/s of one thread |",
			"| --- | ---: | ---: |",
			...rows,
		].join("\n"),
	);
});
