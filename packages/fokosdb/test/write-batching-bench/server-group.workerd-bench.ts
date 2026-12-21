/**
 * Measures server-side group commit in one partition: each write is its own RPC, and the partition
 * groups the writes that wait. Run it with
 * `pnpm --filter fokosdb bench:workerd test/write-batching-bench/server-group`.
 *
 * The numbers are from the local runtime, not from production. The test worker and each Durable Object
 * share one workerd process. Local storage does not replicate a commit.
 *
 * Each case runs closed-loop writers, and one reader that reads an item of the same Durable Object in a
 * loop. The reader shows the latency that a group adds to the other requests of the Durable Object.
 */
import { env } from "cloudflare:test";
import { expect, it } from "vitest";
import { FokosDB } from "../../src/client/db.js";
import { getItemRequest, putItemRequest, updateItemRequest } from "../../src/shared/item-api.js";
import { DEFAULT_LIMITS } from "../../src/shared/transaction-limits.js";
import type { UpdateExpression } from "../../src/protocol/fokosdb/expressions.js";
import type { BatchWriteItem } from "../../src/shared/batch-api-types.js";
import type { UpdateItemOptions } from "../../src/shared/types.js";
import { makeStub } from "../partition-do/helpers.js";
import { testNamespaces } from "../namespaces.js";
import type { BenchOps, BenchRawWriteDO, GroupConfig, GroupStats, GroupCommitPartitionDO } from "./bench-dos.js";

// VITE_BENCH_OPS, VITE_BENCH_CONCURRENCY and VITE_BENCH_FILTER of the environment change the run.
const BENCH_ENV = (import.meta as unknown as { env: Record<string, string | undefined> }).env;
const KEYS = 5_000;
const OPS = Number(BENCH_ENV.VITE_BENCH_OPS ?? 4_000);
const WARMUP_OPS = 300;
const CONCURRENCY = (BENCH_ENV.VITE_BENCH_CONCURRENCY ?? "1,16,64,256").split(",").map(Number);
const DATA = { n: 0, payload: "x".repeat(80) };
const VALUE = JSON.stringify(DATA);
const N = { ref: "data", path: "$.n" } as const;
const INC: UpdateExpression = [{ action: "set", target: N, value: { fn: "+", args: [N, { val: 1 }] } }];

const keyOf = (i: number) => `k${String(i % KEYS).padStart(5, "0")}`;
const tableName = () => `bench.${crypto.randomUUID().replaceAll("-", "")}`;

type Target = { write: (i: number) => Promise<unknown>; read: (i: number) => Promise<unknown>; stats?: () => Promise<GroupStats> };
type Case = { name: string; setup: () => Promise<Target> };

const T0 = (apply: GroupConfig["apply"], maxBatch?: number): GroupConfig => ({ trigger: "timeout", apply, windowMs: 0, maxBatch });

function raw(config?: GroupConfig): Case["setup"] {
	return async () => {
		const s = (env.BENCH_RAW_WRITE_DO as DurableObjectNamespace<BenchRawWriteDO>).getByName(tableName());
		return {
			write: config ? (i) => s.putGrouped(keyOf(i), VALUE, config) : (i) => s.put(keyOf(i), VALUE),
			read: (i) => s.get(keyOf(i)),
			stats: config ? async () => await s.groupStats() : undefined,
		};
	};
}

/** A partition of a new table. `seed` puts every key first, so that each update finds its item. */
async function partition(seed: boolean) {
	const name = tableName();
	const db = new FokosDB<BenchOps>({
		table: { name, rootTreesN: 1, hashSplitN: 2 },
		namespaces: testNamespaces("GROUP_COMMIT_PARTITION_DO" as never),
	});
	if (seed) {
		for (let i = 0; i < KEYS; i += 500) {
			const items: BatchWriteItem[] = Array.from({ length: 500 }, (_, j) => ({
				operation: "put",
				hashKey: keyOf(i + j),
				sortKey: "s",
				data: DATA,
			}));
			expect((await db.batchWriteItems({ items })).unprocessedItems).toEqual([]);
		}
	}
	const { ctx, stub: s } = makeStub({ tableName: name, ns: "GROUP_COMMIT_PARTITION_DO" as never });
	const stub = s as unknown as DurableObjectStub<GroupCommitPartitionDO>;
	const getReq = (i: number) => getItemRequest({ hashKey: keyOf(i), sortKey: "s" }, DEFAULT_LIMITS).request;
	const read = (i: number) => stub.apiGetItem(ctx, getReq(i));
	const readAfterWrites = (i: number) => stub.apiGetItemAfterWrites(ctx, getReq(i));
	const stats = async () => await stub.groupStats();
	return { ctx, stub, read, readAfterWrites, stats };
}

const putReq = (i: number) => putItemRequest({ hashKey: keyOf(i), sortKey: "s", data: DATA }, DEFAULT_LIMITS);
const updOpts = (i: number): UpdateItemOptions => ({ hashKey: keyOf(i), sortKey: "s", update: INC });

function fokosPut(config?: GroupConfig | "noop"): Case["setup"] {
	return async () => {
		const { ctx, stub, read, stats } = await partition(false);
		if (config === "noop") {
			return { write: (i) => stub.apiNoop(ctx, putReq(i)), read };
		}
		return config
			? { write: (i) => stub.apiPutItemGrouped(ctx, putReq(i), config), read, stats }
			: { write: (i) => stub.apiPutItem(ctx, putReq(i)), read };
	};
}

/** Each write waits for the shared write turn, and then runs as the plain operation. Reads wait for a pending turn. */
function fokosTurn(kind: "put" | "update", max: number): Case["setup"] {
	return async () => {
		const { ctx, stub, readAfterWrites, stats } = await partition(kind === "update");
		return {
			write:
				kind === "put"
					? (i) => stub.apiPutItemTurn(ctx, putReq(i), max)
					: (i) => stub.apiUpdateItemTurn(ctx, updateItemRequest(updOpts(i), DEFAULT_LIMITS), max),
			read: readAfterWrites,
			stats,
		};
	};
}

function fokosUpdate(config?: GroupConfig): Case["setup"] {
	return async () => {
		const { ctx, stub, read, stats } = await partition(true);
		const rpc = (i: number) => updateItemRequest(updOpts(i), DEFAULT_LIMITS);
		return config
			? { write: (i) => stub.apiUpdateItemGrouped(ctx, { rpc: rpc(i), opts: updOpts(i) }, config), read, stats }
			: { write: (i) => stub.apiUpdateItem(ctx, rpc(i)), read };
	};
}

const CASES: Case[] = [
	{ name: "raw: put, no group", setup: raw() },
	{ name: "raw: put, timeout 0, batch", setup: raw(T0("batch")) },
	{ name: "raw: put, sync, batch", setup: raw({ trigger: "sync", apply: "batch" }) },
	{ name: "fokos: RPC floor (no-op with the put payload)", setup: fokosPut("noop") },
	{ name: "fokos: put, no group", setup: fokosPut() },
	{ name: "fokos: put, timeout 0, batch", setup: fokosPut(T0("batch")) },
	{ name: "fokos: put, timeout 0, per_item", setup: fokosPut(T0("per_item")) },
	{ name: "fokos: put, microtask, batch", setup: fokosPut({ trigger: "microtask", apply: "batch" }) },
	{ name: "fokos: put, sync, batch", setup: fokosPut({ trigger: "sync", apply: "batch" }) },
	{ name: "fokos: put, sync, per_item", setup: fokosPut({ trigger: "sync", apply: "per_item" }) },
	{ name: "fokos: put, timeout 0, batch, max 32", setup: fokosPut(T0("batch", 32)) },
	{ name: "fokos: put, write turn, max 256", setup: fokosTurn("put", 256) },
	{ name: "fokos: put, write turn, max 128", setup: fokosTurn("put", 128) },
	{ name: "fokos: put, write turn, max 64", setup: fokosTurn("put", 64) },
	{ name: "fokos: put, write turn, max 32", setup: fokosTurn("put", 32) },
	{ name: "fokos: update, no group", setup: fokosUpdate() },
	{ name: "fokos: update, write turn, max 64", setup: fokosTurn("update", 64) },
	{ name: "fokos: update, timeout 0, batch", setup: fokosUpdate(T0("batch")) },
	{ name: "fokos: update, timeout 0, per_item", setup: fokosUpdate(T0("per_item")) },
	{ name: "fokos: update, sync, per_item", setup: fokosUpdate({ trigger: "sync", apply: "per_item" }) },
];

const pct = (sorted: number[], p: number) => sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * p))] ?? NaN;

/** Runs `total` writes with `concurrency` closed-loop writers, and one reader until the writers end. */
async function drive(total: number, concurrency: number, target: Target, offset: number) {
	let next = 0;
	let done = false;
	const writes: number[] = [];
	const reads: number[] = [];
	const start = performance.now();
	const reader = (async () => {
		for (let i = 0; !done; i++) {
			const t = performance.now();
			await target.read(i * 7);
			reads.push(performance.now() - t);
		}
	})();
	await Promise.all(
		Array.from({ length: concurrency }, async () => {
			for (;;) {
				const i = next++;
				if (i >= total) {
					return;
				}
				const t = performance.now();
				await target.write(offset + i);
				writes.push(performance.now() - t);
			}
		}),
	);
	const ms = performance.now() - start;
	done = true;
	await reader;
	writes.sort((a, b) => a - b);
	reads.sort((a, b) => a - b);
	return { opsPerSec: (total * 1000) / ms, w50: pct(writes, 0.5), w99: pct(writes, 0.99), r50: pct(reads, 0.5), r99: pct(reads, 0.99) };
}

it("server-side group commit", async () => {
	const filter = BENCH_ENV.VITE_BENCH_FILTER;
	const rows: string[] = [];
	for (const concurrency of CONCURRENCY) {
		for (const c of CASES) {
			// A filter of `a|b` runs each case whose name contains `a` or `b`.
			if (filter && !filter.split("|").some((part) => c.name.includes(part))) {
				continue;
			}
			const total = concurrency === 1 ? Math.min(OPS, 600) : OPS;
			const target = await c.setup();
			await drive(WARMUP_OPS, Math.min(concurrency, 16), target, 0);
			await target.stats?.();
			const s = await drive(total, concurrency, target, WARMUP_OPS);
			const g = await target.stats?.();
			const batch = g ? `${(g.items / g.flushes).toFixed(1)} / ${g.maxBatch}` : "-";
			const f = (n: number) => n.toFixed(1);
			const row = `| ${concurrency} | ${c.name} | ${s.opsPerSec.toFixed(0)} | ${f(s.w50)} | ${f(s.w99)} | ${f(s.r50)} | ${f(s.r99)} | ${batch} |`;
			console.log(row);
			rows.push(row);
		}
	}
	console.log(
		[
			`workerd, ${OPS} writes per case (600 at 1 writer), ${KEYS} keys, one reader`,
			"| Writers | Case | writes/s | write p50 ms | write p99 ms | read p50 ms | read p99 ms | group avg / max |",
			"| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |",
			...rows,
		].join("\n"),
	);
});
