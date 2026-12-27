/**
 * The local continuation of `graphGetItems`: a partition runs the reads that depend on the reads of a step and
 * whose keys it owns, and the client sends the other ones.
 */
import { describe, expect, it, vi } from "vitest";
import { FokosDB } from "../src/client/db.js";
import type { ExpressionValue, GraphGetItemsOptions, GraphOp } from "../src/client/index.js";
import type { FokosError } from "../src/shared/errors.js";
import { fokosErrorWith } from "./errors-matchers.js";
import { testNamespaces } from "./namespaces.js";
import { kb, TARGET_WAIT } from "./partition-do/helpers.js";
import {
	controlledPartition,
	keysAcrossPartitions,
	keysInOnePartition,
	makeDB,
	owningPartition,
	txCalls,
} from "./transactions/tx-helpers.js";

const data = (path: string) => ({ ref: "data", path }) as const;
const element = (path?: string) => ({ ref: "element", ...(path === undefined ? {} : { path }) }) as const;
const itemKey = { hashKey: { expr: { ref: "hashKey" } }, sortKey: { expr: { ref: "sortKey" } } } as const;
const concat = (...args: ExpressionValue[]) => ({ fn: "sqlite.concat", args }) as const;

async function errorOf(call: Promise<unknown>): Promise<FokosError & { meta?: { partitions: unknown[] } }> {
	try {
		await call;
	} catch (e) {
		return e as FokosError;
	}
	throw new Error("the call did not throw");
}

/** The client of the same table with no continuation, and the results of both, which must be equal. */
async function readBoth(db: FokosDB, ops: Record<string, GraphOp>) {
	const on = await db.graphGetItems({ ops });
	const off = await new FokosDB({ ...db.options(), graphLocalContinuation: false }).graphGetItems({ ops });
	expect(withoutPartitions(on.results)).toEqual(withoutPartitions(off.results));
	expect(off.stats.localReads).toBe(0);
	expect(on.stats.itemsRead).toBe(off.stats.itemsRead);
	return { results: on.results as Record<string, any>, stats: on.stats, off: off.stats, meta: on.meta };
}

/** The index of a partition in `meta` depends on the order of the calls. */
const withoutPartitions = (results: unknown): unknown =>
	JSON.parse(JSON.stringify(results, (key, value: unknown) => (key === "partitionIndex" ? undefined : value)));

describe.concurrent("graphGetItems — local continuation", () => {
	it("runs a chain of get, query, and forEach operations of one partition in one call", async () => {
		const db = makeDB();
		const [post, author] = keysInOnePartition(db, 2, "chain");
		await db.batchWriteItems({
			items: [
				{
					operation: "put",
					hashKey: post.hashKey,
					sortKey: "meta",
					data: { author: author.hashKey, parts: ["p1", "p3", null], hide: true },
				},
				...["p1", "p2", "p3"].map((sortKey) => ({
					operation: "put" as const,
					hashKey: post.hashKey,
					sortKey,
					data: { next: `${sortKey}#x` },
				})),
				{ operation: "put", hashKey: post.hashKey, sortKey: "p2#x", data: { v: 2 } },
				{ operation: "put", hashKey: author.hashKey, sortKey: "profile", data: { name: "Ada" } },
			],
		});
		const { results, stats, off, meta } = await readBoth(db, {
			post: { op: "get", hashKey: post.hashKey, sortKey: "meta" },
			author: { op: "get", hashKey: { from: "post", path: "$.author" }, sortKey: "profile" },
			parts: {
				op: "query",
				hashKey: { from: "author", expr: { val: post.hashKey } },
				sortKeyCondition: { op: "begins_with", prefix: "p" },
			},
			next: { op: "forEach", from: "parts", do: { op: "get", hashKey: { expr: { ref: "hashKey" } }, sortKey: { expr: data("$.next") } } },
			listed: { op: "forEach", from: "post", path: "$.parts", do: { op: "get", hashKey: post.hashKey, sortKey: { expr: element() } } },
			hidden: {
				op: "get",
				hashKey: "never",
				skipIf: { from: "post", condition: { op: "eq", args: [data("$.hide"), { val: true }] } },
			},
			afterHidden: { op: "get", hashKey: { from: "hidden", key: "hashKey" } },
			absent: { op: "get", hashKey: post.hashKey, sortKey: { from: "post", path: "$.none" } },
		});
		expect(stats).toMatchObject({ waves: 1, stepRpcs: 1, localReads: 7 });
		expect(off).toMatchObject({ waves: 4, stepRpcs: 4 });
		expect(meta.partitions).toHaveLength(1);
		expect(results.parts.items.map((item: { sortKey: string }) => item.sortKey)).toEqual(["p1", "p2", "p2#x", "p3"]);
		expect(results.next.elements.map((e: { outcome: string; count: number; reason?: string }) => e.reason ?? e.count)).toEqual([
			0,
			1,
			"null_key",
			0,
		]);
		expect(results.listed.elements).toMatchObject([{ count: 1 }, { count: 1 }, { outcome: "skipped", reason: "null_key" }]);
		expect(results.hidden).toEqual({ outcome: "skipped", reason: "skip_if" });
		expect(results.afterHidden).toEqual({ outcome: "skipped", reason: "from_skipped" });
	});

	it("continues from each part of a forEach whose elements are in more than one partition", async () => {
		const db = makeDB();
		const posts = keysAcrossPartitions(db, 5, "spread").map(({ hashKey }) => hashKey);
		await db.batchWriteItems({
			items: [
				{ operation: "put", hashKey: posts[0], sortKey: "list", data: { ids: posts } },
				...posts.flatMap((hashKey, p) => [
					{ operation: "put" as const, hashKey, sortKey: "meta", data: { p } },
					...Array.from({ length: p }, (_, i) => ({ operation: "put" as const, hashKey, sortKey: `c#${i}`, data: { i } })),
				]),
			],
		});
		const { results, stats, off } = await readBoth(db, {
			list: { op: "get", hashKey: posts[0], sortKey: "list" },
			posts: { op: "forEach", from: "list", path: "$.ids", do: { op: "get", hashKey: { expr: element() }, sortKey: "meta" } },
			comments: {
				op: "forEach",
				from: "posts",
				do: { op: "query", hashKey: { expr: { ref: "hashKey" } }, sortKeyCondition: { op: "begins_with", prefix: "c#" } },
			},
			again: {
				op: "forEach",
				from: "posts",
				do: { op: "get", hashKey: { expr: { ref: "hashKey" } }, sortKey: { expr: { val: "meta" } } },
			},
			last: {
				op: "forEach",
				from: "again",
				do: { op: "get", hashKey: { expr: { ref: "hashKey" } }, sortKey: { expr: concat({ val: "c#" }, data("$.p")) } },
			},
		});
		// The first step answers the list and all of the first post. One step to each other post answers the rest.
		expect(stats).toMatchObject({ waves: 2, stepRpcs: 5, localReads: 1 + 3 * 5 });
		expect(off).toMatchObject({ waves: 4 });
		expect(results.comments.elements.map((e: { count: number }) => e.count)).toEqual([0, 1, 2, 3, 4]);
		expect(results.again.elements.map((e: { item: { hashKey: string } }) => e.item.hashKey)).toEqual(posts);
		expect(results.last.count).toBe(0);
	});

	it("gives each element the answers of its own item, from a router that joins two partitions", async () => {
		const db = makeDB({ rootTreesN: 1 });
		const hashKeys = Array.from({ length: 12 }, (_, i) => `k${i}`);
		await db.batchWriteItems({
			items: [
				{ operation: "put", hashKey: "list", data: { ids: hashKeys } },
				...hashKeys.flatMap((hashKey) =>
					["a", "b", "c"].map((sortKey) => ({ operation: "put" as const, hashKey, sortKey, data: { v: hashKey + sortKey } })),
				),
			],
		});
		await db.admin.repartition({ kind: "hash_split", target: { partitionLogicalName: "h.0" } });
		await vi.waitFor(async () => {
			const status = await db.admin.repartitionStatus({ partitionLogicalName: "h.0" });
			expect(status.exists && status.split?.state).toBe("cleaned");
		}, TARGET_WAIT);
		const same = (from: string, sortKey: string): GraphOp => ({
			op: "forEach",
			from,
			do: { op: "get", hashKey: { expr: { ref: "hashKey" } }, sortKey },
		});
		const { results, stats } = await readBoth(db, {
			list: { op: "get", hashKey: "list" },
			a: { op: "forEach", from: "list", path: "$.ids", do: { op: "get", hashKey: { expr: element() }, sortKey: "a" } },
			b: same("a", "b"),
			c: same("b", "c"),
		});
		for (const name of ["a", "b", "c"]) {
			expect(results[name].elements.map((e: { item: { data: { v: string } } }) => e.item.data.v)).toEqual(hashKeys.map((k) => k + name));
		}
		// The client sends some elements of `a`, and a partition answers each element of `b` and `c`.
		expect(stats.waves).toBe(2);
		expect(stats.localReads).toBeGreaterThanOrEqual(24);
	});

	it("takes a dependent answer only from the partition that gave the item, when a router joins the partitions", async () => {
		const db = makeDB({ rootTreesN: 1, hashSplitN: 4 });
		const hashKeys = Array.from({ length: 24 }, (_, i) => `k${i}`);
		await db.batchWriteItems({
			items: [
				{ operation: "put", hashKey: "list", data: { ids: hashKeys } },
				// Items of different partitions name the same item.
				...hashKeys.map((hashKey, i) => ({ operation: "put" as const, hashKey, data: { to: hashKeys[i % 4] } })),
			],
		});
		await db.admin.repartition({ kind: "hash_split", target: { partitionLogicalName: "h.0" } });
		await vi.waitFor(async () => {
			const status = await db.admin.repartitionStatus({ partitionLogicalName: "h.0" });
			expect(status.exists && status.split?.state).toBe("cleaned");
		}, TARGET_WAIT);
		const { results, stats } = await readBoth(db, {
			list: { op: "get", hashKey: "list" },
			items: { op: "forEach", from: "list", path: "$.ids", do: { op: "get", hashKey: { expr: element() } } },
			targets: { op: "forEach", from: "items", do: { op: "get", hashKey: { expr: data("$.to") } } },
		});
		const partitions = results.items.elements.map((e: { partitionIndex: number }) => e.partitionIndex);
		expect(new Set(partitions).size).toBeGreaterThan(2);
		expect(results.targets.count).toBe(hashKeys.length);
		// The partition of the list also answers its items. Each partition answers a target only for its own items.
		const inList = partitions.filter((partition: number) => partition === results.list.partitionIndex);
		const withTarget = partitions.filter((partition: number, i: number) => partition === partitions[i % 4]);
		expect(stats.localReads).toBe(inList.length + withTarget.length);
	});

	it("carries the keys of the operations that completed before the step, but not the elements of a forEach", async () => {
		const db = makeDB();
		const [first, second] = keysAcrossPartitions(db, 2, "known");
		await db.batchWriteItems({
			items: [
				{
					operation: "put",
					hashKey: first.hashKey,
					sortKey: "s",
					data: { to: second.hashKey, tags: ["t1", "t2"], big: "x".repeat(100_000) },
				},
				{ operation: "put", hashKey: second.hashKey, sortKey: "s", data: { on: true } },
				...["t1", "t2"].map((sortKey) => ({ operation: "put" as const, hashKey: second.hashKey, sortKey, data: { sortKey } })),
			],
		});
		const { results, stats } = await readBoth(db, {
			first: { op: "get", hashKey: first.hashKey, sortKey: "s" },
			second: { op: "get", hashKey: { from: "first", path: "$.to" }, sortKey: "s" },
			// Each one needs a value of `first`, and the condition of `second`.
			tags: {
				op: "forEach",
				from: "first",
				path: "$.tags",
				skipIf: { from: "second", condition: { op: "not_exists", args: [data("$.on")] } },
				do: { op: "get", hashKey: second.hashKey, sortKey: { expr: element() } },
			},
			tag: {
				op: "get",
				hashKey: { from: "first", path: "$.to" },
				sortKey: "t1",
				skipIf: { from: "second", condition: { op: "not_exists", args: [data("$.on")] } },
			},
		});
		expect(results).toMatchObject({ tags: { count: 2 }, tag: { count: 1 } });
		// `tag` ran with `second`. `tags` waited for its answer.
		expect(stats).toMatchObject({ waves: 3, stepRpcs: 3, localReads: 1 });
	});

	it("runs only the reads of the shard group of the step", async () => {
		const db = new FokosDB({
			table: { name: `graph-gsi.${crypto.randomUUID()}`, rootTreesN: 1, hashSplitN: 2 },
			namespaces: testNamespaces("PARTITION_DO", "TRANSACTION_COORDINATOR_DO", "GSI_MATERIALIZATION_DO"),
			captureChanges: true,
		});
		for (const hashKey of ["o1", "o2"]) {
			await db.putItem({ hashKey, sortKey: "s", data: { status: "OPEN", at: hashKey, id: hashKey } });
		}
		await vi.waitFor(
			async () => expect((await db.gsi("byStatus").queryItems({ queries: [{ hashKey: "OPEN" }] })).items).toHaveLength(2),
			TARGET_WAIT,
		);
		const { results, stats } = await readBoth(db, {
			status: { op: "get", hashKey: "o1", sortKey: "s" },
			open: { op: "query", index: "byStatus", hashKey: { from: "status", path: "$.status" } },
			again: { op: "forEach", from: "open", do: { op: "query", index: "byStatus", hashKey: { expr: data("$.status") } } },
			bodies: { op: "forEach", from: "open", do: { op: "get", hashKey: { expr: element("$.id") }, sortKey: "s" } },
		});
		expect(results).toMatchObject({ open: { count: 2 }, again: { count: 4 }, bodies: { count: 2 } });
		// `again` is in the index, and `bodies` goes back to the table.
		expect(stats).toMatchObject({ waves: 3, stepRpcs: 3, localReads: 2 });
	});

	it("leaves the reads that do not fit in the answer to the client", async () => {
		const db = makeDB();
		const [{ hashKey }] = keysInOnePartition(db, 1, "fit");
		const sortKeys = Array.from({ length: 16 }, (_, i) => `b${String(i).padStart(2, "0")}`);
		await db.putItem({ hashKey, sortKey: "list", data: { sortKeys } });
		// 16 items of 2 MiB on the wire are more than 24 MiB.
		await Promise.all(sortKeys.map((sortKey) => db.putItem({ hashKey, sortKey, data: "x".repeat(1000 * 1024) })));
		const { results, stats } = await db.graphGetItems({
			ops: {
				list: { op: "get", hashKey, sortKey: "list" },
				bodies: { op: "forEach", from: "list", path: "$.sortKeys", do: { op: "get", hashKey, sortKey: { expr: element() } } },
			},
		});
		// Both reads of the second level can be in a call of their own, and none is lost.
		expect(results.bodies).toMatchObject({ outcome: "ok", count: 16 });
		expect(stats).toMatchObject({ waves: 2, stepRpcs: 2 });
		expect(stats.localReads).toBeGreaterThan(8);
		expect(stats.localReads).toBeLessThan(16);
	});

	it("reads levels that do not fit in one answer after a partition continued more than one level", async () => {
		const db = makeDB();
		const [{ hashKey }] = keysInOnePartition(db, 1, "levels");
		// Each level is 18 MiB on the wire, and two levels are more than 24 MiB.
		const levels = [0, 1, 2].map((level) => Array.from({ length: 9 }, (_, i) => `b${level}${i}`));
		await db.batchWriteItems({
			items: levels.map((ids, level) => ({ operation: "put", hashKey, sortKey: `m${level}`, data: { ids, next: `m${level + 1}` } })),
		});
		await Promise.all(levels.flat().map((sortKey) => db.putItem({ hashKey, sortKey, data: "x".repeat(1000 * 1024) })));
		const bodies = (from: string): GraphOp => ({
			op: "forEach",
			from,
			path: "$.ids",
			do: { op: "get", hashKey, sortKey: { expr: element() } },
		});
		const { results } = await readBoth(db, {
			m0: { op: "get", hashKey, sortKey: "m0" },
			m1: { op: "get", hashKey, sortKey: { from: "m0", path: "$.next" } },
			m2: { op: "get", hashKey, sortKey: { from: "m1", path: "$.next" } },
			b0: bodies("m0"),
			b1: bodies("m1"),
			b2: bodies("m2"),
		});
		for (const name of ["b0", "b1", "b2"]) {
			expect(results[name].elements.map((e: { outcome: string }) => e.outcome)).toEqual(Array(9).fill("ok"));
		}
	});

	it("names the operation and the element of a local read that fails", async () => {
		const db = makeDB();
		const [a, b] = keysInOnePartition(db, 2, "fail");
		await db.batchWriteItems({
			items: [
				{ operation: "put", hashKey: a.hashKey, sortKey: "s", data: { keys: ["s", "bad"], n: 1 } },
				{ operation: "put", hashKey: b.hashKey, sortKey: "s", data: { p: 1 } },
			],
		});
		// SQLite has no absolute value of the smallest 64-bit integer. A JavaScript number cannot hold it, so
		// the partition gets the encoded data.
		const { stub, pCtx } = owningPartition(db, { hashKey: b.hashKey, sortKey: "bad" });
		await stub.apiPutItem(pCtx, { hashKey: kb(b.hashKey), sortKey: kb("bad"), data: '{"p":-9223372036854775808}', kind: "json" });
		const root = { op: "get", hashKey: a.hashKey, sortKey: "s" } as const;
		const cases: Array<[Record<string, GraphOp>, string, object]> = [
			[
				{
					root,
					each: {
						op: "forEach",
						from: "root",
						path: "$.keys",
						do: {
							op: "get",
							hashKey: b.hashKey,
							sortKey: { expr: element() },
							projection: [{ expr: { fn: "sqlite.abs", args: [data("$.p")] }, as: "p" }],
						},
					},
				},
				"expression_evaluation_failed",
				{ op: "each", index: 1 },
			],
			[{ root, x: { op: "get", hashKey: { from: "root", path: "$.n" } } }, "read_graph_key_type_invalid", { op: "x" }],
			[{ root, x: { op: "get", hashKey: b.hashKey, sortKey: "none", onNotFound: "fail" } }, "read_graph_item_not_found", { op: "x" }],
			[
				{
					root,
					x: { op: "get", hashKey: b.hashKey, sortKey: { from: "root", expr: concat({ val: "no" }, data("$.n")) }, onNotFound: "fail" },
				},
				"read_graph_item_not_found",
				{ op: "x" },
			],
			[{ root, x: { op: "forEach", from: "root", path: "$.n", do: root } }, "for_each_not_array", { op: "x" }],
		];
		for (const [ops, code, graphGet] of cases) {
			const error = await errorOf(db.graphGetItems({ ops }));
			expect(error, code).toEqual(fokosErrorWith(code as never, { graphGet }));
			expect(error.meta?.partitions.length, code).toBeGreaterThan(0);
		}
	});
});

describe("graphGetItems — scheduling", () => {
	const db = makeDB({ controlled: true, rootTreesN: 4, retry: { baseDelayMs: 1, maxDelayMs: 2, maxAttempts: 100 } });

	it("sends the reads after a fast partition while a slow partition did not answer", async () => {
		const [fast, slow, next] = keysAcrossPartitions(db, 3, `eager-${crypto.randomUUID()}`);
		await db.putItem({ ...fast, data: { to: next.hashKey } });
		await db.putItem({ ...slow, data: {} });
		await db.putItem({ ...next, data: { v: 1 } });
		await controlledPartition(db, slow).testTxResponse("apiGraphGetStep", { migrating: true, times: 1_000_000 });
		const sent = async (key: typeof next) => (await txCalls(db, [key], "apiGraphGetStep")).length;
		const before = await sent(next);
		const graph = db.graphGetItems({
			ops: {
				fast: { op: "get", ...fast },
				slow: { op: "get", ...slow },
				next: { op: "get", hashKey: { from: "fast", path: "$.to" }, sortKey: next.sortKey },
			},
		});
		await vi.waitFor(async () => expect(await sent(next)).toBe(before + 1), TARGET_WAIT);
		await controlledPartition(db, slow).testTxResponse("apiGraphGetStep", { migrating: true, times: 1 });
		const { results, stats } = await graph;
		expect(results).toMatchObject({ fast: { count: 1 }, slow: { count: 1 }, next: { count: 1 } });
		expect(stats).toMatchObject({ waves: 2, localReads: 0 });
	});

	it("does not give an item a dependent answer that is older than the item", async () => {
		const [root, late, early] = keysAcrossPartitions(db, 3, `older-${crypto.randomUUID()}`);
		const target = { hashKey: early.hashKey, sortKey: "target" };
		await db.putItem({ ...root, data: { keys: [late.hashKey, early.hashKey] } });
		await db.putItem({ ...early, data: { to: target.hashKey } });
		await db.putItem({ ...target, data: { v: 1 } });
		await controlledPartition(db, late).testTxResponse("apiGraphGetStep", { migrating: true, times: 1_000_000 });
		const sent = async () => (await txCalls(db, [early], "apiGraphGetStep")).length;
		const before = await sent();
		const graph = db.graphGetItems({
			ops: {
				root: { op: "get", ...root },
				list: { op: "forEach", from: "root", path: "$.keys", do: { op: "get", hashKey: { expr: element() }, sortKey: root.sortKey } },
				targets: { op: "forEach", from: "list", do: { op: "get", hashKey: { expr: data("$.to") }, sortKey: target.sortKey } },
			},
		});
		// The partition of `early` answers, and has an answer for `target`. The partition of `late` did not read its item.
		await vi.waitFor(async () => expect(await sent()).toBe(before + 1), TARGET_WAIT);
		await db.transactWriteItems({
			items: [
				{ operation: "put", ...late, data: { to: target.hashKey } },
				{ operation: "put", ...target, data: { v: 2 } },
			],
		});
		await controlledPartition(db, late).testTxResponse("apiGraphGetStep", { migrating: true, times: 1 });
		const { results, stats } = await graph;
		expect(results.targets).toMatchObject({ elements: [{ item: { data: { v: 2 } } }, { item: { data: { v: 1 } } }] });
		expect(stats.localReads).toBe(1);
	});

	it("carries a value of an earlier operation as a literal", async () => {
		// Its own table, because the test reads every call of the partition.
		const db = makeDB({ controlled: true });
		const [order, gate] = keysAcrossPartitions(db, 2, `literal-${crypto.randomUUID()}`);
		await db.putItem({ ...order, data: { to: gate.hashKey, line: "a", count: 1, closed: false, notes: "n".repeat(50_000) } });
		await db.putItem({ ...gate, data: { on: gate.hashKey } });
		await db.putItem({ hashKey: gate.hashKey, sortKey: "a", data: { v: 1 } });
		const line = (path: string, closed: boolean) =>
			({
				op: "get",
				hashKey: { from: "gate", path: "$.on" },
				sortKey: { from: "order", path },
				skipIf: { from: "order", condition: { op: "eq", args: [data("$.closed"), { val: closed }] } },
			}) satisfies GraphOp;
		const graph = (path: string, closed: boolean) =>
			({
				ops: {
					order: { op: "get", ...order },
					gate: { op: "get", hashKey: { from: "order", path: "$.to" }, sortKey: gate.sortKey },
					line: line(path, closed),
				},
			}) satisfies GraphGetItemsOptions;

		const { results, stats } = await db.graphGetItems(graph("$.line", true));
		expect(results.line).toMatchObject({ outcome: "ok", item: { data: { v: 1 } } });
		expect(stats).toMatchObject({ waves: 2, localReads: 1 });
		const [call] = await txCalls(db, [gate], "apiGraphGetStep");
		expect(call.graph).toMatchObject([{ name: "line", deps: ["gate"], read: { sortKey: { literal: kb("a") } } }]);
		expect(call.graph![0]).not.toHaveProperty("skipIf");

		// The partition gets no operation that the values of `order` skip or fail. The executor gives the outcome.
		expect((await db.graphGetItems(graph("$.line", false))).results.line).toEqual({ outcome: "skipped", reason: "skip_if" });
		expect((await db.graphGetItems(graph("$.absent", true))).results.line).toEqual({ outcome: "skipped", reason: "missing_path" });
		for (const path of ["$.count", "$.notes"]) {
			expect((await errorOf(db.graphGetItems(graph(path, true)))).attributes.graphGet).toEqual({ op: "line" });
		}
		expect((await txCalls(db, [gate], "apiGraphGetStep")).slice(1).every((later) => later.graph === undefined)).toBe(true);
	});

	it("sends a step with its graph again after a transient fault", async () => {
		const [a, b] = keysInOnePartition(db, 2, `fault-${crypto.randomUUID()}`);
		await db.putItem({ ...a, data: { to: b.hashKey } });
		await db.putItem({ ...b, data: { v: 1 } });
		await controlledPartition(db, a).testTxResponse("apiGraphGetStep", {
			error: "transient",
			fault: { retryable: true },
			afterWork: true,
			times: 1,
		});
		const { results, stats } = await db.graphGetItems({
			ops: { a: { op: "get", ...a }, b: { op: "get", hashKey: { from: "a", path: "$.to" }, sortKey: b.sortKey } },
		});
		expect(results).toMatchObject({ a: { count: 1 }, b: { count: 1 } });
		expect(stats).toMatchObject({ waves: 1, stepRpcs: 2, localReads: 1 });
	});
});

describe("graphGetItems — continuation in a range tree", () => {
	it("runs a query whole when it crosses a boundary of two range partitions, and locally when one partition holds it", async () => {
		const db = makeDB({ rootTreesN: 1 });
		const sortKeys = Array.from({ length: 20 }, (_, i) => `s${String(i).padStart(2, "0")}`);
		await db.batchWriteItems({
			items: sortKeys.map((sortKey, i) => ({ operation: "put", hashKey: "hot", sortKey, data: { i, hk: "hot", low: "s00", high: "s19" } })),
		});
		const from = (path: string) => ({ from: "start", path });
		const ops: Record<string, GraphOp> = {
			start: { op: "get", hashKey: "hot", sortKey: "s00" },
			all: { op: "query", hashKey: from("$.hk") },
			crossing: { op: "query", hashKey: from("$.hk"), sortKeyCondition: { op: "between", lower: "s01", upper: from("$.high") }, limit: 15 },
			inside: { op: "query", hashKey: from("$.hk"), sortKeyCondition: { op: "between", lower: from("$.low"), upper: "s01" } },
			other: { op: "get", hashKey: from("$.hk"), sortKey: from("$.high") },
			each: { op: "forEach", from: "all", do: { op: "get", ...itemKey } },
			eachInside: { op: "forEach", from: "inside", do: { op: "get", ...itemKey } },
		};
		const before = await readBoth(db, ops);
		expect(before.stats).toMatchObject({ waves: 1, stepRpcs: 1 });

		await db.admin.repartition({ kind: "key_promotion", hashKey: "hot" });
		await vi.waitFor(async () => {
			const status = await db.admin.repartitionStatus({ hashKey: "hot" });
			expect(status.exists && status.promotion?.state).toBe("cleaned");
		}, TARGET_WAIT);
		await db.admin.repartition({ kind: "range_split", target: { hashKey: "hot" } });
		await vi.waitFor(async () => {
			const last = await db.admin.repartitionStatus({ hashKey: "hot", sortKey: "s19" });
			expect(last.exists && last.import === null && last.depth > 0).toBe(true);
		}, TARGET_WAIT);

		const after = await readBoth(db, ops);
		expect(withoutPartitions(after.results)).toEqual(withoutPartitions(before.results));
		expect(after.results.all.items).toHaveLength(20);
		// Local: `inside` and its two elements. The queries that cross the boundary go to both partitions.
		expect(after.stats.localReads).toBe(3);
		expect(after.stats.waves).toBe(3);
	});
});
