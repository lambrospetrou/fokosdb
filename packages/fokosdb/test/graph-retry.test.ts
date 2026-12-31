/**
 * `graphGetItems` with `onFailure: "collect"`: the outcome of each operation, the `retry` graph, and
 * `FokosDBStd.graphGetItemsWithRetry`.
 */
import { describe, expect, it } from "vitest";
import { FokosDB } from "../src/client/db.js";
import { FokosDBStd } from "../src/client/fokos-std.js";
import type { GraphOp } from "../src/client/index.js";
import { fokosErrorWith } from "./errors-matchers.js";
import { data, element, putItemWithBadNumber, splitOverRange } from "./graph-helpers.js";
import { controlledPartition, keysAcrossPartitions, keysInOnePartition, makeDB, txCalls } from "./transactions/tx-helpers.js";

const lit = (val: string) => ({ val }) as const;
const SK = "sk";

/** The first fault of a step fails it: a step has one attempt. */
const oneAttempt = { baseDelayMs: 1, maxDelayMs: 2, maxAttempts: 1 };
const newDB = () => makeDB({ controlled: true, rootTreesN: 8, retry: oneAttempt });

/** The partition of `key` fails its next `times` steps. */
async function failSteps(db: ReturnType<typeof newDB>, key: { hashKey: string; sortKey: string }, times = 1): Promise<void> {
	await controlledPartition(db, key).testTxResponse("apiGraphGetStep", { error: "lost", times });
}

const FAILED = { outcome: "unprocessed", code: "foreign_error", error_id: expect.any(String) };
const DEPENDENCY_UNPROCESSED = { outcome: "unprocessed", code: "dependency_unprocessed" };
const DEPENDENCY_REJECTED = { outcome: "rejected", code: "dependency_rejected" };

describe.concurrent("graphGetItems — onFailure collect", () => {
	it("fails only the operations that depend on the failed read, and reads them again with literal keys", async () => {
		const db = newDB();
		const [slug, post, author, other] = keysAcrossPartitions(db, 4, "chain");
		await db.putItem({ ...slug, data: { post: post.hashKey } });
		await db.putItem({ ...post, data: { author: author.hashKey, sk: SK } });
		await db.putItem({ ...author, data: { team: other.hashKey } });
		await db.putItem({ ...other, data: { v: 1 } });
		await failSteps(db, author);
		const ops = {
			slug: { op: "get", ...slug, includeInResult: false },
			post: { op: "get", hashKey: { from: "slug", path: "$.post" }, sortKey: SK, projection: [{ expr: data("$.sk"), as: "sk" }] },
			author: {
				op: "get",
				hashKey: { from: "post", path: "$.author" },
				sortKey: { from: "post", path: "$.sk" },
				skipIf: { from: "post", condition: { op: "eq", args: [data("$.sk"), lit("none")] } },
			},
			team: { op: "get", hashKey: { from: "author", path: "$.team" }, sortKey: { from: "post", path: "$.sk" } },
			other: { op: "get", ...other },
		} satisfies Record<string, GraphOp>;

		const first = await db.graphGetItems({ ops, onFailure: "collect" });
		expect(first.results).toMatchObject({
			slug: { outcome: "ok", count: 1 },
			post: { outcome: "ok", item: { data: { sk: SK } } },
			author: FAILED,
			team: DEPENDENCY_UNPROCESSED,
			other: { outcome: "ok", item: { data: { v: 1 } } },
		});
		expect(first.complete).toBe(false);
		expect(first.failures).toEqual([
			{ op: "author", outcome: "unprocessed", code: "foreign_error" },
			{ op: "team", outcome: "unprocessed", code: "dependency_unprocessed" },
		]);
		expect(first.retry).toEqual({
			ops: {
				author: { op: "get", ...author },
				team: { op: "get", hashKey: { from: "author", path: "$.team" }, sortKey: SK },
			},
			onFailure: "collect",
		});

		const second = await db.graphGetItems(first.retry!);
		expect(second).toMatchObject({ complete: true, failures: [], results: { author: { count: 1 }, team: { item: { data: { v: 1 } } } } });
		expect(second).not.toHaveProperty("retry");
	});

	it("puts a literal in each operand of a query, and in each item of a transactGet", async () => {
		const db = newDB();
		const [src, target] = keysAcrossPartitions(db, 2, "operands");
		await db.putItem({ ...src, data: { hk: target.hashKey, lo: "a", hi: "z" } });
		await db.putItem({ ...target, data: { v: 1 } });
		await failSteps(db, target);
		await controlledPartition(db, target).testTxResponse("txReadForTransaction", { error: "lost", times: 1 });
		const hashKey = { from: "src", path: "$.hk" } as const;
		const first = await db.graphGetItems({
			ops: {
				src: { op: "get", ...src },
				between: {
					op: "query",
					hashKey,
					sortKeyCondition: { op: "between", lower: { from: "src", path: "$.lo" }, upper: { from: "src", path: "$.hi" } },
				},
				range: {
					op: "query",
					hashKey,
					sortKeyCondition: { op: "range", upper: { value: { from: "src", path: "$.hi" }, inclusive: true } },
				},
				prefix: { op: "query", hashKey, sortKeyCondition: { op: "begins_with", prefix: "" }, limit: 3 },
				tx: { op: "transactGet", items: [{ hashKey, sortKey: SK }, src] },
			},
			onFailure: "collect",
		});
		const literal = target.hashKey;
		expect(first.retry?.ops).toEqual({
			between: { op: "query", hashKey: literal, sortKeyCondition: { op: "between", lower: "a", upper: "z" } },
			range: { op: "query", hashKey: literal, sortKeyCondition: { op: "range", upper: { value: "z", inclusive: true } } },
			prefix: { op: "query", hashKey: literal, sortKeyCondition: { op: "begins_with", prefix: "" }, limit: 3 },
			tx: { op: "transactGet", items: [{ hashKey: literal, sortKey: SK }, src] },
		});
		const { results, complete } = await db.graphGetItems(first.retry!);
		expect(complete).toBe(true);
		expect(results).toMatchObject({ between: { count: 1 }, range: { count: 1 }, prefix: { count: 1 }, tx: { count: 2 } });
	});

	it("keeps each forEach with the operation that gives its elements", async () => {
		const db = newDB();
		const [slug, list, good, bad] = keysAcrossPartitions(db, 4, "lists");
		await db.putItem({ ...slug, data: { list: list.hashKey } });
		await db.putItem({ ...list, data: { hk: good.hashKey } });
		await db.putItem({ hashKey: list.hashKey, sortKey: "sk2", data: { hk: bad.hashKey } });
		await db.putItem({ ...good, data: { v: 1 } });
		await failSteps(db, bad);
		const ops = {
			slug: { op: "get", ...slug },
			items: { op: "query", hashKey: { from: "slug", path: "$.list" } },
			each: { op: "forEach", from: "items", do: { op: "get", hashKey: { expr: data("$.hk") }, sortKey: SK } },
			// It did not fail, but its elements are the items of the read of `items`.
			same: {
				op: "forEach",
				from: "items",
				do: { op: "get", hashKey: { expr: { ref: "hashKey" } }, sortKey: { expr: { ref: "sortKey" } } },
			},
			nested: { op: "forEach", from: "each", do: { op: "get", hashKey: { expr: { ref: "hashKey" } }, sortKey: SK } },
			skipped: { op: "forEach", from: "items", skipIf: { from: "slug", condition: { op: "true" } }, do: { op: "get", hashKey: "x" } },
			alone: { op: "get", hashKey: { from: "slug", path: "$.list" }, sortKey: SK },
		} satisfies Record<string, GraphOp>;
		const first = await db.graphGetItems({ ops, onFailure: "collect" });
		expect(first.results.each).toMatchObject({ outcome: "ok", count: 1, elements: [{ outcome: "ok" }, FAILED] });
		expect(first.results.nested).toEqual(DEPENDENCY_UNPROCESSED);
		expect(first.failures).toEqual([
			{ op: "each", index: 1, outcome: "unprocessed", code: "foreign_error" },
			{ op: "nested", outcome: "unprocessed", code: "dependency_unprocessed" },
		]);
		const { each, same, nested } = ops;
		expect(first.retry?.ops).toEqual({ items: { op: "query", hashKey: list.hashKey }, each, same, nested });
	});

	it("gives a forEach with includeInResult: false the outcome of an element that failed", async () => {
		const db = newDB();
		const [post, good, bad] = keysAcrossPartitions(db, 3, "hidden");
		await db.putItem({ ...post, data: { hks: [good.hashKey, bad.hashKey, null], mixed: [bad.hashKey, 5] } });
		await db.putItem({ ...good, data: { v: 1 } });
		await db.putItem({ ...bad, data: { v: 2 } });
		await failSteps(db, bad);
		const get = { op: "get", hashKey: { expr: element() }, sortKey: SK } as const;
		const ops = {
			post: { op: "get", ...post },
			each: { op: "forEach", from: "post", path: "$.hks", do: get, includeInResult: false },
			mixed: { op: "forEach", from: "post", path: "$.mixed", do: get, includeInResult: false },
		} satisfies Record<string, GraphOp>;

		const first = await db.graphGetItems({ ops, onFailure: "collect" });
		const keyInvalid = { outcome: "rejected", code: "read_graph_key_type_invalid" };
		expect(first.results.each).toEqual(FAILED);
		expect(first.results.mixed).toEqual({ ...keyInvalid, error_id: expect.any(String) });
		// `failures` has each element, and the call that failed counts also.
		expect(first.failures).toEqual([
			{ op: "each", index: 1, outcome: "unprocessed", code: "foreign_error" },
			{ op: "mixed", index: 0, outcome: "unprocessed", code: "foreign_error" },
			{ op: "mixed", index: 1, ...keyInvalid },
		]);
		expect(first.stats.stepRpcs).toBe(3);
		expect(first.retry?.ops).toEqual(ops);

		// An element that is skipped is not a failure.
		await failSteps(db, bad);
		const joined = await FokosDBStd.graphGetItemsWithRetry(db, { ops }, { ...oneAttempt, maxAttempts: 3 });
		expect(joined.results.each).toEqual({ outcome: "ok", count: 2 });
		expect(joined.results.mixed).toMatchObject(keyInvalid);
		expect(joined.failures).toEqual([{ op: "mixed", index: 1, ...keyInvalid }]);
		expect(joined).not.toHaveProperty("retry");
	});

	it("rejects what fails the same way again, and gives no retry for it", async () => {
		const db = newDB();
		await db.putItem({ hashKey: "a", data: { n: 7, list: ["ok", 5] } });
		const { results, failures, complete, retry } = await db.graphGetItems({
			ops: {
				a: { op: "get", hashKey: "a" },
				absent: { op: "get", hashKey: "absent", onNotFound: "fail" },
				after: { op: "get", hashKey: { from: "absent", path: "$.x" } },
				badKey: { op: "get", hashKey: { from: "a", path: "$.n" } },
				missing: { op: "get", hashKey: { from: "a", path: "$.nope" }, onMissing: "fail" },
				notArray: { op: "forEach", from: "a", path: "$.n", do: { op: "get", hashKey: { expr: element() } } },
				elements: { op: "forEach", from: "a", path: "$.list", do: { op: "get", hashKey: { expr: element() } } },
				afterElements: { op: "forEach", from: "elements", do: { op: "get", hashKey: "a" } },
				tx: { op: "transactGet", items: [{ hashKey: { from: "a", key: "hashKey" } }, { hashKey: "a" }] },
			},
			onFailure: "collect",
		});
		const rejected = (code: string) => ({ outcome: "rejected", code, error_id: expect.any(String) });
		expect(results).toEqual({
			a: expect.objectContaining({ outcome: "ok" }),
			absent: rejected("read_graph_item_not_found"),
			after: DEPENDENCY_REJECTED,
			badKey: rejected("read_graph_key_type_invalid"),
			missing: rejected("read_graph_missing_path"),
			notArray: rejected("for_each_not_array"),
			elements: {
				outcome: "ok",
				count: 0,
				elements: [expect.objectContaining({ outcome: "ok", count: 0 }), rejected("read_graph_key_type_invalid")],
			},
			afterElements: DEPENDENCY_REJECTED,
			tx: rejected("transact_duplicate_key"),
		});
		expect(failures).toHaveLength(8);
		expect(complete).toBe(false);
		expect(retry).toBeUndefined();
	});

	it("skips or rejects an operation from the parents that completed, before it reports a failed parent", async () => {
		const db = newDB();
		const [ok, lost] = keysAcrossPartitions(db, 2, "order");
		await db.putItem({ ...ok, data: { n: 7, v: "x", nothing: null, empty: "" } });
		await failSteps(db, lost);
		const fromLost = { from: "lost", path: "$.x" } as const;
		const between = (from: string) => ({ op: "between", lower: { from, path: "$.empty" }, upper: { from, path: "$.nothing" } }) as const;
		const { results, retry } = await db.graphGetItems({
			ops: {
				ok: { op: "get", ...ok },
				absent: { op: "get", hashKey: ok.hashKey, sortKey: "absent" },
				gone: { op: "get", hashKey: ok.hashKey, sortKey: "gone", onNotFound: "fail" },
				lost: { op: "get", ...lost },
				skipIf: { op: "get", hashKey: fromLost, skipIf: { from: "ok", condition: { op: "true" } } },
				notFound: { op: "get", hashKey: fromLost, sortKey: { from: "absent", path: "$.x" } },
				nullKey: { op: "get", hashKey: fromLost, sortKey: { from: "ok", path: "$.nothing" } },
				badKey: { op: "get", hashKey: fromLost, sortKey: { from: "ok", path: "$.n" } },
				// The first value that has no key or is not valid gives the outcome, also when no parent failed.
				emptyFirst: { op: "query", hashKey: fromLost, sortKeyCondition: between("ok") },
				emptyFirstOfOk: { op: "query", hashKey: ok.hashKey, sortKeyCondition: between("ok") },
				rejected: { op: "get", hashKey: fromLost, sortKey: { from: "gone", path: "$.n" } },
				unprocessed: { op: "get", hashKey: fromLost, sortKey: { from: "ok", path: "$.v" } },
			},
			onFailure: "collect",
		});
		expect(results).toMatchObject({
			lost: FAILED,
			skipIf: { outcome: "skipped", reason: "skip_if" },
			notFound: { outcome: "skipped", reason: "from_not_found" },
			nullKey: { outcome: "skipped", reason: "null_key" },
			badKey: { outcome: "rejected", code: "read_graph_key_type_invalid" },
			emptyFirst: { outcome: "rejected", code: "key_encode_empty" },
			emptyFirstOfOk: { outcome: "rejected", code: "key_encode_empty" },
			rejected: DEPENDENCY_REJECTED,
			unprocessed: DEPENDENCY_UNPROCESSED,
		});
		expect(retry?.ops).toEqual({ lost: { op: "get", ...lost }, unprocessed: { op: "get", hashKey: fromLost, sortKey: "x" } });
	});

	it("accepts an empty prefix from an item when another parent failed", async () => {
		const db = newDB();
		const [src, lost] = keysAcrossPartitions(db, 2, "empty-prefix");
		await db.putItem({ ...src, data: { prefix: "" } });
		await db.putItem({ ...lost, data: { hk: src.hashKey } });
		await failSteps(db, lost);
		const first = await db.graphGetItems({
			ops: {
				src: { op: "get", ...src },
				lost: { op: "get", ...lost },
				q: {
					op: "query",
					hashKey: { from: "lost", path: "$.hk" },
					sortKeyCondition: { op: "begins_with", prefix: { from: "src", path: "$.prefix" } },
				},
			},
			onFailure: "collect",
		});
		expect(first.retry?.ops.q).toMatchObject({ sortKeyCondition: { op: "begins_with", prefix: "" } });
		expect(await db.graphGetItems(first.retry!)).toMatchObject({ complete: true, results: { q: { count: 1 } } });
	});

	it("rejects a query when a range partition cannot give its part, unless the limit ends before the part", async () => {
		const db = makeDB({ rootTreesN: 1 });
		const sortKeys = Array.from({ length: 40 }, (_, i) => `s${String(i).padStart(2, "0")}`);
		await db.batchWriteItems({ items: sortKeys.map((sortKey, n) => ({ operation: "put", hashKey: "q", sortKey, data: { n } })) });
		await putItemWithBadNumber(db, { hashKey: "q", sortKey: "s39" });
		await splitOverRange(db, "q", ["s39"]);
		// A client with no cached routes sends the query to the router.
		const fresh = new FokosDB(db.options());
		const query = { op: "query", hashKey: "q", projection: [{ expr: { fn: "sqlite.abs", args: [data("$.n")] }, as: "n" }] } as const;
		const { results } = await fresh.graphGetItems({
			ops: { all: query, first: { ...query, limit: 5 }, last: { ...query, limit: 5, scanIndexForward: false } },
			onFailure: "collect",
		});
		const rejected = { outcome: "rejected", code: "expression_evaluation_failed", error_id: expect.any(String) };
		expect(results).toMatchObject({ all: rejected, first: { outcome: "ok", count: 5 }, last: rejected });
	});

	it("continues after a read that fails in a partition only with collect", async () => {
		const db = newDB();
		const [good, bad, after] = keysInOnePartition(db, 3, "partition");
		await db.putItem({ ...good, data: { n: 1 } });
		await db.putItem({ ...after, data: { n: 3 } });
		await putItemWithBadNumber(db, bad);
		const projection = [{ expr: { fn: "sqlite.abs", args: [data("$.n")] } as const, as: "n" }];
		const ops = {
			good: { op: "get", ...good, projection },
			bad: { op: "get", ...bad, projection },
			query: { op: "query", hashKey: bad.hashKey, projection },
			after: { op: "get", ...after, projection },
			next: { op: "get", hashKey: { from: "after", key: "hashKey" }, sortKey: SK },
		} satisfies Record<string, GraphOp>;
		await expect(db.graphGetItems({ ops })).rejects.toThrow(fokosErrorWith("expression_evaluation_failed", { graphGet: { op: "bad" } }));
		const { results, stats } = await db.graphGetItems({ ops, onFailure: "collect" });
		const rejected = { outcome: "rejected", code: "expression_evaluation_failed", error_id: expect.any(String) };
		expect(results).toMatchObject({ good: { count: 1 }, bad: rejected, query: rejected, after: { count: 1 }, next: { count: 1 } });
		expect(stats).toMatchObject({ waves: 1, stepRpcs: 1, localReads: 1 });
	});

	it("throws at once without collect, also when another partition does not answer yet", async () => {
		const db = makeDB({ controlled: true, rootTreesN: 8, retry: { baseDelayMs: 600_000, maxDelayMs: 600_001, maxAttempts: 2 } });
		const [absent, slow] = keysAcrossPartitions(db, 2, "at-once");
		await controlledPartition(db, slow).testTxResponse("apiGraphGetStep", { migrating: true, times: 1 });
		const call = db.graphGetItems({ ops: { a: { op: "get", ...absent, onNotFound: "fail" }, b: { op: "get", ...slow } } });
		await expect(call).rejects.toThrow(fokosErrorWith("read_graph_item_not_found", { graphGet: { op: "a" } }));
	});
});

describe.concurrent("FokosDBStd.graphGetItemsWithRetry", () => {
	it("joins the results and the partitions of all the calls", async () => {
		const db = newDB();
		const [list, good, bad] = keysAcrossPartitions(db, 3, "join");
		await db.putItem({ ...list, data: { hks: [good.hashKey, bad.hashKey] } });
		await db.putItem({ ...good, data: { v: 1 } });
		await db.putItem({ ...bad, data: { v: 2 } });
		// A name that is an integer comes first in an object.
		const ops = {
			list: { op: "get", ...list },
			"1": { op: "forEach", from: "list", path: "$.hks", do: { op: "get", hashKey: { expr: element() }, sortKey: SK } },
			tx: { op: "transactGet", items: [{ hashKey: { from: "list", key: "hashKey" }, sortKey: SK }, bad] },
		} satisfies Record<string, GraphOp>;
		const partitionOf = (result: { meta: { partitions: { servedByActorId: string }[] } }, index: number) =>
			result.meta.partitions[index].servedByActorId;
		await failSteps(db, bad, 2);
		await controlledPartition(db, bad).testTxResponse("txReadForTransaction", { error: "lost", times: 1 });
		const result = await FokosDBStd.graphGetItemsWithRetry(db, { ops }, { ...oneAttempt, maxAttempts: 5 });
		expect(result).toMatchObject({ complete: true, failures: [] });
		expect(result).not.toHaveProperty("retry");
		const each = result.results["1"];
		const { tx } = result.results;
		if (each.outcome !== "ok" || tx.outcome !== "ok" || result.results.list.outcome !== "ok") {
			throw new Error("an operation failed");
		}
		const [first, second] = each.elements;
		if (first.outcome !== "ok" || second.outcome !== "ok") {
			throw new Error("an element failed");
		}
		expect([first.item?.data, second.item?.data]).toEqual([{ v: 1 }, { v: 2 }]);
		const actorOf = (key: typeof bad) => controlledPartition(db, key).id.toString();
		expect(partitionOf(result, first.partitionIndex)).toBe(actorOf(good));
		expect(partitionOf(result, second.partitionIndex)).toBe(actorOf(bad));
		expect(partitionOf(result, result.results.list.partitionIndex)).toBe(actorOf(list));
		expect(tx.items.map(({ partitionIndex }) => partitionOf(result, partitionIndex))).toEqual([actorOf(list), actorOf(bad)]);
	});

	it("keeps an operation that is ok when a retry cannot read it again", async () => {
		const db = newDB();
		const [list, bad] = keysAcrossPartitions(db, 2, "keep");
		await db.putItem({ ...list, data: { hks: [bad.hashKey, list.hashKey] } });
		await failSteps(db, bad);
		const ops = {
			list: { op: "get", ...list },
			each: { op: "forEach", from: "list", path: "$.hks", do: { op: "get", hashKey: { expr: element() }, sortKey: SK } },
		} satisfies Record<string, GraphOp>;
		let calls = 0;
		const reader = {
			graphGetItems: async (opts: never) => {
				if (++calls === 2) {
					await failSteps(db, list);
				}
				return await db.graphGetItems(opts);
			},
		} as Pick<typeof db, "graphGetItems">;
		const result = await FokosDBStd.graphGetItemsWithRetry(reader, { ops }, { ...oneAttempt, maxAttempts: 2 });
		expect(result.results).toMatchObject({
			list: { outcome: "ok", count: 1 },
			each: { outcome: "ok", count: 1, elements: [FAILED, { count: 1 }] },
		});
		expect(result.failures).toEqual([{ op: "each", index: 0, outcome: "unprocessed", code: "foreign_error" }]);
		expect(Object.keys(result.retry!.ops)).toEqual(["list", "each"]);
		expect(await FokosDBStd.graphGetItemsWithRetry(db, result.retry!)).toMatchObject({ complete: true });
	});

	it("does not retry a read that is too large alone, or another rejected operation", async () => {
		const db = newDB();
		const [big, small] = keysInOnePartition(db, 2, "stuck");
		// 14 items of 2 MiB on the wire are more than 24 MiB.
		for (let i = 0; i < 14; i++) {
			await db.putItem({ hashKey: big.hashKey, sortKey: `${i}`, data: "x".repeat(1000 * 1024) });
		}
		const before = (await txCalls(db, [big], "apiGraphGetStep")).length;
		const result = await FokosDBStd.graphGetItemsWithRetry(
			db,
			{
				ops: {
					all: { op: "query", hashKey: big.hashKey },
					each: { op: "forEach", from: "all", do: { op: "get", hashKey: { expr: { ref: "hashKey" } }, sortKey: "0" } },
					small: { op: "get", ...small, onNotFound: "fail" },
				},
			},
			{ ...oneAttempt, maxAttempts: 10 },
		);
		expect(result.failures).toEqual([
			{ op: "all", outcome: "rejected", code: "response_too_large", limitBytes: 24 * 1024 * 1024 },
			{ op: "each", outcome: "rejected", code: "dependency_rejected" },
			{ op: "small", outcome: "rejected", code: "read_graph_item_not_found" },
		]);
		// "small" does not fit after "all", so one graph makes two calls.
		expect((await txCalls(db, [big], "apiGraphGetStep")).length - before).toBe(2);
	});
});
