/**
 * `graphGetItems`: the validation of the graph, the waves of `apiGraphGetStep`, the derived values that
 * the partitions compute, `each`, the skip rules, and the errors.
 */
import { describe, expect, it, vi } from "vitest";
import { FokosDB } from "../src/client/db.js";
import { FokosDBStd } from "../src/client/fokos-std.js";
import { FokosError, FokosUnavailableError } from "../src/shared/errors.js";
import { SHARDING_UNAVAILABLE_CODES } from "../src/sharding/errors.js";
import type { GraphInternalOptions } from "../src/client/graph-executor.js";
import type { GraphGetItemsOptions, GraphGetItemsResult, GraphOp } from "../src/shared/graph/types.js";
import { kb, TARGET_WAIT } from "./partition-do/helpers.js";
import { TestPartition } from "./partition-do/partition-harness.js";
import { fokosErrorWith } from "./errors-matchers.js";
import { controlledPartition, keysAcrossPartitions, makeDB, partitionNameOf, partitionRouter } from "./transactions/tx-helpers.js";

const data = (path: string) => ({ ref: "data" as const, path });

async function errorOf(fn: () => Promise<unknown>): Promise<FokosError> {
	try {
		await fn();
	} catch (e) {
		expect(FokosError.is(e), String(e)).toBe(true);
		return e as FokosError;
	}
	throw new Error("expected an error");
}

/** The `data` of each item of a result, for a short check. */
function dataOf(result: unknown): unknown {
	const r = result as { item?: { data?: unknown }; items?: Array<{ data?: unknown }>; elements?: unknown[] };
	if (r.elements) {
		return r.elements.map(dataOf);
	}
	if (r.items) {
		return r.items.map((item) => item.data);
	}
	return r.item?.data;
}

/**
 * The options that turn the continuation in the partitions off: each read then comes back to the
 * Worker, so the waves are the levels of the graph.
 */
function workerOnly(opts: GraphGetItemsOptions): GraphGetItemsOptions {
	return { ...opts, localContinuation: false } as GraphInternalOptions & GraphGetItemsOptions;
}

/** A result without its partition indexes, which depend on the order of the answers. */
function withoutPartitions(value: unknown): unknown {
	if (Array.isArray(value)) {
		return value.map(withoutPartitions);
	}
	if (value === null || typeof value !== "object" || value instanceof Uint8Array) {
		return value;
	}
	return Object.fromEntries(Object.entries(value).filter(([k]) => k !== "partitionIndex").map(([k, v]) => [k, withoutPartitions(v)]));
}

async function seedBlog(db: FokosDB): Promise<void> {
	await Promise.all([
		db.putItem({ hashKey: "slug#hello-world", data: { postKey: "post#42" } }),
		db.putItem({
			hashKey: "post#42",
			sortKey: "meta",
			data: {
				title: "Hello",
				authorId: "user#ada",
				related: [{ id: "17" }, { id: "33", draft: true }, { id: "99" }, { other: 1 }],
				tags: ["cloudflare", "databases"],
			},
		}),
		...[1, 2, 3].map((i) => db.putItem({ hashKey: "post#42", sortKey: `comment#${i}`, data: { text: `c${i}` } })),
		db.putItem({ hashKey: "user#ada", sortKey: "profile", data: { name: "Ada" } }),
		db.putItem({ hashKey: "post#17", sortKey: "meta", data: { title: "Seventeen", commentCount: 2 } }),
		db.putItem({ hashKey: "post#17", sortKey: "comment#1", data: { text: "a" } }),
		db.putItem({ hashKey: "post#17", sortKey: "comment#2", data: { text: "b" } }),
		db.putItem({ hashKey: "post#17", sortKey: "comment#3", data: { text: "c" } }),
		db.putItem({ hashKey: "post#33", sortKey: "meta", data: { title: "Draft" } }),
		db.putItem({ hashKey: "tag#cloudflare", sortKey: "p1", data: { t: "cf1" } }),
		db.putItem({ hashKey: "tag#cloudflare", sortKey: "p2", data: { t: "cf2" } }),
		db.putItem({ hashKey: "tag#databases", sortKey: "p1", data: { t: "db1" } }),
	]);
}

const BLOG = {
	slug: { op: "get", hashKey: "slug#hello-world", onNotFound: "fail", includeInResult: false },
	post: { op: "get", hashKey: { from: "slug", path: "$.postKey" }, sortKey: "meta" },
	comments: {
		op: "query",
		hashKey: { from: "post", key: "hashKey" },
		sortKeyCondition: { op: "begins_with", prefix: "comment#" },
		scanIndexForward: false,
		limit: 2,
	},
	author: { op: "get", hashKey: { from: "post", path: "$.authorId" }, sortKey: "profile" },
	related: {
		op: "get",
		each: { from: "post", path: "$.related" },
		skipIf: { condition: { op: "eq", args: [data("$.draft"), { val: true }] } },
		hashKey: { path: "$.id", prefix: "post#" },
		sortKey: "meta",
		projection: [{ expr: data("$.title"), as: "title" }],
	},
	relatedComments: {
		op: "query",
		each: { from: "related" },
		skipIf: { condition: { op: "eq", args: [data("$.commentCount"), { val: 0 }] } },
		hashKey: { key: "hashKey" },
		sortKeyCondition: { op: "begins_with", prefix: "comment#" },
		scanIndexForward: false,
		limit: 2,
	},
	moreFromTags: {
		op: "query",
		each: { from: "post", path: "$.tags" },
		hashKey: { path: "$", prefix: "tag#" },
		scanIndexForward: false,
		limit: 3,
	},
	nextInSeries: {
		op: "query",
		hashKey: { from: "post", path: "$.seriesId" },
		sortKeyCondition: { op: "gt", value: { from: "post", path: "$.seriesPart", prefix: "part#" } },
		limit: 1,
		skipIf: { from: "post", condition: { op: "not_exists", args: [data("$.seriesId")] } },
	},
} satisfies Record<string, GraphOp>;

describe.concurrent("FokosDB.graphGetItems", () => {
	it("reads the page of a blog post in one call, one wave for each level", async () => {
		const db = makeDB();
		await seedBlog(db);

		const { results, stats, meta } = await db.graphGetItems({ ops: BLOG });

		expect(results.slug).toEqual({ outcome: "ok", count: 1 });
		expect(results.post).toMatchObject({
			outcome: "ok",
			count: 1,
			item: { hashKey: "post#42", sortKey: "meta", data: { title: "Hello" } },
		});
		expect(dataOf(results.comments)).toEqual([{ text: "c3" }, { text: "c2" }]);
		expect(results.comments).toMatchObject({ outcome: "ok", count: 2, scannedCount: 2 });
		expect(dataOf(results.author)).toEqual({ name: "Ada" });
		// The draft is skipped, post#99 is absent, and the element without an id has no key.
		expect(results.related).toEqual({
			outcome: "ok",
			count: 1,
			elements: [
				{ outcome: "ok", count: 1, partitionIndex: expect.any(Number), item: { kind: "projected", data: { title: "Seventeen" } } },
				{ outcome: "skipped", reason: "skip_if" },
				{ outcome: "ok", count: 0, partitionIndex: expect.any(Number) },
				{ outcome: "skipped", reason: "null_key" },
			],
		});
		expect(results.relatedComments).toMatchObject({
			outcome: "ok",
			count: 2,
			elements: [
				{ outcome: "ok", count: 2 },
				{ outcome: "skipped", reason: "from_skipped" },
				{ outcome: "skipped", reason: "from_not_found" },
				{ outcome: "skipped", reason: "from_skipped" },
			],
		});
		expect(dataOf(results.relatedComments)).toEqual([[{ text: "c" }, { text: "b" }], undefined, undefined, undefined]);
		expect(dataOf(results.moreFromTags)).toEqual([[{ t: "cf2" }, { t: "cf1" }], [{ t: "db1" }]]);
		expect(results.nextInSeries).toEqual({ outcome: "skipped", reason: "skip_if" });
		// A partition continues the graph below its reads, so a read can need no wave of its own.
		expect(stats.waves).toBeLessThanOrEqual(4);
		expect(stats).toMatchObject({ itemsRead: 1 + 1 + 2 + 1 + 1 + 2 + 3 });
		expect(stats.bytesRead).toBeGreaterThan(0);
		const post = results.post as { partitionIndex: number };
		expect(meta.partitions[post.partitionIndex]).toMatchObject({ servedByActorId: expect.any(String) });

		// slug, then post, then comments, author, related, and moreFromTags, then relatedComments.
		const off = await db.graphGetItems(workerOnly({ ops: BLOG }));
		expect(off.stats).toMatchObject({ waves: 4, localReads: 0, itemsRead: stats.itemsRead, bytesRead: stats.bytesRead });
		expect(off.stats.stepRpcs).toBeGreaterThanOrEqual(4);
		expect(off.stats.stepRpcs).toBeGreaterThanOrEqual(stats.stepRpcs);
		expect(withoutPartitions(off.results)).toEqual(withoutPartitions(results));
	});

	it("types each result from its operation", async () => {
		const db = makeDB();
		await db.putItem({ hashKey: "t", data: { list: ["a"] } });
		const {
			results,
		}: GraphGetItemsResult<{
			one: { op: "get"; hashKey: string };
			many: { op: "query"; each: { from: "one"; path: "$.list" }; hashKey: { path: "$" } };
		}> = await db.graphGetItems({
			ops: { one: { op: "get", hashKey: "t" }, many: { op: "query", each: { from: "one", path: "$.list" }, hashKey: { path: "$" } } },
		});
		if (results.one.outcome === "ok") {
			expect(results.one.count).toBe(1);
		}
		if (results.many.outcome === "ok" && "elements" in results.many && results.many.elements) {
			expect(results.many.elements).toHaveLength(1);
		}
	});

	it("refuses a graph that is not valid, before any I/O", async () => {
		const db = makeDB();
		const cases: Array<[Record<string, GraphOp>, Record<string, unknown>?]> = [
			[
				{ a: { op: "get", hashKey: { from: "b", path: "$.k" } }, b: { op: "get", hashKey: { from: "a", path: "$.k" } } },
				{ ops: ["a", "b"] },
			],
			[{ a: { op: "get", hashKey: { from: "nope", path: "$.k" } } }, { graphGet: { op: "a" } }],
			[{ a: { op: "get", hashKey: { from: "a", path: "$.k" } } }],
			[{ a: { op: "query", hashKey: "x" }, b: { op: "get", hashKey: { from: "a", path: "$.k" } } }, { graphGet: { op: "b" } }],
			[{ a: { op: "get", hashKey: { path: "$.k" } } }],
			[
				{
					a: { op: "get", hashKey: "a" },
					b: { op: "get", hashKey: "b" },
					c: {
						op: "get",
						hashKey: {
							concat: [
								{ from: "a", path: "$.x" },
								{ from: "b", path: "$.y" },
							],
						},
					},
				},
			],
			[
				{
					a: { op: "query", hashKey: "a" },
					s: { op: "get", hashKey: "s" },
					c: { op: "get", each: { from: "a" }, hashKey: { from: "s", path: "$.u" } },
				},
			],
			[{ a: { op: "query", hashKey: "a" }, c: { op: "get", each: { from: "a" }, hashKey: { from: "a", path: "$.u" } } }],
			[{ a: { op: "get", hashKey: "a" }, c: { op: "get", each: { from: "a", path: "$.l" }, hashKey: { key: "hashKey" } } }],
			[{ a: { op: "get", hashKey: "a", index: "byX" } as unknown as GraphOp }],
			[
				{
					a: { op: "get", hashKey: "a" },
					t: { op: "transactGet", each: { from: "a", path: "$.l" }, items: [{ hashKey: "x" }] } as unknown as GraphOp,
				},
			],
			[{ a: { op: "query", hashKey: "a", limit: 0 } }],
			[{ a: { op: "nope", hashKey: "a" } as unknown as GraphOp }],
			[
				{
					a: { op: "query", hashKey: "a" },
					b: { op: "query", each: { from: "a" }, hashKey: { key: "hashKey" } },
					c: { op: "get", each: { from: "b" }, hashKey: "x" },
				},
			],
		];
		for (const [ops, attributes] of cases) {
			await expect(db.graphGetItems({ ops }), JSON.stringify(ops)).rejects.toThrow(fokosErrorWith("graph_invalid", attributes));
		}
		await expect(db.graphGetItems({ ops: { a: { op: "get", hashKey: "a", projection: [] } } })).rejects.toThrow(
			fokosErrorWith("expression_invalid"),
		);
	});

	it("skips a dependent of an absent item, and fails the graph with onNotFound: fail", async () => {
		const db = makeDB();
		const ops = {
			a: { op: "get", hashKey: "absent" },
			b: { op: "get", hashKey: { from: "a", path: "$.k" } },
			c: { op: "get", hashKey: { from: "b", path: "$.k" } },
		} satisfies Record<string, GraphOp>;
		const { results } = await db.graphGetItems({ ops });
		expect(results).toEqual({
			a: { outcome: "ok", count: 0, partitionIndex: 0 },
			b: { outcome: "skipped", reason: "from_not_found" },
			c: { outcome: "skipped", reason: "from_skipped" },
		});

		const err = await errorOf(() => db.graphGetItems({ ops: { ...ops, a: { ...ops.a, onNotFound: "fail" } } }));
		expect(err.code).toBe("graph_item_not_found");
		expect(err.attributes.graphGet).toEqual({ op: "a" });
		expect((err as FokosError & { meta?: unknown }).meta).toMatchObject({ partitions: [expect.anything()] });
	});

	it("skips with missing_path and null_key, and fails with onMissing: fail and a key that cannot be a key", async () => {
		const db = makeDB();
		await db.putItem({ hashKey: "src", data: { nul: null, num: 7, obj: { a: 1 }, list: "not a list" } });
		await db.putItem({ hashKey: "user#7", data: { ok: true } });
		const read = async (ops: Record<string, GraphOp>): Promise<Record<string, unknown>> =>
			(await db.graphGetItems({ ops: { src: { op: "get", hashKey: "src" } as GraphOp, ...ops } })).results;

		expect((await read({ d: { op: "get", hashKey: { from: "src", path: "$.absent" } } })).d).toEqual({
			outcome: "skipped",
			reason: "missing_path",
		});
		expect((await read({ d: { op: "get", hashKey: { from: "src", path: "$.nul" } } })).d).toEqual({
			outcome: "skipped",
			reason: "null_key",
		});
		expect((await read({ d: { op: "get", hashKey: { from: "src", path: "$.absent", prefix: "x#" } } })).d).toEqual({
			outcome: "skipped",
			reason: "missing_path",
		});
		// A number joins the text around it as its decimal text.
		expect(dataOf((await read({ d: { op: "get", hashKey: { from: "src", path: "$.num", prefix: "user#" } } })).d)).toEqual({ ok: true });

		const missing = await errorOf(() => read({ d: { op: "get", hashKey: { from: "src", path: "$.absent" }, onMissing: "fail" } }));
		expect(missing.code).toBe("graph_missing_path");
		expect(missing.attributes.graphGet).toEqual({ op: "d" });
		for (const path of ["$.num", "$.obj"]) {
			const invalid = await errorOf(() => read({ d: { op: "get", hashKey: { from: "src", path } } }));
			expect(invalid.code, path).toBe("graph_invalid_key");
		}
		const empty = await errorOf(() => read({ d: { op: "get", hashKey: { from: "src", path: "$.list", suffix: "" }, sortKey: "" } }));
		expect(empty.code).toBe("graph_invalid_key");
		expect(empty.attributes.keyCode).toBe("sort_key_empty");

		const notArray = await errorOf(() => read({ d: { op: "get", each: { from: "src", path: "$.list" }, hashKey: { path: "$" } } }));
		expect(notArray.code).toBe("graph_each_not_array");
		expect((await read({ d: { op: "get", each: { from: "src", path: "$.absent" }, hashKey: { path: "$" } } })).d).toEqual({
			outcome: "skipped",
			reason: "missing_path",
		});
	});

	it("runs each over a query, a transactGet with derived keys, and includeInResult: false", async () => {
		const db = makeDB();
		await Promise.all([
			db.putItem({ hashKey: "user#7", sortKey: "order#123", data: { paymentId: "pay#9" } }),
			...[1, 2, 3].map((i) => db.putItem({ hashKey: "user#7", sortKey: `order#123#line#${i}`, data: { productId: String(i * 10) } })),
			db.putItem({ hashKey: "product#10", sortKey: "meta", data: { name: "ten" } }),
			db.putItem({ hashKey: "product#30", sortKey: "meta", data: { name: "thirty" } }),
			db.putItem({ hashKey: "pay#9", sortKey: "payment", data: { amount: 5 } }),
		]);
		const { results, stats } = await db.graphGetItems(workerOnly({
			ops: {
				order: { op: "get", hashKey: "user#7", sortKey: "order#123", onNotFound: "fail" },
				lines: {
					op: "query",
					hashKey: { from: "order", key: "hashKey" },
					sortKeyCondition: { op: "begins_with", prefix: { from: "order", key: "sortKey", suffix: "#line#" } },
					includeInResult: false,
				},
				products: { op: "get", each: { from: "lines" }, hashKey: { path: "$.productId", prefix: "product#" }, sortKey: "meta" },
				payment: {
					op: "transactGet",
					items: [
						{ hashKey: { from: "order", path: "$.paymentId" }, sortKey: "payment" },
						{ hashKey: { from: "order", path: "$.paymentId" }, sortKey: "refunds" },
					],
				},
			},
		}));
		expect(results.lines).toEqual({ outcome: "ok", count: 3 });
		expect(dataOf(results.products)).toEqual([{ name: "ten" }, undefined, { name: "thirty" }]);
		expect(results.products).toMatchObject({ count: 2 });
		expect(results.payment).toMatchObject({
			outcome: "ok",
			count: 1,
			items: [{ item: { data: { amount: 5 } }, partitionIndex: expect.any(Number) }, { partitionIndex: expect.any(Number) }],
		});
		expect(stats.waves).toBe(3);
	});

	it("fails the graph with the error of a step, and names the operation", async () => {
		const db = makeDB({ controlled: true });
		const [first, second] = keysAcrossPartitions(db, 2, "graph-fail");
		await db.putItem({ ...first, data: { next: second.hashKey } });
		const ops = {
			a: { op: "get", ...first },
			b: { op: "get", hashKey: { from: "a", path: "$.next" }, sortKey: second.sortKey },
		} satisfies Record<string, GraphOp>;
		await controlledPartition(db, second).testTxResponse("apiGraphGetStep", { error: "Network connection lost.", times: 1 });
		const transport = await errorOf(() => db.graphGetItems({ ops }));
		expect(transport.attributes.graphGet).toEqual({ op: "b" });
		expect((transport as FokosError & { meta?: { partitions: unknown[] } }).meta?.partitions).toHaveLength(1);

		// A failure in the answer keeps the class and the code of its error.
		const migrating = new FokosUnavailableError(SHARDING_UNAVAILABLE_CODES.partition_migrating, { message: "split" });
		await controlledPartition(db, second).testTxResponse("apiGraphGetStep", {
			value: {
				value: {
					answers: [],
					failed: [{ opIndexes: [0], code: "partition_migrating", partitionIndex: 0, error: FokosError.toWire(migrating) }],
					partitions: [{ actorId: "stand-in", hashDepth: 0 }],
				},
				routing: {
					servedBy: [
						{ ref: { partitionId: "00", doName: "stand-in" }, actorId: "stand-in", hashDepth: 0, rangeDepth: 0, role: "executed" },
					],
					forwardCount: 0,
					servedByTruncated: false,
				},
			},
			times: 1,
		});
		const failed = await errorOf(() => db.graphGetItems({ ops }));
		expect(failed).toBeInstanceOf(FokosUnavailableError);
		expect(failed.code).toBe("partition_migrating");
		expect(failed.error_id).toBe(migrating.error_id);
		expect(failed.attributes.graphGet).toEqual({ op: "b" });

		const { results } = await db.graphGetItems({ ops });
		expect(results.b).toEqual({ outcome: "ok", count: 0, partitionIndex: 1 });
	});

	it("reads the same key for two elements, and answers an each over an empty array", async () => {
		const db = makeDB();
		await db.putItem({ hashKey: "src", data: { same: ["k", "k"], none: [] } });
		await db.putItem({ hashKey: "k", data: { n: 1 } });
		const { results } = await db.graphGetItems({
			ops: {
				src: { op: "get", hashKey: "src" },
				same: { op: "get", each: { from: "src", path: "$.same" }, hashKey: { path: "$" } },
				sameQuery: { op: "query", each: { from: "src", path: "$.same" }, hashKey: { path: "$" } },
				none: { op: "get", each: { from: "src", path: "$.none" }, hashKey: { path: "$" } },
				noneAfter: { op: "query", each: { from: "none" }, hashKey: { key: "hashKey" } },
			},
		});
		expect(dataOf(results.same)).toEqual([{ n: 1 }, { n: 1 }]);
		expect(dataOf(results.sameQuery)).toEqual([[{ n: 1 }], [{ n: 1 }]]);
		expect(results.none).toEqual({ outcome: "ok", count: 0, elements: [] });
		expect(results.noneAfter).toEqual({ outcome: "ok", count: 0, elements: [] });
	});

	it("reads many partitions in one wave, with one step for each partition", async () => {
		const db = makeDB();
		const keys = keysAcrossPartitions(db, 4, "graph-fan");
		await db.putItem({ hashKey: "list", data: { keys: keys.map((k) => k.hashKey) } });
		await Promise.all(keys.map((k, i) => db.putItem({ hashKey: k.hashKey, data: { i } })));
		const { results, stats } = await db.graphGetItems({
			ops: { list: { op: "get", hashKey: "list" }, each: { op: "get", each: { from: "list", path: "$.keys" }, hashKey: { path: "$" } } },
		});
		expect(dataOf(results.each)).toEqual([{ i: 0 }, { i: 1 }, { i: 2 }, { i: 3 }]);
		expect(stats.waves).toBe(2);
		const names = new Set(keys.map((k) => partitionNameOf(db, { hashKey: k.hashKey })));
		expect(stats.stepRpcs).toBeLessThanOrEqual(1 + names.size);
	});

	it("reads a query of a promoted hash key over its range tree, and computes the values of its items", async () => {
		const db = new FokosDB({
			table: { name: `graph.${crypto.randomUUID()}`, ns: "PARTITION_DO", nsTx: "TRANSACTION_COORDINATOR_DO", rootTreesN: 1, hashSplitN: 2 },
			rangeSplitN: 2,
			rangeSplitConditions: { maxSizeMb: 1 },
		});
		await Promise.all([
			...[1, 2, 3, 4].map((i) => db.putItem({ hashKey: "feed", sortKey: `e${i}`, data: { target: `t${i}` } })),
			...[1, 2, 3, 4].map((i) => db.putItem({ hashKey: `t${i}`, data: { n: i } })),
		]);
		const ops = {
			feed: { op: "query", hashKey: "feed", sortKeyCondition: { op: "begins_with", prefix: "e" }, limit: 3, includeInResult: false },
			targets: { op: "get", each: { from: "feed" }, hashKey: { path: "$.target" } },
		} satisfies Record<string, GraphOp>;
		const before = await db.graphGetItems({ ops });
		expect(dataOf(before.results.targets)).toEqual([{ n: 1 }, { n: 2 }, { n: 3 }]);

		const root = TestPartition.at(partitionRouter(db).rootContext(kb("feed")));
		await root.rpc.debugForcePromoteKey(root.ctx, { hashKey: kb("feed") });
		const rangeRoot = await root.awaitPromoted("feed");
		await rangeRoot.triggerRangeSplit((i) => `f${String(i).padStart(4, "0")}`);
		await rangeRoot.awaitSplitCompleted();

		const after = await db.graphGetItems({ ops });
		expect(after.results.feed).toEqual({ outcome: "ok", count: 3 });
		expect(dataOf(after.results.targets)).toEqual([{ n: 1 }, { n: 2 }, { n: 3 }]);
	});

	it("continues the graph in the partition of its reads, so a chain in one partition takes one wave", async () => {
		const db = makeDB({ rootTreesN: 1 });
		await Promise.all([
			db.putItem({ hashKey: "a", data: { next: "b" } }),
			db.putItem({ hashKey: "b", data: { list: ["c", "d"] } }),
			db.putItem({ hashKey: "c", data: { n: 1 } }),
			db.putItem({ hashKey: "c", sortKey: "x", data: { n: 2 } }),
		]);
		const ops = {
			a: { op: "get", hashKey: "a", includeInResult: false },
			b: { op: "get", hashKey: { from: "a", path: "$.next" } },
			each: { op: "get", each: { from: "b", path: "$.list" }, hashKey: { path: "$" } },
			after: { op: "query", each: { from: "each" }, hashKey: { key: "hashKey" } },
		} satisfies Record<string, GraphOp>;
		const on = await db.graphGetItems({ ops });
		expect(on.stats).toMatchObject({ waves: 1, stepRpcs: 1, localReads: 1 + 2 + 1 });
		expect(dataOf(on.results.after)).toEqual([[{ n: 1 }, { n: 2 }], undefined]);
		expect(on.results.after).toMatchObject({ elements: [{ outcome: "ok" }, { outcome: "skipped", reason: "from_not_found" }] });

		const off = await db.graphGetItems(workerOnly({ ops }));
		expect(off.stats).toMatchObject({ waves: 4, stepRpcs: 4, localReads: 0 });
		expect(withoutPartitions(off.results)).toEqual(withoutPartitions(on.results));

		// An absent item of a read that a partition continued fails the graph as on the Worker.
		const fail = await errorOf(() => db.graphGetItems({ ops: { ...ops, b: { ...ops.b, hashKey: "absent", onNotFound: "fail" } } }));
		expect(fail.code).toBe("graph_item_not_found");
		expect(fail.attributes.graphGet).toEqual({ op: "b" });
	});

	it("continues only with the reads that the partition owns, and sends the rest from the Worker", async () => {
		const db = makeDB();
		const byPartition = new Map<string, string[]>();
		for (let i = 0; [...byPartition.values()].filter((keys) => keys.length >= 2).length === 0 || byPartition.size < 2; i++) {
			const hashKey = `graph-own-${i}`;
			const name = partitionNameOf(db, { hashKey });
			byPartition.set(name, [...(byPartition.get(name) ?? []), hashKey]);
		}
		const [there, next] = [...byPartition.values()].find((keys) => keys.length >= 2)!;
		const [here] = [...byPartition.values()].find((keys) => keys[0] !== there)!;
		await Promise.all([
			db.putItem({ hashKey: here, data: { next: there } }),
			db.putItem({ hashKey: there, data: { next } }),
			db.putItem({ hashKey: next, data: { n: 1 } }),
		]);
		const { results, stats } = await db.graphGetItems({
			ops: {
				here: { op: "get", hashKey: here },
				there: { op: "get", hashKey: { from: "here", path: "$.next" } },
				next: { op: "get", hashKey: { from: "there", path: "$.next" } },
			},
		});
		expect(dataOf(results.next)).toEqual({ n: 1 });
		expect(stats).toMatchObject({ waves: 2, stepRpcs: 2, localReads: 1 });
	});

	it("collects a failed step: its branch is unprocessed, and retry reads only what is missing", async () => {
		const db = makeDB({ controlled: true });
		const [first, second] = keysAcrossPartitions(db, 2, "graph-collect");
		await db.putItem({ ...first, data: { next: second.hashKey } });
		await db.putItem({ ...second, data: { n: 2 } });
		const ops = {
			a: { op: "get", ...first },
			b: { op: "get", hashKey: { from: "a", path: "$.next" }, sortKey: second.sortKey },
			c: { op: "query", hashKey: { from: "b", key: "hashKey" } },
			other: { op: "query", hashKey: first.hashKey },
		} satisfies Record<string, GraphOp>;
		await controlledPartition(db, second).testTxResponse("apiGraphGetStep", { error: "Network connection lost.", times: 1 });
		const failed = await db.graphGetItems({ ops, onFailure: "collect" });
		expect(failed.complete).toBe(false);
		expect(failed.results.b).toMatchObject({ outcome: "unprocessed", code: expect.any(String), error_id: expect.any(String) });
		expect(failed.results.c).toEqual({ outcome: "unprocessed", code: "dependency_unprocessed" });
		expect(dataOf(failed.results.other)).toEqual([{ next: second.hashKey }]);
		expect(failed.failures).toEqual([
			{ op: "b", outcome: "unprocessed", code: (failed.results.b as { code: string }).code },
			{ op: "c", outcome: "unprocessed", code: "dependency_unprocessed" },
		]);
		expect(Object.keys(failed.retry!.given!).sort()).toEqual(["a", "other"]);

		const retried = await db.graphGetItems(failed.retry!);
		expect(retried.complete).toBe(true);
		expect(retried.failures).toEqual([]);
		expect(retried.retry).toBeUndefined();
		expect(dataOf(retried.results.b)).toEqual({ n: 2 });
		expect(dataOf(retried.results.c)).toEqual([{ n: 2 }]);
		// The given results keep their items, and their partitions are in the meta of the retry.
		expect(withoutPartitions(retried.results.a)).toEqual(withoutPartitions(failed.results.a));
		expect(retried.meta.partitions[(retried.results.a as { partitionIndex: number }).partitionIndex]).toMatchObject({
			servedByActorId: failed.meta.partitions[(failed.results.a as { partitionIndex: number }).partitionIndex].servedByActorId,
		});
		// Only b and c are read again.
		expect(retried.stats.itemsRead).toBe(2);
	});

	it("collects rejected instances, with dependency_rejected below them, and keeps the other elements", async () => {
		const db = makeDB();
		await db.putItem({ hashKey: "src", data: { keys: ["x", 7, "y"], absent: "nope" } });
		await db.putItem({ hashKey: "x", data: { n: 1 } });
		await db.putItem({ hashKey: "y", data: { n: 2 } });
		const ops = {
			src: { op: "get", hashKey: "src" },
			each: { op: "get", each: { from: "src", path: "$.keys" }, hashKey: { path: "$" } },
			after: { op: "query", each: { from: "each" }, hashKey: { key: "hashKey" } },
			missing: { op: "get", hashKey: { from: "src", path: "$.absent" }, onNotFound: "fail" },
			belowMissing: { op: "get", hashKey: { from: "missing", key: "hashKey" } },
		} satisfies Record<string, GraphOp>;
		const thrown = await errorOf(() => db.graphGetItems({ ops }));
		expect(["graph_invalid_key", "graph_item_not_found"]).toContain(thrown.code);

		const { results, complete, failures, retry } = await db.graphGetItems({ ops, onFailure: "collect" });
		expect(complete).toBe(false);
		expect(results.each).toMatchObject({
			outcome: "ok",
			count: 2,
			elements: [{ outcome: "ok" }, { outcome: "rejected", code: "graph_invalid_key", error_id: expect.any(String) }, { outcome: "ok" }],
		});
		expect(results.after).toMatchObject({
			count: 2,
			elements: [{ outcome: "ok" }, { outcome: "rejected", code: "dependency_rejected" }, { outcome: "ok" }],
		});
		expect(results.missing).toMatchObject({ outcome: "rejected", code: "graph_item_not_found", attributes: { graphGet: { op: "missing" } } });
		expect(results.belowMissing).toEqual({ outcome: "rejected", code: "dependency_rejected" });
		expect(failures).toEqual([
			{ op: "each", index: 1, outcome: "rejected", code: "graph_invalid_key" },
			{ op: "after", index: 1, outcome: "rejected", code: "dependency_rejected" },
			{ op: "missing", outcome: "rejected", code: "graph_item_not_found" },
			{ op: "belowMissing", outcome: "rejected", code: "dependency_rejected" },
		]);
		expect(Object.keys(retry!.given!)).toEqual(["src"]);
		const std = await FokosDBStd.graphGetItemsWithRetry(db, { ops });
		expect(std.failures).toEqual(failures);
	});

	it("refuses a given that does not come from a result of the same operation", async () => {
		const db = makeDB();
		const ops = { a: { op: "get", hashKey: "a" }, b: { op: "get", hashKey: { from: "a", path: "$.next" } } } satisfies Record<string, GraphOp>;
		const err = await errorOf(() => db.graphGetItems({ ops, given: { a: { graphGiven: "opaque" } } }));
		expect(err.code).toBe("graph_invalid");
		expect(err.attributes.graphGet).toEqual({ op: "a" });
		expect((await errorOf(() => db.graphGetItems({ ops, given: { zzz: { graphGiven: "opaque" } } }))).code).toBe("graph_invalid");
		expect((await errorOf(() => db.graphGetItems({ ops, onFailure: "nope" as never }))).code).toBe("graph_invalid");

		// A given of an operation whose definition changed is refused.
		await db.putItem({ hashKey: "a", data: {} });
		await db.putItem({ hashKey: "z", data: { next: "q" } });
		const { retry } = await db.graphGetItems({ ops, onFailure: "collect" });
		expect(retry).toBeUndefined();
		const partial = await db.graphGetItems({ ops: { ...ops, c: { op: "get", hashKey: { from: "a", path: "$.x" }, onMissing: "fail" } }, onFailure: "collect" });
		expect(partial.results.c).toMatchObject({ outcome: "rejected", code: "graph_missing_path" });
		const changed = { ...partial.retry!.ops, a: { op: "get", hashKey: "z" } } as Record<string, GraphOp>;
		const err2 = await errorOf(() => db.graphGetItems({ ops: changed, given: partial.retry!.given }));
		expect(err2.code).toBe("graph_invalid");
		expect(err2.message).toContain("another operation");
	});

	it("retries with FokosDBStd until the graph is complete", async () => {
		const db = makeDB({ controlled: true });
		const [first, second] = keysAcrossPartitions(db, 2, "graph-std");
		await db.putItem({ ...first, data: { next: second.hashKey } });
		await db.putItem({ ...second, data: { n: 2 } });
		const ops = {
			a: { op: "get", ...first },
			b: { op: "get", hashKey: { from: "a", path: "$.next" }, sortKey: second.sortKey },
		} satisfies Record<string, GraphOp>;
		await controlledPartition(db, second).testTxResponse("apiGraphGetStep", { error: "Network connection lost.", times: 2 });
		const result = await FokosDBStd.graphGetItemsWithRetry(db, { ops }, { baseDelayMs: 1, maxDelayMs: 2, maxAttempts: 3 });
		expect(result.complete).toBe(true);
		expect(dataOf(result.results.b)).toEqual({ n: 2 });
		expect(result.stats.itemsRead).toBe(2);
		const b = result.results.b as { partitionIndex: number };
		expect(result.meta.partitions[b.partitionIndex]).toMatchObject({ servedByActorId: expect.any(String) });
	});

	it("queries a GSI, and gets the base items from its entries", async () => {
		const db = new FokosDB({
			table: {
				name: `graphgsi.${crypto.randomUUID()}`,
				ns: "PARTITION_DO",
				nsTx: "TRANSACTION_COORDINATOR_DO",
				nsMat: "GSI_MATERIALIZATION_DO",
				rootTreesN: 2,
				hashSplitN: 2,
			},
			captureChanges: true,
		});
		await db.putItem({ hashKey: "o1", sortKey: "s", data: { status: "OPEN", at: "t1", owner: "u", id: "o1" } });
		await db.putItem({ hashKey: "o2", sortKey: "s", data: { status: "OPEN", at: "t2", owner: "u", id: "o2" } });
		await vi.waitFor(
			async () => expect((await db.gsi("byStatus").queryItems({ queries: [{ hashKey: "OPEN" }] })).items).toHaveLength(2),
			TARGET_WAIT,
		);
		const { results } = await db.graphGetItems({
			ops: {
				open: { op: "query", index: "byStatus", hashKey: "OPEN", sortKeyCondition: { op: "gte", value: "t1" } },
				// The GSI keeps the attributes of the base item, so `$.id` gives the key of the base item.
				orders: { op: "get", each: { from: "open" }, hashKey: { path: "$.id" }, sortKey: "s" },
				// `{ key: "sortKey" }` of a GSI entry is the GSI sort key.
				byAt: { op: "get", each: { from: "open" }, hashKey: { key: "sortKey", prefix: "at#" } },
			},
		});
		expect(results.open).toMatchObject({
			outcome: "ok",
			count: 2,
			items: [
				{ sortKey: "t1", baseHashKey: "o1" },
				{ sortKey: "t2", baseHashKey: "o2" },
			],
		});
		expect(dataOf(results.orders)).toMatchObject([{ at: "t1" }, { at: "t2" }]);
		expect(results.byAt).toMatchObject({ outcome: "ok", count: 0 });
	});
});
