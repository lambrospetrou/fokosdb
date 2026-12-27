/**
 * `graphGetItems` through the client: the values that one operation takes from another, the skip rules, the
 * errors, and the retries.
 */
import { describe, expect, expectTypeOf, it, vi } from "vitest";
import { FokosDB } from "../src/client/db.js";
import { MAX_PAYLOAD_BYTES_PER_BATCH } from "../src/shared/transaction-limits.js";
import type {
	ConditionExpression,
	ExpressionValue,
	GraphGetResult,
	GraphNotRun,
	GraphOmittedOk,
	GraphOp,
	GraphQueryResult,
	GsiReadItem,
	ProjectedReadItem,
	ReadItem,
	SortKeyCondition,
} from "../src/client/index.js";
import type { FokosError } from "../src/shared/errors.js";
import { fokosErrorWith } from "./errors-matchers.js";
import { testNamespaces } from "./namespaces.js";
import { kb, TARGET_WAIT } from "./partition-do/helpers.js";
import {
	controlledPartition,
	holdPendingLock,
	keysAcrossPartitions,
	keysInOnePartition,
	makeDB,
	owningPartition,
	partitionNameOf,
	txCalls,
} from "./transactions/tx-helpers.js";

const data = (path?: string) => ({ ref: "data", ...(path === undefined ? {} : { path }) }) as const;
const element = (path?: string) => ({ ref: "element", ...(path === undefined ? {} : { path }) }) as const;
const lit = (val: string) => ({ val }) as const;
const concat = (...args: ExpressionValue[]) => ({ fn: "sqlite.concat", args }) as const;
const project = (path: string, as: string) => [{ expr: data(path), as }];

async function errorOf(call: Promise<unknown>): Promise<FokosError & { meta?: { partitions: unknown[] } }> {
	try {
		await call;
	} catch (e) {
		return e as FokosError;
	}
	throw new Error("the call did not throw");
}

/** A blog: a slug that names a post, the post and its comments, its author, its related posts, and the posts of its tags. */
async function makeBlog() {
	const db = makeDB();
	await db.batchWriteItems({
		items: [
			{ operation: "put", hashKey: "slug#hello", data: { postKey: "post#42" } },
			{
				operation: "put",
				hashKey: "post#42",
				sortKey: "meta",
				data: {
					title: "Hello",
					authorId: "user#ada",
					related: [{ id: "17" }, { id: "33", draft: true }, {}, { id: "99" }],
					tags: ["db", "cf"],
				},
			},
			{ operation: "put", hashKey: "user#ada", sortKey: "profile", data: { name: "Ada" } },
			{ operation: "put", hashKey: "post#17", sortKey: "meta", data: { title: "Seventeen" } },
			{ operation: "put", hashKey: "post#33", sortKey: "meta", data: { title: "Draft" } },
			...[1, 2, 3].map((i) => ({
				operation: "put" as const,
				hashKey: "post#42",
				sortKey: `comment#${i}`,
				data: { by: `user#${i}`, spam: i === 2 },
			})),
			...[1, 2, 3].map((i) => ({ operation: "put" as const, hashKey: "tag#db", sortKey: `${i}`, data: { n: i } })),
		],
	});
	return db;
}

describe.concurrent("graphGetItems", () => {
	it("reads a graph of get, query, and forEach operations in one wave for each level", async () => {
		const db = await makeBlog();

		const { results, stats, meta } = await db.graphGetItems({
			ops: {
				slug: { op: "get", hashKey: "slug#hello", onNotFound: "fail", includeInResult: false },
				post: { op: "get", hashKey: { from: "slug", path: "$.postKey" }, sortKey: "meta" },
				comments: {
					op: "query",
					hashKey: { from: "post", key: "hashKey" },
					sortKeyCondition: { op: "begins_with", prefix: "comment#" },
					scanIndexForward: false,
					limit: 2,
				},
				author: { op: "get", hashKey: { from: "post", path: "$.authorId" }, sortKey: "profile", projection: project("$.name", "name") },
				related: {
					op: "forEach",
					from: "post",
					path: "$.related",
					skipElementIf: { op: "eq", args: [element("$.draft"), { val: true }] },
					do: {
						op: "get",
						hashKey: { expr: concat(lit("post#"), element("$.id")) },
						sortKey: "meta",
						projection: project("$.title", "title"),
					},
				},
				moreFromTags: {
					op: "forEach",
					from: "post",
					path: "$.tags",
					do: {
						op: "query",
						hashKey: { expr: concat(lit("tag#"), element()) },
						scanIndexForward: false,
						limit: 2,
						projection: project("$.n", "n"),
					},
				},
				nextInSeries: {
					op: "query",
					hashKey: { from: "post", path: "$.seriesId" },
					sortKeyCondition: { op: "gt", value: { from: "post", expr: concat(lit("part#"), data("$.seriesPart")) } },
					limit: 1,
					skipIf: { from: "post", condition: { op: "not_exists", args: [data("$.seriesId")] } },
				},
			},
		});

		expect(results.slug).toEqual({ outcome: "ok", count: 1 });
		expect(results.post).toMatchObject({
			outcome: "ok",
			count: 1,
			partitionIndex: expect.any(Number),
			item: { hashKey: "post#42", sortKey: "meta", kind: "json", version: 1, data: { title: "Hello" } },
		});
		expect(results.comments).toMatchObject({
			outcome: "ok",
			count: 2,
			scannedCount: 2,
			items: [
				{ hashKey: "post#42", sortKey: "comment#3", data: { by: "user#3" } },
				{ hashKey: "post#42", sortKey: "comment#2", data: { by: "user#2" } },
			],
		});
		expect(results.author).toMatchObject({ outcome: "ok", count: 1, item: { kind: "projected", data: { name: "Ada" } } });
		expect(results.related).toEqual({
			outcome: "ok",
			count: 1,
			elements: [
				{ outcome: "ok", count: 1, partitionIndex: expect.any(Number), item: { kind: "projected", data: { title: "Seventeen" } } },
				{ outcome: "skipped", reason: "skip_if" },
				// `sqlite.concat` gives the text "post#" for an absent id.
				{ outcome: "ok", count: 0, partitionIndex: expect.any(Number) },
				{ outcome: "ok", count: 0, partitionIndex: expect.any(Number) },
			],
		});
		expect(results.moreFromTags).toEqual({
			outcome: "ok",
			count: 2,
			elements: [
				{
					outcome: "ok",
					count: 2,
					scannedCount: 2,
					items: [
						{ kind: "projected", data: { n: 3 } },
						{ kind: "projected", data: { n: 2 } },
					],
				},
				{ outcome: "ok", count: 0, scannedCount: 0, items: [] },
			],
		});
		expect(results.nextInSeries).toEqual({ outcome: "skipped", reason: "skip_if" });
		expect(stats).toMatchObject({ waves: 3, itemsRead: 1 + 1 + 2 + 1 + 1 + 2, bytesRead: expect.any(Number) });
		expect(stats.bytesRead).toBeGreaterThan(0);
		const author = results.author;
		expect(author.outcome === "ok" && meta.partitions[author.partitionIndex].servedByActorName).toBe(
			partitionNameOf(db, { hashKey: "user#ada" }),
		);
	});

	it("gives each complete item the shape of getItem and queryItems", async () => {
		const db = makeDB();
		const ttlAt = Math.floor(Date.now() / 1000) + 3600;
		const bytes = new Uint8Array([0, 1, 255]);
		await db.putItem({ hashKey: "h", sortKey: "a-json", data: { v: [1, null, true] }, ttlAt });
		await db.putItem({ hashKey: "h", sortKey: "b-text", data: '{"not":"json"}' });
		await db.putItem({ hashKey: "h", sortKey: "c-bytes", data: bytes });
		await db.putItem({ hashKey: "h", data: ["no sort key"] });

		const { results } = await db.graphGetItems({
			ops: {
				json: { op: "get", hashKey: "h", sortKey: "a-json" },
				text: { op: "get", hashKey: "h", sortKey: "b-text" },
				bytes: { op: "get", hashKey: "h", sortKey: "c-bytes" },
				none: { op: "get", hashKey: "h" },
				absent: { op: "get", hashKey: "h", sortKey: "absent" },
				all: { op: "query", hashKey: "h" },
			},
		});

		for (const [name, sortKey] of [
			["json", "a-json"],
			["text", "b-text"],
			["bytes", "c-bytes"],
			["none", undefined],
		] as const) {
			const { item } = await db.getItem({ hashKey: "h", sortKey });
			expect(results[name], name).toEqual({ outcome: "ok", count: 1, partitionIndex: 0, item });
		}
		expect(results.absent).toEqual({ outcome: "ok", count: 0, partitionIndex: 0 });
		const page = await db.queryItems({ queries: [{ hashKey: "h" }] });
		expect(results.all).toEqual({ outcome: "ok", count: 4, scannedCount: 4, items: page.items });
	});

	it("runs a forEach over each kind of element of an array", async () => {
		const db = makeDB();
		await db.putItem({
			hashKey: "src",
			sortKey: "s",
			data: { list: ["plain", '{"id":"in text"}', { id: "a" }, ["b"], null, { id: null }, "", "é\u0001x"], empty: [], prefix: "p#" },
		});
		await db.putItem({ hashKey: "plain", data: { v: 1 } });
		await db.putItem({ hashKey: '{"id":"in text"}', data: { v: 2 } });
		await db.putItem({ hashKey: "p#a", data: { v: 3 } });

		const graph = <Ops extends Record<string, GraphOp>>(ops: Ops) =>
			db.graphGetItems({ ops: { src: { op: "get", hashKey: "src", sortKey: "s" }, ...ops } });
		const v = project("$.v", "v");
		const list = { op: "forEach", from: "src", path: "$.list" } as const;
		const { results } = await graph({
			whole: {
				...list,
				skipElementIf: {
					op: "or",
					args: [
						{ op: "in", args: [{ fn: "attribute_type", args: [element()] }, lit("object"), lit("array")] },
						{ op: "eq", args: [element(), lit("")] },
					],
				},
				do: { op: "get", hashKey: { expr: element() }, projection: v },
			},
			byId: { ...list, do: { op: "get", hashKey: { expr: concat(data("$.prefix"), element("$.id")) }, projection: v } },
			ids: { ...list, do: { op: "get", hashKey: { expr: element("$.id") }, projection: v } },
			empty: { op: "forEach", from: "src", path: "$.empty", do: { op: "get", hashKey: { expr: element() } } },
			missing: { op: "forEach", from: "src", path: "$.nothing", do: { op: "get", hashKey: { expr: element() } } },
		});

		const found = (n: number) => ({
			outcome: "ok",
			count: 1,
			partitionIndex: expect.any(Number),
			item: { kind: "projected", data: { v: n } },
		});
		const notFound = { outcome: "ok", count: 0, partitionIndex: expect.any(Number) };
		const skipIf = { outcome: "skipped", reason: "skip_if" };
		const nullKey = { outcome: "skipped", reason: "null_key" };
		expect(results.whole).toEqual({
			outcome: "ok",
			count: 2,
			elements: [found(1), found(2), skipIf, skipIf, nullKey, skipIf, skipIf, notFound],
		});
		expect(results.empty).toEqual({ outcome: "ok", count: 0, elements: [] });
		expect(results.missing).toEqual({ outcome: "skipped", reason: "missing_path" });
		const byId = Array.from({ length: 8 }, (_, i) => (i === 2 ? found(3) : notFound));
		expect(results.byId).toEqual({ outcome: "ok", count: 1, elements: byId });
		const ids = Array.from({ length: 8 }, (_, i) => (i === 2 ? notFound : nullKey));
		expect(results.ids).toEqual({ outcome: "ok", count: 0, elements: ids });
	});

	it("runs a forEach over the items of a query, and over the items of another forEach", async () => {
		const db = makeDB();
		await db.batchWriteItems({
			items: [
				{ operation: "put", hashKey: "order", sortKey: "line#1", data: { product: "p1" } },
				{ operation: "put", hashKey: "order", sortKey: "line#2", data: "a text line" },
				{ operation: "put", hashKey: "order", sortKey: "line#3", data: { product: "p3" } },
				{ operation: "put", hashKey: "order", sortKey: "line#4", data: { product: "p4", free: true } },
				{ operation: "put", hashKey: "p1", data: { maker: "m1" } },
				{ operation: "put", hashKey: "p4", data: { maker: "m4" } },
				{ operation: "put", hashKey: "m1", sortKey: "p1", data: { ref: "element", name: "Maker" } },
			],
		});

		const { results, stats } = await db.graphGetItems({
			ops: {
				lines: { op: "query", hashKey: "order", projection: [{ expr: { ref: "sortKey" }, as: "sk" }] },
				products: {
					op: "forEach",
					from: "lines",
					skipElementIf: { op: "eq", args: [element("$.free"), { val: true }] },
					do: { op: "get", hashKey: { expr: element("$.product") } },
				},
				makers: {
					op: "forEach",
					from: "products",
					// `hashKey` is the key of the product, and the literal text is not a reference.
					skipElementIf: { op: "eq", args: [element("$.maker"), { val: "element" }] },
					do: { op: "query", hashKey: { expr: element("$.maker") }, sortKeyCondition: { op: "eq", value: { expr: { ref: "hashKey" } } } },
				},
			},
		});

		expect(results.lines).toMatchObject({ outcome: "ok", count: 4, items: [1, 2, 3, 4].map((i) => ({ data: { sk: `line#${i}` } })) });
		expect(results.products).toMatchObject({
			outcome: "ok",
			count: 1,
			elements: [
				{ outcome: "ok", item: { hashKey: "p1" } },
				{ outcome: "skipped", reason: "null_key" },
				{ outcome: "ok", count: 0 },
				{ outcome: "skipped", reason: "skip_if" },
			],
		});
		// Only the items that the forEach found are elements.
		expect(results.makers).toMatchObject({
			outcome: "ok",
			count: 1,
			elements: [{ outcome: "ok", items: [{ hashKey: "m1", sortKey: "p1" }] }],
		});
		expect(stats).toMatchObject({ waves: 3, itemsRead: 4 + 1 + 1 });
	});

	it("takes the keys and the operands of a query from an item, for each sort-key condition", async () => {
		const db = makeDB();
		await db.putItem({ hashKey: "src", data: { hk: "q", lo: "b", hi: "d", pre: "c", n: 5 } });
		for (const sortKey of ["a", "b", "c", "c1", "d", "e"]) {
			await db.putItem({ hashKey: "q", sortKey, data: "x" });
		}
		const from = (path: string) => ({ from: "src", path });
		const query = (sortKeyCondition: Extract<GraphOp, { op: "query" }>["sortKeyCondition"]) =>
			({ op: "query", hashKey: from("$.hk"), sortKeyCondition, projection: [{ expr: { ref: "sortKey" }, as: "sk" }] }) as const;

		const { results } = await db.graphGetItems({
			ops: {
				src: { op: "get", hashKey: "src", includeInResult: false },
				eq: query({ op: "eq", value: from("$.lo") }),
				lt: query({ op: "lt", value: from("$.lo") }),
				gte: query({ op: "gte", value: from("$.hi") }),
				between: query({ op: "between", lower: from("$.lo"), upper: from("$.hi") }),
				prefix: query({ op: "begins_with", prefix: from("$.pre") }),
				range: query({ op: "range", lower: { value: from("$.lo"), inclusive: false }, upper: { value: "d", inclusive: false } }),
				inverted: query({ op: "between", lower: from("$.hi"), upper: from("$.lo") }),
				nothingBetween: query({
					op: "range",
					lower: { value: new Uint8Array([1]), inclusive: false },
					upper: { value: new Uint8Array([1, 0]), inclusive: false },
				}),
				absent: query({ op: "eq", value: from("$.absent") }),
			},
		});
		const keys = (result: { outcome: string; items?: Array<ReadItem | ProjectedReadItem> }) =>
			result.items?.map((item) => (item.data as { sk: string }).sk);
		expect(keys(results.eq)).toEqual(["b"]);
		expect(keys(results.lt)).toEqual(["a"]);
		expect(keys(results.gte)).toEqual(["d", "e"]);
		expect(keys(results.between)).toEqual(["b", "c", "c1", "d"]);
		expect(keys(results.prefix)).toEqual(["c", "c1"]);
		expect(keys(results.range)).toEqual(["c", "c1"]);
		expect(results.inverted).toEqual({ outcome: "ok", count: 0, scannedCount: 0, items: [] });
		expect(results.nothingBetween).toEqual({ outcome: "ok", count: 0, scannedCount: 0, items: [] });
		expect(results.absent).toEqual({ outcome: "skipped", reason: "missing_path" });
	});

	it("counts the limit of a query after its filter", async () => {
		const db = makeDB();
		for (let i = 0; i < 10; i++) {
			await db.putItem({ hashKey: "q", sortKey: `${i}`, data: { odd: i % 2 === 1 } });
		}
		const filter = { op: "eq", args: [data("$.odd"), { val: true }] } as const;
		const { results } = await db.graphGetItems({
			ops: {
				first: { op: "query", hashKey: "q", filter, limit: 2 },
				last: { op: "query", hashKey: "q", filter, limit: 1, scanIndexForward: false },
				all: { op: "query", hashKey: "q", filter },
				unfiltered: { op: "query", hashKey: "q", limit: 3, includeInResult: false },
			},
		});
		expect(results.first).toMatchObject({ count: 2, scannedCount: 4, items: [{ sortKey: "1" }, { sortKey: "3" }] });
		expect(results.last).toMatchObject({ count: 1, scannedCount: 1, items: [{ sortKey: "9" }] });
		expect(results.all).toMatchObject({ count: 5, scannedCount: 10 });
		expect(results.unfiltered).toEqual({ outcome: "ok", count: 3 });
	});

	it("skips an operation, and each operation that depends on it", async () => {
		const db = makeDB();
		await db.putItem({ hashKey: "a", data: { next: "b", flag: true, nothing: null, n: 1 } });
		await db.putItem({ hashKey: "text", data: "not json" });
		const { results, stats } = await db.graphGetItems({
			ops: {
				// The order of the operations is not the order of their dependencies.
				afterAbsent: { op: "get", hashKey: { from: "absent", path: "$.x" } },
				afterSkipped: { op: "get", hashKey: { from: "skipIf", path: "$.x" } },
				a: { op: "get", hashKey: "a" },
				absent: { op: "get", hashKey: "absent" },
				text: { op: "get", hashKey: "text" },
				skipIf: {
					op: "get",
					hashKey: { from: "a", path: "$.n" },
					skipIf: { from: "a", condition: { op: "exists", args: [data("$.flag")] } },
				},
				otherSkipIf: {
					op: "query",
					hashKey: { from: "a", path: "$.next" },
					skipIf: { from: "absent", condition: { op: "not_exists", args: [data()] } },
				},
				missingPath: { op: "get", hashKey: { from: "a", path: "$.nope" } },
				pathOfText: { op: "get", hashKey: { from: "text", path: "$.nope" } },
				nullKey: { op: "get", hashKey: { from: "a", path: "$.nothing" } },
				noSortKey: { op: "get", hashKey: "a", sortKey: { from: "a", key: "sortKey" } },
				listOfText: { op: "forEach", from: "text", path: "$.list", do: { op: "get", hashKey: { expr: element() } } },
				eachAfterSkipped: {
					op: "forEach",
					from: "a",
					path: "$.list",
					skipIf: { from: "a", condition: { op: "true" } },
					do: { op: "get", hashKey: "x" },
				},
				snapshot: { op: "transactGet", items: [{ hashKey: "a" }, { hashKey: { from: "a", path: "$.nope" } }] },
			},
		});
		const skipped = (reason: string) => ({ outcome: "skipped", reason });
		expect(results).toMatchObject({
			a: { outcome: "ok", count: 1 },
			absent: { outcome: "ok", count: 0 },
			afterAbsent: skipped("from_not_found"),
			afterSkipped: skipped("from_skipped"),
			skipIf: skipped("skip_if"),
			otherSkipIf: skipped("from_not_found"),
			missingPath: skipped("missing_path"),
			pathOfText: skipped("missing_path"),
			nullKey: skipped("null_key"),
			noSortKey: skipped("null_key"),
			listOfText: skipped("missing_path"),
			eachAfterSkipped: skipped("skip_if"),
			snapshot: skipped("missing_path"),
		});
		expect(stats.waves, "a skipped operation makes no wave").toBe(1);
	});

	it("runs a transactGet as one snapshot, with values from the graph", async () => {
		const db = makeDB();
		const [k1, k2] = keysAcrossPartitions(db, 2, "tx");
		await db.putItem({ hashKey: "order", data: { a: k1.hashKey, b: k2.hashKey } });
		await db.putItem({ ...k1, data: { v: 1 } });

		const items = [
			{ hashKey: { from: "order", path: "$.a" }, sortKey: "sk" },
			{ hashKey: { from: "order", path: "$.b" }, sortKey: "sk", projection: project("$.v", "v") },
		];
		const { results, meta, stats } = await db.graphGetItems({
			ops: {
				order: { op: "get", hashKey: "order", includeInResult: false },
				both: { op: "transactGet", items },
				counted: { op: "transactGet", items, includeInResult: false },
			},
		});
		expect(results.both).toMatchObject({ outcome: "ok", count: 1, items: [{ item: { ...k1, data: { v: 1 } } }, {}] });
		expect(results.counted).toEqual({ outcome: "ok", count: 1 });
		const both = results.both;
		expect(both.outcome === "ok" && both.items.map((item) => meta.partitions[item.partitionIndex].servedByActorName)).toEqual([
			partitionNameOf(db, k1),
			partitionNameOf(db, k2),
		]);
		expect(stats).toMatchObject({ waves: 2, stepRpcs: 1, itemsRead: 3 });
	});

	it("reads a GSI, and then the base items of its entries", async () => {
		const db = new FokosDB({
			table: { name: `graph-gsi.${crypto.randomUUID()}`, rootTreesN: 2, hashSplitN: 2 },
			namespaces: testNamespaces("PARTITION_DO", "TRANSACTION_COORDINATOR_DO", "GSI_MATERIALIZATION_DO"),
			captureChanges: true,
		});
		for (const [hashKey, at] of [
			["o1", "t1"],
			["o2", "t2"],
			["o3", "t3"],
		]) {
			await db.putItem({ hashKey, sortKey: "s", data: { status: "OPEN", at, id: hashKey } });
		}
		await vi.waitFor(
			async () => expect((await db.gsi("byStatus").queryItems({ queries: [{ hashKey: "OPEN" }] })).items).toHaveLength(3),
			TARGET_WAIT,
		);

		const { results } = await db.graphGetItems({
			ops: {
				open: { op: "query", index: "byStatus", hashKey: "OPEN", sortKeyCondition: { op: "gte", value: "t2" }, scanIndexForward: false },
				bodies: { op: "forEach", from: "open", do: { op: "get", hashKey: { expr: element("$.id") }, sortKey: "s" } },
				at: { op: "query", index: "byStatus", hashKey: "OPEN", limit: 1, projection: [{ expr: { ref: "sortKey" }, as: "at" }] },
			},
		});
		const page = await db
			.gsi("byStatus")
			.queryItems({ queries: [{ hashKey: "OPEN", sortKeyCondition: { op: "gte", value: "t2" }, scanIndexForward: false }] });
		expect(page.items).toHaveLength(2);
		expect(results.open).toEqual({ outcome: "ok", count: 2, scannedCount: 2, items: page.items });
		expect(results.bodies).toMatchObject({ outcome: "ok", count: 2, elements: [{ item: { hashKey: "o3" } }, { item: { hashKey: "o2" } }] });
		expect(results.at).toMatchObject({ items: [{ kind: "projected", data: { at: "t1" } }] });
	});

	it("rejects a read that does not fit alone, and each operation that depends on it", async () => {
		const db = makeDB();
		const [big, small] = keysInOnePartition(db, 2, "fit");
		// 14 items of 2 MiB on the wire are more than 24 MiB.
		for (let i = 0; i < 14; i++) {
			await db.putItem({ hashKey: big.hashKey, sortKey: `${String(i).padStart(2, "0")}`, data: "x".repeat(1000 * 1024) });
		}
		await db.putItem({ ...small, data: { v: 1 } });
		const { results, failures, retry } = await db.graphGetItems({
			onFailure: "collect",
			ops: {
				all: { op: "query", hashKey: big.hashKey },
				small: { op: "get", ...small },
				each: { op: "forEach", from: "all", do: { op: "get", hashKey: { expr: { ref: "hashKey" } }, sortKey: "00" } },
				afterEach: { op: "forEach", from: "each", do: { op: "get", hashKey: "x" } },
				// A result with no items has only the bytes of its values.
				counted: { op: "query", hashKey: big.hashKey, includeInResult: false },
			},
		});
		const limit = { outcome: "rejected", code: "response_too_large", limitBytes: MAX_PAYLOAD_BYTES_PER_BATCH } as const;
		expect(results.all).toEqual({ ...limit, error_id: expect.any(String) });
		expect(results.each).toEqual({ outcome: "rejected", code: "dependency_rejected" });
		expect(results.afterEach).toEqual({ outcome: "rejected", code: "dependency_rejected" });
		expect(failures[0]).toEqual({ op: "all", ...limit });
		expect(retry).toBeUndefined();
		const error = await errorOf(db.graphGetItems({ ops: { small: { op: "get", ...small }, all: { op: "query", hashKey: big.hashKey } } }));
		expect(error).toMatchObject({
			code: "response_too_large",
			attributes: { graphGet: { op: "all" }, limitBytes: MAX_PAYLOAD_BYTES_PER_BATCH },
		});
		expect(results.small).toMatchObject({ outcome: "ok", item: { data: { v: 1 } } });
		expect(results.counted).toEqual({ outcome: "ok", count: 14 });
	});

	it("sends again the reads that do not fit after the other reads of their call", async () => {
		const db = makeDB();
		const [list, item] = keysInOnePartition(db, 2, "again");
		const ids = Array.from({ length: 30 }, (_, i) => `s${i}`);
		await db.putItem({ ...list, data: { ids } });
		await Promise.all(ids.map((sortKey) => db.putItem({ ...item, sortKey, data: "x".repeat(1000 * 1024) })));
		const each = { op: "forEach", from: "list", path: "$.ids", do: { op: "get", ...item, sortKey: { expr: element() } } } as const;
		const { results, stats } = await db.graphGetItems({ ops: { list: { op: "get", ...list }, each } });
		expect(results.each).toMatchObject({ outcome: "ok", count: 30 });
		// Each answer has 12 items of 2 MiB on the wire at most: the first one with the list, and then 18 items.
		expect(stats).toMatchObject({ waves: 3, stepRpcs: 3, itemsRead: 31 });
	});

	it("returns an empty result for a graph with no operation", async () => {
		await expect(makeDB().graphGetItems({ ops: {} })).resolves.toEqual({
			results: {},
			complete: true,
			failures: [],
			stats: { waves: 0, stepRpcs: 0, itemsRead: 0, localReads: 0, bytesRead: 0 },
			meta: { forwardCount: 0, partitions: [] },
		});
	});
});

describe.concurrent("graphGetItems — errors", () => {
	it("fails with the operation, the element, and the partitions that answered", async () => {
		const db = makeDB();
		await db.putItem({ hashKey: "a", data: { list: ["ok", 5], keys: [""], n: 7, obj: {} } });
		const run = (op: GraphOp) => errorOf(db.graphGetItems({ ops: { a: { op: "get", hashKey: "a" }, target: op } }));
		const each = (path: string) => ({ op: "forEach", from: "a", path, do: { op: "get", hashKey: { expr: element() } } }) as const;

		const cases: Array<[GraphOp, string, Record<string, unknown>?]> = [
			[{ op: "get", hashKey: "absent", onNotFound: "fail" }, "read_graph_item_not_found"],
			[{ op: "get", hashKey: { from: "a", path: "$.nope" }, onMissing: "fail" }, "read_graph_missing_path"],
			[{ ...each("$.nope"), onMissing: "fail" }, "read_graph_missing_path"],
			[each("$.n"), "for_each_not_array"],
			[each("$.obj"), "for_each_not_array"],
			[each("$.list"), "read_graph_key_type_invalid", { index: 1 }],
			[each("$.keys"), "hash_key_empty", { index: 0 }],
			[{ op: "get", hashKey: { from: "a", path: "$.n" } }, "read_graph_key_type_invalid"],
			[{ op: "transactGet", items: [{ hashKey: { from: "a", key: "hashKey" } }, { hashKey: "a" }] }, "transact_duplicate_key"],
		];
		for (const [op, code, at] of cases) {
			const error = await run(op);
			expect(error, code).toEqual(fokosErrorWith(code as never, { graphGet: { op: "target", ...at } }));
			expect(error.meta?.partitions.length, code).toBeGreaterThan(0);
		}
	});

	it("names the read that failed in a partition", async () => {
		const db = makeDB();
		await db.putItem({ hashKey: "good", sortKey: "s", data: { n: 1 } });
		await db.putItem({ hashKey: "src", data: { list: ["good", "bad"] } });
		// SQLite has no absolute value of the smallest 64-bit integer. A JavaScript number cannot hold it, so
		// the partition gets the encoded data.
		const { stub, pCtx } = owningPartition(db, { hashKey: "bad", sortKey: "s" });
		await stub.apiPutItem(pCtx, { hashKey: kb("bad"), sortKey: kb("s"), data: '{"n":-9223372036854775808}', kind: "json" });
		const projection = [{ expr: { fn: "sqlite.abs", args: [data("$.n")] }, as: "n" }];
		const error = await errorOf(
			db.graphGetItems({
				ops: {
					src: { op: "get", hashKey: "src" },
					each: { op: "forEach", from: "src", path: "$.list", do: { op: "get", hashKey: { expr: element() }, sortKey: "s", projection } },
				},
			}),
		);
		expect(error).toEqual(fokosErrorWith("expression_evaluation_failed", { graphGet: { op: "each", index: 1 } }));
		expect(error.attributes).not.toHaveProperty("readIndex");
		expect(error).not.toHaveProperty("routing");
		expect(error.meta?.partitions.length).toBeGreaterThan(0);
	});

	it("gives the error of a transactGet with a pending write", async () => {
		const db = makeDB();
		const [key] = keysAcrossPartitions(db, 1, "locked");
		await db.putItem({ ...key, data: { v: 1 } });
		const release = await holdPendingLock(db, key, { operation: "put", data: "{}", kind: "json" } as never);
		const error = await errorOf(db.graphGetItems({ ops: { read: { op: "get", ...key }, tx: { op: "transactGet", items: [key] } } }));
		await release();
		expect(error).toEqual(fokosErrorWith("pending_write", { graphGet: { op: "tx" } }));
		expect(error.meta?.partitions).toHaveLength(1);
	});

	it("refuses a graph that is not valid, before any call", async () => {
		const db = makeDB({ controlled: true, rootTreesN: 1 });
		const a: GraphOp = { op: "get", hashKey: "a" };
		const doGet = { op: "get", hashKey: { expr: element() } } as const;
		const cases: Array<[Record<string, unknown>, string]> = [
			[{ x: { op: "scan" } }, "read_graph_invalid"],
			[{ x: { op: "get", hashKey: { from: "nope", path: "$.a" } } }, "read_graph_invalid"],
			[{ x: { op: "get", hashKey: { from: "x", path: "$.a" } } }, "read_graph_invalid"],
			[
				{ x: { op: "get", hashKey: { from: "y", path: "$.a" } }, y: { op: "get", hashKey: { from: "x", path: "$.a" } } },
				"read_graph_invalid",
			],
			[{ q: { op: "query", hashKey: "q" }, x: { op: "get", hashKey: { from: "q", path: "$.a" } } }, "read_graph_invalid"],
			[{ q: { op: "query", hashKey: "q" }, x: { ...a, skipIf: { from: "q", condition: { op: "true" } } } }, "read_graph_invalid"],
			[{ a, x: { op: "get", hashKey: { from: "a", path: "$.a", key: "hashKey" } } }, "read_graph_invalid"],
			[{ a, x: { op: "get", hashKey: { from: "a" } } }, "read_graph_invalid"],
			[{ a, x: { op: "get", hashKey: { from: "a", key: "version" } } }, "read_graph_invalid"],
			[{ a, x: { op: "get", hashKey: 5 } }, "read_graph_invalid"],
			[{ a, x: { op: "get", hashKey: "a", index: "byStatus" } }, "read_graph_invalid"],
			[{ a, x: { op: "forEach", from: "a", do: doGet } }, "read_graph_invalid"],
			[{ q: { op: "query", hashKey: "q" }, x: { op: "forEach", from: "q", path: "$.a", do: doGet } }, "read_graph_invalid"],
			[{ a, x: { op: "forEach", from: "a", path: "$.a", do: { op: "forEach" } } }, "read_graph_invalid"],
			[{ a, x: { op: "forEach", from: "a", path: "$.a", do: { op: "get", hashKey: { from: "a", path: "$.a" } } } }, "read_graph_invalid"],
			[
				{
					a,
					f: { op: "forEach", from: "a", path: "$.a", do: { op: "query", hashKey: "q" } },
					x: { op: "forEach", from: "f", do: doGet },
				},
				"read_graph_invalid",
			],
			// A wrong field name must not change the meaning of the graph without an error.
			[{ x: { op: "query", hashKey: "q", sortKey: "s" } }, "read_graph_invalid"],
			[{ x: { ...a, onNotFond: "fail" } }, "read_graph_invalid"],
			[{ x: { op: "transactGet", items: [{ hashKey: "a" }], index: "byStatus" } }, "read_graph_invalid"],
			[{ x: { op: "transactGet", items: [{ hashKey: "a", sortkey: "s" }] } }, "read_graph_invalid"],
			[{ a, x: { op: "forEach", from: "a", path: "$.a", skipElmentIf: { op: "true" }, do: doGet } }, "read_graph_invalid"],
			[
				{ a, x: { op: "forEach", from: "a", path: "$.a", do: { ...doGet, skipIf: { from: "a", condition: { op: "true" } } } } },
				"read_graph_invalid",
			],
			[{ a, x: { op: "get", hashKey: "b", skipIf: { from: "a", condition: { op: "true" }, not: true } } }, "read_graph_invalid"],
			[{ x: { op: "query", hashKey: "q", sortKeyCondition: { op: "near", value: "a" } } }, "read_graph_invalid"],
			// An element exists only in a forEach.
			[{ a, x: { op: "get", hashKey: { from: "a", expr: element("$.a") } } }, "expression_invalid"],
			[{ x: { ...a, projection: [{ expr: element("$.a"), as: "a" }] } }, "expression_invalid"],
			[{ x: { op: "query", hashKey: "q", filter: { op: "exists", args: [element("$.a")] } } }, "expression_invalid"],
			[
				{
					a,
					x: { op: "forEach", from: "a", path: "$.a", skipIf: { from: "a", condition: { op: "exists", args: [element()] } }, do: doGet },
				},
				"expression_invalid",
			],
			[{ a, x: { op: "get", hashKey: { from: "a", path: "not a path" } } }, "expression_invalid"],
			[{ a, x: { op: "forEach", from: "a", path: "not a path", do: doGet } }, "expression_invalid"],
			[{ x: { op: "get", hashKey: "" } }, "hash_key_empty"],
			[{ a, x: { op: "get", hashKey: { from: "a", path: "$.a" }, sortKey: "" } }, "sort_key_empty"],
			[{ x: { op: "query", hashKey: "q", limit: 0 } }, "query_limit_invalid"],
			[{ x: { op: "query", hashKey: "q", index: "a~b" } }, "gsi_index_name_invalid"],
			[{ x: { op: "transactGet", items: [] } }, "transact_items_empty"],
		];
		for (const [ops, code] of cases) {
			const error = await errorOf(db.graphGetItems({ ops: ops as Record<string, GraphOp> }));
			const op = code === "read_graph_invalid" && "y" in ops ? expect.any(String) : "x";
			expect(error, JSON.stringify(ops)).toEqual(fokosErrorWith(code as never, { graphGet: { op } }));
		}
		expect(await txCalls(db, [{ hashKey: "a", sortKey: "" }], "apiGraphGetStep")).toHaveLength(0);
	});
});

describe("graphGetItems — steps", () => {
	const db = makeDB({ controlled: true, rootTreesN: 4, retry: { baseDelayMs: 1, maxDelayMs: 2, maxAttempts: 3 } });

	it("sends one step to each partition of a wave, with only the operations of its reads", async () => {
		const [k1, k2] = keysInOnePartition(db, 2, `one-step-${crypto.randomUUID()}`);
		const other = keysAcrossPartitions(db, 4, `other-${crypto.randomUUID()}`).find(
			(key) => partitionNameOf(db, key) !== partitionNameOf(db, k1),
		)!;
		await db.putItem({ ...k1, data: { v: 1 } });
		const before = (await txCalls(db, [k1], "apiGraphGetStep")).length;
		const { stats, results } = await db.graphGetItems({
			ops: {
				a: { op: "get", ...k1 },
				b: { op: "query", hashKey: k1.hashKey, limit: 5 },
				c: { op: "query", hashKey: k2.hashKey },
				d: { op: "get", ...other },
			},
		});
		expect(results).toMatchObject({ a: { count: 1 }, b: { count: 1 }, c: { count: 0 }, d: { count: 0 } });
		expect(stats).toMatchObject({ waves: 1, stepRpcs: 2 });
		const calls = (await txCalls(db, [k1], "apiGraphGetStep")).slice(before);
		expect(calls).toHaveLength(1);
		expect(calls[0].reads.map((read) => read.readIndex)).toEqual([0, 1, 2]);
		expect(calls[0].ops).toHaveLength(3);
	});

	it.each([
		["partition_migrating", { migrating: true }],
		["a transient fault", { error: "transient", fault: { retryable: true } }],
	] as const)("sends a step again after %s", async (_name, rule) => {
		const key = { hashKey: `retry-${crypto.randomUUID()}`, sortKey: "s" };
		await db.putItem({ ...key, data: { v: 1 } });
		await controlledPartition(db, key).testTxResponse("apiGraphGetStep", { ...rule, times: 1 });
		const { results, stats } = await db.graphGetItems({ ops: { a: { op: "get", ...key } } });
		expect(results.a).toMatchObject({ outcome: "ok", count: 1 });
		expect(stats).toMatchObject({ waves: 1, stepRpcs: 2 });
	});

	it("sends no step again after another step of the wave failed", async () => {
		const [absent, migrating] = keysAcrossPartitions(db, 2, `in-flight-${crypto.randomUUID()}`);
		await controlledPartition(db, migrating).testTxResponse("apiGraphGetStep", { migrating: true, times: 1_000 });
		const sent = async () => (await txCalls(db, [migrating], "apiGraphGetStep")).length;
		const before = await sent();
		const error = await errorOf(
			db.graphGetItems({ ops: { a: { op: "get", ...absent, onNotFound: "fail" }, b: { op: "get", ...migrating } } }),
		);
		expect(error).toEqual(fokosErrorWith("read_graph_item_not_found", { graphGet: { op: "a" } }));
		// A step that waits for its next attempt at the failure can still send it. The delay is at most 2 ms.
		await new Promise((resolve) => setTimeout(resolve, 50));
		const after = await sent();
		await new Promise((resolve) => setTimeout(resolve, 200));
		expect(await sent()).toBe(after);
		expect(after).toBeGreaterThan(before);
	});

	it("fails the graph after the retries, and names an operation of the step", async () => {
		const key = { hashKey: `faults-${crypto.randomUUID()}`, sortKey: "s" };
		await controlledPartition(db, key).testTxResponse("apiGraphGetStep", { error: "transient", fault: { retryable: true }, times: 3 });
		const error = await errorOf(db.graphGetItems({ ops: { a: { op: "get", ...key } } }));
		expect(error).toEqual(fokosErrorWith("foreign_error" as never, { graphGet: { op: "a" } }));
		expect(error).not.toHaveProperty("clientRpcs");
		expect(error.attributes).not.toHaveProperty("clientRpcs");
	});
});

describe("graphGetItems — repartitions", () => {
	it("gives the same results while the partitions of the table split and promote a key", async () => {
		const db = makeDB({ rootTreesN: 1 });
		const sortKeys = Array.from({ length: 24 }, (_, i) => `sk#${String(i).padStart(2, "0")}`);
		await db.batchWriteItems({
			items: [
				{ operation: "put", hashKey: "start", data: { hot: "hot", ids: ["n1", "n2", "n3", "n4"] } },
				...["n1", "n2", "n3", "n4"].map((hashKey) => ({ operation: "put" as const, hashKey, data: { hashKey } })),
				...sortKeys.map((sortKey, i) => ({ operation: "put" as const, hashKey: "hot", sortKey, data: { i } })),
			],
		});
		const hot = { from: "start", path: "$.hot" };
		// 9 items match.
		const filter: ConditionExpression = { op: "in", args: [data("$.i"), ...[1, 4, 7, 10, 11, 13, 16, 19, 22].map((val) => ({ val }))] };
		const conditions: SortKeyCondition[] = [
			{ op: "eq", value: "sk#07" },
			{ op: "lt", value: "sk#12" },
			{ op: "gte", value: "sk#12" },
			{ op: "between", lower: "sk#03", upper: "sk#20" },
			{ op: "begins_with", prefix: "sk#1" },
			{ op: "begins_with", prefix: "" },
			{ op: "begins_with", prefix: new Uint8Array(0) },
			{ op: "range", lower: { value: "sk#05", inclusive: false }, upper: { value: "sk#18", inclusive: false } },
		];
		const read = async () => {
			const { results } = await db.graphGetItems({
				ops: {
					start: { op: "get", hashKey: "start" },
					each: { op: "forEach", from: "start", path: "$.ids", do: { op: "get", hashKey: { expr: element() } } },
					top: { op: "query", hashKey: hot, scanIndexForward: false, limit: 15 },
					// The filtered queries stop at an item in the middle of the key, and at its end.
					...Object.fromEntries(
						[1, 7, 8, 9, 100].flatMap((limit) =>
							[true, false].map((scanIndexForward) => [
								`filtered${limit}${scanIndexForward}`,
								{ op: "query" as const, hashKey: hot, filter, limit, scanIndexForward },
							]),
						),
					),
					point: { op: "get", hashKey: hot, sortKey: "sk#11" },
					items: {
						op: "forEach",
						from: "top",
						do: { op: "get", hashKey: { expr: { ref: "hashKey" } }, sortKey: { expr: { ref: "sortKey" } } },
					},
					...Object.fromEntries(
						conditions.map((sortKeyCondition, i) => [`where${i}`, { op: "query" as const, hashKey: "hot", sortKeyCondition }]),
					),
				},
			});
			// The partition of an item changes with the topology.
			return JSON.parse(JSON.stringify(results, (key, value: unknown) => (key === "partitionIndex" ? undefined : value))) as unknown;
		};
		const expected = await read();
		for (const [i, sortKeyCondition] of conditions.entries()) {
			const page = await db.queryItems({ queries: [{ hashKey: "hot", sortKeyCondition }] });
			expect(expected).toMatchObject({ [`where${i}`]: { count: page.count, items: page.items } });
		}

		const readsUntil = async (done: () => Promise<boolean>) => {
			let last = false;
			while (!last) {
				last = await done();
				expect(await read()).toEqual(expected);
			}
		};
		await db.admin.repartition({ kind: "key_promotion", hashKey: "hot" });
		await readsUntil(async () => {
			const status = await db.admin.repartitionStatus({ hashKey: "hot" });
			return status.exists && status.promotion?.state === "cleaned";
		});
		await db.admin.repartition({ kind: "hash_split", target: { partitionLogicalName: "h.0" } });
		await db.admin.repartition({ kind: "range_split", target: { hashKey: "hot" } });
		await readsUntil(async () => {
			const status = await db.admin.repartitionStatus({ partitionLogicalName: "h.0" });
			const range = await db.admin.repartitionStatus({ hashKey: "hot", sortKey: "sk#23" });
			return status.exists && status.split?.state === "cleaned" && range.exists && range.import === null && range.depth > 0;
		});
	}, 60_000);

	it("keeps the result of a query when a split adds a part after its limit that does not fit", async () => {
		const db = makeDB({ rootTreesN: 1 });
		const small = Array.from({ length: 20 }, (_, i) => `a${String(i).padStart(2, "0")}`);
		await db.batchWriteItems({ items: small.map((sortKey, i) => ({ operation: "put", hashKey: "q", sortKey, data: { i } })) });
		// 28 items of 2 MiB on the wire: the half of them is above 24 MiB.
		for (let i = 0; i < 28; i++) {
			await db.putItem({ hashKey: "q", sortKey: `b${String(i).padStart(2, "0")}`, data: "x".repeat(1000 * 1024) });
		}
		const read = async () =>
			(
				await db.graphGetItems({
					ops: { first: { op: "query", hashKey: "q", limit: 20 }, all: { op: "query", hashKey: "q" } },
					onFailure: "collect",
				})
			).results;
		const before = await read();
		expect(before).toMatchObject({ first: { outcome: "ok", count: 20 }, all: { outcome: "rejected", code: "response_too_large" } });

		await db.admin.repartition({ kind: "key_promotion", hashKey: "q" });
		await vi.waitFor(async () => {
			const status = await db.admin.repartitionStatus({ hashKey: "q" });
			expect(status.exists && status.promotion?.state).toBe("cleaned");
		}, TARGET_WAIT);
		await db.admin.repartition({ kind: "range_split", target: { hashKey: "q" } });
		await vi.waitFor(async () => {
			const last = await db.admin.repartitionStatus({ hashKey: "q", sortKey: "b27" });
			expect(last.exists && last.import === null && last.depth > 0).toBe(true);
		}, TARGET_WAIT);
		expect(await read()).toEqual({ ...before, all: { ...before.all, error_id: expect.any(String) } });
	});
});

describe("graphGetItems — types", () => {
	it("gives each operation the type of its result", () => {
		const _types = async (db: FokosDB, include: boolean) => {
			const { results } = await db.graphGetItems({
				ops: {
					get: { op: "get", hashKey: "a" },
					query: { op: "query", hashKey: { from: "get", key: "hashKey" } },
					gsi: { op: "query", index: "byStatus", hashKey: "a" },
					each: { op: "forEach", from: "query", do: { op: "get", hashKey: { expr: { ref: "element", path: "$.a" } } } },
					omitted: { op: "get", hashKey: "a", includeInResult: false },
					maybe: { op: "get", hashKey: "a", includeInResult: include },
				},
			});
			expectTypeOf(results.get).toEqualTypeOf<GraphGetResult>();
			expectTypeOf(results.query).toEqualTypeOf<GraphQueryResult>();
			expectTypeOf(results.gsi).toEqualTypeOf<GraphQueryResult<never, GsiReadItem | ProjectedReadItem>>();
			expectTypeOf(results.omitted).toEqualTypeOf<GraphOmittedOk | GraphNotRun>();
			expectTypeOf(results.maybe).toEqualTypeOf<GraphGetResult | GraphOmittedOk>();
			if (results.each.outcome === "ok") {
				expectTypeOf(results.each.elements).toEqualTypeOf<GraphGetResult[]>();
			}
			// @ts-expect-error the elements exist only when the operation ran
			void results.each.elements.length;
		};
		void _types;
	});
});
