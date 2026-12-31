/**
 * How to use `graphGetItems`, by example. Read this file from top to bottom: one operation, then operations
 * that depend on others, then failures and retries.
 *
 * All the examples read this blog:
 *
 *   slug#hello            { postId: "post#1" }
 *   post#1                { title, authorId: "user#ada", likerIds: ["user#bob", "user#cat"] }
 *   post#1 / comment#1    { text, by: "user#bob" }
 *   post#1 / comment#2    { text, by: "user#cat" }
 *   user#ada, user#bob, user#cat   { name }
 */
import { beforeAll, describe, expect, it } from "vitest";
import type { FokosDB } from "../src/client/db.js";
import { FokosDBStd } from "../src/client/fokos-std.js";
import type { BatchWriteItem } from "../src/client/index.js";
import { errorOf } from "./graph-helpers.js";
import { controlledPartition, countDistinctPartitions, makeDB } from "./transactions/tx-helpers.js";

const BLOG: BatchWriteItem[] = [
	{ operation: "put", hashKey: "slug#hello", data: { postId: "post#1" } },
	{ operation: "put", hashKey: "post#1", data: { title: "Hello", authorId: "user#ada", likerIds: ["user#bob", "user#cat"] } },
	{ operation: "put", hashKey: "post#1", sortKey: "comment#1", data: { text: "First!", by: "user#bob" } },
	{ operation: "put", hashKey: "post#1", sortKey: "comment#2", data: { text: "Nice.", by: "user#cat" } },
	{ operation: "put", hashKey: "user#ada", data: { name: "Ada" } },
	{ operation: "put", hashKey: "user#bob", data: { name: "Bob" } },
	{ operation: "put", hashKey: "user#cat", data: { name: "Cat" } },
];

let db: FokosDB;

beforeAll(async () => {
	// A read has one attempt, so the examples of a failure can make it fail. The table name gives each hash key
	// its partition, and the examples need the post and each user in different partitions.
	db = makeDB({ tableName: "graph-usage", controlled: true, retry: { maxAttempts: 1, baseDelayMs: 1, maxDelayMs: 2 } });
	const hashKeys = ["post#1", "user#ada", "user#bob", "user#cat"];
	expect(
		countDistinctPartitions(
			db,
			hashKeys.map((hashKey) => ({ hashKey })),
		),
	).toBe(hashKeys.length);
	await db.batchWriteItems({ items: BLOG });
});

describe("graphGetItems usage: one operation", () => {
	it("get: reads one item", async () => {
		const { results, complete } = await db.graphGetItems({
			ops: {
				post: { op: "get", hashKey: "post#1" },
			},
		});

		expect(complete).toBe(true);
		expect(results.post).toMatchObject({ outcome: "ok", count: 1, item: { hashKey: "post#1", data: { title: "Hello" } } });
	});

	it("get: an item that does not exist is ok, with no item", async () => {
		const { results, complete } = await db.graphGetItems({
			ops: {
				post: { op: "get", hashKey: "post#404" },
			},
		});

		expect(complete).toBe(true);
		expect(results.post).toMatchObject({ outcome: "ok", count: 0 });
		expect(results.post).not.toHaveProperty("item");
	});

	it("query: reads the items of one hash key, in sort-key order", async () => {
		const { results } = await db.graphGetItems({
			ops: {
				lastComment: {
					op: "query",
					hashKey: "post#1",
					sortKeyCondition: { op: "begins_with", prefix: "comment#" },
					scanIndexForward: false,
					limit: 1,
					projection: [{ expr: { ref: "data", path: "$.text" }, as: "text" }],
				},
			},
		});

		expect(results.lastComment).toMatchObject({ outcome: "ok", count: 1, items: [{ data: { text: "Nice." } }] });
	});

	it("transactGet: reads some items as one snapshot", async () => {
		const { results } = await db.graphGetItems({
			ops: {
				users: { op: "transactGet", items: [{ hashKey: "user#ada" }, { hashKey: "user#bob" }] },
			},
		});

		expect(results.users).toMatchObject({
			outcome: "ok",
			count: 2,
			items: [{ item: { data: { name: "Ada" } } }, { item: { data: { name: "Bob" } } }],
		});
	});
});

describe("graphGetItems usage: operations that depend on others", () => {
	it("chain: each get takes its key from the item before it", async () => {
		const { results } = await db.graphGetItems({
			ops: {
				slug: { op: "get", hashKey: "slug#hello" },
				post: { op: "get", hashKey: { from: "slug", path: "$.postId" } },
				author: { op: "get", hashKey: { from: "post", path: "$.authorId" } },
			},
		});

		expect(results.author).toMatchObject({ outcome: "ok", item: { data: { name: "Ada" } } });
	});

	it("forEach with a path: reads one item for each element of an array", async () => {
		const { results } = await db.graphGetItems({
			ops: {
				post: { op: "get", hashKey: "post#1" },
				likers: {
					op: "forEach",
					from: "post",
					path: "$.likerIds",
					do: { op: "get", hashKey: { expr: { ref: "element" } } },
				},
			},
		});

		// `elements` has the order of the array.
		expect(results.likers).toMatchObject({
			outcome: "ok",
			count: 2,
			elements: [
				{ outcome: "ok", item: { data: { name: "Bob" } } },
				{ outcome: "ok", item: { data: { name: "Cat" } } },
			],
		});
	});

	it("forEach with no path: reads one item for each item of a query", async () => {
		const { results } = await db.graphGetItems({
			ops: {
				comments: { op: "query", hashKey: "post#1", sortKeyCondition: { op: "begins_with", prefix: "comment#" } },
				commenters: {
					op: "forEach",
					from: "comments",
					do: { op: "get", hashKey: { expr: { ref: "data", path: "$.by" } } },
				},
			},
		});

		// `commenters.elements[i]` is the user of `comments.items[i]`.
		expect(results.comments).toMatchObject({ items: [{ data: { text: "First!" } }, { data: { text: "Nice." } }] });
		expect(results.commenters).toMatchObject({ elements: [{ item: { data: { name: "Bob" } } }, { item: { data: { name: "Cat" } } }] });
	});

	it("includeInResult: false returns only the count of an operation that other operations need", async () => {
		const { results } = await db.graphGetItems({
			ops: {
				slug: { op: "get", hashKey: "slug#hello", includeInResult: false },
				post: { op: "get", hashKey: { from: "slug", path: "$.postId" } },
			},
		});

		expect(results.slug).toEqual({ outcome: "ok", count: 1 });
		expect(results.post).toMatchObject({ outcome: "ok", item: { data: { title: "Hello" } } });
	});

	it("skipped: an operation with no key to read, or with a true skipIf, does not run", async () => {
		const { results, complete } = await db.graphGetItems({
			ops: {
				post: { op: "get", hashKey: "post#1" },
				// The post has no `editorId`.
				editor: { op: "get", hashKey: { from: "post", path: "$.editorId" } },
				author: {
					op: "get",
					hashKey: { from: "post", path: "$.authorId" },
					skipIf: { from: "post", condition: { op: "eq", args: [{ ref: "data", path: "$.title" }, { val: "Hello" }] } },
				},
			},
		});

		expect(results.editor).toEqual({ outcome: "skipped", reason: "missing_path" });
		expect(results.author).toEqual({ outcome: "skipped", reason: "skip_if" });
		// A skipped operation is not a failure.
		expect(complete).toBe(true);
	});

	it("all together: a page with the post, its author, its comments, and the users who like it", async () => {
		const { results, complete, stats } = await db.graphGetItems({
			ops: {
				slug: { op: "get", hashKey: "slug#hello", includeInResult: false },
				post: { op: "get", hashKey: { from: "slug", path: "$.postId" } },
				author: { op: "get", hashKey: { from: "post", path: "$.authorId" } },
				comments: {
					op: "query",
					hashKey: { from: "slug", path: "$.postId" },
					sortKeyCondition: { op: "begins_with", prefix: "comment#" },
				},
				likers: { op: "forEach", from: "post", path: "$.likerIds", do: { op: "get", hashKey: { expr: { ref: "element" } } } },
			},
		});

		expect(complete).toBe(true);
		expect(results).toMatchObject({
			post: { count: 1, item: { data: { title: "Hello" } } },
			author: { count: 1, item: { data: { name: "Ada" } } },
			comments: { count: 2 },
			likers: { count: 2 },
		});
		// Three levels: the slug, then the post and its comments together, then the users together.
		expect(stats.waves).toBe(3);
	});
});

describe("graphGetItems usage: failures", () => {
	/** The partition of `hashKey` does not answer its next graph read. */
	async function failNextRead(hashKey: string): Promise<void> {
		await controlledPartition(db, { hashKey, sortKey: "" }).testTxResponse("apiGraphGetStep", { error: "lost", times: 1 });
	}

	const ops = {
		post: { op: "get", hashKey: "post#1" },
		author: { op: "get", hashKey: { from: "post", path: "$.authorId" } },
		likers: { op: "forEach", from: "post", path: "$.likerIds", do: { op: "get", hashKey: { expr: { ref: "element" } } } },
	} as const;

	it("throw, the default: the first failure fails the call, and names its operation", async () => {
		await failNextRead("user#cat");

		const error = await errorOf(db.graphGetItems({ ops }));

		// `index` is the position in the array of the `forEach`.
		expect(error).toMatchObject({ code: "foreign_error", attributes: { graphGet: { op: "likers", index: 1 } } });
	});

	it("collect: the result has all that did not fail, and a graph that reads the rest", async () => {
		await failNextRead("user#cat");

		const first = await db.graphGetItems({ ops, onFailure: "collect" });

		expect(first.results).toMatchObject({
			post: { outcome: "ok" },
			author: { outcome: "ok", item: { data: { name: "Ada" } } },
			likers: {
				outcome: "ok",
				count: 1,
				elements: [
					{ outcome: "ok", item: { data: { name: "Bob" } } },
					{ outcome: "unprocessed", code: "foreign_error" },
				],
			},
		});
		// One check for the whole graph.
		expect(first.complete).toBe(false);
		expect(first.failures).toEqual([{ op: "likers", index: 1, outcome: "unprocessed", code: "foreign_error" }]);

		// `retry` is a graph to send as it is. It reads the post again, because the post has the array of the `forEach`.
		expect(Object.keys(first.retry!.ops)).toEqual(["post", "likers"]);
		const second = await db.graphGetItems(first.retry!);
		expect(second).toMatchObject({ complete: true, results: { likers: { outcome: "ok", count: 2 } } });
	});

	it("collect: with includeInResult: false, a forEach with a failed element is not ok", async () => {
		await failNextRead("user#cat");

		const { results, failures } = await db.graphGetItems({
			ops: { post: ops.post, likers: { ...ops.likers, includeInResult: false } },
			onFailure: "collect",
		});

		// Without `elements`, `ok` always means that `count` is complete.
		expect(results.likers).toMatchObject({ outcome: "unprocessed", code: "foreign_error" });
		expect(failures).toEqual([{ op: "likers", index: 1, outcome: "unprocessed", code: "foreign_error" }]);
	});

	it("graphGetItemsWithRetry: sends each retry, and joins the results", async () => {
		await failNextRead("user#cat");

		const result = await FokosDBStd.graphGetItemsWithRetry(db, { ops }, { maxAttempts: 3, baseDelayMs: 1, maxDelayMs: 2 });

		expect(result.complete).toBe(true);
		expect(result.results).toMatchObject({ post: { count: 1 }, author: { count: 1 }, likers: { count: 2 } });
	});

	it("rejected: a failure that a retry cannot repair has no retry, and rejects what depends on it", async () => {
		const { results, complete, retry } = await db.graphGetItems({
			ops: {
				post: { op: "get", hashKey: "post#404", onNotFound: "fail" },
				author: { op: "get", hashKey: { from: "post", path: "$.authorId" } },
				ada: { op: "get", hashKey: "user#ada" },
			},
			onFailure: "collect",
		});

		expect(results).toMatchObject({
			post: { outcome: "rejected", code: "read_graph_item_not_found" },
			author: { outcome: "rejected", code: "dependency_rejected" },
			// The other operations still have their results.
			ada: { outcome: "ok", item: { data: { name: "Ada" } } },
		});
		expect(complete).toBe(false);
		expect(retry).toBeUndefined();
	});
});
