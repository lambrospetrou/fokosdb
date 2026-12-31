import { exports } from "cloudflare:workers";
import { describe, expect, it } from "vitest";

// These requests go through the worker's default export, so they exercise the built `dist/` output
// of `fokosdb/client` and `fokosdb/server` under the same workerd resolution wrangler uses in
// production — including the `workerd` export condition that picks xxhash-wasm's safe loader.

const TOKEN = "test-token";
const headers = { "x-fokos-secret-token": TOKEN, "content-type": "application/json" };

async function rpc(table: string, action: string, body: unknown): Promise<Response> {
	return await exports.default.fetch(`https://example.com/api/rpc/${table}/${action}`, {
		method: "POST",
		headers,
		body: JSON.stringify(body),
	});
}

describe("http-api example worker", () => {
	it("rejects a request with no token", async () => {
		const res = await exports.default.fetch("https://example.com/api/hello/world");
		expect(res.status).toBe(401);
	});

	it("serves an authenticated route", async () => {
		const res = await exports.default.fetch("https://example.com/api/hello/world", { headers });
		expect(res.status).toBe(200);
		expect(await res.json()).toEqual({ message: "Hello, world!" });
	});

	it("increments a counter with a custom operation on its partition", async () => {
		const table = `t-${crypto.randomUUID()}`;
		const increment = async (by: unknown) =>
			await exports.default.fetch(`https://example.com/api/counters/${table}/visits/increment`, {
				method: "POST",
				headers,
				body: JSON.stringify({ by }),
			});
		expect(await (await increment(2)).json()).toEqual({ value: 2 });
		expect(await (await increment(3)).json()).toEqual({ value: 5 });
		expect((await increment("x")).status).toBe(400);

		const read = await exports.default.fetch(`https://example.com/api/counters/${table}/visits`, { headers });
		expect(await read.json()).toEqual({ value: 5 });
		// The counter is an ordinary item, so the item API reads it too.
		const get = await rpc(table, "getItem", { hashKey: "counter#visits" });
		expect(await get.json()).toMatchObject({ item: { kind: "json", data: JSON.stringify({ value: 5 }) } });
	});

	it("round-trips an item through the partition Durable Objects", async () => {
		const table = `t-${crypto.randomUUID()}`;

		const put = await rpc(table, "putItem", { hashKey: "user#1", sortKey: "profile", data: "hello fokos" });
		expect(put.status).toBe(200);
		// A write result has no keys, and no old item without returnValues.
		expect(await put.json()).toEqual({ version: 1, meta: expect.anything() });

		const get = await rpc(table, "getItem", { hashKey: "user#1", sortKey: "profile" });
		expect(get.status).toBe(200);
		expect(await get.json()).toMatchObject({
			item: { data: "hello fokos", dataEncoding: "utf8" },
		});

		const again = await rpc(table, "putItem", { hashKey: "user#1", sortKey: "profile", data: "second", returnValues: "all_old" });
		expect(await again.json()).toMatchObject({
			item: { hashKey: "user#1", sortKey: "profile", kind: "text", data: "hello fokos", dataEncoding: "utf8", version: 1 },
			version: 2,
		});
		const del = await rpc(table, "deleteItem", { hashKey: "user#1", sortKey: "profile", returnValues: "all_old" });
		expect(await del.json()).toMatchObject({ item: { data: "second", dataEncoding: "utf8", version: 2 }, deleted: true });
	});

	it("queryItems returns the items of a projection page", async () => {
		const table = `t-${crypto.randomUUID()}`;
		for (const sk of ["s1", "s2", "s3"]) {
			const put = await rpc(table, "putItem", { hashKey: "qi", sortKey: sk, data: `v-${sk}` });
			expect(put.status).toBe(200);
		}

		const res = await rpc(table, "queryItems", { queries: [{ hashKey: "qi" }], select: "projection" });
		expect(res.status).toBe(200);
		const body = (await res.json()) as { items: Array<Record<string, unknown>>; count: number; scannedCount: number };
		expect(body.items).toHaveLength(3);
		expect(body.count).toBe(3);
		expect(body.scannedCount).toBe(3);
		expect(body.items[0]).toMatchObject({ sortKey: "s1", data: "v-s1", dataEncoding: "utf8" });
	});

	it("queryItems returns projected records and serializes a bytes cell", async () => {
		const table = `t-${crypto.randomUUID()}`;
		for (const sk of ["s1", "s2", "s3"]) {
			const put = await rpc(table, "putItem", { hashKey: "qi", sortKey: sk, data: `v-${sk}` });
			expect(put.status).toBe(200);
		}

		const res = await rpc(table, "queryItems", {
			queries: [{ hashKey: "qi" }],
			projection: [{ expr: { ref: "sortKey" }, as: "id" }, { expr: { ref: "data" } }, { expr: { b64: "AQID" }, as: "bin" }],
		});
		expect(res.status).toBe(200);
		const body = (await res.json()) as { items: Array<Record<string, unknown>>; count: number };
		expect(body.count).toBe(3);
		expect(body.items).toHaveLength(3);
		expect(body.items[0]).toEqual({ kind: "projected", data: { id: "s1", data: "v-s1", bin: { b64: "AQID" } } });
	});

	it("queryItems accepts a filter, in projection and in count mode", async () => {
		const table = `t-${crypto.randomUUID()}`;
		for (const sk of ["s1", "s2", "s3"]) {
			const put = await rpc(table, "putItem", { hashKey: "qi", sortKey: sk, data: `v-${sk}` });
			expect(put.status).toBe(200);
		}
		const filter = { op: "gte", args: [{ ref: "sortKey" }, { val: "s2" }] };

		const res = await rpc(table, "queryItems", { queries: [{ hashKey: "qi" }], filter });
		expect(res.status).toBe(200);
		const body = (await res.json()) as { items: Array<{ sortKey: string }>; count: number; scannedCount: number };
		expect(body.items.map((i) => i.sortKey)).toEqual(["s2", "s3"]);
		expect(body.count).toBe(2);
		expect(body.scannedCount).toBe(3);

		const count = await rpc(table, "queryItems", { queries: [{ hashKey: "qi" }], select: "count", filter });
		expect(count.status).toBe(200);
		const countBody = (await count.json()) as { items: unknown[]; count: number; scannedCount: number };
		expect(countBody.items).toEqual([]);
		expect(countBody.count).toBe(2);
		expect(countBody.scannedCount).toBe(3);
	});

	it("queryItems combines a filter with a projection", async () => {
		const table = `t-${crypto.randomUUID()}`;
		for (const sk of ["s1", "s2", "s3"]) {
			const put = await rpc(table, "putItem", { hashKey: "qi", sortKey: sk, data: `v-${sk}` });
			expect(put.status).toBe(200);
		}

		const res = await rpc(table, "queryItems", {
			queries: [{ hashKey: "qi" }],
			filter: { op: "gte", args: [{ ref: "sortKey" }, { val: "s2" }] },
			projection: [{ expr: { ref: "sortKey" }, as: "id" }],
		});
		expect(res.status).toBe(200);
		const body = (await res.json()) as { items: Array<Record<string, unknown>>; count: number; scannedCount: number };
		expect(body.items).toEqual([
			{ kind: "projected", data: { id: "s2" } },
			{ kind: "projected", data: { id: "s3" } },
		]);
		expect(body.count).toBe(2);
		expect(body.scannedCount).toBe(3);
	});

	it("getItem returns a projected record and serializes a bytes cell", async () => {
		const table = `t-${crypto.randomUUID()}`;
		const put = await rpc(table, "putItem", { hashKey: "pi", sortKey: "s1", data: "v-s1" });
		expect(put.status).toBe(200);

		const res = await rpc(table, "getItem", {
			hashKey: "pi",
			sortKey: "s1",
			projection: [
				{ expr: { ref: "data" }, as: "d" },
				{ expr: { b64: "AQID" }, as: "bin" },
				{ expr: { ref: "version" }, as: "ver" },
			],
		});
		expect(res.status).toBe(200);
		// A projected item is only the record of the projection.
		expect(((await res.json()) as { item: unknown }).item).toEqual({
			kind: "projected",
			data: { d: "v-s1", bin: { b64: "AQID" }, ver: 1 },
		});

		const missing = await rpc(table, "getItem", { hashKey: "pi", sortKey: "nope", projection: [{ expr: { ref: "data" } }] });
		expect(missing.status).toBe(200);
		expect(await missing.json()).not.toHaveProperty("item");
	});

	it("transactGetItems returns projected and complete items in request order", async () => {
		const table = `t-${crypto.randomUUID()}`;
		for (const hk of ["tx-p1", "tx-p2"]) {
			const put = await rpc(table, "putItem", { hashKey: hk, data: `v-${hk}` });
			expect(put.status).toBe(200);
		}

		const res = await rpc(table, "transactGetItems", {
			items: [{ hashKey: "tx-p1", projection: [{ expr: { ref: "data" }, as: "d" }] }, { hashKey: "tx-p2" }],
		});
		expect(res.status).toBe(200);
		const body = (await res.json()) as { items: Array<Record<string, unknown>> };
		expect(body.items).toHaveLength(2);
		expect(body.items[0]).toEqual({ partitionIndex: 0, item: { kind: "projected", data: { d: "v-tx-p1" } } });
		expect(body.items[1]).toMatchObject({ item: { hashKey: "tx-p2", data: "v-tx-p2", dataEncoding: "utf8" } });
	});

	it("graphGetItems reads items that depend on each other, and reports a graph that is not valid as 400", async () => {
		const table = `t-${crypto.randomUUID()}`;
		// The user of each item: the author of the post, and the authors of its two comments.
		const put = (hashKey: string, sortKey: string, by: string) =>
			rpc(table, "updateItem", {
				hashKey,
				sortKey,
				update: [{ action: "set", target: { ref: "data", path: "$.by" }, value: { val: by } }],
			});
		const puts = [
			put("post", "meta", "ada"),
			put("post", "c#1", "bob"),
			put("post", "c#2", "nobody"),
			put("ada", "u", "-"),
			put("bob", "u", "-"),
		];
		for (const res of await Promise.all(puts)) {
			expect(res.status).toBe(200);
		}

		const res = await rpc(table, "graphGetItems", {
			ops: {
				post: { op: "get", hashKey: "post", sortKey: "meta", includeInResult: false },
				author: { op: "get", hashKey: { from: "post", path: "$.by" }, sortKey: "u" },
				comments: {
					op: "query",
					hashKey: { from: "post", key: "hashKey" },
					sortKeyCondition: { op: "begins_with", prefix: "c#" },
					projection: [{ expr: { ref: "data", path: "$.by" }, as: "by" }],
				},
				users: { op: "forEach", from: "comments", do: { op: "get", hashKey: { expr: { ref: "data", path: "$.by" } }, sortKey: "u" } },
				tx: {
					op: "transactGet",
					items: [
						{ hashKey: "bob", sortKey: "u" },
						{ hashKey: "nobody", sortKey: "u" },
					],
				},
			},
		});
		expect(res.status).toBe(200);
		const user = (hashKey: string) => ({ hashKey, sortKey: "u", kind: "json", data: '{"by":"-"}', dataEncoding: "json" });
		const body = (await res.json()) as { results: Record<string, unknown> };
		expect(body).toMatchObject({
			complete: true,
			results: {
				post: { outcome: "ok", count: 1 },
				author: { item: user("ada") },
				comments: { items: [{ kind: "projected", data: { by: "bob" } }, { data: { by: "nobody" } }] },
				users: { count: 1, elements: [{ count: 1, item: user("bob") }, { count: 0 }] },
				tx: { count: 1, items: [{ item: user("bob") }, {}] },
			},
		});
		expect(body.results.post).not.toHaveProperty("item");

		const invalid = await rpc(table, "graphGetItems", { ops: { a: { op: "get", hashKey: { from: "b", path: "$.x" } } } });
		expect(invalid.status).toBe(400);
		expect(await invalid.json()).toMatchObject({ code: "read_graph_invalid" });
	});

	it("batchWriteItems and batchGetItems answer each item in request order", async () => {
		const table = `t-${crypto.randomUUID()}`;
		const write = await rpc(table, "batchWriteItems", {
			items: [
				{ operation: "put", hashKey: "b-1", data: "v-b-1" },
				{ operation: "put", hashKey: "b-2", data: "v-b-2" },
				{ operation: "delete", hashKey: "b-3" },
			],
		});
		expect(write.status).toBe(200);
		expect(await write.json()).toMatchObject({
			results: [
				{ outcome: "ok", operation: "put", version: 1 },
				{ outcome: "ok", operation: "put", version: 1 },
				{ outcome: "ok", operation: "delete", deleted: false },
			],
			unprocessedItems: [],
		});

		const read = await rpc(table, "batchGetItems", {
			items: [{ hashKey: "b-1", projection: [{ expr: { ref: "data" }, as: "d" }] }, { hashKey: "b-2" }, { hashKey: "b-3" }],
		});
		expect(read.status).toBe(200);
		const body = (await read.json()) as { items: unknown[]; unprocessedKeys: unknown[] };
		expect(body.items[0]).toEqual({ outcome: "ok", partitionIndex: expect.any(Number), item: { kind: "projected", data: { d: "v-b-1" } } });
		expect(body.items[1]).toMatchObject({ outcome: "ok", item: { hashKey: "b-2", data: "v-b-2", dataEncoding: "utf8" } });
		// An absent item has no item and no keys.
		expect(body.items[2]).toEqual({ outcome: "ok", partitionIndex: expect.any(Number) });
		expect(body.unprocessedKeys).toEqual([]);
	});

	it("batchWriteItems applies an operation whose condition holds and rejects one whose condition fails", async () => {
		const table = `t-${crypto.randomUUID()}`;
		const body = {
			items: [{ operation: "put", hashKey: "b-1", data: "v", condition: { op: "not_exists", args: [{ ref: "hashKey" }] } }],
		};
		const first = await rpc(table, "batchWriteItems", body);
		expect(first.status).toBe(200);
		expect(await first.json()).toMatchObject({ results: [{ outcome: "ok", operation: "put", version: 1 }] });

		const second = await rpc(table, "batchWriteItems", body);
		expect(second.status).toBe(200);
		expect(await second.json()).toMatchObject({
			results: [{ outcome: "rejected", code: "condition_failed", reason: { code: "condition_failed", hashKey: "b-1" } }],
			unprocessedItems: [],
		});

		const third = await rpc(table, "batchWriteItems", {
			items: [{ ...body.items[0], returnValuesOnConditionCheckFailure: "all_old" }],
		});
		expect(third.status).toBe(200);
		expect(await third.json()).toMatchObject({
			results: [
				{
					outcome: "rejected",
					code: "condition_failed",
					reason: { code: "condition_failed", hashKey: "b-1", item: { data: "v", dataEncoding: "utf8", version: 1 } },
				},
			],
		});
	});

	it("rejects a projection on a count query as 400", async () => {
		const res = await rpc(`t-${crypto.randomUUID()}`, "queryItems", {
			queries: [{ hashKey: "qi" }],
			select: "count",
			projection: [{ expr: { ref: "sortKey" } }],
		});
		expect(res.status).toBe(400);
		expect(await res.json()).toMatchObject({ error: "FokosValidationError", code: "query_projection_with_count" });
	});

	it("queryItems returns a count page with no items", async () => {
		const table = `t-${crypto.randomUUID()}`;
		for (const sk of ["s1", "s2", "s3"]) {
			const put = await rpc(table, "putItem", { hashKey: "qi", sortKey: sk, data: `v-${sk}` });
			expect(put.status).toBe(200);
		}

		const res = await rpc(table, "queryItems", { queries: [{ hashKey: "qi" }], select: "count" });
		expect(res.status).toBe(200);
		const body = (await res.json()) as {
			items: unknown[];
			count: number;
			scannedCount: number;
			cursor?: string;
			meta: { rowsReturned: number };
		};
		expect(body.items).toEqual([]);
		expect(body.count).toBe(3);
		expect(body.scannedCount).toBe(3);
		expect(body.cursor).toBeUndefined();
		expect(body.meta.rowsReturned).toBe(3);
	});

	it("accepts a boundaryRestriction, and reports one that the client refuses as 400", async () => {
		const table = `t-${crypto.randomUUID()}`;
		const put = async (rangeSplitConditions: unknown) =>
			await rpc(table, "putItem", { hashKey: "h", sortKey: "order#7", data: "x", partitionOptions: { rangeSplitConditions } });
		const boundaryRestriction = { kind: "delimiter", delimiter: "#", depth: 2 };
		expect((await put({ maxSizeMb: 500, boundaryRestriction })).status).toBe(200);

		for (const refused of [{ boundaryRestriction }, { maxSizeMb: 500, boundaryRestriction: { ...boundaryRestriction, depth: 0 } }]) {
			const res = await put(refused);
			expect(res.status).toBe(400);
			expect(await res.json()).toMatchObject({ code: "partition_context_options_invalid" });
		}
		expect((await put({ maxSizeMb: 500, boundaryRestriction: { ...boundaryRestriction, kind: "prefix" } })).status).toBe(400);
	});

	it("reports a validation failure as 400", async () => {
		const res = await rpc(`t-${crypto.randomUUID()}`, "putItem", { hashKey: 42 });
		expect(res.status).toBe(400);
	});

	it("answers a FokosError with its status hint, its category, its code, its error_id and retryable", async () => {
		const res = await rpc(`t-${crypto.randomUUID()}`, "putItem", { hashKey: "", data: "v" });
		expect(res.status).toBe(400);
		expect(await res.json()).toMatchObject({
			error: "FokosValidationError",
			code: "hash_key_empty",
			error_id: expect.stringMatching(/^e_2fzzq9_[0-9a-f]{32}$/),
			retryable: false,
		});
	});

	it("reports a failed condition as 409, not as a server error", async () => {
		const condition = { op: "exists", args: [{ ref: "hashKey" }] };
		const res = await rpc(`t-${crypto.randomUUID()}`, "putItem", { hashKey: "absent", data: "v", condition });
		expect(res.status).toBe(409);
		expect(await res.json()).toMatchObject({ error: "FokosConditionCheckError", code: "condition_failed" });
	});

	it("returns the old image of a failed condition on putItem and deleteItem with all_old", async () => {
		const table = `t-${crypto.randomUUID()}`;
		await rpc(table, "putItem", { hashKey: "img", data: "old" });
		const notExists = { op: "not_exists", args: [{ ref: "hashKey" }] };
		const put = await rpc(table, "putItem", {
			hashKey: "img",
			data: "new",
			condition: notExists,
			returnValuesOnConditionCheckFailure: "all_old",
		});
		expect(put.status).toBe(409);
		expect(await put.json()).toMatchObject({
			code: "condition_failed",
			reason: { code: "condition_failed", hashKey: "img", item: { data: "old", dataEncoding: "utf8", version: 1 } },
		});
		const del = await rpc(table, "deleteItem", { hashKey: "img", condition: notExists, returnValuesOnConditionCheckFailure: "none" });
		expect(del.status).toBe(409);
		const body = (await del.json()) as { reason: object };
		expect(body.reason).toEqual({ code: "condition_failed", hashKey: "img" });
	});

	it("updateItem creates an item, increments it with all_new, and reports a failed condition as 409", async () => {
		const table = `t-${crypto.randomUUID()}`;
		const n = { ref: "data", path: "$.n" };
		const created = await rpc(table, "updateItem", { hashKey: "c", update: [{ action: "set", target: n, value: { val: 1 } }] });
		expect(created.status).toBe(200);
		expect(await created.json()).toMatchObject({ version: 1 });

		const inc = [{ action: "set", target: n, value: { fn: "+", args: [n, { val: 1 }] } }];
		const next = await rpc(table, "updateItem", { hashKey: "c", update: inc, returnValues: "all_new" });
		expect(next.status).toBe(200);
		expect(await next.json()).toMatchObject({
			version: 2,
			item: { hashKey: "c", kind: "json", data: JSON.stringify({ n: 2 }), dataEncoding: "json", version: 2 },
		});

		const failed = await rpc(table, "updateItem", {
			hashKey: "c",
			update: inc,
			condition: { op: "eq", args: [{ ref: "version" }, { val: 1 }] },
		});
		expect(failed.status).toBe(409);
		expect(await failed.json()).toMatchObject({ error: "FokosConditionCheckError", code: "condition_failed" });
	});

	it("reports a cancelled transaction as 409, with the result of each operation", async () => {
		const table = `t-${crypto.randomUUID()}`;
		const res = await rpc(table, "transactWriteItems", {
			items: [
				{ operation: "put", hashKey: "tx-1", data: "v" },
				{ operation: "check", hashKey: "tx-absent", condition: { op: "exists", args: [{ ref: "hashKey" }] } },
			],
		});
		expect(res.status).toBe(409);
		expect(await res.json()).toMatchObject({
			error: "FokosTransactionCancelledError",
			code: "transaction_cancelled",
			error_id: expect.stringMatching(/^e_zd7rzd_/),
			retryable: false,
			results: [{ outcome: "passed" }, { outcome: "rejected", reason: { code: "condition_failed", hashKey: "tx-absent" } }],
		});
		// A cancelled transaction applied nothing.
		expect(await (await rpc(table, "getItem", { hashKey: "tx-1" })).json()).not.toHaveProperty("item");
	});
});
