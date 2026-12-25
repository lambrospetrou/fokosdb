/** `FokosDB.deleteItemsByQuery` and `FokosDBStd.deleteAllByQuery`: the checks, the pages, the cursor, and the errors. */
import { describe, expect, it, vi } from "vitest";
import type { FokosDB } from "../src/client/db.js";
import { FokosDBStd } from "../src/client/fokos-std.js";
import type { ConditionExpression } from "../src/protocol/fokosdb/expressions.js";
import type { DeleteItemsByQueryOptions } from "../src/shared/types.js";
import { fokosErrorWith } from "./errors-matchers.js";
import { controlledPartition, holdPendingLock, keysAcrossPartitions, makeDB, txCalls } from "./transactions/tx-helpers.js";

const OP = "apiDeleteItemsByQuery";
const DATA_IS_ODD: ConditionExpression = { op: "eq", args: [{ ref: "data" }, { val: "odd" }] };
const RETRYABLE_FAULT = { error: "Network connection lost.", fault: { retryable: true } } as const;

describe("FokosDB.deleteItemsByQuery", () => {
	// Each test uses hash keys of its own, so the tests share the partitions of one table.
	const db = makeDB({ rootTreesN: 4, controlled: true, retry: { baseDelayMs: 1, maxDelayMs: 2 } });

	/** `count` hash keys on distinct partitions, each with the sort keys "0" to `items - 1`. An odd item has the data "odd". */
	async function seededKeys(count: number, items: number): Promise<string[]> {
		const hashKeys = keysAcrossPartitions(db, count, crypto.randomUUID()).map((key) => key.hashKey);
		await db.batchWriteItems({
			items: hashKeys.flatMap((hashKey) =>
				Array.from({ length: items }, (_, i) => ({
					operation: "put" as const,
					hashKey,
					sortKey: String(i),
					data: i % 2 === 0 ? "even" : "odd",
				})),
			),
		});
		return hashKeys;
	}

	const queriesOf = (hashKeys: string[]) => hashKeys.map((hashKey) => ({ hashKey }));
	const partitionOf = (hashKey: string) => controlledPartition(db, { hashKey, sortKey: "0" });
	const calls = async (hashKey: string) =>
		(await txCalls(db, [{ hashKey, sortKey: "0" }], OP)).filter((req) => new TextDecoder().decode(req.hashKey) === hashKey);

	async function sortKeysOf(client: FokosDB, hashKey: string) {
		return (await client.queryItems({ queries: [{ hashKey }] })).items.map((item) => item.sortKey);
	}

	it("deletes the matches of the filter, and gives the counts and the meta of each partition", async () => {
		const [a, b] = await seededKeys(2, 5);

		const page = await db.deleteItemsByQuery({
			queries: [{ hashKey: a, sortKeyCondition: { op: "gte", value: "2" } }, { hashKey: b }],
			filter: DATA_IS_ODD,
		});

		expect(page).toEqual({
			deletedCount: 3,
			scannedCount: 8,
			meta: { forwardCount: 0, partitions: [expect.objectContaining({ hashDepth: 0 }), expect.objectContaining({ hashDepth: 0 })] },
		});
		expect(page.meta.partitions.map((entry) => entry.servedByActorId)).toEqual([partitionOf(a), partitionOf(b)].map((s) => String(s.id)));
		expect(await sortKeysOf(db, a)).toEqual(["0", "1", "2", "4"]);
		expect(await sortKeysOf(db, b)).toEqual(["0", "2", "4"]);
	});

	it("deletes each candidate when the filter is undefined", async () => {
		const [a] = await seededKeys(1, 3);
		await expect(db.deleteItemsByQuery({ queries: queriesOf([a]), filter: undefined })).resolves.toMatchObject({ deletedCount: 3 });
		expect(await sortKeysOf(db, a)).toEqual([]);
	});

	it("continues at the cursor, over the queries of the request", async () => {
		const [a, b, c] = await seededKeys(3, 4);
		// No key can match the second query.
		const queries = [{ hashKey: a }, { hashKey: c, sortKeyCondition: { op: "between" as const, lower: "3", upper: "1" } }, { hashKey: b }];

		const first = await db.deleteItemsByQuery({ queries, limit: 3 });
		expect(first).toMatchObject({ deletedCount: 3, scannedCount: 3, cursor: expect.any(String) });
		expect(await sortKeysOf(db, a)).toEqual(["3"]);
		// The page starts inside the first query, and the limit ends inside the last one. The position of the
		// cursor applies to the first query only.
		const second = await db.deleteItemsByQuery({ queries, limit: 3, cursor: first.cursor });
		expect(second).toMatchObject({ deletedCount: 3, scannedCount: 3, cursor: expect.any(String) });
		expect(await sortKeysOf(db, a)).toEqual([]);
		expect(await sortKeysOf(db, b)).toEqual(["2", "3"]);
		const last = await db.deleteItemsByQuery({ queries, cursor: second.cursor });
		expect(last).toMatchObject({ deletedCount: 2, scannedCount: 2 });
		expect(last).not.toHaveProperty("cursor");
		expect(await sortKeysOf(db, c)).toHaveLength(4);
	});

	it("deletes from the end of the query with scanIndexForward false", async () => {
		const [a] = await seededKeys(1, 5);
		const request = { queries: [{ hashKey: a, scanIndexForward: false }], limit: 2 };
		const { cursor } = await db.deleteItemsByQuery(request);
		expect(await sortKeysOf(db, a)).toEqual(["0", "1", "2"]);
		await db.deleteItemsByQuery({ ...request, cursor });
		expect(await sortKeysOf(db, a)).toEqual(["0"]);
	});

	it("gives a cursor at the next query when the limit ends with a query, and no cursor after the last one", async () => {
		const [a, b] = await seededKeys(2, 2);
		const first = await db.deleteItemsByQuery({ queries: queriesOf([a, b]), limit: 2 });
		expect(first).toMatchObject({ deletedCount: 2, cursor: expect.any(String) });
		expect(await calls(b)).toHaveLength(0);
		const second = await db.deleteItemsByQuery({ queries: queriesOf([a, b]), limit: 2, cursor: first.cursor });
		expect(second).toMatchObject({ deletedCount: 2 });
		expect(second).not.toHaveProperty("cursor");
	});

	it("gives the whole budget to the first query, and the rest of it to the next one", async () => {
		const [a, b] = await seededKeys(2, 3);
		await db.deleteItemsByQuery({ queries: queriesOf([a, b]), limit: 10 ** 9 });
		const [[first], [second]] = [await calls(a), await calls(b)];
		expect(first).toMatchObject({
			remainingEvaluatedItems: 100_000,
			remainingEvaluatedBytes: 100 * 1024 * 1024,
			remainingPartitionVisits: 100,
			cursor: null,
			filter: null,
		});
		expect(second).toMatchObject({ remainingEvaluatedItems: 99_997, remainingPartitionVisits: 99 });
		expect(second.remainingEvaluatedBytes).toBeLessThan(first.remainingEvaluatedBytes);

		const [c] = await seededKeys(1, 1);
		await db.deleteItemsByQuery({ queries: queriesOf([c]) });
		expect((await calls(c))[0]).toMatchObject({ remainingEvaluatedItems: 100_000 });
	});

	describe("a request that is not valid deletes nothing, and makes no call", () => {
		const FIELDS = "delete_by_query_fields_invalid";
		const condition = (sortKeyCondition: unknown) => (hashKey: string) => ({ queries: [{ hashKey, sortKeyCondition }] });
		it.each([
			["a dry run with select", (hashKey: string) => ({ queries: [{ hashKey }], select: "count" }), FIELDS],
			["condition in place of filter", (hashKey: string) => ({ queries: [{ hashKey }], condition: DATA_IS_ODD }), FIELDS],
			["an unknown option that is undefined", (hashKey: string) => ({ queries: [{ hashKey }], condition: undefined }), FIELDS],
			["maxResponseBytes", (hashKey: string) => ({ queries: [{ hashKey }], maxResponseBytes: 1 }), FIELDS],
			[
				"a misspelled sortKeyCondition",
				(hashKey: string) => ({ queries: [{ hashKey, sortkeyCondition: { op: "eq", value: "0" } }] }),
				FIELDS,
			],
			["a misspelled bound of a range", condition({ op: "range", lowr: { value: "1", inclusive: true } }), FIELDS],
			["a prefix with the name of another operator", condition({ op: "begins_with", value: "1" }), FIELDS],
			["a prefix that is undefined", condition({ op: "begins_with", prefix: undefined }), FIELDS],
			["a bound that is absent", condition({ op: "gte" }), FIELDS],
			["a bound that is a number", condition({ op: "gte", value: 1 }), FIELDS],
			["a bound of a range with no value", condition({ op: "range", upper: { inclusive: true } }), FIELDS],
			["a bound of a range that is not an object", condition({ op: "range", lower: "1" }), FIELDS],
			["a bound of a range that is null", condition({ op: "range", lower: { value: "1", inclusive: true }, upper: null }), FIELDS],
			["a bound of a range that is empty", condition({ op: "range", lower: "" }), FIELDS],
			["a bound with a wrong type of inclusive", condition({ op: "range", lower: { value: "1", inclusive: "false" } }), FIELDS],
			["an unknown field of a bound", condition({ op: "range", lower: { value: "1", inclusive: true, exclusive: true } }), FIELDS],
			["a sortKeyCondition that is null", condition(null), FIELDS],
			["an operator that does not exist", condition({ op: "beginsWith", prefix: "1" }), FIELDS],
			["scanIndexForward null", (hashKey: string) => ({ queries: [{ hashKey, scanIndexForward: null }] }), FIELDS],
			["scanIndexForward with a string", (hashKey: string) => ({ queries: [{ hashKey, scanIndexForward: "false" }] }), FIELDS],
			["no queries", () => ({ queries: [] }), "query_queries_empty"],
			["limit 0", (hashKey: string) => ({ queries: [{ hashKey }], limit: 0 }), "query_limit_invalid"],
			["limit null", (hashKey: string) => ({ queries: [{ hashKey }], limit: null }), "query_limit_invalid"],
			["filter null", (hashKey: string) => ({ queries: [{ hashKey }], filter: null }), "expression_invalid"],
			["a filter that is not valid", (hashKey: string) => ({ queries: [{ hashKey }], filter: { op: "nope" } }), "expression_invalid"],
			["cursor null", (hashKey: string) => ({ queries: [{ hashKey }], cursor: null }), "cursor_malformed"],
			["a cursor that is not valid", (hashKey: string) => ({ queries: [{ hashKey }], cursor: "x!" }), "cursor_malformed"],
		] as const)("%s", async (_name, options, code) => {
			const [a] = await seededKeys(1, 3);
			await expect(db.deleteItemsByQuery(options(a) as unknown as DeleteItemsByQueryOptions)).rejects.toThrow(fokosErrorWith(code));
			expect(await calls(a)).toHaveLength(0);
			expect(await sortKeysOf(db, a)).toHaveLength(3);
		});
	});

	it("refuses a cursor of queryItems, and queryItems refuses a cursor of a delete", async () => {
		const [a] = await seededKeys(1, 5);
		const request = { queries: queriesOf([a]), limit: 1 };
		const { cursor: readCursor } = await db.queryItems(request);
		const { cursor: deleteCursor } = await db.deleteItemsByQuery(request);
		const mismatch = fokosErrorWith("cursor_fingerprint_mismatch");

		await expect(db.deleteItemsByQuery({ ...request, cursor: readCursor })).rejects.toThrow(mismatch);
		await expect(db.queryItems({ ...request, cursor: deleteCursor })).rejects.toThrow(mismatch);
		expect(await sortKeysOf(db, a)).toHaveLength(4);
	});

	it("throws when the first query of the page fails, and does not send it again after a fault", async () => {
		const [a, b] = await seededKeys(2, 2);
		await partitionOf(a).testTxResponse(OP, { ...RETRYABLE_FAULT, afterWork: true, times: 1 });

		await expect(db.deleteItemsByQuery({ queries: queriesOf([a, b]) })).rejects.toThrow(
			expect.objectContaining({ code: "foreign_error", retryable: true }),
		);

		expect(await calls(a)).toHaveLength(1);
		expect(await calls(b)).toHaveLength(0);
	});

	it("returns the page when a later query fails, and the next page starts at that query", async () => {
		const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
		const [a, b] = await seededKeys(2, 2);
		const queries = queriesOf([a, b]);
		await partitionOf(b).testTxResponse(OP, { error: "simulated defect", times: 2 });

		const page = await db.deleteItemsByQuery({ queries });

		expect(page).toMatchObject({ deletedCount: 2, scannedCount: 2, cursor: expect.any(String) });
		expect(page.meta.partitions).toHaveLength(1);
		expect(warn).toHaveBeenCalledWith(expect.objectContaining({ code: "foreign_error", error_id: expect.any(String) }));
		// The cause is still there, and the page has no progress of its own.
		await expect(db.deleteItemsByQuery({ queries, cursor: page.cursor })).rejects.toThrow(fokosErrorWith("foreign_error"));
		await expect(db.deleteItemsByQuery({ queries, cursor: page.cursor })).resolves.toMatchObject({ deletedCount: 2, scannedCount: 2 });
		expect(await calls(a)).toHaveLength(1);
	});

	it("sends a call again after partition_migrating", async () => {
		const [a] = await seededKeys(1, 2);
		await partitionOf(a).testTxResponse(OP, { migrating: true, times: 1 });
		await expect(db.deleteItemsByQuery({ queries: queriesOf([a]) })).resolves.toMatchObject({ deletedCount: 2 });
		expect(await calls(a)).toHaveLength(2);
	});

	it("deleteAllByQuery deletes every match, through a fault that hides an answer and an item that a transaction holds", async () => {
		const [a, b] = await seededKeys(2, 6);
		const release = await holdPendingLock(db, { hashKey: b, sortKey: "3" }, { operation: "delete" });
		await partitionOf(a).testTxResponse(OP, { ...RETRYABLE_FAULT, afterWork: true, times: 1 });
		let released = false;

		const total = await FokosDBStd.deleteAllByQuery(
			db,
			{ queries: queriesOf([a, b]), filter: DATA_IS_ODD, limit: 4 },
			{
				onPage: async () => {
					// The page called the partition of `b`, and the lock stopped it there.
					if (!released && (await calls(b)).length > 0) {
						await release();
						released = true;
					}
				},
			},
		);

		expect(released).toBe(true);
		// The lost answer had 2 deletes and 4 candidates, and the second send found 2 of those candidates.
		expect(total).toEqual({ deletedCount: 4, scannedCount: 10 });
		expect(await sortKeysOf(db, a)).toEqual(["0", "2", "4"]);
		expect(await sortKeysOf(db, b)).toEqual(["0", "2", "4"]);
	});
});
