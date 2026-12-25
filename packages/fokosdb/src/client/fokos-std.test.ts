import { describe, expect, it } from "vitest";
import { FokosDBStd } from "./fokos-std.js";
import type { BatchGetItemKey, BatchGetItemResult, BatchWriteItem, BatchWriteItemResult, ItemBatcher } from "../shared/batch-api-types.js";
import { CORE_INTERNAL_CODES, CONFLICT_CODES, FokosConflictError, FokosError, FokosInternalError } from "../shared/errors.js";
import { systemPlatform, type FokosPlatform } from "../shared/platform.js";
import type { DeleteItemsByQueryOptions, DeleteItemsByQueryResult } from "../shared/types.js";
import type { FokosDBRetryOptions } from "./db.js";
import { fokosErrorWith } from "../../test/errors-matchers.js";

// The value cases live in key-codec.test.ts with `KeyCodec.publicSuccessor`; here only the
// validation and the overload typing that FokosDBStd adds on top are pinned.
describe("FokosDBStd.sortKeySuccessor — validation and typing", () => {
	it("rejects a NUL in a string prefix", () => {
		expect(() => FokosDBStd.sortKeySuccessor("s\0k")).toThrow(fokosErrorWith("key_contains_nul", { key: "sortKey" }));
	});

	it("keeps the input type on the result", () => {
		const s: string | undefined = FokosDBStd.sortKeySuccessor("x");
		const b: Uint8Array | undefined = FokosDBStd.sortKeySuccessor(new Uint8Array([1]));
		expect(s).toBe("y");
		expect(b).toEqual(new Uint8Array([2]));
	});
});

describe("FokosDBStd.notBeginsWith", () => {
	it("builds the two complement ranges in scan order", () => {
		expect(FokosDBStd.notBeginsWith("hk", "order#")).toEqual([
			{ hashKey: "hk", sortKeyCondition: { op: "lt", value: "order#" }, scanIndexForward: true },
			{ hashKey: "hk", sortKeyCondition: { op: "gte", value: "order$" }, scanIndexForward: true },
		]);
	});

	it("reverses the ranges with scanIndexForward=false", () => {
		expect(FokosDBStd.notBeginsWith("hk", "order#", { scanIndexForward: false })).toEqual([
			{ hashKey: "hk", sortKeyCondition: { op: "gte", value: "order$" }, scanIndexForward: false },
			{ hashKey: "hk", sortKeyCondition: { op: "lt", value: "order#" }, scanIndexForward: false },
		]);
	});

	it("drops the upper range when the prefix has no successor", () => {
		expect(FokosDBStd.notBeginsWith("hk", "\u{10FFFF}")).toEqual([
			{ hashKey: "hk", sortKeyCondition: { op: "lt", value: "\u{10FFFF}" }, scanIndexForward: true },
		]);
	});

	it("returns no sub-queries for an empty prefix", () => {
		expect(FokosDBStd.notBeginsWith("hk", "")).toEqual([]);
		expect(FokosDBStd.notBeginsWith("hk", new Uint8Array([]))).toEqual([]);
	});
});

describe("FokosDBStd.batchWriteItemsWithRetry — a condition after unknown", () => {
	it("keeps unknown when the resend fails its condition, because the first try can have applied", async () => {
		const answers: BatchWriteItemResult[] = [
			{ outcome: "unknown", code: "foreign_error", error_id: "e_1" },
			{ outcome: "rejected", code: "condition_failed", error_id: "e_2", partitionIndex: 0 },
		];
		let calls = 0;
		const batcher: ItemBatcher = {
			batchGetItems: () => Promise.reject(new Error("not used")),
			batchWriteItems: (opts) => {
				const result = answers[calls++];
				return Promise.resolve({
					results: [result],
					unprocessedItems: result.outcome === "unknown" ? opts.items : [],
					meta: { forwardCount: 0, partitions: [] },
				});
			},
		};
		const item: BatchWriteItem = { operation: "put", hashKey: "k", data: "v", condition: { op: "not_exists", args: [{ ref: "hashKey" }] } };

		const write = await FokosDBStd.batchWriteItemsWithRetry(batcher, { items: [item] }, { baseDelayMs: 1, maxDelayMs: 2, maxAttempts: 3 });

		expect(calls).toBe(2);
		expect(write.results).toEqual([answers[0]]);
		expect(write.unprocessedItems).toEqual([item]);
	});
});

/**
 * A batcher whose read answers each call with `answer(keys)`. It records the keys of each call and
 * the waits of the backoff, and it never sleeps.
 */
function readBatcher(answer: (keys: BatchGetItemKey[]) => BatchGetItemResult[], retry?: FokosDBRetryOptions) {
	const calls: string[][] = [];
	const waits: number[] = [];
	const platform: FokosPlatform = {
		...systemPlatform,
		wait: (ms) => {
			waits.push(ms);
			return Promise.resolve();
		},
	};
	const batcher: ItemBatcher = {
		batchGetItems: (opts) => {
			const keys = opts.items as BatchGetItemKey[];
			calls.push(keys.map((key) => key.hashKey as string));
			const items = answer(keys);
			const unprocessedKeys = keys.filter((_, i) => items[i].outcome === "unprocessed");
			return Promise.resolve({ items, unprocessedKeys, meta: { forwardCount: 0, partitions: [{ servedByActorId: "p" }] } } as never);
		},
		batchWriteItems: () => Promise.reject(new Error("not used")),
		platform,
		retry,
	};
	return { batcher, calls, waits };
}

const OK: BatchGetItemResult = { outcome: "ok", partitionIndex: 0 };
const TOO_LARGE: BatchGetItemResult = { outcome: "unprocessed", code: "response_too_large" };
const FAULT: BatchGetItemResult = { outcome: "unprocessed", code: "foreign_error", error_id: "e_1" };
const SHORT_RETRY = { baseDelayMs: 1, maxDelayMs: 2 };

describe("FokosDBStd.batchGetItemsWithRetry — pages and attempts", () => {
	const keys: BatchGetItemKey[] = ["a", "b", "c", "d"].map((hashKey) => ({ hashKey }));

	it("reads every page at once, and a page does not count as an attempt", async () => {
		// Each call answers only its first key, as `batchGetItems` does with a small `maxResponseBytes`.
		const { batcher, calls, waits } = readBatcher((page) => page.map((_, i) => (i === 0 ? OK : TOO_LARGE)));

		const read = await FokosDBStd.batchGetItemsWithRetry(batcher, { items: keys }, { ...SHORT_RETRY, maxAttempts: 1 });

		// Each page answers 1 key, so each next call sends at most 2 keys.
		expect(calls).toEqual([["a", "b", "c", "d"], ["b", "c"], ["c", "d"], ["d"]]);
		expect(waits).toEqual([]);
		expect(read.items).toEqual([OK, OK, OK, OK]);
		expect(read.unprocessedKeys).toEqual([]);
	});

	it("doubles the keys of the next call after a page where every key fits", async () => {
		const many: BatchGetItemKey[] = Array.from({ length: 10 }, (_, i) => ({ hashKey: `k${i}` }));
		// The first call answers only "k0". Every later call answers all its keys.
		const { batcher, calls } = readBatcher((page) => page.map((key, i) => (i === 0 || page.length < many.length ? OK : TOO_LARGE)));

		const read = await FokosDBStd.batchGetItemsWithRetry(batcher, { items: many }, { ...SHORT_RETRY, maxAttempts: 1 });

		expect(calls.map((keys) => keys.length)).toEqual([10, 2, 4, 3]);
		expect(read.unprocessedKeys).toEqual([]);
	});

	it("keeps the size of the next call after an error, and keeps the last answer of a key that waits", async () => {
		const many: BatchGetItemKey[] = Array.from({ length: 6 }, (_, i) => ({ hashKey: `k${i}` }));
		// The first call answers only "k0". Then "k1" always fails, and each call answers the key after it.
		const answerOf = (page: BatchGetItemKey[], key: BatchGetItemKey, i: number): BatchGetItemResult => {
			if (page.length === many.length) {
				return i === 0 ? OK : TOO_LARGE;
			}
			if (key.hashKey === "k1") {
				return FAULT;
			}
			return i === 1 ? OK : TOO_LARGE;
		};
		const { batcher, calls } = readBatcher((page) => page.map((key, i) => answerOf(page, key, i)));

		const read = await FokosDBStd.batchGetItemsWithRetry(batcher, { items: many }, { ...SHORT_RETRY, maxAttempts: 2 });

		expect(calls).toEqual([
			["k0", "k1", "k2", "k3", "k4", "k5"],
			["k1", "k2"],
			["k1", "k3"],
		]);
		expect(read.items).toEqual([OK, FAULT, OK, OK, TOO_LARGE, TOO_LARGE]);
		expect(read.unprocessedKeys).toEqual([{ hashKey: "k1" }, { hashKey: "k4" }, { hashKey: "k5" }]);
	});

	it("counts a call with an error, and waits before the next call", async () => {
		// Key "a" always fails. Of the other keys, each call answers only the first one.
		const { batcher, calls, waits } = readBatcher((page) => {
			const answered = page.find((key) => key.hashKey !== "a");
			return page.map((key) => (key.hashKey === "a" ? FAULT : key === answered ? OK : TOO_LARGE));
		});

		const read = await FokosDBStd.batchGetItemsWithRetry(batcher, { items: keys }, { ...SHORT_RETRY, maxAttempts: 2 });

		// Call 1 has an error and counts. Call 2 has an error again and reaches `maxAttempts`.
		expect(calls).toEqual([
			["a", "b", "c", "d"],
			["a", "c", "d"],
		]);
		expect(waits).toHaveLength(1);
		expect(read.items).toEqual([FAULT, OK, OK, TOO_LARGE]);
		expect(read.unprocessedKeys).toEqual([{ hashKey: "a" }, { hashKey: "d" }]);
	});

	it("counts a call that answers no key, so a batcher that never answers stops", async () => {
		const { batcher, calls } = readBatcher((page) => page.map(() => TOO_LARGE));

		const read = await FokosDBStd.batchGetItemsWithRetry(batcher, { items: keys }, { ...SHORT_RETRY, maxAttempts: 3 });

		expect(calls).toHaveLength(3);
		expect(read.unprocessedKeys).toEqual(keys);
	});

	it("uses the retry options of the batcher when the call gives none", async () => {
		const { batcher, calls } = readBatcher((page) => page.map(() => FAULT), { ...SHORT_RETRY, maxAttempts: 2 });

		await FokosDBStd.batchGetItemsWithRetry(batcher, { items: keys });

		expect(calls).toHaveLength(2);
	});
});

describe("FokosDBStd.deleteAllByQuery", () => {
	const LOCKED = new FokosConflictError(CONFLICT_CODES.item_locked_by_transaction, { message: "locked" });
	const RUNTIME_FAULT = FokosError.wrap(Object.assign(new Error("lost"), { retryable: true }));
	const OVERLOADED = FokosError.wrap(Object.assign(new Error("overloaded"), { overloaded: true }));
	const DEFECT = new FokosInternalError(CORE_INTERNAL_CODES.foreign_error, { message: "defect" });
	const OPTIONS: DeleteItemsByQueryOptions = { queries: [{ hashKey: "k" }], limit: 2 };
	const page = (cursor?: string): DeleteItemsByQueryResult => ({
		deletedCount: 1,
		scannedCount: 2,
		...(cursor === undefined ? {} : { cursor }),
		meta: { forwardCount: 0, partitions: [] },
	});

	/** A client that gives `answers` in order. It records the options of each call, and the waits. */
	function deleter(answers: Array<DeleteItemsByQueryResult | Error>, retry?: FokosDBRetryOptions) {
		const calls: DeleteItemsByQueryOptions[] = [];
		const waits: number[] = [];
		const db = {
			deleteItemsByQuery: (opts: DeleteItemsByQueryOptions) => {
				const answer = answers[calls.length];
				calls.push(opts);
				return answer instanceof Error ? Promise.reject(answer) : Promise.resolve(answer);
			},
			platform: {
				...systemPlatform,
				random: () => 0.999_999,
				wait: (ms: number) => {
					waits.push(ms);
					return Promise.resolve();
				},
			},
			retry,
		};
		return { db, calls, waits, cursors: () => calls.map((opts) => opts.cursor) };
	}

	it("sends each cursor until a page has none, and sums the counts", async () => {
		const { db, calls, waits } = deleter([page("c1"), page("c2"), page()]);
		const total = await FokosDBStd.deleteAllByQuery(db, { ...OPTIONS, cursor: "c0" });
		expect(total).toEqual({ deletedCount: 3, scannedCount: 6 });
		expect(calls).toEqual(["c0", "c1", "c2"].map((cursor) => ({ ...OPTIONS, cursor })));
		expect(waits).toEqual([]);
	});

	it("waits and sends the same page again after each error that can clear", async () => {
		const { db, waits, cursors } = deleter([page("c1"), LOCKED, RUNTIME_FAULT, OVERLOADED, page()]);
		const total = await FokosDBStd.deleteAllByQuery(db, OPTIONS, { retry: { baseDelayMs: 10, maxDelayMs: 1_000, maxAttempts: 4 } });
		expect(total).toEqual({ deletedCount: 2, scannedCount: 4 });
		expect(cursors()).toEqual([undefined, "c1", "c1", "c1", "c1"]);
		expect(waits).toHaveLength(3);
		expect(waits).toEqual([...waits].sort((a, b) => a - b));
		expect(waits[2]).toBeGreaterThan(waits[0]);
	});

	it("counts the failed calls in sequence only, and then throws the last error", async () => {
		const { db, calls, waits } = deleter([LOCKED, page("c1"), LOCKED, page("c2"), RUNTIME_FAULT, LOCKED, page()], {
			...SHORT_RETRY,
			maxAttempts: 2,
		});
		await expect(FokosDBStd.deleteAllByQuery(db, OPTIONS)).rejects.toBe(LOCKED);
		expect(calls).toHaveLength(6);
		expect(waits).toHaveLength(3);
	});

	it("throws any other error at once", async () => {
		const { db, calls } = deleter([page("c1"), DEFECT, page()]);
		await expect(FokosDBStd.deleteAllByQuery(db, OPTIONS)).rejects.toBe(DEFECT);
		expect(calls).toHaveLength(2);
	});

	it("waits for onPage before the next call, and stops at its error", async () => {
		const { db, calls } = deleter([page("c1"), page("c2"), page()]);
		const seen: Array<[cursor: string | undefined, calls: number]> = [];
		const stop = Object.assign(new Error("stop"), { retryable: true });
		const job = FokosDBStd.deleteAllByQuery(db, OPTIONS, {
			onPage: async ({ cursor }) => {
				await Promise.resolve();
				seen.push([cursor, calls.length]);
				if (cursor === "c2") {
					throw stop;
				}
			},
		});
		await expect(job).rejects.toBe(stop);
		expect(seen).toEqual([
			["c1", 1],
			["c2", 2],
		]);
		expect(calls).toHaveLength(2);
	});

	it("gives the last page to onPage", async () => {
		const { db } = deleter([page()]);
		const pages: DeleteItemsByQueryResult[] = [];
		await FokosDBStd.deleteAllByQuery(db, OPTIONS, { onPage: (p) => void pages.push(p) });
		expect(pages).toEqual([page()]);
	});
});
