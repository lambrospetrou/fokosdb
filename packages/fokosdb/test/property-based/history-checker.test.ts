// The tests of the history checker, over histories that this file writes. No database runs here.
import { describe, expect, it } from "vitest";
import { checkHistory, type Document, type Operation, type Step } from "./history-checker.js";

const read = (key: string, data: Document | null, version = 1): Step => ({ type: "read", key, item: data && { data, version } });
const exists = (key: string, is: boolean): Step => ({ type: "exists", key, exists: is });
const put = (key: string, data: Document, version?: number): Step => ({ type: "put", key, data, version });
const update = (key: string, set: Document, version?: number): Step => ({ type: "update", key, set, version });
const del = (key: string): Step => ({ type: "delete", key });

const op = (start: number, end: Operation["end"], ...steps: Step[]): Operation => ({ name: `op${start}`, start, end, steps });
const plainRead = (start: number, end: number, ...steps: Step[]): Operation => ({ ...op(start, end, ...steps), plainRead: true });

/** The names of the searches that found no order: `key <key>` or `all keys`. */
const failed = (...history: Operation[]): string[] => checkHistory(history).map((violation) => violation.slice(0, violation.indexOf(":")));

const A = { by: "a" };
const B = { by: "b" };
const C = { by: "c" };

describe("one key", () => {
	it("accepts a serial history", () => {
		expect(
			failed(
				op(1, 2, read("x", null)),
				op(3, 4, put("x", A, 1)),
				op(5, 6, read("x", A, 1)),
				op(7, 8, update("x", { n: 1 }, 2)),
				op(9, 10, read("x", { n: 1, by: "a" }, 2)),
				op(11, 12, del("x")),
				op(13, 14, read("x", null)),
			),
		).toEqual([]);
	});

	it("checks each key", () => {
		const writes = [op(1, 2, put("x", A)), op(3, 4, put("y", A))];
		expect(failed(...writes, plainRead(5, 6, read("x", null)))).toEqual(["key x"]);
		expect(failed(...writes, plainRead(5, 6, read("y", null)))).toEqual(["key y"]);
	});

	it("lets a read that overlaps a write see the old or the new value", () => {
		const writes = [op(1, 2, put("x", A, 1)), op(3, 6, put("x", B, 2))];
		expect(failed(...writes, op(4, 5, read("x", A, 1)))).toEqual([]);
		expect(failed(...writes, op(4, 5, read("x", B, 2)))).toEqual([]);
	});

	it("lets two writes that overlap apply in each order", () => {
		const writes = [op(1, 3, put("x", A)), op(2, 4, put("x", B))];
		expect(failed(...writes, op(5, 6, read("x", A, 2)))).toEqual([]);
		expect(failed(...writes, op(5, 6, read("x", B, 2)))).toEqual([]);
	});

	it("finds a read that misses a write that got its answer before the read started", () => {
		const writes = [op(1, 2, put("x", A, 1)), op(3, 4, put("x", B, 2))];
		expect(failed(...writes, plainRead(5, 6, read("x", A, 1)))).toEqual(["key x"]);
	});

	it("finds a read of the old value after a read of the new value", () => {
		const write = [op(1, 2, put("x", A, 1)), op(3, 10, put("x", B, 2))];
		expect(failed(...write, plainRead(4, 5, read("x", B, 2)), plainRead(6, 7, read("x", A, 1)))).toEqual(["key x"]);
		expect(failed(...write, plainRead(4, 5, read("x", A, 1)), plainRead(6, 7, read("x", B, 2)))).toEqual([]);
	});

	it("finds a lost update between two concurrent writes", () => {
		const updates = [op(1, 2, put("x", A, 1)), op(3, 6, update("x", { m: 1 })), op(4, 5, update("x", { n: 1 }))];
		expect(failed(...updates, plainRead(7, 8, read("x", { by: "a", m: 1, n: 1 }, 3)))).toEqual([]);
		expect(failed(...updates, plainRead(7, 8, read("x", { by: "a", m: 1 }, 3)))).toEqual(["key x"]);
	});

	it("uses the result of a condition", () => {
		const writes = [op(1, 2, put("x", A, 1)), op(3, 6, del("x"))];
		expect(failed(...writes, op(4, 5, exists("x", true), put("x", B, 2)))).toEqual([]);
		expect(failed(...writes, op(4, 5, exists("x", false), put("x", B, 3)))).toEqual([]);
		expect(failed(...writes, op(4, 5, exists("x", false), put("x", B, 2)))).toEqual(["key x", "all keys"]);
		expect(failed(...writes, op(7, 8, exists("x", true)))).toEqual(["key x", "all keys"]);
	});

	it("accepts a delete and an update of an absent item", () => {
		expect(failed(op(1, 2, del("x")), op(3, 4, read("x", null)), op(5, 6, put("x", A, 1)))).toEqual([]);
		expect(failed(op(1, 2, update("x", { n: 1 }, 1)), op(3, 4, read("x", { n: 1 }, 1)))).toEqual([]);
	});

	it("applies the steps of one operation in their order", () => {
		const steps = [put("x", A), update("x", { by: "b", n: 1 }), exists("x", true)];
		expect(failed(op(1, 2, ...steps), op(3, 4, read("x", { by: "b", n: 1 }, 2)))).toEqual([]);
	});
});

describe("versions", () => {
	it("finds an overwrite that does not add one", () => {
		expect(failed(op(1, 2, put("x", A, 1)), op(3, 4, put("x", B, 2)))).toEqual([]);
		expect(failed(op(1, 2, put("x", A, 1)), op(3, 4, put("x", B, 1)))).toEqual(["key x", "all keys"]);
		expect(failed(op(1, 2, put("x", A, 1)), op(3, 4, put("x", B, 3)))).toEqual(["key x", "all keys"]);
	});

	// The delete of version 5 has version 6.
	it("lets a new item start at any version above the delete", () => {
		const removed = [op(1, 2, put("x", A, 5)), op(3, 4, del("x"))];
		expect(failed(...removed, op(5, 6, put("x", B, 7)))).toEqual([]);
		expect(failed(...removed, op(5, 6, put("x", B, 60)))).toEqual([]);
		expect(failed(...removed, op(5, 6, put("x", B, 6)))).toEqual(["key x", "all keys"]);
	});

	it("keeps the version that the first read of a new item reports", () => {
		const first = [op(1, 2, put("x", A)), op(3, 4, read("x", A, 7))];
		expect(failed(...first, op(5, 6, put("x", B, 8)))).toEqual([]);
		expect(failed(...first, op(5, 6, read("x", A, 8)))).toEqual(["key x", "all keys"]);
	});

	it("uses the version that an update reports", () => {
		expect(failed(op(1, 2, update("x", A, 3)), op(3, 4, read("x", A, 1)))).toEqual(["key x", "all keys"]);
	});
});

describe("transactions", () => {
	const setup = op(1, 2, put("x", A), put("y", A));
	const transaction = op(3, 10, put("x", B), put("y", B));

	it("finds a transactional read that returns a part of a transaction", () => {
		expect(failed(setup, transaction, op(4, 5, read("x", B, 2), read("y", B, 2)))).toEqual([]);
		expect(failed(setup, transaction, op(4, 5, read("x", B, 2), read("y", A, 1)))).toEqual(["all keys"]);
	});

	it("lets plain reads see a part of a transaction", () => {
		expect(failed(setup, transaction, plainRead(4, 5, read("x", B, 2)), plainRead(6, 7, read("y", A, 1)))).toEqual([]);
	});

	it("finds two transactional reads that see two writes in opposite orders", () => {
		const writes = [op(3, 10, put("x", B)), op(4, 11, put("y", B))];
		const first = op(5, 6, read("x", B, 2), read("y", A, 1));
		expect(failed(setup, ...writes, first, op(5, 9, read("x", B, 2), read("y", B, 2)))).toEqual([]);
		expect(failed(setup, ...writes, first, op(5, 9, read("x", A, 1), read("y", B, 2)))).toEqual(["all keys"]);
	});

	it("finds two transactions that each read what the other one wrote", () => {
		const one = op(3, 6, exists("x", false), put("y", B));
		const two = op(4, 5, exists("y", false), put("x", B));
		expect(failed(one, two)).toEqual(["all keys"]);
	});
});

describe("a write with an unknown outcome", () => {
	const before = op(1, 2, put("x", A, 1));
	const unknown = op(3, "unknown", put("x", B));

	it("can apply at any time after its start, or never", () => {
		expect(failed(before, unknown, op(4, 5, read("x", A, 1)))).toEqual([]);
		expect(failed(before, unknown, op(4, 5, read("x", B, 2)))).toEqual([]);
		expect(failed(before, unknown, op(4, 5, read("x", A, 1)), op(6, 7, read("x", B, 2)))).toEqual([]);
		expect(failed(before, op(3, "unknown", exists("x", false), put("x", B)))).toEqual([]);
	});

	it("does not apply before its start, and does not apply two times", () => {
		expect(failed(op(1, 2, read("x", B, 1)), unknown)).toEqual(["key x", "all keys"]);
		expect(failed(before, unknown, op(4, 5, put("x", C, 3)))).toEqual([]);
		expect(failed(before, unknown, op(4, 5, put("x", C, 4)))).toEqual(["key x", "all keys"]);
	});

	it("does not apply in part", () => {
		const transaction = op(3, "unknown", put("x", B), put("y", B));
		expect(failed(before, transaction, op(4, 5, read("x", B, 2), read("y", B, 1)))).toEqual([]);
		expect(failed(before, transaction, op(4, 5, read("x", B, 2), read("y", null)))).toEqual(["all keys"]);
	});
});

describe("the search", () => {
	it("names the operations that cannot be next", () => {
		const stale = plainRead(5, 6, read("x", A, 1));
		const writes = [op(1, 2, put("x", A, 1)), op(3, 4, put("x", B, 2)), op(7, 8, put("x", C, 3))];
		const [violation, ...others] = checkHistory([...writes, stale]);
		expect(others).toEqual([]);
		expect(violation).toBe(
			`key x: no order explains the answers. The longest order has 2 of 4 operations, and stops before these:\n  ${JSON.stringify(stale)}`,
		);
	});

	// 8 times, 6 writes overlap. They have 720 orders each time, but only 64 states.
	const overlapping = Array.from({ length: 8 }, (_, n) =>
		Array.from({ length: 6 }, (_, i) => op(n * 100 + i, n * 100 + 50, put(`k${i}`, { by: n }))),
	).flat();

	it("visits a state one time, also when many orders give it", () => {
		const [, all] = checkHistory([...overlapping, op(900, 901, read("k0", A))], 1_000);
		expect(all).toContain("all keys: no order explains the answers.");
	});

	it("does not accept a history when it stops at the limit", () => {
		expect(checkHistory(overlapping, 10)).toEqual([
			expect.stringContaining("all keys: the search stopped at 10 states, so it has no result."),
		]);
	});
});
