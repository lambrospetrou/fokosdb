// The tests of the history checker, over histories that this file writes. No database runs here.
import fc from "fast-check";
import { describe, expect, it } from "vitest";
import { propertyRuns } from "./harness.js";
import { checkHistory, type Document, type Operation, type Step } from "./history-checker.js";

const read = (key: string, data: Document | null, version = 1): Step => ({ type: "read", key, item: data && { data, version } });
const exists = (key: string, is: boolean): Step => ({ type: "exists", key, exists: is });
const put = (key: string, data: Document, version?: number): Step => ({ type: "put", key, data, version });
const update = (key: string, set: Document, version?: number): Step => ({ type: "update", key, set, version });
const del = (key: string): Step => ({ type: "delete", key });

const op = (start: number, end: Operation["end"], ...steps: Step[]): Operation => ({ name: `op${start}`, start, end, steps });
const plainRead = (start: number, end: number, ...steps: Step[]): Operation => ({ ...op(start, end, ...steps), plainRead: true });

/** The names of the searches that found no order: `key <key>` or `all keys`. */
const failed = (...history: Operation[]): string[] => checkHistory(history).violations.map((v) => v.slice(0, v.indexOf(":")));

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

	it("accepts an empty history", () => {
		expect(checkHistory([])).toEqual({ violations: [], states: 1 });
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

	it("finds a read that misses a write that got its answer before the read started", () => {
		const writes = [op(1, 2, put("x", A, 1)), op(3, 4, put("x", B, 2))];
		expect(failed(...writes, plainRead(5, 6, read("x", A, 1)))).toEqual(["key x"]);
	});

	it("finds a read of the old value after a read of the new value", () => {
		const write = [op(1, 2, put("x", A, 1)), op(3, 10, put("x", B, 2))];
		expect(failed(...write, plainRead(4, 5, read("x", B, 2)), plainRead(6, 7, read("x", A, 1)))).toEqual(["key x"]);
		expect(failed(...write, plainRead(4, 5, read("x", A, 1)), plainRead(6, 7, read("x", B, 2)))).toEqual([]);
	});

	it("finds a value that no write of the history gave", () => {
		expect(failed(op(1, 2, put("x", A, 1)), plainRead(3, 4, read("x", B, 1)))).toEqual(["key x"]);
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
		expect(failed(op(1, 2, del("x")), op(3, 4, read("x", null)))).toEqual([]);
		expect(failed(op(1, 2, update("x", { n: 1 }, 1)), op(3, 4, read("x", { n: 1 }, 1)))).toEqual([]);
	});

	it("applies the steps of one operation in their order", () => {
		const steps = [put("x", A), update("x", { by: "b", n: 1 }), exists("x", true)];
		expect(failed(op(1, 2, ...steps), op(3, 4, read("x", { by: "b", n: 1 }, 2)))).toEqual([]);
		expect(failed(op(1, 2, put("x", A, 1)), op(3, 4, del("x"), put("x", B, 3)), op(5, 6, read("x", B, 3)))).toEqual([]);
	});

	it("applies a delete of an absent item at a later time when only that order explains the answers", () => {
		expect(failed(op(1, 4, del("x")), op(2, 3, put("x", A, 1)), op(5, 6, read("x", null)))).toEqual([]);
		const withCondition = op(1, 4, exists("y", false), del("x"));
		expect(failed(withCondition, op(2, 3, put("x", A, 1)), op(5, 6, read("x", null)))).toEqual([]);
	});

	it("does not accept a value of a different type", () => {
		expect(failed(op(1, 2, put("x", { n: 1 })), op(3, 4, read("x", { n: "1" }, 1)))).toEqual(["key x", "all keys"]);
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

	it("finds a version below the number of the writes", () => {
		expect(failed(op(1, 2, put("x", A)), op(3, 4, put("x", B)), op(5, 6, read("x", B, 1)))).toEqual(["key x", "all keys"]);
	});

	it("uses the version that an update reports", () => {
		expect(failed(op(1, 2, update("x", A, 3)), op(3, 4, read("x", A, 1)))).toEqual(["key x", "all keys"]);
	});

	it("tries both orders of two writes that overlap", () => {
		const writes = [op(1, 10, put("x", A)), op(1, 10, put("x", B))];
		expect(failed(...writes, op(11, 12, read("x", A, 2)))).toEqual([]);
		expect(failed(...writes, op(11, 12, read("x", B, 2)))).toEqual([]);
	});

	// Two writes store the same data here. The search must not give the version of the later one to the earlier one.
	it("tries a read of an equal value at a later version", () => {
		const reads = [op(3, 10, read("x", A, 3)), op(4, 5, read("x", A, 1))];
		expect(failed(op(1, 2, put("x", A)), ...reads, op(6, 7, put("x", B)), op(8, 9, put("x", A)))).toEqual([]);
	});

	// The delete can come first and change nothing, and then the version of B must be 2. It can also come between
	// the two writes, and then B is a new item with a version that is not known.
	it("tries an order that leaves the version unknown after an order that gives it", () => {
		const writes = [op(1, 8, del("x")), op(2, 3, put("x", A, 1)), op(4, 5, put("x", B))];
		expect(failed(...writes, op(9, 10, read("x", B, 7)))).toEqual([]);
	});
});

describe("transactions", () => {
	const setup = op(1, 2, put("x", A), put("y", A));
	const transaction = op(3, 10, put("x", B), put("y", B));

	it("finds a transactional read that returns a part of a transaction", () => {
		expect(failed(setup, transaction, op(4, 5, read("x", B, 2), read("y", B, 2)))).toEqual([]);
		expect(failed(setup, transaction, op(4, 5, read("x", B, 2), read("y", A, 1)))).toEqual(["all keys"]);
	});

	it("finds two transactional reads of one key each that see a part of a transaction", () => {
		expect(failed(setup, transaction, op(4, 5, read("x", B, 2)), op(6, 7, read("y", A, 1)))).toEqual(["all keys"]);
	});

	// The delete removes what the transaction wrote to x. Only the plain read shows that the transaction came first.
	it.each([20, "pending", "unknown"] as const)("uses what a plain read saw of a transaction with the end %s", (end) => {
		const seen = [setup, op(3, end, put("x", B), put("y", B)), plainRead(4, 5, read("x", B, 2)), op(6, 7, del("x"))];
		expect(failed(...seen, op(8, 9, read("x", null), read("y", B, 2)))).toEqual([]);
		expect(failed(...seen, op(8, 9, read("x", null), read("y", A, 1)))).toEqual(["all keys"]);
	});

	it("uses what a plain read saw of an update in a transaction", () => {
		const seen = [setup, op(3, 20, update("x", { n: 1 }), put("y", B)), plainRead(4, 5, read("x", { ...A, n: 1 }, 2)), op(6, 7, del("x"))];
		expect(failed(...seen, op(8, 9, read("x", null), read("y", A, 1)))).toEqual(["all keys"]);
	});

	it("does not use a plain read of a value that two operations wrote", () => {
		const seen = [setup, op(3, 20, put("x", B), put("y", B)), op(4, 5, put("x", B)), plainRead(6, 7, read("x", B, 2))];
		expect(failed(...seen, op(8, 9, read("x", B, 2), read("y", A, 1)))).toEqual([]);
	});

	it("lets plain reads see a part of a transaction", () => {
		expect(failed(setup, transaction, plainRead(4, 5, read("x", B, 2)), plainRead(6, 7, read("y", A, 1)))).toEqual([]);
	});

	it("finds two transactional reads that see two writes in opposite orders", () => {
		const writes = [op(3, 10, put("x", B)), op(4, 11, put("y", B))];
		const first = op(5, 6, read("x", B, 2), read("y", A, 1));
		expect(failed(setup, ...writes, first, op(7, 8, read("x", B, 2), read("y", B, 2)))).toEqual([]);
		expect(failed(setup, ...writes, first, op(7, 8, read("x", A, 1), read("y", B, 2)))).toEqual(["key x", "all keys"]);
		expect(failed(setup, ...writes, first, op(5, 9, read("x", A, 1), read("y", B, 2)))).toEqual(["all keys"]);
	});

	it("finds two transactions that each read what the other one wrote", () => {
		const one = op(3, 6, exists("x", false), put("y", B));
		const two = op(4, 5, exists("y", false), put("x", B));
		expect(failed(one, two)).toEqual(["all keys"]);
	});
});

describe("outcomes that are not definite", () => {
	const before = op(1, 2, put("x", A, 1));
	const unknown = op(3, "unknown", put("x", B));
	const pending = op(3, "pending", put("x", B));

	it("lets an unknown write apply at any time after its start, or never", () => {
		// The condition of this write never holds.
		expect(failed(before, op(3, "unknown", exists("x", false), put("x", B)), op(4, 5, read("x", A, 1)))).toEqual([]);
		expect(failed(before, unknown, op(4, 5, read("x", A, 1)))).toEqual([]);
		expect(failed(before, unknown, op(4, 5, read("x", B, 2)))).toEqual([]);
		expect(failed(before, unknown, op(4, 5, read("x", A, 1)), op(6, 7, read("x", B, 2)))).toEqual([]);
	});

	it("finds an unknown write that applies, and then does not", () => {
		expect(failed(before, unknown, op(4, 5, read("x", B, 2)), op(6, 7, read("x", A, 1)))).toEqual(["key x", "all keys"]);
	});

	it("finds an unknown write that applies before its start", () => {
		expect(failed(op(1, 2, read("x", B, 1)), unknown)).toEqual(["key x", "all keys"]);
	});

	it("finds an unknown write that applies two times", () => {
		expect(failed(before, unknown, op(4, 5, put("x", C, 2)))).toEqual([]);
		expect(failed(before, unknown, op(4, 5, put("x", C, 3)))).toEqual([]);
		expect(failed(before, unknown, op(4, 5, put("x", C, 4)))).toEqual(["key x", "all keys"]);
	});

	it("finds an unknown transaction that applies in part", () => {
		const transaction = op(3, "unknown", put("x", B), put("y", B));
		expect(failed(before, transaction, op(4, 5, read("x", B, 2), read("y", B, 1)))).toEqual([]);
		expect(failed(before, transaction, op(4, 5, read("x", B, 2), read("y", null)))).toEqual(["all keys"]);
	});

	it("lets a pending write apply after all the answers", () => {
		expect(failed(before, pending, op(4, 5, read("x", A, 1)))).toEqual([]);
	});

	it("finds a pending write that cannot apply", () => {
		const steps = [exists("x", false), put("x", B)];
		expect(failed(before, op(3, "unknown", ...steps))).toEqual([]);
		expect(failed(before, op(3, "pending", ...steps))).toEqual(["key x", "all keys"]);
	});
});

describe("the result", () => {
	it("names the operations that cannot be next", () => {
		const stale = plainRead(5, 6, read("x", A, 1));
		const { violations } = checkHistory([op(1, 2, put("x", A, 1)), op(3, 4, put("x", B, 2)), stale]);
		expect(violations).toHaveLength(1);
		expect(violations[0]).toContain("The longest order has 2 of 3 operations");
		expect(violations[0]).toContain(JSON.stringify(stale));
	});

	it("refuses an operation with times that are not valid", () => {
		const read0 = read("x", null);
		for (const [start, end] of [
			[2, 1],
			[NaN, 1],
			[1, Infinity],
			[NaN, "unknown"],
			[1, undefined],
		] as [number, Operation["end"]][]) {
			expect(() => checkHistory([op(start, end, read0)])).toThrow("times that are not valid");
		}
	});

	it("reports a search that goes above the limit, and does not accept the history", () => {
		const unknown = Array.from({ length: 10 }, (_, i) => op(i, "unknown", put("x", { by: i })));
		const history = [...unknown, op(20, 21, read("x", A, 1))];
		const { violations, states } = checkHistory(history, 100);
		expect(violations).toHaveLength(2);
		expect(violations[0]).toContain("key x: the search went above the limit of 100 states, so it has no result.");
		expect(states).toBe(100);
	});
});

describe("the cost of the search", () => {
	/** `count` operations that all overlap, in the round `round`. */
	const round = (round: number, count: number, steps: (i: number) => Step[]): Operation[] =>
		Array.from({ length: count }, (_, i) => op(round * 100 + i, round * 100 + 50 + i, ...steps(i)));

	it("applies the overlapping reads of a value in one order only", () => {
		const history = Array.from({ length: 8 }, (_, n) => [
			op(n * 100 - 1, n * 100 - 1, put("x", { by: n }, n + 1)),
			...round(n, 5, () => [read("x", { by: n }, n + 1)]),
		]).flat();
		expect(checkHistory(history)).toEqual({ violations: [], states: 49 });
		// No write gives this value, so the search tries everything.
		const { violations, states } = checkHistory([...history, op(900, 901, read("x", A, 9))]);
		expect(violations).toHaveLength(2);
		expect(states).toBe(49);
	});

	it("visits a state one time when overlapping writes have many orders", () => {
		const history = Array.from({ length: 8 }, (_, n) => round(n, 6, (i) => [put(`k${i}`, { by: n })])).flat();
		const last = (version: number) => checkHistory([...history, op(900, 901, read("k0", A, version))]);
		expect(last(9).violations.map((v) => v.slice(0, v.indexOf(":")))).toEqual(["key k0", "all keys"]);
		// Each round has 2^6 sets of applied writes, and the last set of a round is the first one of the next round.
		expect(last(9).states).toBe(8 * 63 + 1);
		// The second write of k0 is above version 1. The search stops there, in the second round.
		expect(last(1).states).toBe(2 * 63 + 1);
	});
});

// The search skips orders: it applies a read immediately, and it visits a state one time. This property
// shows that it skips no order that explains the answers. The reference tries every order. It writes each
// order as a serial history, where each operation ends before the next one starts. The checker then has
// only one order to try, so it skips nothing. The reference uses the steps of the checker, so this property
// does not test the steps. The tests above do.
describe("the search", () => {
	const key = fc.constantFrom("x", "y");
	const data: fc.Arbitrary<Document> = fc.record({ v: fc.constantFrom(1, 2) });
	const version = fc.option(fc.integer({ min: 1, max: 3 }), { nil: undefined });
	const step: fc.Arbitrary<Step> = fc.oneof(
		{ weight: 3, arbitrary: fc.tuple(key, data, fc.integer({ min: 1, max: 3 })).map(([k, d, v]) => read(k, d, v)) },
		{ weight: 1, arbitrary: key.map((k) => read(k, null)) },
		{ weight: 1, arbitrary: fc.tuple(key, fc.boolean()).map(([k, is]) => exists(k, is)) },
		{ weight: 3, arbitrary: fc.tuple(key, data, version).map(([k, d, v]) => put(k, d, v)) },
		{ weight: 1, arbitrary: fc.tuple(key, version).map(([k, v]) => update(k, { v: 2 }, v)) },
		{ weight: 1, arbitrary: key.map(del) },
	);
	const operation: fc.Arbitrary<Operation> = fc
		.record({
			start: fc.integer({ min: 0, max: 6 }),
			length: fc.integer({ min: 1, max: 6 }),
			outcome: fc.constantFrom("ok", "ok", "ok", "pending", "unknown"),
			steps: fc.array(step, { minLength: 1, maxLength: 2 }),
		})
		.map(({ start, length, outcome, steps }) =>
			op(start, outcome === "ok" ? start + length : (outcome as "pending" | "unknown"), ...steps),
		);

	/** True when an order that starts with `done` and continues with operations of `rest` explains the answers. */
	function someOrderExplains(rest: readonly Operation[], done: readonly Operation[] = []): boolean {
		const serial = done.map((o, i): Operation => ({ ...o, start: 2 * i, end: 2 * i + 1 }));
		if (checkHistory(serial).violations.length > 0) {
			return false;
		}
		if (rest.every((o) => o.end === "unknown")) {
			return true;
		}
		return rest.some((next) => {
			const others = rest.filter((o) => o !== next);
			return !others.some((o) => typeof o.end === "number" && o.end < next.start) && someOrderExplains(others, [...done, next]);
		});
	}

	it("agrees with a reference that tries every order", () => {
		fc.assert(
			fc.property(fc.array(operation, { minLength: 2, maxLength: 5 }), (history) => {
				expect(checkHistory(history).violations.length === 0).toBe(someOrderExplains(history));
			}),
			{ numRuns: propertyRuns(2000) },
		);
	});
});
