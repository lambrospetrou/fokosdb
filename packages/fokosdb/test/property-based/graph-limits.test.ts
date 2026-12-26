// Property-based tests for the limits of one partition call of graphGetItems.
//
// The Worker sends a read again when it did not fit after the other reads of its call. Thus a graph gives the
// same results with a small limit and with a large one, when each read alone fits. When a read alone does not
// fit, it is rejected, and nothing is ever left for a retry.
//
// The limits are constants of modules, so the test replaces them with values that it can change. The table has
// a hash key in a range tree and hash keys in a split hash tree, and nothing writes during a property.
import fc from "fast-check";
import { beforeAll, describe, expect, it, vi } from "vitest";
import { FokosDB } from "../../src/client/db.js";
import type { GraphOp } from "../../src/shared/graph/types.js";
import { TARGET_WAIT } from "../partition-do/helpers.js";
import { makeDB } from "../transactions/tx-helpers.js";
import { arbGraph, graphItems, graphOf, HASH_KEYS, HOT, SORT_KEYS, withoutPartitions } from "./graph-model.js";
import { propertyRuns } from "./harness.js";

const LARGE = { answerBytes: 24 * 1024 * 1024, items: 100_000, itemBytes: 100 * 1024 * 1024 };
const limits = vi.hoisted(() => ({ answerBytes: 0, items: 0, itemBytes: 0 }));
Object.assign(limits, LARGE);

vi.mock(import("../../src/shared/transaction-limits.js"), async (original) => ({
	...(await original()),
	get MAX_PAYLOAD_BYTES_PER_BATCH() {
		return limits.answerBytes as never;
	},
}));
vi.mock(import("../../src/shared/query/page-budget.js"), async (original) => ({
	...(await original()),
	get MAX_EVALUATED_ITEMS_PER_PAGE() {
		return limits.items as never;
	},
	get MAX_EVALUATED_BYTES_PER_PAGE() {
		return limits.itemBytes as never;
	},
}));

const RUNS = propertyRuns(150);
const timeoutFor = (runs: number) => 60_000 + runs * 2_000;

describe("graphGetItems — limits (property)", () => {
	let db: FokosDB;
	let without: FokosDB;
	/** Limits that the largest read of the table fits in. */
	let largestRead: typeof LARGE;

	async function read(client: FokosDB, ops: ReturnType<typeof graphOf>, withLimits: typeof LARGE) {
		Object.assign(limits, withLimits);
		try {
			return await client.graphGetItems({ ops, onFailure: "collect" });
		} finally {
			Object.assign(limits, LARGE);
		}
	}

	beforeAll(async () => {
		db = makeDB({ rootTreesN: 1 });
		without = new FokosDB({ ...db.options(), graphLocalContinuation: false });
		const items = graphItems();
		for (let i = 0; i < items.length; i += 60) {
			await db.batchWriteItems({ items: items.slice(i, i + 60) });
		}
		await db.admin.repartition({ kind: "key_promotion", hashKey: HOT });
		await vi.waitFor(async () => {
			const status = await db.admin.repartitionStatus({ hashKey: HOT });
			expect(status.exists && status.promotion?.state).toBe("cleaned");
		}, TARGET_WAIT);
		await db.admin.repartition({ kind: "range_split", target: { hashKey: HOT } });
		await db.admin.repartition({ kind: "hash_split", target: { partitionLogicalName: "h.0" } });
		for (const target of [{ hashKey: HOT, sortKey: SORT_KEYS.at(-1)! }, ...HASH_KEYS.slice(1).map((hashKey) => ({ hashKey }))]) {
			await vi.waitFor(async () => {
				const status = await db.admin.repartitionStatus(target);
				expect(status.exists && status.import === null && status.depth).toBeGreaterThanOrEqual(1);
			}, TARGET_WAIT);
		}
		const sizes = await Promise.all(
			HASH_KEYS.map(async (hashKey) => (await db.graphGetItems({ ops: { all: { op: "query", hashKey } } })).stats.bytesRead),
		);
		largestRead = { answerBytes: 3 * Math.max(...sizes), items: SORT_KEYS.length, itemBytes: 2 * Math.max(...sizes) };
	}, 120_000);

	it("counts each get and each item that a query scans, and stops at the limit", async () => {
		const hashKey = HASH_KEYS[1];
		const none: GraphOp = { op: "query", hashKey, filter: { op: "eq", args: [{ ref: "data", path: "$.n" }, { val: -1 }] } };
		const all: GraphOp = { op: "query", hashKey, includeInResult: false };
		const tooLarge = { outcome: "rejected", code: "response_too_large" };
		const scanned = SORT_KEYS.length;
		expect((await read(db, { none }, { ...LARGE, items: scanned })).results.none).toMatchObject({ outcome: "ok", scannedCount: scanned });
		const above = await read(db, { none }, { ...LARGE, items: 10 });
		expect(above.failures).toEqual([{ op: "none", ...tooLarge, limitItems: 10 }]);
		expect(above.meta.partitions.reduce((sum, { rowsRead = 0 }) => sum + rowsRead, 0)).toBeLessThan(scanned);
		expect((await read(db, { all }, { ...LARGE, itemBytes: 300 })).failures).toEqual([{ op: "all", ...tooLarge, limitBytes: 300 }]);

		const gets = Object.fromEntries(
			SORT_KEYS.slice(0, 6).map((sortKey): [string, GraphOp] => [
				sortKey,
				{ op: "get", hashKey, sortKey, projection: [{ expr: { ref: "data", path: "$.n" }, as: "n" }] },
			]),
		);
		expect((await read(db, gets, { ...LARGE, items: 2 })).stats.stepRpcs).toBe(3);
		expect((await read(db, gets, { ...LARGE, itemBytes: 700 })).stats.stepRpcs).toBeGreaterThan(1);
	});

	it(
		"gives the results of a graph with no limit when each read fits alone",
		async () => {
			let resent = 0;
			await fc.assert(
				fc.asyncProperty(arbGraph, fc.constantFrom("answerBytes", "items", "itemBytes"), async (choices, small) => {
					const ops = graphOf(choices);
					const expected = await read(db, ops, LARGE);
					for (const client of [db, without]) {
						const answer = await read(client, ops, { ...LARGE, [small]: largestRead[small] });
						expect(withoutPartitions(answer.results)).toEqual(withoutPartitions(expected.results));
						expect(answer.failures).toEqual(expected.failures);
						resent += answer.stats.stepRpcs > expected.stats.stepRpcs && client === db ? 1 : 0;
					}
				}),
				{ numRuns: RUNS },
			);
			expect(resent).toBeGreaterThan(0);
		},
		timeoutFor(RUNS),
	);

	it(
		"rejects each read that does not fit alone, and leaves nothing for a retry",
		async () => {
			let tooLarge = 0;
			const arbLimits = fc.record({
				answerBytes: fc.integer({ min: 400, max: 8_000 }),
				items: fc.integer({ min: 1, max: SORT_KEYS.length }),
				itemBytes: fc.integer({ min: 200, max: 8_000 }),
			});
			await fc.assert(
				fc.asyncProperty(arbGraph, arbLimits, async (choices, small) => {
					const ops = graphOf(choices);
					const before = new Set((await read(db, ops, LARGE)).failures.map(({ code }) => code));
					for (const client of [db, without]) {
						const { failures, retry } = await read(client, ops, small);
						expect(retry).toBeUndefined();
						for (const { outcome, code, limitBytes, limitItems } of failures) {
							expect(outcome).toBe("rejected");
							if (code === "response_too_large") {
								tooLarge++;
								expect([small.answerBytes, small.itemBytes, small.items]).toContain(limitBytes ?? limitItems);
							} else {
								expect(["dependency_rejected", ...before]).toContain(code);
							}
						}
					}
				}),
				{ numRuns: RUNS },
			);
			expect(tooLarge).toBeGreaterThan(0);
		},
		timeoutFor(RUNS),
	);
});
