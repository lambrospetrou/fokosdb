// Property-based tests for queryItems over one partition. A query page is where the paging logic of
// the client lives: one budget carries across the sub-queries, a cursor carries the position between
// pages, and this boundary decodes the keys and the json data. Each property seeds a table with a
// random write sequence, drains every page of a random request, and compares the whole sequence with
// the model. A gap, a duplicate, a wrong order, or a lost boundary item fails the run.
//
// query-harness.ts holds the key oracle, the model and the drain. query-items-split.test.ts asks the
// same questions of a key whose partition has split into a range tree.
import fc from "fast-check";
import { describe, expect, it } from "vitest";
import type { FokosDB } from "../../src/client/db.js";
import type { QueryItemsOptions, SortKeyCondition } from "../../src/shared/types.js";
import { arbItemData, makeTestDB, prefixHashKey, propertyRuns, type ItemData } from "./harness.js";
import {
	arbWithStartKey,
	expectDrainedAnswer,
	expectedAnswer,
	itemId,
	recordItem,
	type OptionalQueryKey,
	type Query,
	type QueryKey,
	type QueryModel,
} from "./query-harness.js";

// Every property runs many scenarios against real Durable Objects, and a shrink runs many more.
// The default 5 s vitest timeout would hide the counterexample.
const PROPERTY_RUNS = propertyRuns(30);
// 4s roughly per run should be more than enough.
const PROPERTY_TIMEOUT_MS = PROPERTY_RUNS * 5_000;

// ─── The scenario ─────────────────────────────────────────────────────────────

const bin = (...bytes: number[]) => new Uint8Array(bytes);

// Two string hash keys and one binary hash key, so a query decodes both key types back. The seed
// draws the first one far more often, so one partition holds enough sort keys to fill many pages.
const HASH_KEYS: QueryKey[] = ["hk-a", "hk-b", bin(0x2a)];

// The sort keys of one partition. They share prefixes, and they include an absent key (the byte
// minimum) and binary keys (which the 0xFF tag sorts above every string), so the order of a page is
// not trivial.
const SORT_KEYS: OptionalQueryKey[] = [
	undefined,
	"a",
	"aa",
	"ab",
	"abc",
	"b",
	"b#1",
	"b#2",
	"bb",
	"c",
	"cc",
	"d",
	bin(0x01),
	bin(0x01, 0x02),
	bin(0x02),
];

// The bounds of a query. Half of them are stored sort keys and half fall between two of them, so a
// bound lands on an item as often as it lands in a gap.
const BOUNDS: QueryKey[] = ["a", "aa", "ab", "b", "b#", "b#1", "c", "d", bin(0x01), bin(0x01, 0x01), bin(0x02)];

const arbHashKey = fc.oneof(
	{ arbitrary: fc.constant(HASH_KEYS[0]), weight: 4 },
	{ arbitrary: fc.constantFrom(...HASH_KEYS.slice(1)), weight: 1 },
);
const arbSortKey = fc.constantFrom(...SORT_KEYS);
const arbBound = fc.constantFrom(...BOUNDS);
const arbRangeEnd = fc.option(fc.record({ value: arbBound, inclusive: fc.boolean() }), { nil: undefined });

const arbSortKeyCondition: fc.Arbitrary<SortKeyCondition> = fc.oneof(
	fc
		.tuple(fc.constantFrom("eq" as const, "lt" as const, "lte" as const, "gt" as const, "gte" as const), arbBound)
		.map(([op, value]) => ({ op, value })),
	fc.tuple(arbBound, arbBound).map(([lower, upper]) => ({ op: "between" as const, lower, upper })),
	// An empty prefix is the one legitimate empty bound: it selects everything.
	fc.oneof(arbBound, fc.constant(""), fc.constant(bin())).map((prefix) => ({ op: "begins_with" as const, prefix })),
	fc.tuple(arbRangeEnd, arbRangeEnd).map(([lower, upper]) => ({ op: "range" as const, lower, upper })),
);

type SeedOp =
	| { op: "put"; hashKey: QueryKey; sortKey: OptionalQueryKey; data: ItemData }
	| { op: "delete"; hashKey: QueryKey; sortKey: OptionalQueryKey };

// A put carries a random payload and repeats a key often, so a query reads overwritten versions. A
// delete makes a query skip a key that the partition once held.
const arbSeedOp: fc.Arbitrary<SeedOp> = fc.oneof(
	{
		arbitrary: fc
			.tuple(arbHashKey, arbSortKey, arbItemData)
			.map(([hashKey, sortKey, data]) => ({ op: "put" as const, hashKey, sortKey, data })),
		weight: 4,
	},
	{ arbitrary: fc.tuple(arbHashKey, arbSortKey).map(([hashKey, sortKey]) => ({ op: "delete" as const, hashKey, sortKey })), weight: 1 },
);

const arbSeed = fc.array(arbSeedOp, { minLength: 1, maxLength: 26 });

const arbQuery: fc.Arbitrary<Query> = fc.record({
	hashKey: arbHashKey,
	// A query with no condition reads the whole partition, which is the request that fills the most
	// pages, so it is drawn as often as all the narrowing conditions together.
	sortKeyCondition: fc.oneof({ arbitrary: fc.constant(undefined), weight: 1 }, { arbitrary: arbSortKeyCondition, weight: 2 }),
	scanIndexForward: fc.boolean(),
});

// A small limit and a small byte budget stop a page in the middle of a partition, which is the
// position a cursor must resume from exactly. `maxResponseBytes: 1` also holds the page to the one
// item that the oversized-first-item rule always admits.
const arbRequest = fc.record({
	queries: fc.array(arbWithStartKey(arbQuery, fc.oneof(arbSortKey, arbBound)), { minLength: 1, maxLength: 3 }),
	limit: fc.oneof({ arbitrary: fc.constant(undefined), weight: 1 }, { arbitrary: fc.constantFrom(1, 2, 3, 7), weight: 3 }),
	maxResponseBytes: fc.oneof({ arbitrary: fc.constant(undefined), weight: 1 }, { arbitrary: fc.constantFrom(1, 64, 4096), weight: 3 }),
});

const arbScenario = fc.record({ seed: arbSeed, requests: fc.array(arbRequest, { minLength: 1, maxLength: 4 }) });

/** Runs the write sequence against the database and returns the state it must leave behind. */
async function applySeed(db: FokosDB, ops: readonly SeedOp[]): Promise<QueryModel> {
	const model: QueryModel = new Map();
	// The last version of each removed key. A create starts at `max_deleted_v + 1` of its partition,
	// so the test knows only that it is above every earlier version of the key.
	const removedVersions = new Map<string, number>();
	for (const op of ops) {
		const id = itemId(op.hashKey, op.sortKey);
		if (op.op === "put") {
			const res = await db.putItem({ hashKey: op.hashKey, sortKey: op.sortKey, data: op.data });
			const current = model.get(id);
			if (current === undefined) {
				expect(res.version).toBeGreaterThan(removedVersions.get(id) ?? 0);
			} else {
				expect(res.version).toBe(current.version + 1);
			}
			recordItem(model, op.hashKey, op.sortKey, op.data, res.version);
		} else {
			const res = await db.deleteItem({ hashKey: op.hashKey, sortKey: op.sortKey });
			const current = model.get(id);
			expect(res.deleted).toBe(current !== undefined);
			if (current !== undefined) {
				removedVersions.set(id, current.version);
			}
			model.delete(id);
		}
	}
	return model;
}

describe("FokosDB queryItems — model-based properties", () => {
	// One table serves every run. The prefix is drawn outside the arbitrary, so a shrink replay
	// gets a fresh key space too, and the versions `applySeed` asserts stay honest.
	const db = makeTestDB();
	const prefixedScenario = (seed: SeedOp[], requests: readonly QueryItemsOptions[]) => {
		const prefix = crypto.randomUUID();
		return {
			seed: seed.map((op) => ({ ...op, hashKey: prefixHashKey(prefix, op.hashKey) })),
			requests: requests.map((request) => ({
				...request,
				queries: request.queries.map((q) => ({ ...q, hashKey: prefixHashKey(prefix, q.hashKey) })),
			})),
		};
	};

	it("a drained request returns exactly the model's items, in key order", { timeout: PROPERTY_TIMEOUT_MS }, async () => {
		await fc.assert(
			fc.asyncProperty(arbScenario, async ({ seed, requests }) => {
				const scenario = prefixedScenario(seed, requests);
				const model = await applySeed(db, scenario.seed);

				for (const request of scenario.requests) {
					await expectDrainedAnswer(db, expectedAnswer(model, request.queries), request);
				}
			}),
			{ numRuns: PROPERTY_RUNS },
		);
	});

	it("count mode counts the same items and materializes none", { timeout: PROPERTY_TIMEOUT_MS }, async () => {
		await fc.assert(
			fc.asyncProperty(arbScenario, async ({ seed, requests }) => {
				const scenario = prefixedScenario(seed, requests);
				const model = await applySeed(db, scenario.seed);

				for (const request of scenario.requests) {
					const opts: QueryItemsOptions = { ...request, select: "count" };
					await expectDrainedAnswer(db, expectedAnswer(model, request.queries), opts);
				}
			}),
			{ numRuns: PROPERTY_RUNS },
		);
	});
});
