// Property-based tests for the local continuation of graphGetItems.
//
// A partition that runs a step also runs the reads that depend on it and whose keys it owns. It is an
// execution strategy, so a graph must give the same results with it and without it. Each run makes a random
// graph of get, query, forEach, and transactGet operations that take their keys from each other, and compares
// the two results. The items name each other over some hash keys, so a chain stays in one partition, leaves
// it, and comes back.
//
// The table has a hash key in a range tree and hash keys in a split hash tree. The first property reads the
// settled tree. The second one reads it while more partitions split, so a step also reads through an import.
// Nothing writes during a property, so the two reads have the same items.
import fc from "fast-check";
import { beforeAll, describe, expect, it, vi } from "vitest";
import { FokosDB } from "../../src/client/db.js";
import type { GraphOp, SortKeyCondition } from "../../src/client/index.js";
import { TARGET_WAIT } from "../partition-do/helpers.js";
import { makeDB } from "../transactions/tx-helpers.js";
import { propertyRuns } from "./harness.js";

const SETTLED_RUNS = propertyRuns(150);
const SPLITTING_RUNS = propertyRuns(100);
const timeoutFor = (runs: number) => 60_000 + runs * 2_000;

const HASH_KEYS = ["h0", "h1", "h2", "h3", "h4"];
const SORT_KEYS = Array.from({ length: 24 }, (_, i) => `s${String(i).padStart(2, "0")}`);
const HOT = HASH_KEYS[0];

const element = (path: string) => ({ ref: "element", path }) as const;
const data = (path: string) => ({ ref: "data", path }) as const;

/** An item names other items, and some of its names are absent, null, or of an item that does not exist. */
function itemData(h: number, s: number): Record<string, unknown> {
	const at = h * SORT_KEYS.length + s;
	const target = (n: number) => ({
		hk: (at + n) % 3 === 0 ? HOT : HASH_KEYS[(at * n + s) % HASH_KEYS.length],
		sk: SORT_KEYS[(at * 7 + n * 5) % SORT_KEYS.length],
	});
	return {
		n: s,
		...(at % 11 === 3 ? {} : { hk: at % 2 === 0 ? HASH_KEYS[h] : target(1).hk }),
		sk: at % 13 === 5 ? null : at % 17 === 7 ? "absent" : target(2).sk,
		...(at % 7 === 6 ? {} : { list: Array.from({ length: at % 9 }, (_, i) => (i === 3 ? {} : target(i + 1))) }),
	};
}

/** An operation that does not run hides the operations after it, so the graphs rarely have one. */
const arbRarely = fc.integer({ min: 0, max: 7 }).map((n) => n === 7);

/** The choices of one operation. Each number selects from the candidates that the graph has at that operation. */
const arbOp = fc.record({
	kind: fc.oneof(
		{ weight: 3, arbitrary: fc.constant("get" as const) },
		{ weight: 3, arbitrary: fc.constant("query" as const) },
		{ weight: 3, arbitrary: fc.constant("forEachArray" as const) },
		{ weight: 6, arbitrary: fc.constant("forEachList" as const) },
		{ weight: 1, arbitrary: fc.constant("transactGet" as const) },
	),
	parent: fc.nat(),
	other: fc.nat(),
	literalHash: arbRarely.chain((literal) => (literal ? fc.constantFrom(...HASH_KEYS) : fc.constant(undefined))),
	bounds: fc.tuple(fc.constantFrom(...SORT_KEYS), fc.constantFrom(...SORT_KEYS)),
	condition: fc.constantFrom("none", "eq", "gte", "lt", "between", "begins_with", "range"),
	limit: fc.option(fc.integer({ min: 1, max: 30 }), { nil: undefined, freq: 1 }),
	forward: fc.boolean(),
	filter: arbRarely,
	query: arbRarely,
	skipIf: arbRarely,
	skipElement: arbRarely,
	include: fc.boolean(),
	projected: fc.boolean(),
});
type OpChoice = typeof arbOp extends fc.Arbitrary<infer T> ? T : never;

function graphOf(choices: readonly OpChoice[]): Record<string, GraphOp> {
	const ops: Record<string, GraphOp> = {};
	/** One of the last names, so that the graph has long chains. */
	const recent = (names: readonly string[], n: number) => names[names.length - 1 - (n % Math.min(names.length, 2))];
	// A value comes from the item of a get, and the elements of a list from a query or from a forEach of gets.
	const gets: string[] = [];
	const lists: string[] = [];
	choices.forEach((choice, i) => {
		const { parent, other, bounds, projected } = choice;
		const name = `op${i}`;
		const from = gets.length === 0 ? undefined : recent(gets, parent);
		const value = (path: string) => ({ from: from!, path });
		const hashKey = from === undefined || choice.literalHash !== undefined ? (choice.literalHash ?? HOT) : value("$.hk");
		const sortKey = from === undefined ? bounds[0] : value("$.sk");
		const shape = {
			...(choice.include ? {} : { includeInResult: false }),
			...(choice.skipIf && gets.length > 0
				? { skipIf: { from: gets[other % gets.length], condition: { op: "gte", args: [data("$.n"), { val: 18 }] } as const } }
				: {}),
		};
		const read = projected ? { projection: [{ expr: data("$.n"), as: "n" }] } : {};
		const queryFields = {
			...read,
			...(choice.limit === undefined ? {} : { limit: choice.limit }),
			...(choice.filter ? { filter: { op: "lt", args: [data("$.n"), { val: 16 }] } as const } : {}),
			scanIndexForward: choice.forward,
		};
		const conditionOf = <V>(low: V): { sortKeyCondition?: object } => {
			const [, upper] = bounds;
			switch (choice.condition) {
				case "none":
					return {};
				case "eq":
				case "gte":
				case "lt":
					return { sortKeyCondition: { op: choice.condition, value: low } };
				case "between":
					return { sortKeyCondition: { op: "between", lower: low, upper } };
				case "begins_with":
					return { sortKeyCondition: { op: "begins_with", prefix: upper.slice(0, 2) } };
				case "range":
					return { sortKeyCondition: { op: "range", lower: { value: low, inclusive: false } } };
			}
		};
		const forEach = (elements: { from: string; path?: string }, hk: object, sk: object): GraphOp => ({
			...shape,
			op: "forEach",
			...elements,
			...(choice.skipElement ? { skipElementIf: { op: "eq", args: [sk, { val: "s05" }] } as never } : {}),
			do: (choice.query
				? { op: "query", hashKey: { expr: hk }, ...conditionOf({ expr: sk }), ...queryFields }
				: { op: "get", hashKey: { expr: hk }, sortKey: { expr: sk }, ...read }) as never,
		});
		if (choice.kind === "query") {
			const { sortKeyCondition } = conditionOf(sortKey) as { sortKeyCondition?: SortKeyCondition };
			ops[name] = { ...shape, op: "query", hashKey, ...(sortKeyCondition ? { sortKeyCondition } : {}), ...queryFields };
			lists.push(name);
		} else if (choice.kind === "forEachArray" && from !== undefined) {
			ops[name] = forEach({ from, path: "$.list" }, element("$.hk"), element("$.sk"));
		} else if (choice.kind === "forEachList" && lists.length > 0) {
			const list = recent(lists, other);
			// The key of the item itself stays in its partition, and the key that it names can leave it.
			ops[name] = forEach({ from: list }, parent % 2 === 0 ? { ref: "hashKey" } : data("$.hk"), data("$.sk"));
		} else if (choice.kind === "transactGet") {
			ops[name] = { ...shape, op: "transactGet", items: [{ hashKey, sortKey }] };
			return;
		} else {
			ops[name] = { ...shape, op: "get", hashKey, sortKey, ...read };
			gets.push(name);
			return;
		}
		if (ops[name].op === "forEach" && !choice.query) {
			lists.push(name);
		}
	});
	return ops;
}

/** The index of a partition in `meta` depends on the order of the calls, and on the topology. */
const withoutPartitions = (results: unknown): unknown =>
	JSON.parse(JSON.stringify(results, (key, value: unknown) => (key === "partitionIndex" ? undefined : value)));

async function waitForSplit(db: FokosDB, target: { hashKey: string; sortKey?: string }, depth: number): Promise<void> {
	await vi.waitFor(async () => {
		const status = await db.admin.repartitionStatus(target);
		expect(status.exists && status.import === null && status.depth).toBeGreaterThanOrEqual(depth);
	}, TARGET_WAIT);
}

describe("graphGetItems — local continuation (property)", () => {
	let db: FokosDB;
	let without: FokosDB;
	let localReads = 0;
	let frontierReads = 0;

	/** Reads one graph with the continuation and without it. */
	async function compare(choices: readonly OpChoice[]): Promise<void> {
		const ops = graphOf(choices);
		const [on, off] = await Promise.all([db.graphGetItems({ ops }), without.graphGetItems({ ops })]);
		expect(withoutPartitions(on.results)).toEqual(withoutPartitions(off.results));
		expect(on.stats.itemsRead).toBe(off.stats.itemsRead);
		expect(on.stats.waves).toBeLessThanOrEqual(off.stats.waves);
		expect(off.stats.localReads).toBe(0);
		localReads += on.stats.localReads;
		frontierReads += on.stats.waves > 1 ? 1 : 0;
	}

	beforeAll(async () => {
		db = makeDB({ rootTreesN: 1 });
		without = new FokosDB({ ...db.options(), graphLocalContinuation: false });
		const items = HASH_KEYS.flatMap((hashKey, h) =>
			SORT_KEYS.map((sortKey, s) => ({ operation: "put" as const, hashKey, sortKey, data: itemData(h, s) as never })),
		);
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
		await waitForSplit(db, { hashKey: HOT, sortKey: SORT_KEYS.at(-1)! }, 1);
		await Promise.all(HASH_KEYS.slice(1).map((hashKey) => waitForSplit(db, { hashKey }, 1)));
	}, 120_000);

	const arbGraph = fc.array(arbOp, { minLength: 1, maxLength: 9 });

	it(
		"gives the same results in a settled tree",
		async () => {
			await fc.assert(fc.asyncProperty(arbGraph, compare), { numRuns: SETTLED_RUNS });
			// The graphs must have both kinds of reads, else the property compares nothing.
			expect(localReads).toBeGreaterThan(0);
			expect(frontierReads).toBeGreaterThan(0);
		},
		timeoutFor(SETTLED_RUNS),
	);

	it(
		"gives the same results while the partitions split",
		async () => {
			const splits = (async () => {
				for (const target of [
					{ hashKey: HOT, sortKey: SORT_KEYS[0] },
					{ hashKey: HOT, sortKey: SORT_KEYS.at(-1)! },
				]) {
					await db.admin.repartition({ kind: "range_split", target });
					await waitForSplit(db, target, 2);
				}
				for (const hashKey of HASH_KEYS.slice(1)) {
					await db.admin.repartition({ kind: "key_promotion", hashKey });
				}
			})();
			await fc.assert(fc.asyncProperty(arbGraph, compare), { numRuns: SPLITTING_RUNS });
			await splits;
		},
		timeoutFor(SPLITTING_RUNS),
	);
});
