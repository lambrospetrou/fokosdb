// Property-based tests for graphGetItems. A partition continues the graph below the reads of its
// step with the reads that it owns, in the same snapshot. The property draws a random set of linked
// items and a random graph over them, and runs the graph two times: with the continuation, and with
// every read sent from the Worker. The two runs must give the same results, or both fail, and the
// continuation must not add a wave. With \`onFailure: "collect"\`, the graph never throws: a graph that
// fails with "throw" has a \`rejected\` instance, and a retry with \`given\` gives the same results. A graph with two errors can fail with either of them, because the
// reads of a wave answer in any order, so the property does not compare the errors.
import fc from "fast-check";
import { describe, expect, it } from "vitest";
import type { GraphInternalOptions } from "../../src/client/graph-executor.js";
import { FokosError } from "../../src/shared/errors.js";
import type { GraphGetItemsOptions, GraphGetItemsResult, GraphOp } from "../../src/shared/graph/types.js";
import { makeTestDB, propertyRuns } from "./harness.js";

// Every run writes its items and reads two graphs against real Durable Objects.
const PROPERTY_RUNS = propertyRuns(20);
const PROPERTY_TIMEOUT_MS = PROPERTY_RUNS * 5_000;

const KEYS = 6;
const SORT_KEYS = ["", "s0", "s1", "s2"] as const;

/** A link to another item: the index of its hash key, or a value that is not a key. */
const arbLink = fc.oneof(
	{ weight: 8, arbitrary: fc.nat({ max: KEYS - 1 }) },
	{ weight: 1, arbitrary: fc.constant("absent" as const) },
	{ weight: 1, arbitrary: fc.constant("number" as const) },
);

type Link = number | "absent" | "number";

const arbItem = fc.record({
	hashKey: fc.nat({ max: KEYS - 1 }),
	// Most items have no sort key, so a get of a linked hash key finds them.
	sortKey: fc.oneof({ weight: 3, arbitrary: fc.constant("") }, { weight: 1, arbitrary: fc.constantFrom(...SORT_KEYS) }),
	next: arbLink,
	nextSk: fc.constantFrom(...SORT_KEYS),
	list: fc.array(arbLink, { maxLength: 4 }),
	flag: fc.boolean(),
});

type Item = typeof arbItem extends fc.Arbitrary<infer T> ? T : never;

const arbGraph = fc.record({
	// The root is a stored item, or rarely an absent one.
	root: fc.oneof({ weight: 9, arbitrary: fc.nat() }, { weight: 1, arbitrary: fc.constant("absent" as const) }),
	nextWithSortKey: fc.boolean(),
	eachFrom: fc.constantFrom("root", "next"),
	skipFlagged: fc.boolean(),
	queryLimit: fc.integer({ min: 1, max: 4 }),
	queryDesc: fc.boolean(),
	includeEach: fc.boolean(),
	onNotFound: fc.constantFrom("skip", "fail"),
});

type Graph = typeof arbGraph extends fc.Arbitrary<infer T> ? T : never;

const keyOf = (prefix: string, i: number) => `${prefix}#k${i}`;

function linkValue(prefix: string, link: Link): string | number | null {
	if (link === "absent") {
		return null;
	}
	return link === "number" ? 7 : keyOf(prefix, link);
}

function opsOf(prefix: string, g: Graph, items: readonly Item[]): Record<string, GraphOp> {
	const root = g.root === "absent" ? { hashKey: KEYS, sortKey: "" } : items[g.root % items.length];
	return {
		root: {
			op: "get",
			hashKey: keyOf(prefix, root.hashKey),
			...(root.sortKey === "" ? {} : { sortKey: root.sortKey }),
		},
		next: {
			op: "get",
			hashKey: { from: "root", path: "$.next" },
			...(g.nextWithSortKey ? { sortKey: { from: "root", path: "$.nextSk" } } : {}),
			onNotFound: g.onNotFound,
		},
		each: {
			op: "get",
			each: { from: g.eachFrom, path: "$.list" },
			hashKey: { path: "$" },
			includeInResult: g.includeEach,
		},
		afterEach: {
			op: "query",
			each: { from: "each" },
			...(g.skipFlagged ? { skipIf: { condition: { op: "eq", args: [{ ref: "data", path: "$.flag" }, { val: true }] } } } : {}),
			hashKey: { key: "hashKey" },
			limit: g.queryLimit,
			scanIndexForward: !g.queryDesc,
		},
		linked: {
			op: "query",
			hashKey: { from: "root", path: "$.next" },
			sortKeyCondition: { op: "begins_with", prefix: "s" },
			limit: g.queryLimit,
			includeInResult: false,
		},
		afterLinked: { op: "get", each: { from: "linked" }, hashKey: { path: "$.next" } },
	} as Record<string, GraphOp>;
}

/**
 * A result without its partition indexes, which depend on the order of the answers, and without the
 * \`error_id\` of each failure, which is new in each call.
 */
function withoutPartitions(value: unknown): unknown {
	if (Array.isArray(value)) {
		return value.map(withoutPartitions);
	}
	if (value === null || typeof value !== "object" || value instanceof Uint8Array) {
		return value;
	}
	return Object.fromEntries(Object.entries(value).filter(([k]) => k !== "partitionIndex" && k !== "error_id").map(([k, v]) => [k, withoutPartitions(v)]));
}

type Outcome = { ok: GraphGetItemsResult } | { error: string };

async function outcomeOf(run: () => Promise<GraphGetItemsResult>): Promise<Outcome> {
	try {
		return { ok: await run() };
	} catch (e) {
		if (!FokosError.is(e)) {
			throw e;
		}
		return { error: e.code };
	}
}

describe("FokosDB.graphGetItems — properties", () => {
	it(
		"gives the same results with and without the continuation in the partitions, in no more waves",
		{ timeout: PROPERTY_TIMEOUT_MS },
		async () => {
			const db = makeTestDB();
			let localReads = 0;
			let okRuns = 0;
			await fc.assert(
				fc.asyncProperty(fc.array(arbItem, { minLength: 1, maxLength: 16 }), arbGraph, async (items: Item[], g) => {
					const prefix = crypto.randomUUID();
					await Promise.all(
						items.map((item) =>
							db.putItem({
								hashKey: keyOf(prefix, item.hashKey),
								...(item.sortKey === "" ? {} : { sortKey: item.sortKey }),
								data: {
									...(item.next === "absent" ? {} : { next: linkValue(prefix, item.next) }),
									nextSk: item.nextSk === "" ? "none" : item.nextSk,
									list: item.list.map((link) => linkValue(prefix, link)),
									flag: item.flag,
								},
							}),
						),
					);
					const opts: GraphGetItemsOptions = { ops: opsOf(prefix, g, items) };
					const on = await outcomeOf(() => db.graphGetItems(opts));
					const off = await outcomeOf(() => db.graphGetItems({ ...opts, localContinuation: false } as GraphInternalOptions & GraphGetItemsOptions));
					expect("error" in on, JSON.stringify(on)).toBe("error" in off);
					// With collect, the graph never throws, and the continuation changes nothing.
					const collect = await db.graphGetItems({ ...opts, onFailure: "collect" });
					const collectOff = await db.graphGetItems({ ...opts, onFailure: "collect", localContinuation: false } as GraphInternalOptions &
						GraphGetItemsOptions);
					expect(withoutPartitions(collect.results)).toEqual(withoutPartitions(collectOff.results));
					expect(collect.failures).toEqual(collectOff.failures);
					// A graph error is rejected, so a retry with the same items cannot complete it.
					expect(collect.complete).toBe(!("error" in off));
					expect(collect.failures.every((f) => f.outcome === "rejected")).toBe(true);
					if ("error" in off) {
						expect(collect.failures.map((f) => f.code)).toContain(off.error);
						const retried = await db.graphGetItems(collect.retry!);
						expect(withoutPartitions(retried.results)).toEqual(withoutPartitions(collect.results));
						return;
					}
					expect(withoutPartitions(collect.results)).toEqual(withoutPartitions(off.ok.results));
					const a = (on as { ok: GraphGetItemsResult }).ok;
					const b = off.ok;
					expect(withoutPartitions(a.results)).toEqual(withoutPartitions(b.results));
					expect(a.stats.itemsRead).toBe(b.stats.itemsRead);
					expect(a.stats.bytesRead).toBe(b.stats.bytesRead);
					expect(a.stats.waves).toBeLessThanOrEqual(b.stats.waves);
					expect(b.stats.localReads).toBe(0);
					localReads += a.stats.localReads;
					okRuns++;
				}),
				{ numRuns: PROPERTY_RUNS },
			);
			// The runs exercise the continuation: some reads run in the partition of their parents.
			expect(okRuns, "no graph ran without an error").toBeGreaterThan(0);
			expect(localReads).toBeGreaterThan(0);
		},
	);
});
