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
//
// A query over range partitions reads its parts in one step or in more than one, so the graph must also give
// the results of a table with the same items in one partition.
import fc from "fast-check";
import { beforeAll, describe, expect, it, vi } from "vitest";
import { FokosDB } from "../../src/client/db.js";
import { TARGET_WAIT } from "../partition-do/helpers.js";
import { makeDB } from "../transactions/tx-helpers.js";
import { arbGraph, graphItems, graphOf, HASH_KEYS, HOT, SORT_KEYS, withoutPartitions, type OpChoice } from "./graph-model.js";
import { propertyRuns } from "./harness.js";

const SETTLED_RUNS = propertyRuns(150);
const SPLITTING_RUNS = propertyRuns(100);
const timeoutFor = (runs: number) => 60_000 + runs * 2_000;

async function waitForSplit(db: FokosDB, target: { hashKey: string; sortKey?: string }, depth: number): Promise<void> {
	await vi.waitFor(async () => {
		const status = await db.admin.repartitionStatus(target);
		expect(status.exists && status.import === null && status.depth).toBeGreaterThanOrEqual(depth);
	}, TARGET_WAIT);
}

describe("graphGetItems — local continuation (property)", () => {
	let db: FokosDB;
	let without: FokosDB;
	let onePartition: FokosDB;
	let localReads = 0;
	let frontierReads = 0;

	/** Reads one graph with the continuation and without it. */
	async function compare(choices: readonly OpChoice[]): Promise<void> {
		const ops = graphOf(choices);
		const [on, off, one] = await Promise.all([db, without, onePartition].map((client) => client.graphGetItems({ ops })));
		expect(withoutPartitions(on.results)).toEqual(withoutPartitions(off.results));
		expect(withoutPartitions(on.results)).toEqual(withoutPartitions(one.results));
		expect(on.stats.itemsRead).toBe(off.stats.itemsRead);
		expect(on.stats.waves).toBeLessThanOrEqual(off.stats.waves);
		expect(off.stats.localReads).toBe(0);
		localReads += on.stats.localReads;
		frontierReads += on.stats.waves > 1 ? 1 : 0;
	}

	beforeAll(async () => {
		db = makeDB({ rootTreesN: 1 });
		without = new FokosDB({ ...db.options(), graphLocalContinuation: false });
		onePartition = makeDB({ rootTreesN: 1 });
		const items = graphItems();
		for (let i = 0; i < items.length; i += 60) {
			await Promise.all([db, onePartition].map((client) => client.batchWriteItems({ items: items.slice(i, i + 60) })));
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
