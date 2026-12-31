// Property-based tests for the retries of graphGetItems.
//
// A step or a transactGet that fails must fail only the operations that depend on it, and the `retry` graph
// must read at least what is left. Each run makes a random graph, makes random partitions fail some of their
// next calls, and reads the graph with `FokosDBStd.graphGetItemsWithRetry`. Nothing writes during a run, so
// the joined results must be equal to the results of a read with no fault.
import fc from "fast-check";
import { beforeAll, describe, expect, it } from "vitest";
import { FokosDBStd } from "../../src/client/fokos-std.js";
import type { FokosDB } from "../../src/client/db.js";
import type { ItemGraphReader } from "../../src/client/index.js";
import { withoutPartitions } from "../graph-helpers.js";
import { controlledPartition, makeDB } from "../transactions/tx-helpers.js";
import { arbGraph, HASH_KEYS, graphItems, graphOf } from "./graph-model.js";
import { propertyRuns } from "./harness.js";

/** When two parents skip an operation, the reason is of the one that the client knows first, so a fault can change it. */
const comparable = (results: unknown): unknown =>
	JSON.parse(JSON.stringify(withoutPartitions(results), (key, value: unknown) => (key === "reason" ? undefined : value)));

const RUNS = propertyRuns(150);
const FAULTY_OPS = ["apiGraphGetStep", "txReadSnapshot", "txReadForTransaction"] as const;

describe("graphGetItems — retries (property)", () => {
	let db: FokosDB;

	beforeAll(async () => {
		// A step has one attempt, so each fault fails it.
		db = makeDB({ controlled: true, rootTreesN: 4, retry: { maxAttempts: 1, baseDelayMs: 1, maxDelayMs: 2 } });
		await db.batchWriteItems({ items: graphItems() });
	}, 120_000);

	it(
		"gives the results of a read with no fault",
		async () => {
			let retries = 0;
			const arbFaults = fc.array(fc.record({ hashKey: fc.constantFrom(...HASH_KEYS), times: fc.integer({ min: 1, max: 3 }) }), {
				minLength: 1,
				maxLength: 3,
			});
			await fc.assert(
				fc.asyncProperty(arbGraph, arbFaults, async (choices, faults) => {
					const ops = graphOf(choices);
					const expected = await db.graphGetItems({ ops });
					const partitions = faults.map(({ hashKey }) => controlledPartition(db, { hashKey, sortKey: "" }));
					await Promise.all(
						faults.flatMap(({ times }, i) => FAULTY_OPS.map((op) => partitions[i].testTxResponse(op, { error: "lost", times }))),
					);
					let calls = 0;
					const reader = {
						graphGetItems: async (opts) => {
							calls++;
							const answer = await db.graphGetItems(opts);
							for (const { op } of answer.failures) {
								// Without its items, an operation that is `ok` has no failure.
								expect(opts.ops[op].includeInResult === false && answer.results[op].outcome === "ok", op).toBe(false);
							}
							return answer;
						},
					} as ItemGraphReader;
					const actual = await FokosDBStd.graphGetItemsWithRetry(reader, { ops }, { maxAttempts: 20, baseDelayMs: 1, maxDelayMs: 2 });
					await Promise.all(partitions.flatMap((partition) => FAULTY_OPS.map((op) => partition.testClearTxResponse(op))));
					retries += calls > 1 ? 1 : 0;
					expect(comparable(actual.results)).toEqual(comparable(expected.results));
					expect(actual).toMatchObject({ complete: true, failures: [] });
				}),
				{ numRuns: RUNS },
			);
			// Most runs must need a retry, else the property compares nothing.
			expect(retries).toBeGreaterThan(RUNS / 4);
		},
		60_000 + RUNS * 2_000,
	);
});
