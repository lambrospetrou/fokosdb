// Property-based tests for `FokosDBStd.deleteAllByQuery`, and so for the pages of `deleteItemsByQuery`.
//
// The jobs run over a range tree that does not change, and over a tree whose leaves split while a job runs.
// After each job, the table holds exactly the items that did not match, with their data and their versions.
// An item that a sibling of its leaf owns, a page that starts again at a wrong position, and a match that
// the cursor passes all show up as a mismatch with the model.
//
// query-harness.ts holds the fixtures, the request arbitrary, the model and the key oracle.
import fc from "fast-check";
import { beforeAll, describe, expect, it } from "vitest";
import { FokosDB } from "../../src/client/db.js";
import { FokosDBStd } from "../../src/client/fokos-std.js";
import type { ConditionExpression } from "../../src/protocol/fokosdb/expressions.js";
import { expectSelfCheck, propertyRuns } from "./harness.js";
import {
	budgetFor,
	buildFixture,
	buildTree,
	COLD_HASH_KEY,
	expectDrainedAnswer,
	expectedAnswer,
	HOT_HASH_KEY,
	itemId,
	makeArbRequest,
	pageBudget,
	putAndRecord,
	RUNS_PER_TREE,
	topologyOf,
	type Fixture,
	type Query,
	type QueryKey,
	type QueryModelItem,
} from "./query-harness.js";

const SUITE_TIMEOUT_MS = 600_000;
const SETTLED_RUNS = propertyRuns(25);
const SPLIT_RUNS = propertyRuns(20);
// A run takes less than 1 s alone. This allows for the load of the full suite.
const timeoutFor = (runs: number) => Math.max(SUITE_TIMEOUT_MS, runs * 10_000);

type Job = { queries: Query[]; budget: number; digit: string | undefined };

/** A job deletes every candidate, or only the items with `digit` in a string sort key. */
const arbJob = (fixture: Fixture, extraBounds?: readonly QueryKey[]): fc.Arbitrary<Job> =>
	fc
		.tuple(makeArbRequest(fixture, extraBounds), fc.option(fc.constantFrom("1", "3", "7"), { nil: undefined, freq: 4 }))
		.map(([request, digit]) => ({ ...request, digit }));

const filterOf = (digit: string | undefined): ConditionExpression | undefined =>
	digit === undefined ? undefined : { op: "contains", args: [{ ref: "sortKey" }, { val: digit }] };
const matches = (item: QueryModelItem, digit: string | undefined): boolean =>
	digit === undefined || (typeof item.sortKey === "string" && item.sortKey.includes(digit));

const WHOLE_TABLE: Query[] = [{ hashKey: HOT_HASH_KEY }, { hashKey: COLD_HASH_KEY }];

/**
 * Runs one job, and compares the whole table with the model after it. Then it writes the deleted items
 * again, so the next run finds a full table.
 */
async function runJob(fixture: Fixture, { queries, budget, digit }: Job, isSettled: boolean): Promise<void> {
	const { db, model } = fixture;
	const candidates = expectedAnswer(model, queries);
	// Two queries of one request can select the same item.
	const doomed = new Map(candidates.filter((item) => matches(item, digit)).map((item) => [itemId(item.hashKey, item.sortKey), item]));
	const { limit } = budgetFor(budget, candidates, fixture);
	let pages = 0;

	const total = await FokosDBStd.deleteAllByQuery(
		db,
		{ queries, filter: filterOf(digit), limit },
		{
			onPage: (page) => {
				pages++;
				expect(page.scannedCount).toBeLessThanOrEqual(limit ?? Infinity);
				if (isSettled) {
					expect(pages, "each page must make progress").toBeLessThanOrEqual(pageBudget(candidates.length, queries.length));
				}
			},
		},
	);

	for (const id of doomed.keys()) {
		model.delete(id);
	}
	await expectDrainedAnswer(db, expectedAnswer(model, WHOLE_TABLE), { queries: WHOLE_TABLE });
	expect(total.deletedCount).toBe(doomed.size);

	const again = [...doomed.values()];
	for (let i = 0; i < again.length; i += 16) {
		await Promise.all(again.slice(i, i + 16).map((item) => putAndRecord(db, model, item.hashKey, item.sortKey, item.data)));
	}
}

describe("FokosDBStd.deleteAllByQuery over a range tree — model-based property", () => {
	let fixture: Fixture;
	beforeAll(async () => {
		fixture = await buildFixture();
		expect(new Set(fixture.leaves).size, "the hot key must be spread over several range leaves").toBeGreaterThanOrEqual(4);
	}, SUITE_TIMEOUT_MS);

	it("a job deletes exactly the items that match", { timeout: timeoutFor(SETTLED_RUNS) }, async () => {
		await fc.assert(
			fc.asyncProperty(arbJob(fixture), (job) => runJob(fixture, job, true)),
			{ numRuns: SETTLED_RUNS },
		);
		await expectSelfCheck(fixture.db, "the jobs", { all: true });
	});

	it("meta counts the forwards of a client that knows no topology", async () => {
		const client = new FokosDB({ ...fixture.db.options(), useTopologyCache: false });
		const nothing: ConditionExpression = { op: "contains", args: [{ ref: "sortKey" }, { val: "no such key" }] };
		const { deletedCount, meta } = await client.deleteItemsByQuery({ queries: [{ hashKey: HOT_HASH_KEY }], filter: nothing });
		expect(deletedCount).toBe(0);
		expect(meta.forwardCount).toBeGreaterThan(0);
	});
});

describe("FokosDBStd.deleteAllByQuery while a range tree splits — model-based property", () => {
	it("a job deletes exactly the items that match", { timeout: timeoutFor(SPLIT_RUNS) }, async () => {
		let splitsDuringJobs = 0;
		for (let done = 0; done < SPLIT_RUNS; done += RUNS_PER_TREE) {
			const { fixture, churn } = await buildTree();
			await fc.assert(
				fc.asyncProperty(arbJob(fixture, churn.bounds()), async (job) => {
					// A push that queues a split stops at once, so the job meets the leaf while it splits.
					await churn.push();
					const before = await topologyOf(fixture);
					await runJob(fixture, job, false);
					splitsDuringJobs += (await topologyOf(fixture)) === before ? 0 : 1;
				}),
				{ numRuns: Math.min(RUNS_PER_TREE, SPLIT_RUNS - done) },
			);
		}
		expect(splitsDuringJobs, "no leaf split during a job, so the property covers nothing new").toBeGreaterThan(0);
	});
});
