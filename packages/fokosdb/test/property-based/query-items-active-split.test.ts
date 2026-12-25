// Property-based tests for queryItems while the range tree under it is still splitting.
//
// query-items-split.test.ts settles the tree first, so its walk always reads a topology that stands
// still. This suite keeps writing to its fixture: before each run it fills one leaf past its
// cap, which queues a split, and the run then reads the tree while that leaf turns into a router and
// its two children import their share. Two paths exist only inside that window.
//
//   - An importing child answers from its SOURCE, and the source keeps the rows of the WHOLE parent
//     range. The interval the walk clips to each child is therefore the only thing that stops a
//     child from returning rows its sibling owns, and a clip that is too wide shows up as a
//     duplicate or an out-of-order item.
//   - A cursor is minted under one topology and redeemed under another: the child it stopped in has
//     become two children by the time the next page resumes from it.
//
// The answer itself must not move. A split relocates rows between partitions and changes nothing
// about what the table holds, and the churn stops before each drain, so the model stays exact while
// a migration runs in the background and the pages arrive.
//
// query-harness.ts holds the fixture, the churn, the request arbitrary, the model and the key oracle.
// The fixture stops at the promotion of the hot key, and the churn makes every split after it.
//
// A query of a promoted hash key must enter its range tree at the root. An operation that spans the
// sort-key axis carries no single sort key, so it can never select a node from a point-keyed cache:
// such a node covers part of the interval, and the page it answers stops short with no cursor.
// `apiQueryItems` therefore declares a `walk` over an interval span, which has no entry-point key at
// all, and the interval planner picks nodes that fully contain each segment.
// docs/ideas/2026-09-20-query-entry-point-into-a-range-tree.md records the defect this prevents.
import fc from "fast-check";
import { describe, expect, it } from "vitest";
import type { QueryItemsOptions } from "../../src/shared/types.js";
import { propertyRuns, sleep, untilAvailable } from "./harness.js";
import {
	budgetFor,
	buildTree,
	drainFromCursor,
	expectDrainedAnswer,
	expectedAnswer,
	expectedItems,
	HOT_HASH_KEY,
	makeArbRequest,
	publicItem,
	RUNS_PER_TREE,
	topologyOf,
	type Fixture,
	type Query,
	type Tree,
} from "./query-harness.js";

const SUITE_TIMEOUT_MS = 600_000;
// A run with a split costs about 0.6 s alone, a tree build included. This allows for the load of the
// full suite, so a high run count gets more time than the fixed suite limit.
const timeoutFor = (runs: number) => Math.max(SUITE_TIMEOUT_MS, runs * 5_000);

/**
 * Whether one page shows a child that answers from its source. A leaf is listed once per sub-query
 * that reaches it, so this is read off a request of ONE sub-query only: there, a name that appears
 * twice is one source that answers for two importing children of the same split.
 */
const readsThroughToSource = (names: readonly string[]) => new Set(names).size < names.length;

/** Polls the topology of the hot key until it is not `before`, or until the last attempt. */
async function awaitTopologyChange(fixture: Fixture, before: string, attempts: number): Promise<void> {
	for (let attempt = 0; attempt < attempts; attempt++) {
		if ((await topologyOf(fixture)) !== before) {
			return;
		}
		await sleep(25);
	}
}

/** Runs a property `numRuns` times, on a new tree for each batch of `RUNS_PER_TREE` runs. */
async function assertOnSplittingTrees(
	numRuns: number,
	run: (tree: Tree, request: { queries: Query[]; budget: number }) => Promise<void>,
): Promise<void> {
	for (let done = 0; done < numRuns; done += RUNS_PER_TREE) {
		const tree = await buildTree();
		await fc.assert(
			fc.asyncProperty(makeArbRequest(tree.fixture, tree.churn.bounds()), (request) => run(tree, request)),
			{ numRuns: Math.min(RUNS_PER_TREE, numRuns - done) },
		);
	}
}

// ─── The suite ────────────────────────────────────────────────────────────────

describe("FokosDB queryItems while a range tree splits — model-based properties", () => {
	/** Counts the whole hot key and says whether a page came from a source instead of its child. */
	async function probeHotKey(fixture: Fixture): Promise<{ count: number; readThrough: boolean }> {
		let count = 0;
		let readThrough = false;
		let cursor: string | undefined;
		do {
			const page = await untilAvailable(() =>
				fixture.db.queryItems({ queries: [{ hashKey: HOT_HASH_KEY }], select: "count", limit: 100_000, cursor }),
			);
			count += page.count;
			readThrough ||= readsThroughToSource(page.meta.partitions.flatMap((meta) => meta.servedByActorName ?? []));
			cursor = page.cursor;
		} while (cursor !== undefined);
		return { count, readThrough };
	}

	// This runs first, and it is the one test that proves the window exists. If a query never meets
	// an importing child, the properties below still pass and cover nothing new, so the suite says so
	// here instead of a report of a silent success.
	it("a query answers from the source while the children of a split still import", { timeout: SUITE_TIMEOUT_MS }, async () => {
		const { fixture, churn } = await buildTree();
		const hotCount = () => expectedItems(fixture.model, { hashKey: HOT_HASH_KEY }).length;
		for (let split = 0; split < 6; split++) {
			const pushed = await churn.push();
			expect(pushed, "the churn must be able to fill a leaf past its cap").not.toBe("budget");
			// A tight loop of probes covers the window between the creation of the children and the last
			// import that completes. Every probe must also agree with the model: an importing child
			// answers from its source, and that answer is the same answer.
			for (let probe = 0; probe < 80; probe++) {
				const { count, readThrough } = await probeHotKey(fixture);
				expect(count, "the count of the hot key must not change while its leaves split").toBe(hotCount());
				if (readThrough) {
					return;
				}
				await sleep(5);
			}
		}
		throw new Error("no page ever showed a child reading through its source; the suite covers nothing new");
	});

	it("a drained request returns exactly the model's items, in key order", { timeout: timeoutFor(propertyRuns(20)) }, async () => {
		await assertOnSplittingTrees(propertyRuns(20), async ({ fixture, churn }, { queries, budget }) => {
			await churn.push();
			const expected = expectedAnswer(fixture.model, queries);
			await expectDrainedAnswer(fixture.db, expected, { queries, ...budgetFor(budget, expected, fixture) });
		});
	});

	it("count mode counts the same items and materializes none", { timeout: timeoutFor(propertyRuns(10)) }, async () => {
		await assertOnSplittingTrees(propertyRuns(10), async ({ fixture, churn }, { queries, budget }) => {
			await churn.push();
			const expected = expectedAnswer(fixture.model, queries);
			await expectDrainedAnswer(fixture.db, expected, { queries, ...budgetFor(budget, expected, fixture), select: "count" });
		});
	});

	it("a cursor minted before a split resumes exactly after it", { timeout: timeoutFor(propertyRuns(10)) }, async () => {
		await assertOnSplittingTrees(propertyRuns(10), async ({ fixture, churn }, { queries, budget }) => {
			const pushed = await churn.push();
			const expected = expectedAnswer(fixture.model, queries);
			const opts: QueryItemsOptions = { queries, ...budgetFor(budget, expected, fixture) };

			const before = await topologyOf(fixture);
			const first = await untilAvailable(() => fixture.db.queryItems(opts));
			if (first.cursor === undefined) {
				return;
			}
			// The cursor names a position in the topology that the first page walked. A wait for the
			// leaves to change redeems it in another topology, where the child it stopped in is two
			// children and the position it carries has to resolve to the same place. A window that
			// closes before the leaves move leaves the rest of the property just as valid, so nothing
			// is asserted here. A push that queued no split cannot move the leaves, so the wait
			// operates only after a queued split.
			if (pushed === "queued") {
				await awaitTopologyChange(fixture, before, 20);
			}

			const rest = await drainFromCursor(fixture.db, opts, first.cursor, expected.length);
			const expectedPublic = expected.map(publicItem);
			expect(first.items).toEqual(expectedPublic.slice(0, first.items.length));
			expect([...first.items, ...rest]).toEqual(expectedPublic);
		});
	});
});
