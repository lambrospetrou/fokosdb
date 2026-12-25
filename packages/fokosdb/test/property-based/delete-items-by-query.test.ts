// Property-based tests for `FokosDBStd.deleteAllByQuery`, and so for the pages of `deleteItemsByQuery`.
//
//   - Over a range tree that does not change, and over a tree whose leaves split while the job runs:
//     after the job, the table holds exactly the items that did not match, with their data and their
//     versions. An item that a sibling of its leaf owns, a page that starts again at a wrong position,
//     and a match that the cursor passes all show up as a mismatch with the model.
//   - Over items that concurrent transactions write: the job never deletes a committed write that does not
//     match, and a job after the last write leaves no match.
//
// query-harness.ts holds the fixtures, the request arbitrary, the model and the key oracle.
import fc from "fast-check";
import { beforeAll, describe, expect, it } from "vitest";
import { FokosDB } from "../../src/client/db.js";
import { FokosDBStd } from "../../src/client/fokos-std.js";
import type { ConditionExpression } from "../../src/protocol/fokosdb/expressions.js";
import { CONFLICT_CODES, FokosError } from "../../src/shared/errors.js";
import type { TransactWriteItem } from "../../src/shared/transaction-api-types.js";
import type { DeleteItemsByQueryOptions, QueryItemDeleter } from "../../src/shared/types.js";
import { keysAcrossPartitions, writeOutcomeWithClockRetry } from "../transactions/tx-helpers.js";
import { expectSelfCheck, makeTestDB, propertyRuns } from "./harness.js";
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
// With fewer runs, there is a chance that no page meets the lock of a transaction.
const TRANSACTION_RUNS = propertyRuns(30);
// A run takes less than 1 s alone. This allows for the load of the full suite.
const timeoutFor = (runs: number) => Math.max(SUITE_TIMEOUT_MS, runs * 10_000);

// ─── The jobs over a range tree ───────────────────────────────────────────────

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

// ─── The jobs and the transactions over the same items ────────────────────────

const WRITERS = 3;
/** The sort keys of one hash key that one writer owns. No other writer writes them. */
const SLOTS = 6;

/** One operation of a transaction. A put and an update give the item `{ gen, doomed }`. The job deletes a doomed item. */
type WriterOp = { kind: "put" | "update" | "delete"; key: number; slot: number; doomed: boolean };

const arbWriterOp: fc.Arbitrary<WriterOp> = fc.record({
	kind: fc.constantFrom("put" as const, "put" as const, "update" as const, "delete" as const),
	key: fc.nat({ max: 1 }),
	slot: fc.nat({ max: SLOTS - 1 }),
	doomed: fc.boolean(),
});
const arbTransactions = fc.record({
	writers: fc.array(
		fc.array(fc.uniqueArray(arbWriterOp, { minLength: 1, maxLength: 4, selector: (op) => `${op.key}:${op.slot}` }), {
			minLength: 3,
			maxLength: 8,
			size: "max",
		}),
		{ minLength: WRITERS, maxLength: WRITERS },
	),
	seeds: fc.array(fc.boolean(), { minLength: 2 * WRITERS * SLOTS, maxLength: 2 * WRITERS * SLOTS }),
	limit: fc.integer({ min: 1, max: 20 }),
	scanIndexForward: fc.boolean(),
});

describe("FokosDBStd.deleteAllByQuery with concurrent transactions — model-based property", () => {
	const db = makeTestDB();

	it("a job never deletes a write that does not match", { timeout: timeoutFor(TRANSACTION_RUNS) }, async () => {
		const stats = { committed: 0, deleted: 0, lockedPages: 0 };
		// The job waits for each lock, because a transaction holds it only for its own round trips.
		const jobClient: QueryItemDeleter = {
			deleteItemsByQuery: async (opts) => {
				try {
					return await db.deleteItemsByQuery(opts);
				} catch (e) {
					stats.lockedPages += FokosError.isCode(e, CONFLICT_CODES.item_locked_by_transaction) ? 1 : 0;
					throw e;
				}
			},
		};
		const retry = { baseDelayMs: 1, maxDelayMs: 20, maxAttempts: 1_000 };

		await fc.assert(
			fc.asyncProperty(arbTransactions, async ({ writers, seeds, limit, scanIndexForward }) => {
				// The two hash keys are on two partitions, so a transaction over both holds its locks for two phases.
				const hashKeys = keysAcrossPartitions(db, 2, `tx-${crypto.randomUUID()}`).map((key) => key.hashKey);
				const sortKeyOf = (writer: number, slot: number) => `s${slot * WRITERS + writer}`;
				/** The last committed write of each item. Each item has one writer, which waits for each transaction. */
				const model = new Map<string, { gen: string; doomed: boolean }>();
				const idOf = (key: number, sortKey: string) => `${hashKeys[key]}/${sortKey}`;

				const seedItems = seeds.map((doomed, i) => {
					const key = i % 2;
					const n = i >> 1;
					const sortKey = sortKeyOf(n % WRITERS, Math.floor(n / WRITERS));
					const data = { gen: `seed${i}`, doomed };
					model.set(idOf(key, sortKey), data);
					return { operation: "put" as const, hashKey: hashKeys[key], sortKey, data };
				});
				await FokosDBStd.batchWriteItemsWithRetry(db, { items: seedItems });

				const runWriter = async (transactions: WriterOp[][], writer: number) => {
					for (const [t, ops] of transactions.entries()) {
						const writes = ops.map((op) => ({
							...op,
							sortKey: sortKeyOf(writer, op.slot),
							data: { gen: `w${writer}t${t}`, doomed: op.doomed },
						}));
						const items = writes.map(({ kind, key, sortKey, data }): TransactWriteItem => {
							const itemKey = { hashKey: hashKeys[key], sortKey };
							switch (kind) {
								case "put":
									return { operation: "put", ...itemKey, data };
								case "delete":
									return { operation: "delete", ...itemKey };
								case "update":
									return {
										operation: "update",
										...itemKey,
										update: [
											{ action: "set", target: { ref: "data", path: "$.gen" }, value: { val: data.gen } },
											{ action: "set", target: { ref: "data", path: "$.doomed" }, value: { val: data.doomed } },
										],
									};
							}
						});
						const outcome = await writeOutcomeWithClockRetry(db, { items });
						if (outcome.outcome !== "committed") {
							continue;
						}
						stats.committed++;
						for (const { kind, key, sortKey, data } of writes) {
							if (kind === "delete") {
								model.delete(idOf(key, sortKey));
							} else {
								model.set(idOf(key, sortKey), data);
							}
						}
					}
				};

				const job: DeleteItemsByQueryOptions = {
					queries: hashKeys.map((hashKey) => ({ hashKey, scanIndexForward })),
					filter: { op: "eq", args: [{ ref: "data", path: "$.doomed" }, { val: true }] },
					limit,
				};
				const runJobOnce = async () => {
					stats.deleted += (await FokosDBStd.deleteAllByQuery(jobClient, job, { retry })).deletedCount;
				};
				let isWriting = true;
				const jobs = (async () => {
					while (isWriting) {
						await runJobOnce();
					}
				})();
				try {
					await Promise.all(writers.map(runWriter));
				} finally {
					isWriting = false;
					await jobs;
				}
				// Nothing writes now, so this job finds each doomed item that a transaction wrote behind a cursor.
				await runJobOnce();

				const { items } = await db.queryItems({ queries: hashKeys.map((hashKey) => ({ hashKey })) });
				const found = Object.fromEntries(items.map((item) => [`${String(item.hashKey)}/${String(item.sortKey)}`, item.data]));
				expect(found).toEqual(Object.fromEntries([...model].filter(([, data]) => !data.doomed)));
			}),
			{ numRuns: TRANSACTION_RUNS },
		);
		await expectSelfCheck(db, "the jobs", { all: true });

		const summary = JSON.stringify(stats);
		expect(stats.committed, `too few transactions committed — ${summary}`).toBeGreaterThan(TRANSACTION_RUNS * WRITERS);
		expect(stats.deleted, `the jobs deleted nothing — ${summary}`).toBeGreaterThan(0);
		expect(stats.lockedPages, `no page met the lock of a transaction — ${summary}`).toBeGreaterThan(0);
	});
});
