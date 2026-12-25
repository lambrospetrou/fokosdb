// Concurrent clients on one table that does not split. Each client sends its calls one after the other, and
// the calls of different clients overlap. The suite records when each call started and ended, and what it
// answered. history-checker.ts then looks for an order of the calls that explains every answer.
//
// The model suites of this directory predict each answer, so they send most calls alone. This suite
// predicts nothing, so a read, a write of one item, a batch, and a transaction can all meet on one item.
//
// In the second property, the writes also lose requests and answers. The answer then does not say if the write
// applied, so the checker accepts both. A lost commit also makes the time longer between the commits of two
// participants, and a read of a part of a transaction needs that time.
//
// The seed sets the calls and not their timing, so a replay can pass. A failure thus prints the history, and
// the property does not shrink: a smaller input has a different timing.
//
// history-harness.ts holds the calls and the recorder.
import { env } from "cloudflare:workers";
import fc from "fast-check";
import { describe, expect, it, vi } from "vitest";
import { FokosDB } from "../../src/client/db.js";
import { recordedTxCalls } from "../controlled-partition-do.js";
import { seededDefectTableName, type SeededDefect } from "../seeded-defect-partition-do.js";
import { testNamespaces } from "../namespaces.js";
import { testControlledPartitionStub } from "../stub-helpers.js";
import {
	keyId,
	makeTestDB,
	placedPoolKeys,
	propertyRuns,
	rootPartitionOf,
	toTransactWriteItem,
	useShortRecoveryTimes,
	type ItemKey,
	type TxOp,
} from "./harness.js";
import type { Step } from "./history-checker.js";
import { arbPrograms, HistoryRecorder, recordPrograms, type LostCall } from "./history-harness.js";

const CLEAN_RUNS = 30;
const LOST_CALL_RUNS = 15;
const CLIENTS = 6;
const CALLS_PER_CLIENT = 8;
// A run takes about 0.1 s alone, and 0.3 s when calls are lost. This allows for the load of the full suite.
const timeoutFor = (defaultRuns: number) => propertyRuns(defaultRuns) * 6_000;
const WAIT = { timeout: 30_000, interval: 20 };

/**
 * Runs the programs of each run on `db`, and fails when no order of the calls explains the answers. It then
 * fails when one of `expected` did not occur, because a property where the calls never met proves nothing.
 */
async function assertExplained(db: FokosDB, defaultRuns: number, withLostCalls: boolean, expected: readonly string[]): Promise<void> {
	const numRuns = propertyRuns(defaultRuns);
	const outcomes = new Map<string, number>();
	// Each run has its own keys, because a history starts with no items. Four keys on two partitions.
	const arbRun = fc.uuid().chain((prefix) => {
		const keys = placedPoolKeys(db, `${prefix}:`).slice(0, 4);
		return fc.record({
			keys: fc.constant(keys),
			programs: arbPrograms(db, keys, { clients: CLIENTS, callsPerClient: CALLS_PER_CLIENT, withLostCalls }),
		});
	});

	await fc.assert(
		fc.asyncProperty(arbRun, async ({ keys, programs }) => {
			const recorder = await recordPrograms(db, keys, programs);
			for (const [name, count] of recorder.outcomes) {
				outcomes.set(name, (outcomes.get(name) ?? 0) + count);
			}
			recorder.expectExplained();
		}),
		{ numRuns, endOnFailure: true },
	);

	// A replay of a few runs can be too short for each outcome.
	if (numRuns < defaultRuns) {
		return;
	}
	const summary = JSON.stringify(Object.fromEntries(outcomes));
	for (const name of expected) {
		expect(outcomes.get(name) ?? 0, `no call ended with "${name}" — ${summary}`).toBeGreaterThan(0);
	}
}

describe("FokosDB concurrent clients — history property", () => {
	it("some order of the calls explains every answer", { timeout: timeoutFor(CLEAN_RUNS) }, async () => {
		await assertExplained(makeTestDB(), CLEAN_RUNS, false, [
			"getItem: ok",
			"batchGetItems: ok",
			"transactGetItems: ok",
			"transactGetItems: pending_write",
			"write: put ok",
			"write: update ok",
			"write: delete ok",
			"write: condition_failed",
			"write: item_locked_by_transaction",
			"batchWriteItems: ok",
			"batchWriteItems: item_locked_by_transaction",
			"transactWriteItems: ok",
			"transactWriteItems: condition_failed",
			"transactWriteItems: pending_conflict",
		]);
	});

	it("some order of the calls explains every answer when calls are lost", { timeout: timeoutFor(LOST_CALL_RUNS) }, async () => {
		const db = makeTestDB({ controlled: true });
		await useShortRecoveryTimes(db);
		await assertExplained(db, LOST_CALL_RUNS, true, [
			"transactGetItems: ok",
			"transactGetItems: pending_write",
			"write: foreign_error",
			"batchWriteItems: unknown",
			"transactWriteItems: ok",
			"transactWriteItems: transaction_undecided",
			"lost: initiateWrite",
			"lost: txCommit",
		]);
	});
});

// A recorder that drops what an answer says makes the check weaker, and the property cannot show that.
describe("the recorder", () => {
	it("records what each answer of one client says", async () => {
		const db = makeTestDB();
		const [x, , y] = placedPoolKeys(db, "k");
		const put = (key: ItemKey, by: string, expectExists?: boolean): TxOp => ({ key, operation: "put", data: { by }, expectExists });
		const { history } = await recordPrograms(
			db,
			[x, y],
			[
				[
					{ api: "write", ops: [put(x, "a", false)] },
					{ api: "write", ops: [{ key: x, operation: "update", actions: [{ action: "set", field: "n", value: "b" }] }] },
					{ api: "batchWriteItems", ops: [put(y, "c"), { key: x, operation: "delete" }] },
					{ api: "write", ops: [put(x, "d", true)] },
					{ api: "write", ops: [{ key: x, operation: "delete" }] },
					{ api: "batchWriteItems", ops: [put(x, "e", true), put(y, "f")] },
					{ api: "transactWriteItems", ops: [put(x, "g", true), put(y, "h", true)] },
					{ api: "transactWriteItems", ops: [put(x, "i", true), put(y, "j", false)] },
					{ api: "transactWriteItems", ops: [put(x, "k"), { key: y, operation: "check", expectExists: true }] },
					{ api: "batchGetItems", keys: [x, y] },
				],
			],
		);

		const [kx, ky] = [keyId(x), keyId(y)];
		const read = (key: string, by: string, version: number): Step => ({ type: "read", key, item: { data: { by }, version } });
		const absent: Step = { type: "read", key: kx, item: null };
		const exists = (key: string, is: boolean): Step => ({ type: "exists", key, exists: is });
		const wrote = (key: string, by: string, version?: number): Step => ({ type: "put", key, data: { by }, version });
		// The delete of version 2 has version 3, so the next item of x starts at version 4.
		expect(history.map(({ name, plainRead, steps }) => [name, plainRead, steps])).toEqual([
			["write", false, [absent, exists(kx, false), wrote(kx, "a", 1)]],
			["write", false, [read(kx, "a", 1), { type: "update", key: kx, set: { n: "b" }, version: 2 }]],
			["batchWriteItems", false, [wrote(ky, "c", 1)]],
			["batchWriteItems", false, [exists(kx, true), { type: "delete", key: kx }]],
			["write", false, [exists(kx, false)]],
			["write", false, [absent, exists(kx, false), { type: "delete", key: kx }]],
			["batchWriteItems", false, [exists(kx, false)]],
			["batchWriteItems", false, [wrote(ky, "f", 2)]],
			["transactWriteItems", false, [exists(kx, false)]],
			["transactWriteItems", false, [exists(ky, true)]],
			["transactWriteItems", false, [exists(kx, false)]],
			["transactWriteItems", false, [exists(ky, true)]],
			["transactWriteItems", false, [wrote(kx, "k"), exists(ky, true)]],
			["batchGetItems", true, [read(kx, "k", 4)]],
			["batchGetItems", true, [read(ky, "f", 2)]],
			["transactGetItems", false, [read(kx, "k", 4), read(ky, "f", 2)]],
			["transactGetItems", false, [read(kx, "k", 4), read(ky, "f", 2)]],
		]);
	});

	it("records what each lost call of one client leaves open", async () => {
		const db = makeTestDB({ controlled: true });
		await useShortRecoveryTimes(db);
		const [x1, x2, y] = placedPoolKeys(db, "k");
		const [px, py] = [rootPartitionOf(db, x1), rootPartitionOf(db, y)];
		const put = (key: ItemKey, by: string, expectExists?: boolean): TxOp => ({ key, operation: "put", data: { by }, expectExists });
		const lost = (op: LostCall["op"], partition: string, times = 1): LostCall => ({ op, partition, replyLost: true, times });
		const { history, outcomes } = await recordPrograms(
			db,
			[x1, x2, y],
			[
				[
					{ api: "write", ops: [put(x1, "a")], lost: lost("apiPutItem", px) },
					{ api: "batchWriteItems", ops: [put(x1, "b"), put(y, "c")], lost: lost("apiBatchWriteItems", px) },
					{ api: "transactWriteItems", ops: [put(x1, "d"), put(x2, "e")], lost: lost("txExecuteSingleShot", px) },
					{ api: "transactWriteItems", ops: [put(x1, "f"), put(y, "g")], lost: lost("initiateWrite", px) },
					{ api: "transactWriteItems", ops: [put(x1, "h", false), put(y, "i")], lost: lost("initiateWrite", px) },
					// The prepare of y never gets an answer. The commit of x1 and x2 gets one after the last call.
					{ api: "transactWriteItems", ops: [put(x1, "j", true), put(y, "k", true)], lost: lost("txPrepare", py, 1_000) },
					{ api: "transactWriteItems", ops: [put(x1, "l"), put(x2, "m")], withToken: true, lost: lost("txCommit", px, 1_000) },
				],
			],
		);

		const [k1, k2, ky] = [keyId(x1), keyId(x2), keyId(y)];
		const read = (key: string, by: string, version: number): Step => ({ type: "read", key, item: { data: { by }, version } });
		const wrote = (key: string, by: string, version?: number): Step => ({ type: "put", key, data: { by }, version });
		const answered = expect.any(Number);
		expect(history.map(({ name, end, steps }) => [name, end, steps])).toEqual([
			["write", "unknown", [wrote(k1, "a")]],
			["batchWriteItems", "unknown", [wrote(k1, "b")]],
			["batchWriteItems", answered, [wrote(ky, "c", 1)]],
			["transactWriteItems", "unknown", [wrote(k1, "d"), wrote(k2, "e")]],
			["transactWriteItems", answered, [wrote(k1, "f"), wrote(ky, "g")]],
			["transactWriteItems", answered, [{ type: "exists", key: k1, exists: true }]],
			["transactWriteItems", answered, [{ type: "exists", key: k1, exists: true }]],
			["transactWriteItems", answered, [wrote(k1, "l"), wrote(k2, "m")]],
			["transactGetItems", answered, [read(k1, "l", 5), read(k2, "m", 2), read(ky, "g", 2)]],
			["transactGetItems", answered, [read(k1, "l", 5), read(k2, "m", 2), read(ky, "g", 2)]],
		]);
		expect(Object.fromEntries(outcomes)).toMatchObject({
			"transactWriteItems: transaction_undecided": 3,
			"transactWriteItems: transaction_commit_pending": 1,
			"transactWriteItems again: ok": 1,
			"transactWriteItems again: transaction_cancelled": 1,
			"transactWriteItems again: transaction_commit_pending": 1,
		});
		// Each call uses two numbers of the clock, and a call that is sent again uses no more. A batch and a cancelled
		// transaction give two operations.
		expect(history.slice(0, -2).map(({ start }) => start)).toEqual([1, 3, 3, 5, 7, 9, 11, 13]);
		// The commit applied before the first of the two last reads ended.
		const [firstRead, secondRead] = history.slice(-2);
		expect(history.at(-3)!.end).toBeGreaterThan(firstRead.end as number);
		expect(history.at(-3)!.end).toBeLessThan(secondRead.start);
		// No partition loses calls after the run, so this transaction commits.
		await db.transactWriteItems({ items: [put(x1, "n"), put(y, "o")].map(toTransactWriteItem) });
	});

	it("fails on an error that no lost call caused", async () => {
		const db = makeTestDB({ controlled: true });
		const [x] = placedPoolKeys(db, "k");
		const partition = testControlledPartitionStub(rootPartitionOf(db, x));
		const ops: TxOp[] = [{ key: x, operation: "put", data: { by: "a" } }];
		await partition.testTxResponse("apiPutItem", { error: "a defect" });
		await partition.testTxResponse("apiBatchWriteItems", { error: "a defect" });
		await expect(recordPrograms(db, [x], [[{ api: "write", ops }]])).rejects.toThrow(/foreign_error[^]*The history:/);
		await expect(recordPrograms(db, [x], [[{ api: "batchWriteItems", ops }]])).rejects.toThrow("with no lost call");
	});
});

// Each test sends a fixed sequence of calls, so it does not depend on the timing. With the defect, the
// checker must fail. The same sequence with no defect must pass.
describe("the seeded defects of the history check", () => {
	function makeDefectDB(defect: SeededDefect | "none"): FokosDB {
		return new FokosDB({
			table: { name: seededDefectTableName(defect), rootTreesN: 3, hashSplitN: 2, coordinatorRootsN: 1 },
			namespaces: testNamespaces("SEEDED_DEFECT_PARTITION_DO"),
		});
	}
	const partitionOf = (db: FokosDB, key: ItemKey) => env.SEEDED_DEFECT_PARTITION_DO.getByName(rootPartitionOf(db, key));
	const put = (key: ItemKey, by: string): TxOp => ({ key, operation: "put", data: { by } });
	/** The names of the searches that found no order. The property fails in the same way. */
	const failedSearches = (recorder: HistoryRecorder): string[] => {
		try {
			recorder.expectExplained();
			return [];
		} catch (e) {
			return [...(e as Error).message.matchAll(/^(key .+?|all keys): /gm)].map((match) => match[1]);
		}
	};

	it.each(["joined-read", "none"] as const)("a read that gets the answer of an earlier read: %s", async (defect) => {
		const db = makeDefectDB(defect);
		const [x] = placedPoolKeys(db, "k");
		const recorder = new HistoryRecorder(db);

		await recorder.send({ api: "write", ops: [put(x, "old")] });
		const first = recorder.send({ api: "getItem", keys: [x] });
		// The partition reads the item in the same turn in which it logs the call.
		await vi.waitFor(async () => expect(await recordedTxCalls(partitionOf(db, x), "apiGetItem")).toHaveLength(1), WAIT);
		await recorder.send({ api: "write", ops: [put(x, "new")] });
		await recorder.send({ api: "getItem", keys: [x] });
		await first;

		expect(failedSearches(recorder)).toEqual(defect === "none" ? [] : [`key ${keyId(x)}`]);
	});

	it.each(["dirty-read", "none"] as const)("a transactional read of a part of a transaction: %s", async (defect) => {
		const db = makeDefectDB(defect);
		const [x, , y] = placedPoolKeys(db, "k");
		expect(rootPartitionOf(db, x)).not.toBe(rootPartitionOf(db, y));
		const recorder = new HistoryRecorder(db);
		await recorder.send({ api: "transactWriteItems", ops: [put(x, "old"), put(y, "old")] });

		// The commit of y fails, so y keeps its old item and its lock until the test removes the fault.
		await partitionOf(db, y).testTxResponse("txCommit", { error: "the request is lost" });
		const write = recorder.send({ api: "transactWriteItems", ops: [put(x, "new"), put(y, "new")] });
		await vi.waitFor(async () => expect((await db.getItem(x)).item?.data).toEqual({ by: "new" }), WAIT);
		const answered = await recorder.send({ api: "transactGetItems", keys: [x, y] });
		await partitionOf(db, y).testClearTxResponse("txCommit");
		await write;

		expect(answered).toBe(defect === "dirty-read");
		expect(failedSearches(recorder)).toEqual(defect === "none" ? [] : ["all keys"]);
	});
});
