// Concurrent clients on one table that does not split. Each client sends its calls one after the other, and
// the calls of different clients overlap. The suite records when each call started and ended, and what it
// answered. history-checker.ts then looks for an order of the calls that explains every answer.
//
// The model suites of this directory predict each answer, so they send most calls alone. This suite
// predicts nothing, so a read, a write of one item, a batch, and a transaction can all meet on one item.
//
// In the second property, the table also loses requests and answers. The answer then does not say if the write
// applied, so the checker accepts both. A lost commit also makes the time longer between the commits of two
// participants, and a read of a part of a transaction needs that time.
//
// The seed sets the calls and not their timing, so a replay can pass. A failure thus prints the history, and
// the property does not shrink: a smaller input has a different timing.
import fc from "fast-check";
import { describe, expect, it } from "vitest";
import type { FokosDB } from "../../src/client/db.js";
import { testControlledPartitionStub } from "../stub-helpers.js";
import {
	expectEndState,
	keyId,
	makeTestDB,
	placedPoolKeys,
	propertyRuns,
	rootPartitionOf,
	useShortRecoveryTimes,
	type ItemKey,
	type TxOp,
} from "./harness.js";
import type { Step } from "./history-checker.js";
import { arbPrograms, runPrograms, type Call, type LoseCalls } from "./history-harness.js";

const CLEAN_RUNS = 30;
const LOST_CALL_RUNS = 15;
// A run takes about 0.1 s alone, and 0.3 s when calls are lost. This allows for the load of the full suite.
const timeoutFor = (defaultRuns: number) => propertyRuns(defaultRuns) * 6_000;

/**
 * Checks random programs on `db`. It then fails when one of `expected` did not occur, because a property where
 * the calls never met proves nothing.
 */
async function expectExplained(db: FokosDB, defaultRuns: number, withLostCalls: boolean, expected: readonly string[]): Promise<void> {
	const numRuns = propertyRuns(defaultRuns);
	const outcomes = new Map<string, number>();
	// Each run has its own keys, because a history starts with no items. Four keys on two partitions.
	const arbRun = fc.uuid().chain((prefix) => {
		const keys = placedPoolKeys(db, `${prefix}:`).slice(0, 4);
		return fc.record({ keys: fc.constant(keys), programs: arbPrograms(db, keys, withLostCalls) });
	});

	await fc.assert(
		fc.asyncProperty(arbRun, async ({ keys, programs }) => {
			const recorder = await runPrograms(db, keys, programs);
			for (const [name, count] of recorder.outcomes) {
				outcomes.set(name, (outcomes.get(name) ?? 0) + count);
			}
		}),
		{ numRuns, endOnFailure: true },
	);
	await expectEndState(db);

	// A replay of a few runs can be too short for each outcome.
	if (numRuns >= defaultRuns) {
		expect(Object.fromEntries(outcomes)).toMatchObject(Object.fromEntries(expected.map((name) => [name, expect.any(Number)])));
	}
}

describe("FokosDB concurrent clients — history property", () => {
	it("some order of the calls explains every answer", { timeout: timeoutFor(CLEAN_RUNS) }, async () => {
		await expectExplained(makeTestDB(), CLEAN_RUNS, false, [
			"getItem: ok",
			"batchGetItems: ok",
			"transactGetItems: ok",
			"transactGetItems: pending_write",
			"write: ok",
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
		await expectExplained(db, LOST_CALL_RUNS, true, [
			"transactGetItems: ok",
			"transactGetItems: pending_write",
			"transactWriteItems: ok",
			"write: unknown",
		]);
	});
});

const put = (key: ItemKey, by: string, expectExists?: boolean): TxOp => ({ key, operation: "put", data: { by }, expectExists });
const read = (key: ItemKey, by: string, version: number): Step => ({ type: "read", key: keyId(key), item: { data: { by }, version } });
const absent = (key: ItemKey): Step => ({ type: "read", key: keyId(key), item: null });
const exists = (key: ItemKey, is: boolean): Step => ({ type: "exists", key: keyId(key), exists: is });
const wrote = (key: ItemKey, by: string, version?: number): Step => ({ type: "put", key: keyId(key), data: { by }, version });

// A recorder that drops what an answer says makes the check weaker, and the property cannot show that.
describe("the recorder", () => {
	it("records what each answer of one client says", async () => {
		const db = makeTestDB();
		const [x, , y] = placedPoolKeys(db, "k");
		const { history } = await runPrograms(
			db,
			[x, y],
			[
				[
					{ api: "write", op: put(x, "a", false) },
					{ api: "write", op: { key: x, operation: "update", actions: [{ action: "set", field: "n", value: "b" }] } },
					{ api: "batchWriteItems", ops: [put(y, "c"), { key: x, operation: "delete" }] },
					{ api: "write", op: put(x, "d", true) },
					{ api: "write", op: { key: x, operation: "delete" } },
					{ api: "batchWriteItems", ops: [put(x, "e", true), put(y, "f")] },
					{ api: "transactWriteItems", ops: [put(x, "g", true), put(y, "h", true)], withToken: false },
					{ api: "transactWriteItems", ops: [put(x, "k"), { key: y, operation: "check", expectExists: true }], withToken: false },
					{ api: "batchGetItems", keys: [x, y] },
				],
			],
		);

		// The delete of version 2 has version 3, so the next item of x starts at version 4.
		expect(history.map(({ name, plainRead, steps }) => [name, plainRead, steps])).toEqual([
			["write", false, [absent(x), exists(x, false), wrote(x, "a", 1)]],
			["write", false, [read(x, "a", 1), { type: "update", key: keyId(x), set: { n: "b" }, version: 2 }]],
			["batchWriteItems", false, [wrote(y, "c", 1)]],
			["batchWriteItems", false, [exists(x, true), { type: "delete", key: keyId(x) }]],
			["write", false, [exists(x, false)]],
			["write", false, [absent(x), exists(x, false), { type: "delete", key: keyId(x) }]],
			["batchWriteItems", false, [exists(x, false)]],
			["batchWriteItems", false, [wrote(y, "f", 2)]],
			["transactWriteItems", false, [exists(x, false)]],
			["transactWriteItems", false, [exists(y, true)]],
			["transactWriteItems", false, [wrote(x, "k"), exists(y, true)]],
			["batchGetItems", true, [read(x, "k", 4)]],
			["batchGetItems", true, [read(y, "f", 2)]],
			["transactGetItems", false, [read(x, "k", 4), read(y, "f", 2)]],
		]);
	});

	it("records what each lost call of one client leaves open", async () => {
		const db = makeTestDB({ controlled: true });
		await useShortRecoveryTimes(db);
		const [x1, x2, y] = placedPoolKeys(db, "k");
		const lose = (op: LoseCalls["lose"], key: ItemKey, times = 1): LoseCalls => ({
			lose: op,
			partition: rootPartitionOf(db, key),
			replyLost: true,
			times,
		});

		const { history } = await runPrograms(
			db,
			[x1, x2, y],
			[
				[
					lose("apiPutItem", x1),
					{ api: "write", op: put(x1, "a") },
					lose("apiBatchWriteItems", x1),
					{ api: "batchWriteItems", ops: [put(x1, "b"), put(y, "c")] },
					lose("txExecuteSingleShot", x1),
					{ api: "transactWriteItems", ops: [put(x1, "d"), put(x2, "e")], withToken: false },
					lose("initiateWrite", x1),
					{ api: "transactWriteItems", ops: [put(x1, "f"), put(y, "g")], withToken: false },
					// The prepare of y never gets an answer.
					lose("txPrepare", y, 20),
					{ api: "transactWriteItems", ops: [put(x1, "h", true), put(y, "i", true)], withToken: false },
					// The coordinator sends this commit more times than one answer to the client can wait.
					lose("txCommit", x1, 20),
					{ api: "transactWriteItems", ops: [put(x1, "j"), put(x2, "k")], withToken: true },
				],
			],
		);

		const answered = expect.any(Number);
		expect(history.map(({ start, end, steps }) => [start, end, steps])).toEqual([
			[1, "unknown", [wrote(x1, "a")]],
			[3, "unknown", [wrote(x1, "b")]],
			[3, answered, [wrote(y, "c", 1)]],
			[5, "unknown", [wrote(x1, "d"), wrote(x2, "e")]],
			[7, answered, [wrote(x1, "f"), wrote(y, "g")]],
			[9, answered, [exists(x1, true)]],
			[11, answered, [wrote(x1, "j"), wrote(x2, "k")]],
			[13, answered, [read(x1, "j", expect.any(Number)), read(x2, "k", expect.any(Number)), read(y, "g", expect.any(Number))]],
		]);
	});

	it("fails on an answer that no order explains", async () => {
		const db = makeTestDB();
		const [x] = placedPoolKeys(db, "k");
		await db.putItem({ ...x, data: { by: "a write that is not in the history" } });
		await expect(runPrograms(db, [x], [])).rejects.toThrow(/key \S+: no order explains the answers[^]*The history:/);
	});

	it("fails on an error that no lost call caused", async () => {
		const db = makeTestDB({ controlled: true });
		const [x, , y] = placedPoolKeys(db, "k");
		const partition = testControlledPartitionStub(rootPartitionOf(db, x));
		for (const op of ["apiPutItem", "apiBatchWriteItems", "txPrepare"] as const) {
			await partition.testTxResponse(op, { error: "a defect" });
		}
		const run = (call: Call) => expect(runPrograms(db, [x, y], [[call]])).rejects;
		await run({ api: "write", op: put(x, "a") }).toThrow(/foreign_error[^]*The history:/);
		await run({ api: "batchWriteItems", ops: [put(x, "a")] }).toThrow("the test lost no call");
		await run({ api: "transactWriteItems", ops: [put(x, "a"), put(y, "a")], withToken: false }).toThrow("answered foreign_error for put");
	});
});
