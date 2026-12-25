// Concurrent clients on one table that does not split. Each client sends its calls one after the other, and
// the calls of different clients overlap. The suite records when each call started and ended, and what it
// answered. history-checker.ts then looks for an order of the calls that explains every answer.
//
// The model suites of this directory predict each answer, so they send most calls alone. This suite
// predicts nothing, so a read, a write of one item, a batch, and a transaction can all meet on one item.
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
import { keyId, makeTestDB, placedPoolKeys, propertyRuns, rootPartitionOf, type ItemKey, type TxOp } from "./harness.js";
import type { Step } from "./history-checker.js";
import { arbPrograms, HistoryRecorder, recordPrograms } from "./history-harness.js";

const DEFAULT_RUNS = 30;
const PROPERTY_RUNS = propertyRuns(DEFAULT_RUNS);
const CLIENTS = 6;
const CALLS_PER_CLIENT = 8;
// A run takes about 0.1 s alone. This allows for the load of the full suite.
const PROPERTY_TIMEOUT_MS = PROPERTY_RUNS * 4_000;
const WAIT = { timeout: 30_000, interval: 20 };

describe("FokosDB concurrent clients — history property", () => {
	it("some order of the calls explains every answer", { timeout: PROPERTY_TIMEOUT_MS }, async () => {
		const db = makeTestDB();
		const outcomes = new Map<string, number>();
		// Each run has its own keys, because a history starts with no items. Four keys on two partitions.
		const arbRun = fc.uuid().chain((prefix) => {
			const keys = placedPoolKeys(db, `${prefix}:`).slice(0, 4);
			return fc.record({ keys: fc.constant(keys), programs: arbPrograms(keys, CLIENTS, CALLS_PER_CLIENT) });
		});

		await fc.assert(
			fc.asyncProperty(arbRun, async ({ keys, programs }) => {
				const recorder = await recordPrograms(db, keys, programs);
				for (const [name, count] of recorder.outcomes) {
					outcomes.set(name, (outcomes.get(name) ?? 0) + count);
				}
				recorder.expectExplained();
			}),
			{ numRuns: PROPERTY_RUNS, endOnFailure: true },
		);

		// A property where the calls never met proves nothing. Each of these outcomes must occur, except in a
		// replay of a few runs, which can be too short for that.
		if (PROPERTY_RUNS < DEFAULT_RUNS) {
			return;
		}
		const summary = JSON.stringify(Object.fromEntries(outcomes));
		for (const name of [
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
		]) {
			expect(outcomes.get(name) ?? 0, `no call ended with "${name}" — ${summary}`).toBeGreaterThan(0);
		}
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
		]);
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
