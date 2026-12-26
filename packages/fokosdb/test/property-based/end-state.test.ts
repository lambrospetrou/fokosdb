// The check of the end state, which the suites that write transactions run after their commands. Each rule of
// the check must be able to fail.
import { runInDurableObject } from "cloudflare:test";
import { describe, expect, it, vi } from "vitest";
import type { FokosDB } from "../../src/client/db.js";
import type { FokosDBPartitionDO } from "../../src/server/do-partition.js";
import type { TCState } from "../../src/protocol/fokosdb/transactions.js";
import { KeyCodec } from "../../src/sharding/key-codec.js";
import { controlledCoordinator } from "../transactions/tx-helpers.js";
import { testControlledPartitionStub, testPartitionStub } from "../stub-helpers.js";
import { brokenEndStateRules } from "./end-state.js";
import {
	expectEndState,
	keyId,
	makeDefectDB,
	makeTestDB,
	placedPoolKeys,
	rootPartitionOf,
	useShortRecoveryTimes,
	type ItemKey,
} from "./harness.js";

// A check that must fail waits for all of this time.
const FAILURE_TIMEOUT_MS = 500;
// More than the time of one check that must pass.
const TEST_TIMEOUT_MS = 90_000;
const WAIT = { timeout: 30_000, interval: 50 };

/** Sends a transaction over two partitions that a condition on `y` cancels. The answer waits little for a lost cancel. */
async function cancelTransaction(db: FokosDB, x: ItemKey, y: ItemKey): Promise<void> {
	await controlledCoordinator(db).testConfig({ fanoutRequestBudgetMs: 250 });
	const write = db.transactWriteItems({
		items: [
			{ ...x, operation: "put", data: "never" },
			{ ...y, operation: "check", condition: { op: "exists", args: [{ ref: "hashKey" }] } },
		],
	});
	await expect(write).rejects.toMatchObject({ code: "transaction_cancelled" });
}

describe("the end state of the protocol", () => {
	it("keeps no lock and no transaction that is not complete, except the copies of a router", () => {
		const lock = { transactionId: "t1", operation: "put", hashKey: KeyCodec.encode("h"), sortKey: KeyCodec.encode("s"), transaction: null };
		const states: TCState[] = ["CREATED", "PREPARING", "COMMITTING", "COMMITTED", "CANCELLING", "CANCELLED"];
		const transactions = states.map((state) => ({
			transactionId: state,
			idempotencyToken: "token",
			state,
			createdAt: 0,
			completedAt: null,
			nextRecoveryAt: null,
			participants: [],
		}));
		const violations = ["a wrong count"];

		expect(brokenEndStateRules({ role: "owner", importState: null, locks: [lock], violations })).toEqual([
			"the self-check found: a wrong count",
			`transaction t1 has a put lock on ${keyId({ hashKey: "h", sortKey: "s" })}`,
		]);
		expect(brokenEndStateRules({ role: "owner", importState: "active", transactions, violations: [] })).toEqual(
			["CREATED", "PREPARING", "COMMITTING", "CANCELLING"].map((state) => `transaction ${state} is ${state}`),
		);
		expect(brokenEndStateRules({ role: "router", importState: null, locks: [lock], transactions, violations })).toEqual([
			"the self-check found: a wrong count",
		]);
		for (const importState of ["awaiting_data", "importing"] as const) {
			expect(brokenEndStateRules({ role: "owner", importState, violations: [] })).toEqual([`the import is ${importState}`]);
		}
	});

	it.each(["lost-cancel", "none"] as const)(
		"a transaction whose cancel never gets an answer: %s",
		{ timeout: TEST_TIMEOUT_MS },
		async (defect) => {
			const db = makeDefectDB(defect);
			const [x, , y] = placedPoolKeys(db, "k");
			await cancelTransaction(db, x, y);

			if (defect === "none") {
				await expectEndState(db);
			} else {
				// The locks are gone, so no write of a client can find this transaction.
				await expect(expectEndState(db, FAILURE_TIMEOUT_MS)).rejects.toThrow(
					/^the table has a wrong end state.*\n\S+: transaction \S+ is CANCELLING$/,
				);
			}
		},
	);

	it("finds a lock that a cancel did not release, and waits until the recovery releases it", { timeout: TEST_TIMEOUT_MS }, async () => {
		const db = makeTestDB({ controlled: true });
		await useShortRecoveryTimes(db);
		const [x, , y] = placedPoolKeys(db, "k");
		const partition = testControlledPartitionStub(rootPartitionOf(db, x));
		await partition.testTxResponse("txCancel", { error: "the test loses this call" });
		await cancelTransaction(db, x, y);

		await expect(expectEndState(db, FAILURE_TIMEOUT_MS)).rejects.toThrow(
			new RegExp(`\n\\S+: transaction \\S+ has a put lock on ${keyId(x)}\n`),
		);
		await partition.testClearTxResponse("txCancel");
		await expectEndState(db);
	});

	it("waits for the import that moves the locks of a split", { timeout: TEST_TIMEOUT_MS }, async () => {
		const db = makeTestDB({ controlled: true });
		const key = { hashKey: "k", sortKey: "s" };
		const partition = testControlledPartitionStub(rootPartitionOf(db, key));
		await partition.testHoldPulls({ stream: "pending_tx" });
		await db.admin.repartition({ kind: "hash_split", target: { hashKey: key.hashKey } });
		await vi.waitFor(async () => expect((await partition.testPullStats()).heldTargets).toHaveLength(2), WAIT);

		// The partition is a router now, and its children have no locks yet.
		await expect(expectEndState(db, FAILURE_TIMEOUT_MS)).rejects.toThrow(/(\n\S+: the import is importing){2}$/);
		await partition.testReleasePulls();
		await expectEndState(db);
	});

	it("finds wrong item facts in the range tree of a promoted key", { timeout: TEST_TIMEOUT_MS }, async () => {
		const db = makeTestDB();
		for (const sortKey of ["a", "b", "c"]) {
			await db.putItem({ hashKey: "hot", sortKey, data: "x" });
		}
		await db.admin.repartition({ kind: "key_promotion", hashKey: "hot" });
		await vi.waitFor(
			async () => expect(await db.admin.repartitionStatus({ hashKey: "hot" })).toMatchObject({ promotion: { state: "cleaned" } }),
			WAIT,
		);
		await expectEndState(db);

		const rangeRoot = (await db.getItem({ hashKey: "hot", sortKey: "a" })).meta.partitions[0].servedByActorName!;
		expect(rangeRoot).not.toBe(rootPartitionOf(db, { hashKey: "hot" }));
		await runInDurableObject(testPartitionStub(rangeRoot), (_instance: FokosDBPartitionDO, state: DurableObjectState) => {
			state.storage.sql.exec(`UPDATE item_stats SET item_count = item_count + 1`);
		});
		await expect(expectEndState(db, FAILURE_TIMEOUT_MS)).rejects.toThrow(`${rangeRoot}: the self-check found: item_stats: `);
	});
});
