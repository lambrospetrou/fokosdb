// The check of the end state, which the suites that write transactions run after their commands. Each rule of
// the check must be able to fail.
import { runInDurableObject } from "cloudflare:test";
import { describe, expect, it, vi } from "vitest";
import type { FokosDBPartitionDO } from "../../src/server/do-partition.js";
import { testControlledPartitionStub, testPartitionStub } from "../stub-helpers.js";
import { expectEndState, makeTestDB, placedPoolKeys, rootPartitionOf, useShortRecoveryTimes } from "./harness.js";

// A check that must fail waits for all of this time.
const FAILURE_TIMEOUT_MS = 500;
// More than the time of one check that must pass.
const TEST_TIMEOUT_MS = 90_000;
const WAIT = { timeout: 30_000, interval: 50 };

describe("the end state of the protocol", () => {
	it.each([
		{ lost: "answer", left: /\n\S+: transaction \S+ is CANCELLING$/ },
		{ lost: "request", left: /\n\S+: transaction \S+ has a lock on \S+\n\S+: transaction \S+ is CANCELLING$/ },
	])(
		"finds a transaction whose cancel loses its $lost, and waits until a cancel is complete",
		{ timeout: TEST_TIMEOUT_MS },
		async ({ lost, left }) => {
			const db = makeTestDB({ controlled: true });
			await useShortRecoveryTimes(db);
			const [x, , y] = placedPoolKeys(db, "k");
			const partition = testControlledPartitionStub(rootPartitionOf(db, x));
			await partition.testTxResponse("txCancel", { error: "the test loses this call", afterWork: lost === "answer" });
			const write = db.transactWriteItems({
				items: [
					{ ...x, operation: "put", data: "never" },
					{ ...y, operation: "check", condition: { op: "exists", args: [{ ref: "hashKey" }] } },
				],
			});
			await expect(write).rejects.toMatchObject({ code: "transaction_cancelled" });

			await expect(expectEndState(db, FAILURE_TIMEOUT_MS)).rejects.toThrow(left);
			await partition.testClearTxResponse("txCancel");
			await expectEndState(db);
		},
	);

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
		await expect(expectEndState(db, FAILURE_TIMEOUT_MS)).rejects.toThrow(`${rangeRoot}: item_stats: `);
	});
});
