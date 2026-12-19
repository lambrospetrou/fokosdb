import { describe, expect, it } from "vitest";
import { KeyCodec } from "../../src/sharding/key-codec.js";
import { FokosError, TRANSACTION_PENDING_CODES } from "../../src/shared/errors.js";
import { fokosErrorWith } from "../errors-matchers.js";
import { inspect, inspectAll, selfCheckViolations } from "../inspect.js";
import { testCoordinatorStubByName } from "../stub-helpers.js";
import {
	acceptAnyClockSkew,
	controlledCoordinator,
	controlledPartition,
	keysAcrossPartitions,
	makeDB,
	owningPartition,
	writeOutcome,
	type Key,
} from "./tx-helpers.js";

/** The read of one key of a partition through `fokosInspect`. */
async function inspectedItem(db: ReturnType<typeof makeDB>, key: Key) {
	const items = await inspectAll(owningPartition(db, key).stub, "items", { hashKey: KeyCodec.encode(key.hashKey) });
	return items.find((item) => KeyCodec.decode(item.sortKey) === key.sortKey);
}

describe("FokosDBTransactionCoordinatorDO — fokosInspect", () => {
	it("answers on a coordinator with no identity, and does not create one", async () => {
		const stub = testCoordinatorStubByName(`inspect-cold.${crypto.randomUUID()}`);
		const res = await inspect(stub, { what: ["transactions", "repartition", "jobs", "selfCheck"], idempotencyToken: "t" });
		expect(res).toMatchObject({
			transactions: [],
			repartition: { initialized: false },
			jobs: { alarmAt: null },
			selfCheck: { violations: [] },
		});
		expect((await inspect(stub, { what: ["repartition"] })).repartition?.initialized).toBe(false);
	});

	it("shows a committed transaction by its token and by its ID, and the partitions hold its items and no lock", async () => {
		const db = makeDB({ controlled: true });
		const keys = keysAcrossPartitions(db, 2, "inspect-commit");
		await acceptAnyClockSkew(db, keys);
		const token = `inspect-commit-${crypto.randomUUID()}`;
		const result = await writeOutcome(
			db.transactWriteItems({
				items: keys.map((key) => ({ ...key, operation: "put" as const, data: "value" })),
				clientRequestToken: token,
			}),
		);
		expect(result).toMatchObject({ outcome: "committed" });

		const coordinator = controlledCoordinator(db);
		const [tx] = await inspectAll(coordinator, "transactions", { idempotencyToken: token });
		expect(tx).toMatchObject({ idempotencyToken: token, state: "COMMITTED", nextRecoveryAt: null, participants: [] });
		expect(tx.completedAt).not.toBeNull();
		expect(await inspectAll(coordinator, "transactions", { transactionId: tx.transactionId })).toEqual([tx]);
		expect(await inspectAll(coordinator, "transactions", { idempotencyToken: "another-token" })).toEqual([]);
		await expect(inspect(coordinator, { what: ["transactions"], idempotencyToken: "" })).rejects.toThrow(
			fokosErrorWith("inspect_request_invalid"),
		);
		expect(await selfCheckViolations(coordinator)).toEqual([]);

		for (const key of keys) {
			expect(await inspectedItem(db, key)).toBeDefined();
			const { stub } = owningPartition(db, key);
			expect(await inspectAll(stub, "locks")).toEqual([]);
			expect(await selfCheckViolations(stub)).toEqual([]);
		}
	});

	it("pages the transactions of a coordinator", async () => {
		const db = makeDB({ controlled: true });
		const keys = keysAcrossPartitions(db, 2, "inspect-pages");
		await acceptAnyClockSkew(db, keys);
		const tokens = new Set<string>();
		for (let i = 0; i < 3; i++) {
			const token = `inspect-pages-${i}-${crypto.randomUUID()}`;
			tokens.add(token);
			await writeOutcome(
				db.transactWriteItems({
					items: keys.map((key) => ({ ...key, operation: "put" as const, data: `v${i}` })),
					clientRequestToken: token,
				}),
			);
		}
		const coordinator = controlledCoordinator(db);
		const first = await inspect(coordinator, { what: ["transactions"], limit: 1 });
		expect(first.transactions).toHaveLength(1);
		expect(first.cursor).toBeDefined();
		const all = await inspectAll(coordinator, "transactions", { limit: 1 });
		expect(new Set(all.map((tx) => tx.idempotencyToken))).toEqual(tokens);
	});

	it("shows a cancelled transaction, which keeps no participant rows", async () => {
		const db = makeDB({ controlled: true });
		const [checkKey, putKey] = keysAcrossPartitions(db, 2, "inspect-cancel");
		await acceptAnyClockSkew(db, [checkKey, putKey]);
		const token = `inspect-cancel-${crypto.randomUUID()}`;
		const result = await writeOutcome(
			db.transactWriteItems({
				items: [
					{ ...putKey, operation: "put" as const, data: "never" },
					{ ...checkKey, operation: "check" as const, condition: { op: "false" } as const },
				],
				clientRequestToken: token,
			}),
		);
		expect(result).toMatchObject({ outcome: "cancelled" });
		const coordinator = controlledCoordinator(db);
		expect(await inspectAll(coordinator, "transactions", { idempotencyToken: token })).toMatchObject([
			{ state: "CANCELLED", participants: [], nextRecoveryAt: null },
		]);
		expect(await selfCheckViolations(coordinator)).toEqual([]);
		expect(await inspectedItem(db, putKey)).toBeUndefined();
		expect(await inspectAll(owningPartition(db, putKey).stub, "locks")).toEqual([]);
	});

	it("shows a COMMITTING transaction with its participants, and the lock that names its coordinator", async () => {
		const db = makeDB({ controlled: true });
		const keys = keysAcrossPartitions(db, 2, "inspect-committing");
		await acceptAnyClockSkew(db, keys);
		const coordinator = controlledCoordinator(db);
		await coordinator.testConfig({ fanoutRequestBudgetMs: 250 });
		await controlledPartition(db, keys[1]).testTxResponse("txCommit", { error: "simulated participant outage" });
		const token = `inspect-committing-${crypto.randomUUID()}`;
		const err = await writeOutcome(
			db.transactWriteItems({
				items: keys.map((key) => ({ ...key, operation: "put" as const, data: "value" })),
				clientRequestToken: token,
			}),
		).then(
			() => null,
			(e: unknown) => e,
		);
		expect(FokosError.isCode(err, TRANSACTION_PENDING_CODES.transaction_commit_pending)).toBe(true);

		const [tx] = await inspectAll(coordinator, "transactions", { idempotencyToken: token });
		expect(tx).toMatchObject({ state: "COMMITTING", completedAt: null });
		expect(tx.nextRecoveryAt).not.toBeNull();
		expect(tx.participants).toHaveLength(2);
		for (const participant of tx.participants) {
			expect(participant).toMatchObject({ prepare: "accepted", cancel: null });
		}
		const unreachable = owningPartition(db, keys[1]);
		expect(tx.participants.map((p) => p.doName)).toContain(unreachable.pCtx.doName);
		expect(tx.participants.find((p) => p.doName === unreachable.pCtx.doName)?.commit).toBeNull();
		expect(await selfCheckViolations(coordinator)).toEqual([]);

		const { jobs } = await inspect(coordinator, { what: ["jobs"] });
		expect(jobs!.entries.find((job) => job.name === "tx_recovery")).toMatchObject({ canRun: true });
		expect(jobs!.entries.find((job) => job.name === "tx_recovery")?.dueAt).not.toBeNull();

		const locks = await inspectAll(unreachable.stub, "locks", { transactionId: tx.transactionId });
		expect(locks).toHaveLength(1);
		expect(locks[0].transaction).toMatchObject({ idempotencyToken: token, guardedAt: null });
		expect(locks[0].transaction?.coordinator).toBe((await inspect(coordinator, { what: ["repartition"] })).repartition?.ref?.doName);
		expect(await selfCheckViolations(unreachable.stub)).toEqual([]);
	});

	it("refuses a section or a filter of the partition, and a token that is not valid, also with no identity", async () => {
		const stub = testCoordinatorStubByName(`inspect-refuse.${crypto.randomUUID()}`);
		for (const req of [
			{ what: ["items" as const] },
			{ what: ["transactions" as const], hashKey: KeyCodec.encode("k") },
			{ what: ["transactions" as const], idempotencyToken: "" },
		]) {
			await expect(inspect(stub, req)).rejects.toThrow(fokosErrorWith("inspect_request_invalid"));
		}
	});
});
