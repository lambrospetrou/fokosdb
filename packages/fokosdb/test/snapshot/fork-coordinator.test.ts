/**
 * A hash split of a transaction coordinator by snapshot, on the fake snapshot API: production code runs the
 * source and the children.
 */
import { runInDurableObject } from "cloudflare:test";
import { env } from "cloudflare:workers";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { FokosDB } from "../../src/client/db.js";
import type { FokosDBRouteContext } from "../../src/protocol/fokosdb/policy.js";
import { KeyCodec } from "../../src/sharding/key-codec.js";
import { PartitionIdHelper, resolveHashChildPartitionContexts } from "../../src/sharding/partition-id.js";
import { refOf } from "../../src/sharding/route-context.js";
import { createTableConfig } from "../../src/shared/partition-context.js";
import { fokosErrorWith } from "../errors-matchers.js";
import { fokosOf } from "../fokos-of.js";
import { inspectAll, selfCheckViolations } from "../inspect.js";
import { testNamespaces } from "../namespaces.js";
import { captureConsoleError, repartitionStatus, requestRepartition } from "../partition-do/helpers.js";
import { FINISHED } from "../partition-do/partition-harness.js";
import { controlledPartition, coordinatorRouter, keysAcrossPartitions, txCalls, writeOutcome } from "../transactions/tx-helpers.js";
import type { SnapshotTransactionCoordinatorDO } from "./snapshot-coordinator-do.js";
import { configure, holdSnapshot, snapshotTestSettings } from "./snapshot-controls.js";

const WAIT = { timeout: 10_000, interval: 10 };
const LEDGER_TABLES = ["tc_state", "tc_items", "tc_participants", "tc_answer_chunks", "tc_results", "tc_result_chunks"] as const;
type TcState = "PREPARING" | "COMMITTING" | "CANCELLING" | "COMMITTED" | "CANCELLED";
const STATES: readonly TcState[] = ["COMMITTED", "CANCELLED", "PREPARING", "COMMITTING", "COMMITTED"];

beforeEach(() => {
	vi.spyOn(console, "log").mockImplementation(() => {});
});

afterEach(() => {
	snapshotTestSettings.clear();
});

/** Runs `fn` on the current instance. A restore restarts a child, and that breaks each older stub. */
async function on<T>(
	{ doName }: { doName: string },
	fn: (instance: SnapshotTransactionCoordinatorDO, state: DurableObjectState) => T | Promise<T>,
): Promise<T> {
	return await runInDurableObject(stubOf(doName), fn);
}

function stubOf(doName: string) {
	return env.SNAPSHOT_TRANSACTION_COORDINATOR_DO.getByName(doName);
}

/** A table with one root coordinator, which exists. */
async function makeTable() {
	const db = new FokosDB({
		table: { name: `fork-coordinator.${crypto.randomUUID()}`, rootTreesN: 100, hashSplitN: 2, coordinatorRootsN: 1 },
		namespaces: testNamespaces("CONTROLLED_PARTITION_DO", "SNAPSHOT_TRANSACTION_COORDINATOR_DO"),
		rangeSplitN: 2,
		hashSplitConditions: { maxSizeMb: 100 },
		rangeSplitConditions: { maxSizeMb: 500 },
	});
	const [root] = coordinatorRouter(db).allRoots();
	await repartitionStatus(stubOf(root.doName), root);
	return { db, root, children: resolveHashChildPartitionContexts(root) };
}

async function split(root: FokosDBRouteContext): Promise<void> {
	const { queued } = await requestRepartition(stubOf(root.doName), root, "hash_split", { kind: "partition", ref: refOf(root) }, "snapshot");
	expect(queued).toBe(true);
}

async function statusOf(ctx: FokosDBRouteContext) {
	return (await repartitionStatus(stubOf(ctx.doName), ctx))!;
}

async function awaitSplit(root: FokosDBRouteContext, states: readonly string[]): Promise<void> {
	await vi.waitFor(async () => expect(states).toContain((await statusOf(root)).split?.state), WAIT);
}

/**
 * Writes a transaction with rows in each table that its state can have. No job drives it before
 * `nextRecoveryAt`. A transaction in CANCELLING has no participant left, so one drive completes it.
 */
async function insertTransaction(
	db: FokosDB,
	root: FokosDBRouteContext,
	token: string,
	state: TcState,
	nextRecoveryAt = Date.now() + 3_600_000,
): Promise<void> {
	const { rootTreesN, hashSplitN } = db.options().table;
	const groups = JSON.stringify({ v: 1, g: [{ rootTreesN, hashSplitN }] });
	const open = state !== "COMMITTED" && state !== "CANCELLED";
	const cancelled = state === "CANCELLED" || state === "CANCELLING";
	await on(root, (instance, { storage: { sql } }) => {
		const id = [fokosOf(instance).routingHashForKey(KeyCodec.encode(token)), `tx-${token}`] as const;
		sql.exec(
			`INSERT INTO tc_state (routing_hash, transaction_id, idempotency_token, state, transaction_ts, created_at, completed_at, next_recovery_at, results_json, operations_hash, image_cap_bytes, participant_groups_json)
			 VALUES (?, ?, ?, ?, 1, ?, ?, ?, ?, '0', 0, ?)`,
			...id,
			token,
			state,
			Date.now(),
			open ? null : Date.now(),
			open ? nextRecoveryAt : null,
			cancelled ? '{"value":[]' : null,
			groups,
		);
		if (cancelled) {
			sql.exec(`INSERT INTO tc_result_chunks VALUES (?, ?, 1, '}')`, ...id);
			sql.exec(`INSERT INTO tc_results VALUES (?, ?, 0, 1, 1, NULL, 'image')`, ...id);
		}
		if (open && !cancelled) {
			const partition = PartitionIdHelper.hashId("unused", 0).opaque;
			const outcome = state === "PREPARING" ? "rejected" : "accepted";
			sql.exec(
				`INSERT INTO tc_items (routing_hash, transaction_id, hk, op_index, operation, data, participant_idx) VALUES (?, ?, ?, 0, 'put', 'v', 0)`,
				...id,
				KeyCodec.encode(token),
			);
			sql.exec(
				`INSERT INTO tc_participants (routing_hash, transaction_id, participant_idx, partition_id, prepare_outcome, answer_json) VALUES (?, ?, 0, ?, ?, '[')`,
				...id,
				partition,
				outcome,
			);
			sql.exec(`INSERT INTO tc_answer_chunks VALUES (?, ?, 0, 1, ']')`, ...id);
		}
	});
}

/** Each row of the ledger, as text. */
async function ledger(ctx: FokosDBRouteContext): Promise<string[]> {
	return await on(ctx, (_i, { storage }) =>
		LEDGER_TABLES.flatMap((table) =>
			[...storage.sql.exec(`SELECT * FROM ${table}`).raw()].map((row) =>
				JSON.stringify([table, ...row.map((v) => (v instanceof ArrayBuffer ? new Uint8Array(v).toHex() : v))]),
			),
		),
	);
}

/** The transactions in the ledger of a coordinator that another coordinator owns. */
async function foreignTransactions(ctx: FokosDBRouteContext) {
	const transactions = await inspectAll(stubOf(ctx.doName), "transactions");
	return await on(ctx, (instance) => {
		const owns = fokosOf(instance).ownerCheck();
		return transactions.filter(
			(tx) => !owns({ hashKey: KeyCodec.encode(tx.idempotencyToken), sortKey: KeyCodec.encodeOptional(undefined) }),
		);
	});
}

describe("a hash split of a transaction coordinator by snapshot", () => {
	it("moves each transaction to its owner, and deletes the copies of the others", async () => {
		const { db, root, children } = await makeTable();
		for (let i = 0; i < 30; i++) {
			await insertTransaction(db, root, `${crypto.randomUUID()}-${i}`, STATES[i % STATES.length]);
		}
		const before = await ledger(root);
		await split(root);
		await awaitSplit(root, FINISHED);
		const moved: string[] = [];
		for (const child of children) {
			await vi.waitFor(async () => expect(await statusOf(child)).toMatchObject({ import: null, trim: null }), WAIT);
			expect(await foreignTransactions(child)).toEqual([]);
			expect(await selfCheckViolations(stubOf(child.doName))).toEqual([]);
			const rows = await ledger(child);
			expect(rows.length).toBeGreaterThan(0);
			moved.push(...rows);
		}
		expect((await statusOf(root)).split).toMatchObject({ copy: "snapshot", children: [{ copyState: "ready" }, { copyState: "ready" }] });
		expect(moved.sort()).toEqual(before.sort());
		// The source also deletes its copies.
		await vi.waitFor(async () => expect(await ledger(root)).toEqual([]), WAIT);
	});

	it.each(["snapshot", "fallback"])("completes the commit of a transaction that was in COMMITTING (%s)", async (copy) => {
		captureConsoleError();
		const { db, root, children } = await makeTable();
		if (copy === "fallback") {
			configure(root, {
				snapshot: () => Promise.reject(new Error("This Durable Object's storage back-end does not implement snapshots.")),
			});
		}
		const keys = keysAcrossPartitions(db, 2, "fork-committing");
		const token = crypto.randomUUID();
		// One participant applies the decision, and the other one refuses each call.
		const refusing = controlledPartition(db, keys[1]);
		await refusing.testTxResponse("txCommit", { error: "refused" });
		writeOutcome(
			db.transactWriteItems({ items: keys.map((key) => ({ ...key, operation: "put" as const, data: "v" })), clientRequestToken: token }),
		).catch(() => {});
		const transactionsOf = async (ctx: FokosDBRouteContext) =>
			await inspectAll(stubOf(ctx.doName), "transactions", { idempotencyToken: token });
		await vi.waitFor(async () => {
			const [tx] = await transactionsOf(root);
			expect(tx?.state).toBe("COMMITTING");
			expect(new Set(tx.participants.map((p) => p.commit))).toEqual(new Set(["committed", null]));
		}, WAIT);

		await split(root);
		await awaitSplit(root, FINISHED);
		const copyState = copy === "snapshot" ? "ready" : "pages";
		expect((await statusOf(root)).split).toMatchObject({ children: [{ copyState }, { copyState }] });
		await refusing.testClearTxResponse("txCommit");
		const owner = (await Promise.all(children.map(async (ctx) => ({ ctx, found: await transactionsOf(ctx) })))).find(
			(c) => c.found.length,
		)!;
		await vi.waitFor(async () => {
			await on(owner.ctx, async (instance, { storage }) => {
				storage.sql.exec(`UPDATE tc_state SET next_recovery_at = 0 WHERE completed_at IS NULL`);
				await instance.alarm({ isRetry: false, retryCount: 0, scheduledTime: Date.now() });
			});
			expect((await transactionsOf(owner.ctx))[0].state).toBe("COMMITTED");
		}, WAIT);
		for (const key of keys) {
			expect((await db.getItem(key)).item?.data).toBe("v");
		}
		expect(await txCalls(db, keys, "txCancel")).toEqual([]);
	});

	it("has no open transaction of another coordinator while the trim still runs", async () => {
		captureConsoleError();
		const { db, root, children } = await makeTable();
		for (let i = 0; i < 30; i++) {
			await insertTransaction(db, root, `${crypto.randomUUID()}-${i}`, STATES[i % STATES.length]);
		}
		// The snapshot also has the trigger, so each step of the trim fails.
		await on(root, (_i, { storage }) => {
			storage.sql.exec(
				`CREATE TRIGGER hold BEFORE DELETE ON tc_state WHEN OLD.completed_at IS NOT NULL BEGIN SELECT RAISE(ABORT, 'held'); END`,
			);
		});
		await split(root);
		await awaitSplit(root, FINISHED);
		for (const child of children) {
			expect((await statusOf(child)).trim).not.toBeNull();
			const foreign = await foreignTransactions(child);
			expect(foreign.length).toBeGreaterThan(0);
			expect(foreign.filter((tx) => tx.completedAt === null)).toEqual([]);
		}
	});

	it("makes no decision and drives no transaction in the write pause, and the child continues each one", async () => {
		const errors = captureConsoleError();
		const { db, root, children } = await makeTable();
		const keys = keysAcrossPartitions(db, 2, "fork-coordinator");
		const items = keys.map((key) => ({ ...key, operation: "put" as const, data: "v" }));
		const token = crypto.randomUUID();
		// The lock of one participant is written, and its answer waits: the coordinator is in PREPARING.
		const held = controlledPartition(db, keys[0]);
		await held.testHoldPrepare();
		const write = writeOutcome(db.transactWriteItems({ items, clientRequestToken: token }));
		// The caller gets a failure of the write from the `await` below.
		write.catch(() => {});
		await vi.waitFor(async () => expect(await held.testPrepareParked()).toBe(true), WAIT);

		const release = holdSnapshot(root);
		await split(root);
		await awaitSplit(root, ["copying"]);
		const stale = `${token}-stale`;
		await insertTransaction(db, root, stale, "CANCELLING", 0);
		const statesOf = async (ctx: FokosDBRouteContext) =>
			Object.fromEntries((await inspectAll(stubOf(ctx.doName), "transactions")).map((tx) => [tx.idempotencyToken, tx.state]));

		// The answer of the participant arrives in the pause.
		await held.testReleasePrepare();
		await vi.waitFor(async () => {
			const [tx] = await inspectAll(stubOf(root.doName), "transactions", { idempotencyToken: token });
			expect(tx.participants.map((p) => p.prepare)).toEqual(["accepted", "accepted"]);
		}, WAIT);
		await on(root, async (instance) => {
			await instance.alarm({ isRetry: false, retryCount: 0, scheduledTime: Date.now() });
			const paused = fokosErrorWith("partition_migrating", { writesPaused: true });
			const request = {
				clientRequestToken: `${token}-new`,
				table: createTableConfig(db.options()),
				items: [],
				executionMode: "standard" as const,
			};
			await expect(instance.initiateWrite(fokosOf(instance).routeContext(), request)).rejects.toThrow(paused);
			await expect(
				instance.recoverTransaction(fokosOf(instance).routeContext(), { transactionId: `tx-${stale}`, idempotencyToken: stale }),
			).rejects.toThrow(paused);
		});
		expect(await statesOf(root)).toEqual({ [token]: "PREPARING", [stale]: "CANCELLING" });
		expect(await txCalls(db, keys, "txCommit")).toEqual([]);
		// The recovery job writes this time when it claims a transaction.
		const [recovery] = await on(root, (_i, { storage }) => [
			...storage.sql.exec(`SELECT next_recovery_at FROM tc_state WHERE idempotency_token = ?`, stale),
		]);
		expect(recovery).toEqual({ next_recovery_at: 0 });

		release();
		const result = await write;
		expect(result).toMatchObject({ outcome: "committed" });
		expect((await txCalls(db, keys, "txCommit")).map((commit) => commit.transactionId)).toEqual([
			result.transactionId,
			result.transactionId,
		]);
		await vi.waitFor(async () => {
			const all = Object.assign({}, ...(await Promise.all(children.map(statesOf))));
			expect(all).toEqual({ [token]: "COMMITTED", [stale]: "CANCELLED" });
		}, WAIT);
		expect(errors.withMessage("fokos/tc: background commit failed")).toEqual([]);
	});
});
