import { env } from "cloudflare:workers";
import { runDurableObjectAlarm, runInDurableObject } from "cloudflare:test";
import { afterEach, describe, expect, it, vi } from "vitest";
import { KeyCodec } from "../../src/sharding/key-codec.js";
import type { FokosDBPartitionDO } from "../../src/server/do-partition.js";
import type { ControlledPartitionDO } from "../controlled-partition-do.js";
import type { FokosDBTransactionCoordinatorDO } from "../../src/server/do-transaction-coordinator.js";
import * as doStubs from "../../src/shared/do-stubs.js";
import { testCoordinatorContext, testCoordinatorRef, testCoordinatorStubByName, testPartitionStub } from "../stub-helpers.js";
import { coordinatorShardGroup } from "../../src/shared/partition-context.js";
import type { FokosDBRouteContext } from "../../src/protocol/fokosdb/policy.js";
import { PartitionIdHelper } from "../../src/sharding/partition-id.js";
import { refOf } from "../../src/sharding/route-context.js";
import { DEFAULT_STALE_TRANSACTION_MS, IDEMPOTENCY_WINDOW_MS } from "../../src/shared/transaction-limits.js";
import { PartitionStore } from "../../src/shared/partition/partition-store.js";
import { conditionTree } from "../../src/shared/expression/test-fixtures.js";
import { FOKOS_KV_KEYS, FokosShardingStore } from "../../src/sharding/sharding-store.js";
import type { FokosImportRecord } from "../../src/sharding/repartition-types.js";
import { captureConsoleError, insertLock, kb, makeStub, repartitionStatus } from "./helpers.js";
import { partitionRoutingHashOf } from "../routing-hash.js";
import { callFokosRpc } from "../../src/sharding/client.js";
import { fokosOf } from "../fokos-of.js";
import { FOKOS_PROTOCOL_LEVEL } from "../../src/protocol/sharding/level.js";

const LOCK_AGE_GUARD_LOG = "fokos/partition: lock-age guard: over-age lock with not_found";

describe("FokosDBPartitionDO — stale transaction recovery", () => {
	afterEach(() => {
		vi.restoreAllMocks();
	});

	/** Releases every remaining row of one transaction, to leave the partition without an alarm. */
	function releasePendingLock(store: PartitionStore, transactionId: string): void {
		store.deletePendingTxKeys(
			transactionId,
			store.listPendingTxKeys(transactionId).map((row) => ({ routingHash: row.routingHash, hashKey: row.hk, sortKey: row.sk })),
		);
	}

	/**
	 * Substitutes the coordinator stub with a fake that answers `not_found`.
	 *
	 * The substitution is at the `txCoordinatorStubForParticipant` helper, not at the class prototype: the
	 * helper returns an RPC stub whose target runs outside this isolate, so a prototype spy records
	 * nothing. The partial fake is why the cast is here.
	 */
	function mockCoordinatorRecovery() {
		const recoverTransaction = vi.fn(async () => ({ state: "not_found" as const }));
		vi.spyOn(doStubs, "txCoordinatorStubForParticipant").mockReturnValue({
			recoverTransactionForParticipant: recoverTransaction,
		} as unknown as DurableObjectStub<FokosDBTransactionCoordinatorDO>);
		return recoverTransaction;
	}

	it("commits the lock rows of an item with more than one operation, in opIndex order, when the coordinator answers COMMITTED", async () => {
		const { ctx, stub, rpc } = makeStub();
		const recoverTransaction = vi.fn(async () => ({ state: "COMMITTED" as const }));
		vi.spyOn(doStubs, "txCoordinatorStubForParticipant").mockReturnValue({
			recoverTransactionForParticipant: recoverTransaction,
		} as unknown as DurableObjectStub<FokosDBTransactionCoordinatorDO>);
		await rpc.apiPutItem(ctx, { hashKey: kb("b"), sortKey: kb("sk"), data: "b", kind: "text" });

		const transactionId = crypto.randomUUID();
		const transactionTimestamp = (Date.now() + 1) * 1000;
		const items = [
			{ hashKey: kb("a"), sortKey: kb("sk"), operation: "put" as const, data: "a1", kind: "text" as const },
			{ hashKey: kb("b"), sortKey: kb("sk"), operation: "delete" as const },
			{ hashKey: kb("a"), sortKey: kb("sk"), operation: "put" as const, data: "a2", kind: "text" as const },
			{ hashKey: kb("b"), sortKey: kb("sk"), operation: "put" as const, data: "b2", kind: "text" as const },
		].map((item, opIndex) => ({ ...item, opIndex }));
		const coordinator = testCoordinatorContext();
		expect(
			await rpc.txPrepare(ctx, {
				transactionId,
				transactionTimestamp,
				coordinator: { v: 1, doName: coordinator.doName, idempotencyToken: `token-${transactionId}` },
				items,
			}),
		).toMatchObject({ outcome: "accepted" });

		await runInDurableObject(stub, async (instance: FokosDBPartitionDO, state: DurableObjectState) => {
			state.storage.sql.exec(`UPDATE pending_tx_info SET next_recovery_at = 0 WHERE transaction_id = ?`, transactionId);
			await instance.alarm({ isRetry: false, retryCount: 0, scheduledTime: Date.now() });
			expect(recoverTransaction).toHaveBeenCalledTimes(1);
			expect(new PartitionStore(state.storage).listPendingTxKeys(transactionId)).toHaveLength(0);
		});
		expect(await rpc.apiGetItem(ctx, { hashKey: kb("a"), sortKey: kb("sk") })).toMatchObject({
			found: true,
			item: { data: "a2", version: 2 },
		});
		// b had v = 1: the delete raised max_deleted_v to its delete revision 2, so the new row starts at v = 3.
		expect(await rpc.apiGetItem(ctx, { hashKey: kb("b"), sortKey: kb("sk") })).toMatchObject({
			found: true,
			item: { data: "b2", version: 3 },
		});
	});

	// A source that has cut over is a router. Its targets own the keys and hold the true locks.
	it.each(["cutover", "completed"] as const)("skips stale recovery on a source in %s", async (state_) => {
		const { ctx, stub } = makeStub({ hashSplitN: 2 });
		await repartitionStatus(stub, ctx);
		const recoverTransaction = mockCoordinatorRecovery();
		const transactionId = crypto.randomUUID();
		const coordinator = testCoordinatorContext();
		const childPartitionContexts: FokosDBRouteContext[] = PartitionIdHelper.calculateHashChildPartitionIds(ctx).map((child) => ({
			...ctx,
			doName: child.doName,
			partitionId: child.partitionIdOpaque,
		}));

		await runInDurableObject(stub, async (instance: FokosDBPartitionDO, state: DurableObjectState) => {
			const sharding = new FokosShardingStore(state.storage);
			const now = Date.now();
			sharding.insertRepartition({
				id: "r1",
				seq: 1,
				kind: "hash_split",
				state: state_,
				routingHash: null,
				queuedAt: now,
				nextAttemptAt: now,
			});
			childPartitionContexts.forEach((child, index) => {
				sharding.insertRepartitionTarget({
					repartitionId: "r1",
					kind: "hash_split",
					partitionId: child.partitionId,
					targetIndex: index,
					slice: { kind: "hash_child", childIndex: index },
					initialization: "initialized",
					startNotified: true,
					acknowledged: state_ === "completed",
					nextAttemptAt: now,
				});
			});
			const store = insertLock(state, transactionId, { coordinatorDoName: coordinator.doName });

			await instance.alarm({ isRetry: false, retryCount: 0, scheduledTime: Date.now() });

			expect(recoverTransaction).not.toHaveBeenCalled();
			// In `completed`, the source cleanup of the same alarm deletes the lock copy.
			expect(store.listPendingTxKeys(transactionId).length).toBe(state_ === "cutover" ? 1 : 0);
			expect(await state.storage.getAlarm()).toBeNull();
		});
	});

	// An incomplete target holds only some of the rows and only some of the inherited locks.
	it.each(["awaiting_data", "importing"] as const)("skips stale recovery on a target in %s", async (importState) => {
		const { ctx: parentCtx } = makeStub({ hashSplitN: 2 });
		const child = PartitionIdHelper.calculateHashChildPartitionIds(parentCtx)[0];
		const childId = env.PARTITION_DO.idFromName(child.doName);
		const childCtx: FokosDBRouteContext = {
			...parentCtx,
			doName: child.doName,
			partitionId: child.partitionIdOpaque,
		};
		const childStub = testPartitionStub(childId);
		await callFokosRpc(childStub, "init", {
			protocol: FOKOS_PROTOCOL_LEVEL,
			repartitionId: "r1",
			source: refOf(parentCtx),
			target: childCtx,
			slice: { kind: "hash_child", childIndex: 0, depth: 1 },
		});
		const recoverTransaction = mockCoordinatorRecovery();
		const transactionId = crypto.randomUUID();
		const coordinator = testCoordinatorContext();

		await runInDurableObject(childStub, async (instance: FokosDBPartitionDO, state: DurableObjectState) => {
			const record = state.storage.kv.get<FokosImportRecord>(FOKOS_KV_KEYS.IMPORT)!;
			state.storage.kv.put<FokosImportRecord>(FOKOS_KV_KEYS.IMPORT, { ...record, state: importState });
			// This test cannot reach the source, so the import step fails and logs. The case is about
			// recovery staying away, and not about how far the import gets.
			const store = insertLock(state, transactionId, { coordinatorDoName: coordinator.doName });

			await instance.alarm({ isRetry: false, retryCount: 0, scheduledTime: Date.now() });

			expect(recoverTransaction).not.toHaveBeenCalled();
			expect(store.listPendingTxKeys(transactionId).length).toBe(1);
			state.storage.kv.put<FokosImportRecord>(FOKOS_KV_KEYS.IMPORT, { ...record, state: "active" });
			releasePendingLock(store, transactionId);
			await state.storage.deleteAlarm();
		});
	});

	it("recovers a stale lock when the alarm handler starts before the scheduled time", async () => {
		const { ctx, stub } = makeStub();
		await repartitionStatus(stub, ctx);
		const recoverTransaction = mockCoordinatorRecovery();
		const transactionId = crypto.randomUUID();

		await runInDurableObject(stub, async (instance: FokosDBPartitionDO, state: DurableObjectState) => {
			const store = insertLock(state, transactionId, { createdAt: Date.now() });
			// The lock goes stale at the scheduled time of the alarm, and the handler starts before it.
			const scheduledTime = Date.now() + 300;
			state.storage.sql.exec(`UPDATE pending_tx_info SET next_recovery_at = ? WHERE transaction_id = ?`, scheduledTime, transactionId);
			await instance.alarm({ isRetry: false, retryCount: 0, scheduledTime });
			expect(recoverTransaction).toHaveBeenCalledTimes(1);
			expect(store.listPendingTxKeys(transactionId)).toHaveLength(0);
		});
	});

	it("releases a not_found lock at the exact idempotency-window boundary", async () => {
		const now = Date.now();
		const { ctx, stub } = makeStub({ ns: "CONTROLLED_PARTITION_DO" });
		await repartitionStatus(stub, ctx);
		mockCoordinatorRecovery();
		const consoleError = captureConsoleError();
		const transactionId = crypto.randomUUID();

		await runInDurableObject(stub, async (instance: FokosDBPartitionDO, state: DurableObjectState) => {
			vi.spyOn(instance as ControlledPartitionDO, "testNow").mockReturnValue(now);
			const store = insertLock(state, transactionId, { createdAt: now - IDEMPOTENCY_WINDOW_MS });
			await instance.alarm({ isRetry: false, retryCount: 0, scheduledTime: now });
			expect(store.listPendingTxKeys(transactionId).length).toBe(0);
		});
		expect(consoleError.withMessage(LOCK_AGE_GUARD_LOG).filter((log) => log.transactionId === transactionId)).toHaveLength(0);
	});

	it("quarantines an over-age owned lock and logs the transition once", async () => {
		const now = Date.now();
		const { ctx, stub } = makeStub({ ns: "CONTROLLED_PARTITION_DO" });
		await repartitionStatus(stub, ctx);
		const recoverTransaction = mockCoordinatorRecovery();
		const consoleError = captureConsoleError();
		const transactionId = crypto.randomUUID();
		const coordinator = testCoordinatorContext();
		const hashKey = `guard-${transactionId}`;

		await runInDurableObject(stub, async (instance: FokosDBPartitionDO, state: DurableObjectState) => {
			vi.spyOn(instance as ControlledPartitionDO, "testNow").mockReturnValue(now);
			const store = insertLock(state, transactionId, {
				coordinatorDoName: coordinator.doName,
				createdAt: now - IDEMPOTENCY_WINDOW_MS - 1,
				hashKey,
			});
			await instance.alarm({ isRetry: false, retryCount: 0, scheduledTime: now });
			await instance.alarm({ isRetry: false, retryCount: 0, scheduledTime: now });
			expect(store.listPendingTxKeys(transactionId).length).toBe(1);
			expect(store.listPendingTxItems(transactionId)[0].guarded_at).toBe(now);
			expect(await state.storage.getAlarm()).toBeNull();
		});

		expect(recoverTransaction).toHaveBeenCalledTimes(1);
		const guardLogs = consoleError.withMessage(LOCK_AGE_GUARD_LOG).filter((log) => log.transactionId === transactionId);
		expect(guardLogs).toHaveLength(1);
		expect(guardLogs[0]).toMatchObject({
			transactionId,
			coordinatorDoName: coordinator.doName,
			idempotencyToken: `token-${transactionId}`,
			keys: [KeyCodec.pairForLog(kb(hashKey), kb("sk"))],
			lockCreatedAt: now - IDEMPOTENCY_WINDOW_MS - 1,
			lockAgeMs: IDEMPOTENCY_WINDOW_MS + 1,
			windowMs: IDEMPOTENCY_WINDOW_MS,
			doName: ctx.doName,
			partitionId: ctx.partitionId,
		});
	});

	it("schedules the stale-transaction job no later than the next_recovery_at that the prepare stores, also when the clock moves", async () => {
		const { ctx, stub } = makeStub({ ns: "CONTROLLED_PARTITION_DO" });
		await repartitionStatus(stub, ctx);
		const transactionId = crypto.randomUUID();

		await runInDurableObject(stub, async (instance: FokosDBPartitionDO, state: DurableObjectState) => {
			state.storage.kv.delete(FOKOS_KV_KEYS.JOBS);
			let now = Date.now();
			const transactionTimestamp = now * 1000;
			vi.spyOn(instance as ControlledPartitionDO, "testNow").mockImplementation(() => now++);

			expect(
				await instance.txPrepare(ctx, {
					transactionId,
					transactionTimestamp,
					coordinator: testCoordinatorRef(`token-${transactionId}`),
					items: [{ hashKey: kb("moving-clock"), sortKey: kb("sk"), opIndex: 0, operation: "put", data: "v", kind: "text" }],
				}),
			).toMatchObject({ value: { outcome: "accepted" } });

			const [lock] = new PartitionStore(state.storage).listPendingTxItems(transactionId);
			const nextRunAt = new FokosShardingStore(state.storage).getJobs().stale_tx_recovery?.nextRunAt;
			expect(nextRunAt).toBeDefined();
			expect(nextRunAt).toBeLessThanOrEqual(lock.next_recovery_at);

			releasePendingLock(new PartitionStore(state.storage), transactionId);
			await state.storage.deleteAlarm();
		});
	});

	// The answer of the first prepare gets lost, the second prepare commits, and the first prepare then
	// arrives. A check compares its timestamp only with last_write_ts, which its commit does not raise,
	// so the late prepare locks the key again. When the coordinator has swept the transaction, the
	// stale job must release that lock, and not quarantine it.
	it("releases, and does not quarantine, the lock that a late prepare of a committed check writes again", async () => {
		const { ctx, stub, rpc } = makeStub({ ns: "CONTROLLED_PARTITION_DO" });
		const recoverTransaction = mockCoordinatorRecovery();
		const consoleError = captureConsoleError();
		const key = { hashKey: kb("late-check"), sortKey: kb("sk") };
		await rpc.apiPutItem(ctx, { ...key, data: "v", kind: "text" });

		const transactionId = crypto.randomUUID();
		const transactionTimestamp = (Date.now() + 1) * 1000;
		const prepare = {
			transactionId,
			transactionTimestamp,
			coordinator: testCoordinatorRef(`token-${transactionId}`),
			items: [{ ...key, opIndex: 0, operation: "check" as const, condition: conditionTree({ op: "exists", args: [{ ref: "hashKey" }] }) }],
		};
		expect(await rpc.txPrepare(ctx, prepare)).toMatchObject({ outcome: "accepted" });
		expect(await rpc.txCommit(ctx, { transactionId, transactionTimestamp, items: [key] })).toMatchObject({ outcome: "committed" });
		expect(await rpc.txPrepare(ctx, prepare)).toMatchObject({ outcome: "accepted" });

		await runInDurableObject(stub, async (instance: FokosDBPartitionDO, state: DurableObjectState) => {
			const store = new PartitionStore(state.storage);
			const P = partitionRoutingHashOf(state);
			const [lock] = store.listPendingTxItems(transactionId);
			expect(lock).toBeDefined();
			// The coordinator answers not_found, as after its sweep, and the lock is older than the window.
			const now = lock.created_at + IDEMPOTENCY_WINDOW_MS + 1;
			vi.spyOn(instance as ControlledPartitionDO, "testNow").mockReturnValue(now);
			state.storage.sql.exec(`UPDATE pending_tx_info SET next_recovery_at = 0 WHERE transaction_id = ?`, transactionId);
			// The scheduled time is on the real clock. The mocked clock is ahead of it, and a scheduled
			// time ahead of the real clock makes the alarm handler wait for it.
			await instance.alarm({ isRetry: false, retryCount: 0, scheduledTime: Date.now() });
			expect(store.listPendingTxKeys(transactionId)).toHaveLength(0);
			expect(store.getItemStamp(P(key.hashKey), key.hashKey, key.sortKey).row?.last_read_ts).toBe(transactionTimestamp);
		});
		expect(recoverTransaction).toHaveBeenCalledTimes(1);
		expect(consoleError.withMessage(LOCK_AGE_GUARD_LOG).filter((log) => log.transactionId === transactionId)).toHaveLength(0);
	});

	it("releases an over-age not_found check lock of an absent item when max_delete_tx_order_ts already covers it", async () => {
		const now = Date.now();
		const { ctx, stub } = makeStub({ ns: "CONTROLLED_PARTITION_DO" });
		await repartitionStatus(stub, ctx);
		mockCoordinatorRecovery();
		const transactionId = crypto.randomUUID();

		await runInDurableObject(stub, async (instance: FokosDBPartitionDO, state: DurableObjectState) => {
			vi.spyOn(instance as ControlledPartitionDO, "testNow").mockReturnValue(now);
			const store = insertLock(state, transactionId, {
				createdAt: now - IDEMPOTENCY_WINDOW_MS - 1,
				operation: "check",
				transactionTimestamp: 5,
			});
			store.bumpMaxDeleteTxOrderTs(5);
			await instance.alarm({ isRetry: false, retryCount: 0, scheduledTime: now });
			expect(store.listPendingTxKeys(transactionId)).toHaveLength(0);
		});
	});

	// A check below its stamp did not apply here, and a put holds a decision that only the coordinator
	// knows. Neither lock can be released without a decision.
	it.each([
		["a check whose stamp is below the transaction timestamp", false],
		["a check and a put", true],
	])("quarantines an over-age not_found lock of %s", async (_name, withPut) => {
		const now = Date.now();
		const { ctx, stub } = makeStub({ ns: "CONTROLLED_PARTITION_DO" });
		await repartitionStatus(stub, ctx);
		mockCoordinatorRecovery();
		const transactionId = crypto.randomUUID();
		const createdAt = now - IDEMPOTENCY_WINDOW_MS - 1;

		await runInDurableObject(stub, async (instance: FokosDBPartitionDO, state: DurableObjectState) => {
			vi.spyOn(instance as ControlledPartitionDO, "testNow").mockReturnValue(now);
			const store = new PartitionStore(state.storage);
			const P = partitionRoutingHashOf(state);
			// The checked item has a stamp of 10. With a put in the request, the check alone is covered.
			store.upsertItem({
				routingHash: P(kb(`checked-${transactionId}`)),
				hk: kb(`checked-${transactionId}`),
				sk: kb("sk"),
				data: "v",
				kind: "text",
				ttlAt: null,
				txOrderTs: 10,
			});
			const transactionTimestamp = withPut ? 10 : 11;
			insertLock(state, transactionId, {
				createdAt,
				hashKey: `checked-${transactionId}`,
				operation: "check",
				transactionTimestamp,
			});
			if (withPut) {
				insertLock(state, transactionId, { createdAt, transactionTimestamp });
			}
			await instance.alarm({ isRetry: false, retryCount: 0, scheduledTime: now });
			expect(store.listPendingTxKeys(transactionId)).toHaveLength(withPut ? 2 : 1);
			expect(store.listPendingTxItems(transactionId)[0].guarded_at).toBe(now);
		});
	});

	it("does not quarantine or release a lock when the coordinator RPC fails", async () => {
		const now = Date.now();
		const { ctx, stub } = makeStub({ ns: "CONTROLLED_PARTITION_DO" });
		await repartitionStatus(stub, ctx);
		const recoverTransaction = vi.fn(async () => {
			throw new Error("coordinator unavailable");
		});
		vi.spyOn(doStubs, "txCoordinatorStubForParticipant").mockReturnValue({
			recoverTransactionForParticipant: recoverTransaction,
		} as unknown as DurableObjectStub<FokosDBTransactionCoordinatorDO>);
		const consoleError = captureConsoleError();
		const transactionId = crypto.randomUUID();

		await runInDurableObject(stub, async (instance: FokosDBPartitionDO, state: DurableObjectState) => {
			vi.spyOn(instance as ControlledPartitionDO, "testNow").mockReturnValue(now);
			const store = insertLock(state, transactionId, { createdAt: now - IDEMPOTENCY_WINDOW_MS - 1 });
			await instance.alarm({ isRetry: false, retryCount: 0, scheduledTime: now });
			expect(store.listPendingTxKeys(transactionId).length).toBe(1);
			expect(store.listPendingTxItems(transactionId)[0].guarded_at).toBeNull();
			releasePendingLock(store, transactionId);
			await state.storage.deleteAlarm();
		});

		expect(recoverTransaction).toHaveBeenCalledTimes(1);
		expect(consoleError.spy).toHaveBeenCalledWith(
			expect.objectContaining({ message: "fokos/partition: failed to poke stale TC", transactionId }),
		);
	});

	// The coordinator keeps the transaction and drives it itself, so the lock stays. The job moves the
	// next attempt forward before the call. Without that, the deadline stays in the past and the
	// scheduler runs the job again after each pass, with one coordinator call each time.
	it("asks a coordinator that answers driving one time, and arms the alarm at the next attempt", async () => {
		const now = Date.now();
		const { ctx, stub } = makeStub({ ns: "CONTROLLED_PARTITION_DO" });
		await repartitionStatus(stub, ctx);
		const recoverTransaction = vi.fn(async () => ({ state: "driving" as const }));
		vi.spyOn(doStubs, "txCoordinatorStubForParticipant").mockReturnValue({
			recoverTransactionForParticipant: recoverTransaction,
		} as unknown as DurableObjectStub<FokosDBTransactionCoordinatorDO>);
		const transactionId = crypto.randomUUID();

		await runInDurableObject(stub, async (instance: FokosDBPartitionDO, state: DurableObjectState) => {
			vi.spyOn(instance as ControlledPartitionDO, "testNow").mockReturnValue(now);
			const store = insertLock(state, transactionId, { createdAt: now - 10_000 });
			await instance.alarm({ isRetry: false, retryCount: 0, scheduledTime: now });
			// The next pass, as the fast path of the scheduler runs it after a pass that ends with a due job.
			await fokosOf(instance).runDueWork();

			expect(recoverTransaction).toHaveBeenCalledTimes(1);
			expect(store.listPendingTxItems(transactionId)[0].next_recovery_at).toBe(now + DEFAULT_STALE_TRANSACTION_MS);
			expect(await state.storage.getAlarm()).toBe(now + DEFAULT_STALE_TRANSACTION_MS);
			releasePendingLock(store, transactionId);
			await state.storage.deleteAlarm();
		});
	});

	it("stops starting coordinator calls when the budget of the step ends", async () => {
		const now = Date.now();
		const { ctx, stub } = makeStub({ ns: "CONTROLLED_PARTITION_DO" });
		await repartitionStatus(stub, ctx);
		const transactionIds = [crypto.randomUUID(), crypto.randomUUID()];

		await runInDurableObject(stub, async (instance: FokosDBPartitionDO, state: DurableObjectState) => {
			const clock = vi.spyOn(instance as ControlledPartitionDO, "testNow").mockReturnValue(now);
			// The first call takes the whole budget of the step.
			const recoverTransaction = vi.fn(async () => {
				clock.mockReturnValue(now + 10_000);
				return { state: "driving" as const };
			});
			vi.spyOn(doStubs, "txCoordinatorStubForParticipant").mockReturnValue({
				recoverTransactionForParticipant: recoverTransaction,
			} as unknown as DurableObjectStub<FokosDBTransactionCoordinatorDO>);
			const store = new PartitionStore(state.storage);
			for (const [index, transactionId] of transactionIds.entries()) {
				insertLock(state, transactionId, {
					createdAt: now - 10_000 - index,
					hashKey: `budget-${index}`,
				});
			}

			await instance.alarm({ isRetry: false, retryCount: 0, scheduledTime: now });

			expect(recoverTransaction).toHaveBeenCalledTimes(1);
			// The step claimed the older transaction and moved it forward. The other one keeps its place.
			const nextRecoveryAt = (transactionId: string) => store.listPendingTxItems(transactionId)[0].next_recovery_at;
			expect(nextRecoveryAt(transactionIds[1])).toBeGreaterThan(now);
			expect(nextRecoveryAt(transactionIds[0])).toBe(now - 10_000 + DEFAULT_STALE_TRANSACTION_MS);
			for (const transactionId of transactionIds) {
				releasePendingLock(store, transactionId);
			}
			await state.storage.deleteAlarm();
		});
	});

	it("keeps a lock whose coordinator reference it cannot read, and logs why", async () => {
		const now = Date.now();
		const { ctx, stub } = makeStub({ ns: "CONTROLLED_PARTITION_DO" });
		await repartitionStatus(stub, ctx);
		const recoverTransaction = mockCoordinatorRecovery();
		const consoleError = captureConsoleError();
		const transactionId = crypto.randomUUID();

		await runInDurableObject(stub, async (instance: FokosDBPartitionDO, state: DurableObjectState) => {
			vi.spyOn(instance as ControlledPartitionDO, "testNow").mockReturnValue(now);
			const store = insertLock(state, transactionId, { createdAt: now - 10_000 });
			// A reference that a later version of the code wrote.
			state.storage.sql.exec(
				`UPDATE pending_tx_info SET coordinator_json = json_set(coordinator_json, '$.v', 2) WHERE transaction_id = ?`,
				transactionId,
			);
			await instance.alarm({ isRetry: false, retryCount: 0, scheduledTime: now });
			expect(store.listPendingTxKeys(transactionId).length).toBe(1);
			releasePendingLock(store, transactionId);
			await state.storage.deleteAlarm();
		});

		expect(recoverTransaction).not.toHaveBeenCalled();
		expect(consoleError.spy).toHaveBeenCalledWith(
			expect.objectContaining({
				message: "fokos/partition: failed to poke stale TC",
				transactionId,
				error: expect.stringContaining("unexpected_transaction_state"),
			}),
		);
	});

	it("keeps a not_found lock whose keys all route away, and quarantines none of it", async () => {
		const now = Date.now();
		const { ctx, stub } = makeStub({ ns: "CONTROLLED_PARTITION_DO" });
		await repartitionStatus(stub, ctx);
		mockCoordinatorRecovery();
		const transactionId = crypto.randomUUID();

		await runInDurableObject(stub, async (instance: FokosDBPartitionDO, state: DurableObjectState) => {
			vi.spyOn(instance as ControlledPartitionDO, "testNow").mockReturnValue(now);
			const store = insertLock(state, transactionId, { createdAt: now - IDEMPOTENCY_WINDOW_MS - 1 });
			// Every key of the lock now belongs to another partition, which holds the true lock. The
			// rows here are copies, and the cleanup of the migration deletes them.
			const ownerCheck = vi.spyOn(fokosOf(instance), "ownerCheck").mockReturnValue(() => false);
			const cancel = vi.spyOn(instance, "txCancel");
			await instance.alarm({ isRetry: false, retryCount: 0, scheduledTime: now });
			expect(ownerCheck).toHaveBeenCalled();
			expect(cancel).not.toHaveBeenCalled();
			expect(store.listPendingTxItems(transactionId)[0]).toMatchObject({ guarded_at: null });
			releasePendingLock(store, transactionId);
			await state.storage.deleteAlarm();
		});
	});

	it("quarantined transactions do not starve a younger stale transaction", async () => {
		const now = Date.now();
		const { ctx, stub } = makeStub({ ns: "CONTROLLED_PARTITION_DO" });
		await repartitionStatus(stub, ctx);
		const recoverTransaction = mockCoordinatorRecovery();
		const consoleError = captureConsoleError();
		const transactionIds = Array.from({ length: 11 }, () => crypto.randomUUID());

		await runInDurableObject(stub, async (instance: FokosDBPartitionDO, state: DurableObjectState) => {
			vi.spyOn(instance as ControlledPartitionDO, "testNow").mockReturnValue(now);
			const store = new PartitionStore(state.storage);
			for (const [index, transactionId] of transactionIds.entries()) {
				insertLock(state, transactionId, {
					createdAt: index < 10 ? now - IDEMPOTENCY_WINDOW_MS - 1 : now - 5_001,
					hashKey: `starvation-${index}`,
				});
			}
			await instance.alarm({ isRetry: false, retryCount: 0, scheduledTime: now });
			expect(store.listPendingTxKeys(transactionIds[10]).length).toBe(1);
			await instance.alarm({ isRetry: false, retryCount: 0, scheduledTime: now });
			expect(store.listPendingTxKeys(transactionIds[10]).length).toBe(0);
			for (const transactionId of transactionIds.slice(0, 10)) {
				releasePendingLock(store, transactionId);
			}
			await state.storage.deleteAlarm();
		});

		expect(recoverTransaction).toHaveBeenCalledTimes(11);
		expect(
			consoleError
				.withMessage(LOCK_AGE_GUARD_LOG)
				.filter((log) => log.transactionId !== undefined && transactionIds.includes(log.transactionId)),
		).toHaveLength(10);
	});

	it.each(["commit", "cancel"] as const)("adminForceResolveTransaction resolves a quarantined transaction with %s", async (outcome) => {
		const now = Date.now();
		const { ctx, stub, rpc } = makeStub();
		await repartitionStatus(stub, ctx);
		const transactionId = crypto.randomUUID();
		const hashKey = `debug-${outcome}-${transactionId}`;
		await runInDurableObject(stub, async (_instance: FokosDBPartitionDO, state: DurableObjectState) => {
			const store = insertLock(state, transactionId, {
				createdAt: now - IDEMPOTENCY_WINDOW_MS - 1,
				hashKey,
				data: "resolved-value",
				guardedAt: now,
				transactionTimestamp: now,
			});
			expect(store.listPendingTxItems(transactionId)[0].guarded_at).toBe(now);
		});

		await expect(rpc.adminForceResolveTransaction(ctx, { transactionId, outcome })).resolves.toEqual({
			outcome: outcome === "commit" ? "committed" : "cancelled",
			resolvedLocally: 1,
			forwarded: 0,
		});
		await runInDurableObject(stub, async (_instance: FokosDBPartitionDO, state: DurableObjectState) => {
			expect(new PartitionStore(state.storage).listPendingTxKeys(transactionId).length).toBe(0);
		});
		expect(await rpc.apiGetItem(ctx, { hashKey: kb(hashKey), sortKey: kb("sk") })).toMatchObject({
			found: outcome === "commit",
			...(outcome === "commit" ? { item: { data: "resolved-value" } } : {}),
		});
	});

	it("recovers through the stored coordinator name and commits the TTL in a stale pending row", async () => {
		const { ctx, stub, rpc } = makeStub();
		await repartitionStatus(stub, ctx);
		const transactionId = crypto.randomUUID();
		const transactionTimestamp = Date.now() - 10_000;
		const ttlAt = Math.floor(Date.now() / 1000) + 3600;
		const coordinator = testCoordinatorContext();
		const tcStub = testCoordinatorStubByName(coordinator.doName);
		// A coordinator gets its identity from its first routed request, as `initiateWrite` gives it in
		// production. A coordinator with no identity answers `not_found`.
		await tcStub.recoverTransaction(coordinator, { transactionId: "no-such-transaction", idempotencyToken: `stale-${transactionId}` });

		await runInDurableObject(tcStub, async (instance: FokosDBTransactionCoordinatorDO, state: DurableObjectState) => {
			state.storage.sql.exec(
				`INSERT INTO tc_state (routing_hash, idempotency_token, transaction_id, state, transaction_ts, created_at, completed_at, operations_hash, image_cap_bytes, participant_groups_json)
				 VALUES (?, ?, ?, 'COMMITTED', ?, ?, ?, ?, 0, '{"v":1,"g":[{"rootTreesN":1,"hashSplitN":2}]}')`,
				fokosOf(instance).routingHashForKey(KeyCodec.encode(`stale-${transactionId}`)),
				`stale-${transactionId}`,
				transactionId,
				transactionTimestamp,
				transactionTimestamp,
				transactionTimestamp,
				"0000000000000000",
			);
		});
		const getCoordinatorStub = vi.spyOn(doStubs, "txCoordinatorStubForParticipant");
		await runInDurableObject(stub, async (_instance: FokosDBPartitionDO, state: DurableObjectState) => {
			const store = new PartitionStore(state.storage);
			const P = partitionRoutingHashOf(state);
			store.insertPendingLock({
				routingHash: P(kb("stale-ttl")),
				hk: kb("stale-ttl"),
				sk: kb("sk"),
				transaction_id: transactionId,
				transaction_ts: transactionTimestamp,
				operation: "put",
				op_list: [[0, "put"] as [number, "put"]],
				data: "value",
				kind: "text",
				ttl_epoch_utc_seconds: ttlAt,
				coordinator_json: JSON.stringify({ v: 1, doName: coordinator.doName, idempotencyToken: `stale-${transactionId}` }),
				created_at: transactionTimestamp,
				guarded_at: null,
				next_recovery_at: transactionTimestamp + DEFAULT_STALE_TRANSACTION_MS,
			});
			await state.storage.setAlarm(Date.now());
		});

		await runDurableObjectAlarm(stub);
		await vi.waitFor(async () => {
			// The namespace and the jurisdiction come from the partition, and only the name from the lock.
			expect(getCoordinatorStub).toHaveBeenCalledWith(
				expect.any(Function),
				{
					nsTxFp: ctx.policy.nsTxFp,
					jurisdiction: ctx.topology.jurisdiction,
					shardGroup: coordinatorShardGroup(ctx.topology, ctx.policy.nsFp),
				},
				coordinator.doName,
			);
			expect(await rpc.apiGetItem(ctx, { hashKey: kb("stale-ttl"), sortKey: kb("sk") })).toMatchObject({
				found: true,
				item: { data: "value", ttlAt },
			});
		});
	});
});
