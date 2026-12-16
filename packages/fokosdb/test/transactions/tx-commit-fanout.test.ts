import { runDurableObjectAlarm, runInDurableObject } from "cloudflare:test";
import { beforeEach, describe, it, expect, vi } from "vitest";
import type { FokosDB } from "../../src/client/db.js";
import { DEFAULT_FANOUT_REQUEST_BUDGET_MS } from "../../src/shared/transaction-limits.js";
import { controlledCoordinator, controlledPartition, keysAcrossPartitions, makeDB, txCalls, writeOutcome } from "./tx-helpers.js";
import { FokosError, TRANSACTION_PENDING_CODES } from "../../src/shared/errors.js";
import { fokosErrorWith } from "../errors-matchers.js";
import type { FokosDBTransactionCoordinatorDO } from "../../src/server/do-transaction-coordinator.js";
import { FOKOS_PROTOCOL_LEVEL } from "../../src/protocol/sharding/level.js";

/**
 * The commit fan-out carries keys only, and the `committed` answer waits for every participant: a
 * client that receives it can read what it wrote everywhere. A commit that cannot finish inside the
 * request budget answers the retryable commit-pending error — never "committed" — and the alarm
 * finishes the work.
 */
describe("transactions - commit fan-out: keys only, and the gated committed answer", () => {
	beforeEach(() => {
		// Real clocks: these tests measure wall-clock budgets, and the retry backoffs must sleep.
		vi.useRealTimers();
	});

	// The shipped budget and stale threshold are both 5s, and a test that must watch one expire
	// would spend that long doing nothing. The test controls shorten the wait to the phase under test. Restore
	// the budget before any step that has to FINISH inside it, so that step runs on the shipped
	// value — see the test below that runs the whole path on it.
	const SHORT_BUDGET_MS = 250;

	/** Makes the commit or cancel RPCs to the partition of `key` fail, until the test clears it. */
	async function makeUnreachable(db: FokosDB, key: { hashKey: string; sortKey: string }, op: "txCommit" | "txCancel", error: string) {
		const partition = controlledPartition(db, key);
		await partition.testTxResponse(op, { error });
		return () => partition.testClearTxResponse(op);
	}

	it("commits a multi-megabyte transaction with commit RPCs that carry keys only", async () => {
		const db = makeDB({ controlled: true });
		// 10 items x 350 KB ≈ 3.4 MB: well over a megabyte on the wire if the payload were re-sent.
		const keys = keysAcrossPartitions(db, 10, "keys-only");
		const data = "x".repeat(350 * 1024);
		const items = keys.map((key) => ({ ...key, operation: "put" as const, data }));

		const result = await writeOutcome(db.transactWriteItems({ items }));

		expect(result).toMatchObject({ outcome: "committed" });
		// One commit RPC per participant, and every wire item is a bare key: the payload each
		// participant applies comes from its own pending_transactions rows, not from the wire.
		const commits = await txCalls(db, keys, "txCommit");
		expect(commits.length).toBeGreaterThanOrEqual(2);
		for (const request of commits) {
			for (const item of request.items) {
				expect(Object.keys(item).sort()).toEqual(["hashKey", "sortKey"]);
			}
		}
		for (const key of keys) {
			await expect(db.getItem(key)).resolves.toMatchObject({ item: { data } });
		}
	});

	it("answers the retryable commit-pending error when one participant is unreachable, and a token replay commits after it returns", async () => {
		const db = makeDB({ controlled: true });
		const keys = keysAcrossPartitions(db, 2, "commit-pending");
		const items = keys.map((key) => ({ ...key, operation: "put" as const, data: `data-${key.hashKey}` }));
		const token = `commit-pending-${crypto.randomUUID()}`;
		const coordinator = controlledCoordinator(db);
		await coordinator.testConfig({ fanoutRequestBudgetMs: SHORT_BUDGET_MS });
		const reachable = await makeUnreachable(db, keys[1], "txCommit", "simulated participant outage");

		const start = Date.now();
		const err = await writeOutcome(db.transactWriteItems({ items, clientRequestToken: token })).then(
			() => null,
			(e: unknown) => e,
		);
		// COMMITTING is final, so this transaction commits — but the unreachable participant has not
		// applied it yet, and the caller must not be told "committed".
		expect(FokosError.isCode(err, TRANSACTION_PENDING_CODES.transaction_commit_pending)).toBe(true);
		expect(FokosError.isCode(err, TRANSACTION_PENDING_CODES.transaction_undecided)).toBe(false);
		// Within the request budget plus at most one in-flight attempt — the deadline is checked
		// after each backoff, so a sleep already running when it passes still finishes. Never the
		// longer budget of the recovery job.
		expect(Date.now() - start).toBeLessThan(SHORT_BUDGET_MS + 3_000);

		// The replay has to finish its fan-out inside the budget, so give it the shipped one.
		await coordinator.testConfig({});
		await reachable();
		const replay = await writeOutcome(db.transactWriteItems({ items, clientRequestToken: token }));
		expect(replay).toMatchObject({ outcome: "committed" });
		// Read-your-writes: every written key, on every participant, returns the new value.
		for (const key of keys) {
			await expect(db.getItem(key)).resolves.toMatchObject({ item: { data: `data-${key.hashKey}` } });
		}
	});

	it("gives the commit-pending error the token that db.ts made, and a replay of that token commits", async () => {
		const db = makeDB({ controlled: true });
		const keys = keysAcrossPartitions(db, 2, "commit-pending-own-token");
		const items = keys.map((key) => ({ ...key, operation: "put" as const, data: `data-${key.hashKey}` }));
		const coordinator = controlledCoordinator(db);
		await coordinator.testConfig({ fanoutRequestBudgetMs: SHORT_BUDGET_MS });
		const reachable = await makeUnreachable(db, keys[1], "txCommit", "simulated participant outage");

		// The request has no clientRequestToken, so the caller has no copy of the token.
		const err = await writeOutcome(db.transactWriteItems({ items })).then(
			() => null,
			(e: unknown) => e,
		);

		expect(FokosError.isCode(err, TRANSACTION_PENDING_CODES.transaction_commit_pending)).toBe(true);
		const token = (err as FokosError).attributes.idempotencyToken;
		expect(token).toEqual(expect.any(String));

		await coordinator.testConfig({});
		await reachable();
		const replay = await writeOutcome(db.transactWriteItems({ items, clientRequestToken: token as string }));
		expect(replay).toMatchObject({ outcome: "committed", idempotencyToken: token });
		expect(await coordinator.testInitiateWriteCalls()).toBe(2);
		for (const key of keys) {
			await expect(db.getItem(key)).resolves.toMatchObject({ item: { data: `data-${key.hashKey}` } });
		}
	});

	it("answers commit-pending while a split participant's children migrate, and a token replay commits once they finish", async () => {
		const db = makeDB({ controlled: true });
		const keys = keysAcrossPartitions(db, 2, "split-window");
		const items = keys.map((key) => ({ ...key, operation: "put" as const, data: `data-${key.hashKey}` }));
		const token = `split-window-${crypto.randomUUID()}`;
		const coordinator = controlledCoordinator(db);
		await coordinator.testConfig({ fanoutRequestBudgetMs: SHORT_BUDGET_MS });

		// A partition that started a split forwards the commit to its children, and a child rejects
		// commit while it still migrates. Hold that window open deterministically instead of racing
		// a real migration against the request budget.
		const childrenMigrated = await makeUnreachable(db, keys[0], "txCommit", "simulated split window: children migrating");

		const err = await writeOutcome(db.transactWriteItems({ items, clientRequestToken: token })).then(
			() => null,
			(e: unknown) => e,
		);
		expect(FokosError.isCode(err, TRANSACTION_PENDING_CODES.transaction_commit_pending)).toBe(true);

		await childrenMigrated();
		await coordinator.testConfig({});
		const replay = await writeOutcome(db.transactWriteItems({ items, clientRequestToken: token }));
		expect(replay).toMatchObject({ outcome: "committed" });
		for (const key of keys) {
			await expect(db.getItem(key)).resolves.toMatchObject({ item: { data: `data-${key.hashKey}` } });
		}
	});

	it("answers cancelled while an unreachable participant still holds its locks, and the stale-transaction alarm releases them", async () => {
		const db = makeDB({ controlled: true });
		const [checkKey, lockedKey] = keysAcrossPartitions(db, 2, "cancel-locked");
		// A failing check on the reachable participant cancels the transaction during prepare, after
		// the unreachable participant already locked its key.
		await db.putItem({ ...checkKey, data: { x: 1 } });
		const items = [
			{ ...lockedKey, operation: "put" as const, data: "locked-data" },
			{
				...checkKey,
				operation: "check" as const,
				condition: { op: "eq", args: [{ ref: "data", path: "$.x" }, { val: 5 }] } as const,
			},
		];
		const token = `cancel-locked-${crypto.randomUUID()}`;
		await controlledCoordinator(db).testConfig({ fanoutRequestBudgetMs: SHORT_BUDGET_MS });
		const unreachableStub = controlledPartition(db, lockedKey);
		await unreachableStub.testConfig({ staleTransactionMs: SHORT_BUDGET_MS, coordinatorFanoutBudgetMs: SHORT_BUDGET_MS });
		const reachable = await makeUnreachable(db, lockedKey, "txCancel", "simulated participant outage");

		const start = Date.now();
		const result = await writeOutcome(db.transactWriteItems({ items, clientRequestToken: token }));
		// The answer follows the decision: a cancelled transaction applied nothing anywhere, so it
		// is final even though the unreachable participant still holds its lock.
		expect(result).toMatchObject({ outcome: "cancelled", results: [{}, { outcome: "rejected", reason: { code: "condition_failed" } }] });
		// The cancel fan-out is bounded exactly as the commit fan-out is: the unreachable
		// participant costs the caller the budget, not the whole retry ladder.
		expect(Date.now() - start).toBeLessThan(SHORT_BUDGET_MS + 3_000);
		// The lock is still held — the cancel could not reach that participant — and a held lock
		// makes every non-transactional write to the key throw. Reads still answer committed state,
		// which proves the cancelled put applied nothing.
		await expect(db.putItem({ ...lockedKey, data: "blocked" })).rejects.toThrow(fokosErrorWith("item_locked_by_transaction"));
		expect((await db.getItem(lockedKey)).item).toBeUndefined();

		await reachable();
		// The stale-transaction alarm releases the lock once it ages past the stale threshold,
		// whose clock does not depend on how long the cancel retries happened to take. Force the
		// partition's alarm on every attempt so the release does not depend on the scheduler,
		// and retry the write that the lock was blocking until it goes through.
		await vi.waitFor(
			async () => {
				await runDurableObjectAlarm(unreachableStub);
				await db.putItem({ ...lockedKey, data: "after-release" });
			},
			{ timeout: 10_000, interval: 100 },
		);
		await expect(db.getItem(lockedKey)).resolves.toMatchObject({ item: { data: "after-release" } });
	});

	/**
	 * Every other test here shortens the budget to keep the suite quick, which means none of them
	 * would notice if the shipped value stopped reaching the request path — a hook that returned 0,
	 * or a call site that lost its budget argument, would still pass them. This one runs the whole
	 * path on the shipped constant and pays the wall-clock cost to prove it.
	 */
	// The budget below is paid in wall-clock time, so this case cannot use the global bound: its floor is
	// the shipped constant and its own assertion caps it at the constant plus 3 s. Deriving the timeout
	// keeps it above that ceiling if the constant ever changes.
	it("waits out the shipped fan-out budget, and stops there", { timeout: DEFAULT_FANOUT_REQUEST_BUDGET_MS * 4 + 10_000 }, async () => {
		const db = makeDB({ controlled: true });
		const keys = keysAcrossPartitions(db, 2, "shipped-budget");
		const items = keys.map((key) => ({ ...key, operation: "put" as const, data: "value" }));
		await makeUnreachable(db, keys[1], "txCommit", "simulated participant outage");

		const start = Date.now();
		const err = await writeOutcome(db.transactWriteItems({ items })).then(
			() => null,
			(e: unknown) => e,
		);
		const elapsed = Date.now() - start;

		expect(FokosError.isCode(err, TRANSACTION_PENDING_CODES.transaction_commit_pending)).toBe(true);
		// The caller waited the budget out — the deadline is only reached by the clock running.
		expect(elapsed).toBeGreaterThanOrEqual(DEFAULT_FANOUT_REQUEST_BUDGET_MS);
		// And stopped there, plus at most the one backoff already in flight.
		expect(elapsed).toBeLessThan(DEFAULT_FANOUT_REQUEST_BUDGET_MS + 3_000);
	});

	describe("recovery budgets", () => {
		// Small budgets and short retry waits, so a step that ignored its budget would take seconds: one
		// participant that fails each attempt then costs many attempts of up to `maxDelayMs` each.
		const RECOVERY_BUDGET_MS = 500;
		const MAX_DELAY_MS = 100;

		/** Leaves one transaction in COMMITTING, with a participant that fails each commit, and returns its IDs. */
		async function commitPendingTransaction(prefix: string) {
			const db = makeDB({ controlled: true });
			const keys = keysAcrossPartitions(db, 2, prefix);
			const items = keys.map((key) => ({ ...key, operation: "put" as const, data: "value" }));
			const coordinator = controlledCoordinator(db);
			await coordinator.testConfig({
				fanoutRequestBudgetMs: SHORT_BUDGET_MS,
				staleTransactionMs: SHORT_BUDGET_MS,
				alarmRecoveryBudgetMs: RECOVERY_BUDGET_MS,
				participantRetry: { baseDelayMs: 10, maxDelayMs: MAX_DELAY_MS },
			});
			await makeUnreachable(db, keys[1], "txCommit", "simulated participant outage");
			const token = `${prefix}-${crypto.randomUUID()}`;
			const err = await writeOutcome(db.transactWriteItems({ items, clientRequestToken: token })).then(
				() => null,
				(e: unknown) => e,
			);
			expect(FokosError.isCode(err, TRANSACTION_PENDING_CODES.transaction_commit_pending)).toBe(true);
			const transactionId = await runInDurableObject(
				coordinator,
				(_instance: FokosDBTransactionCoordinatorDO, state: DurableObjectState) =>
					state.storage.sql.exec<{ transaction_id: string }>(`SELECT transaction_id FROM tc_state WHERE idempotency_token = ?`, token).one()
						.transaction_id,
			);
			const commits = async () => (await txCalls(db, [keys[1]], "txCommit")).length;
			const state = async () =>
				await runInDurableObject(
					coordinator,
					(_instance: FokosDBTransactionCoordinatorDO, s: DurableObjectState) =>
						s.storage.sql.exec<{ state: string }>(`SELECT state FROM tc_state WHERE transaction_id = ?`, transactionId).one().state,
				);
			return { coordinator, token, transactionId, commits, state };
		}

		// One transaction with a participant that is down must not use the whole step: the other due
		// transactions also get a drive.
		it("gives one drive of the tx_recovery job at most fanoutRequestBudgetMs when a participant never answers", async () => {
			const { coordinator, commits, state } = await commitPendingTransaction("recovery-job-budget");
			const before = await commits();

			// A background step can already have taken the transaction and moved it forward, so the test
			// makes it due again.
			const elapsed = await runInDurableObject(coordinator, async (instance: FokosDBTransactionCoordinatorDO, ctx: DurableObjectState) => {
				ctx.storage.sql.exec(`UPDATE tc_state SET next_recovery_at = 0 WHERE completed_at IS NULL`);
				const start = Date.now();
				await (instance as unknown as { recoverStaleTransactions(): Promise<void> }).recoverStaleTransactions();
				return Date.now() - start;
			});

			// The drive retried the commit until the budget of one drive ended, and then stopped.
			expect(await commits()).toBeGreaterThan(before);
			expect(elapsed).toBeGreaterThanOrEqual(SHORT_BUDGET_MS - MAX_DELAY_MS);
			expect(elapsed).toBeLessThan(RECOVERY_BUDGET_MS);
			// The transaction stays non-terminal, so a later step continues it.
			expect(await state()).toBe("COMMITTING");
		});

		// The participant does not wait for the fan-out. The `tx_recovery` job drives the transaction.
		it("answers recoverTransaction at once when a participant never answers", async () => {
			const { coordinator, token, transactionId, state } = await commitPendingTransaction("recover-transaction-at-once");

			const start = Date.now();
			const result = await coordinator.recoverTransactionForParticipant({
				protocol: FOKOS_PROTOCOL_LEVEL,
				transactionId,
				idempotencyToken: token,
			});
			const elapsed = Date.now() - start;

			expect(result).toEqual({ state: "driving" });
			expect(elapsed).toBeLessThan(RECOVERY_BUDGET_MS);
			expect(await state()).toBe("COMMITTING");
		});
	});
});
