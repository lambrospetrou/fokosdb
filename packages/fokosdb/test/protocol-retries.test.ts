/**
 * A receiver refuses `protocol_version_unsupported` while its release does not read the level of the
 * sender, for example during a rolling deploy. The client sends the call again until
 * `partitionMigratingRetryDeadlineMs`. The coordinator retries a refused prepare and then cancels the
 * transaction, and it retries a refused commit until the participant accepts it.
 */
import { describe, expect, it } from "vitest";
import { FokosError } from "../src/shared/errors.js";
import { FokosTransactionCancelledError } from "../src/shared/errors-operations.js";
import { SHARDING_UNAVAILABLE_CODES } from "../src/sharding/errors.js";
import { DEFAULT_COORDINATOR_CONFIG } from "../src/server/host-config.js";
import {
	acceptAnyClockSkew,
	controlledCoordinator,
	controlledPartition,
	type Key,
	keysAcrossPartitions,
	makeDB,
	owningPartition,
	txCalls,
} from "./transactions/tx-helpers.js";
import { recordedTxCalls } from "./controlled-partition-do.js";
import { TestPartition } from "./partition-do/partition-harness.js";

const FAST_RETRY = { baseDelayMs: 1, maxDelayMs: 2 };

async function errorOf(call: () => Promise<unknown>): Promise<FokosError> {
	try {
		await call();
	} catch (e) {
		return e as FokosError;
	}
	throw new Error("the call did not throw");
}

/**
 * A table with one root partition that has split, and one key on each child. The coordinator has no
 * topology, so it sends each phase of a transaction to the root, which fans out to both children.
 */
async function splitParticipant() {
	const db = makeDB({ rootTreesN: 1, maxSizeMb: 1, controlled: true, retry: FAST_RETRY });
	const { pCtx, stub } = owningPartition(db, { hashKey: "any", sortKey: "s" });
	const root = TestPartition.at(pCtx, stub);
	const children = await root.splitHash();
	const keys: Key[] = [];
	for (let i = 0; keys.length < children.length; i++) {
		const key = { hashKey: `level-fanout-${i}`, sortKey: "s" };
		if ((await root.childOwning(key.hashKey)).doName === children[keys.length].doName) {
			keys.push(key);
		}
	}
	await Promise.all(children.map((child) => child.controlled.testConfig({ maxClockSkewMs: Number.MAX_SAFE_INTEGER })));
	return { db, root, children, keys };
}

describe("retries of protocol_version_unsupported", () => {
	it("sends a call again, and the call succeeds when the refusal stops", async () => {
		const db = makeDB({ rootTreesN: 4, controlled: true, retry: FAST_RETRY });
		const key = { hashKey: `level-put-${crypto.randomUUID()}`, sortKey: "s" };
		await controlledPartition(db, key).testTxResponse("apiPutItem", { refuseLevel: true, times: 2 });

		await db.putItem({ ...key, data: "v" });

		expect(await txCalls(db, [key], "apiPutItem")).toHaveLength(3);
		expect((await db.getItem(key)).item?.data).toBe("v");
	});

	it("gives the refusal after the deadline", async () => {
		const db = makeDB({ rootTreesN: 4, controlled: true, retry: FAST_RETRY, partitionMigratingRetryDeadlineMs: 50 });
		const key = { hashKey: `level-deadline-${crypto.randomUUID()}`, sortKey: "s" };
		await controlledPartition(db, key).testTxResponse("apiGetItem", { refuseLevel: true });

		const err = await errorOf(() => db.getItem(key));
		await controlledPartition(db, key).testClearTxResponse("apiGetItem");

		expect(FokosError.isCode(err, SHARDING_UNAVAILABLE_CODES.protocol_version_unsupported)).toBe(true);
		expect((await txCalls(db, [key], "apiGetItem")).length).toBeGreaterThan(1);
	});

	it("cancels a transaction after the coordinator retries a refused prepare", async () => {
		const db = makeDB({ controlled: true, retry: FAST_RETRY });
		const keys = keysAcrossPartitions(db, 2, `level-prepare-${crypto.randomUUID()}`);
		await acceptAnyClockSkew(db, keys);
		// A partition that refuses the level refuses each call, the cancel included. The budget keeps the cancel short.
		await controlledCoordinator(db).testConfig({ fanoutRequestBudgetMs: 250 });
		const refusing = controlledPartition(db, keys[1]);
		await refusing.testTxResponse("txPrepare", { refuseLevel: true });
		await refusing.testTxResponse("txCancel", { refuseLevel: true });

		const err = await errorOf(() =>
			db.transactWriteItems({ items: keys.map((key) => ({ ...key, operation: "put" as const, data: "v" })) }),
		);
		await refusing.testClearTxResponse("txPrepare");
		await refusing.testClearTxResponse("txCancel");

		expect(FokosTransactionCancelledError.is(err)).toBe(true);
		expect(err).toMatchObject({
			results: [{ outcome: "passed" }, { outcome: "failed", code: "protocol_version_unsupported" }],
		});
		expect(await txCalls(db, [keys[1]], "txPrepare")).toHaveLength(DEFAULT_COORDINATOR_CONFIG.participantRetry.prepareMaxAttempts);
		for (const key of keys) {
			expect((await db.getItem(key)).item).toBeUndefined();
		}
		// The other participant released its lock, so a write to its key succeeds.
		await db.putItem({ ...keys[0], data: "w" });
	});

	it("cancels a transaction after the coordinator retries a prepare that the child of a split participant refuses", async () => {
		const { db, root, children, keys } = await splitParticipant();
		const refusing = children[1].controlled;
		await refusing.testTxResponse("txPrepare", { refuseLevel: true });

		const err = await errorOf(() =>
			db.transactWriteItems({ items: keys.map((key) => ({ ...key, operation: "put" as const, data: "v" })) }),
		);
		await refusing.testClearTxResponse("txPrepare");

		// The prepare fans out with `fail_fast`, so the router gives the refusal of the child as its own error. The
		// coordinator retries it as often as a refusal of a participant that did not split.
		expect(FokosTransactionCancelledError.is(err)).toBe(true);
		expect(err).toMatchObject({
			results: keys.map(() => ({ outcome: "failed", code: "protocol_version_unsupported", error_id: expect.stringMatching(/^e_hd3uu8_/) })),
		});
		const attempts = DEFAULT_COORDINATOR_CONFIG.participantRetry.prepareMaxAttempts;
		expect(await recordedTxCalls(root.controlled, "txPrepare")).toHaveLength(attempts);
		expect(await recordedTxCalls(refusing, "txPrepare")).toHaveLength(attempts);
		for (const key of keys) {
			expect((await db.getItem(key)).item).toBeUndefined();
		}
	});

	it("commits a transaction after the coordinator retries a commit that the child of a split participant refuses", async () => {
		const { db, root, children, keys } = await splitParticipant();
		const refusing = children[1].controlled;
		await refusing.testTxResponse("txCommit", { refuseLevel: true, times: 2 });

		await db.transactWriteItems({ items: keys.map((key) => ({ ...key, operation: "put" as const, data: "v" })) });

		// The commit fans out with `attempt_all`, so the router wraps the refusal of the child in
		// `partition_fanout_failed`. The coordinator retries each commit error, also this one.
		expect(await recordedTxCalls(refusing, "txCommit")).toHaveLength(3);
		expect(await recordedTxCalls(root.controlled, "txCommit")).toHaveLength(3);
		for (const key of keys) {
			expect((await db.getItem(key)).item?.data).toBe("v");
		}
	});

	it("commits a transaction after the coordinator retries a refused commit", async () => {
		const db = makeDB({ controlled: true, retry: FAST_RETRY });
		const keys = keysAcrossPartitions(db, 2, `level-commit-${crypto.randomUUID()}`);
		await acceptAnyClockSkew(db, keys);
		await controlledPartition(db, keys[1]).testTxResponse("txCommit", { refuseLevel: true, times: 2 });

		await db.transactWriteItems({ items: keys.map((key) => ({ ...key, operation: "put" as const, data: "v" })) });

		expect(await txCalls(db, [keys[1]], "txCommit")).toHaveLength(3);
		for (const key of keys) {
			expect((await db.getItem(key)).item?.data).toBe("v");
		}
	});
});
