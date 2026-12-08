/**
 * The retry rules of `FokosDB`. A partition refuses a call with `partition_migrating` before the work, so
 * the client sends a read or a write again until `partitionMigratingRetryDeadlineMs`. The client sends a
 * read again after a transient fault of the runtime, up to `retry.maxAttempts` faults. It does not send a
 * write to a partition again after a fault, because the fault can come after the write applied.
 */
import { describe, expect, it } from "vitest";
import type { FokosDB } from "../src/client/db.js";
import { CORE_INTERNAL_CODES, FokosError } from "../src/shared/errors.js";
import type { TxOp } from "./controlled-partition-do.js";
import {
	controlledCoordinator,
	controlledPartition,
	type Key,
	keysAcrossPartitions,
	keysInOnePartition,
	makeDB,
	txCalls,
} from "./transactions/tx-helpers.js";

const FAST_RETRY = { baseDelayMs: 1, maxDelayMs: 2 };

async function errorOf(call: () => Promise<unknown>): Promise<FokosError> {
	try {
		await call();
	} catch (e) {
		return e as FokosError;
	}
	throw new Error("the call did not throw");
}

/** Counts the calls of `op` on the partitions of `keys` from now on. */
async function countCalls(db: FokosDB, keys: Key[], op: TxOp): Promise<() => Promise<number>> {
	const start = (await txCalls(db, keys, op)).length;
	return async () => (await txCalls(db, keys, op)).length - start;
}

describe("FokosDB — client retries", () => {
	// The tests write keys of their own, so they share the warm partitions of one table.
	const db = makeDB({ rootTreesN: 4, controlled: true, retry: FAST_RETRY });
	const slowDb = makeDB({ rootTreesN: 4, controlled: true, singlePartitionFastPath: false, retry: FAST_RETRY });

	it.each(["putItem", "deleteItem"] as const)("sends %s again after partition_migrating, and applies it once", async (api) => {
		const key = { hashKey: `migrating-${api}-${crypto.randomUUID()}`, sortKey: "s" };
		const { version } = await db.putItem({ ...key, data: "v1" });
		const op = api === "putItem" ? "apiPutItem" : "apiDeleteItem";
		const calls = await countCalls(db, [key], op);
		await controlledPartition(db, key).testTxResponse(op, { migrating: true, times: 1 });

		if (api === "putItem") {
			await expect(db.putItem({ ...key, data: "v2" })).resolves.toMatchObject({ version: version + 1 });
		} else {
			await expect(db.deleteItem(key)).resolves.toMatchObject({ deleted: true });
		}

		expect(await calls()).toBe(2);
		const { item } = await db.getItem(key);
		expect(item?.data).toBe(api === "putItem" ? "v2" : undefined);
	});

	it("sends a single-partition write transaction again after partition_migrating, with no coordinator", async () => {
		const keys = keysInOnePartition(db, 2, `migrating-fast-write-${crypto.randomUUID()}`);
		const calls = await countCalls(db, keys, "txExecuteSingleShot");
		const coordinatorCalls = await controlledCoordinator(db).testInitiateWriteCalls();
		await controlledPartition(db, keys[0]).testTxResponse("txExecuteSingleShot", { migrating: true, times: 1 });

		await db.transactWriteItems({ items: keys.map((key) => ({ ...key, operation: "put" as const, data: "fast" })) });

		expect(await calls()).toBe(2);
		expect(await controlledCoordinator(db).testInitiateWriteCalls()).toBe(coordinatorCalls);
		for (const key of keys) {
			expect((await db.getItem(key)).item?.data).toBe("fast");
		}
	});

	it("sends a single-partition read transaction again after partition_migrating", async () => {
		const keys = keysInOnePartition(db, 2, `migrating-fast-read-${crypto.randomUUID()}`);
		for (const key of keys) {
			await db.putItem({ ...key, data: "v" });
		}
		const snapshots = await countCalls(db, keys, "txReadSnapshot");
		const reads = await countCalls(db, keys, "txReadForTransaction");
		await controlledPartition(db, keys[0]).testTxResponse("txReadSnapshot", { migrating: true, times: 1 });

		const result = await db.transactGetItems({ items: keys });

		expect(result.items.map((i) => i.item?.data)).toEqual(["v", "v"]);
		expect([await snapshots(), await reads()]).toEqual([2, 0]);
	});

	it("sends a read of a read transaction again after partition_migrating", async () => {
		const keys = keysAcrossPartitions(slowDb, 2, `migrating-read-${crypto.randomUUID()}`);
		for (const key of keys) {
			await slowDb.putItem({ ...key, data: "v" });
		}
		const calls = await countCalls(slowDb, [keys[0]], "txReadForTransaction");
		await controlledPartition(slowDb, keys[0]).testTxResponse("txReadForTransaction", { migrating: true, times: 1 });

		const result = await slowDb.transactGetItems({ items: keys });

		expect(result.items.map((i) => i.item?.data)).toEqual(["v", "v"]);
		// Phase 1 sends twice to the first partition, and phase 2 once.
		expect(await calls()).toBe(3);
	});

	it("does not send a read of a read transaction again after an error with no runtime marker", async () => {
		const keys = keysAcrossPartitions(slowDb, 2, `defect-read-${crypto.randomUUID()}`);
		const calls = await countCalls(slowDb, [keys[0]], "txReadForTransaction");
		await controlledPartition(slowDb, keys[0]).testTxResponse("txReadForTransaction", { error: "simulated defect", times: 1 });

		const err = await errorOf(() => slowDb.transactGetItems({ items: keys }));

		expect(err).toMatchObject({ cause: { message: "simulated defect" } });
		expect(await calls()).toBe(1);
	});

	it("sends getItem again after a transient fault", async () => {
		const key = { hashKey: `transient-get-${crypto.randomUUID()}`, sortKey: "s" };
		await db.putItem({ ...key, data: "v" });
		const calls = await countCalls(db, [key], "apiGetItem");
		await controlledPartition(db, key).testTxResponse("apiGetItem", {
			error: "Network connection lost.",
			fault: { retryable: true },
			times: 1,
		});

		await expect(db.getItem(key)).resolves.toMatchObject({ item: { data: "v" } });
		expect(await calls()).toBe(2);
	});

	it.each([
		["an error with no runtime marker", {}],
		["an overloaded fault", { retryable: true, overloaded: true }],
	])("does not send getItem again after %s", async (_name, fault) => {
		const key = { hashKey: `no-retry-get-${crypto.randomUUID()}`, sortKey: "s" };
		const calls = await countCalls(db, [key], "apiGetItem");
		await controlledPartition(db, key).testTxResponse("apiGetItem", { error: "simulated fault", fault, times: 1 });

		const err = await errorOf(() => db.getItem(key));

		expect(err).toMatchObject({ cause: { message: "simulated fault" } });
		expect(await calls()).toBe(1);
	});

	it("stops getItem after retry.maxAttempts transient faults", async () => {
		const limited = makeDB({ rootTreesN: 4, controlled: true, retry: { ...FAST_RETRY, maxAttempts: 3 } });
		const key = { hashKey: `attempts-get-${crypto.randomUUID()}`, sortKey: "s" };
		const calls = await countCalls(limited, [key], "apiGetItem");
		await controlledPartition(limited, key).testTxResponse("apiGetItem", {
			error: "Network connection lost.",
			fault: { retryable: true },
			times: 10,
		});

		const err = await errorOf(() => limited.getItem(key));
		await controlledPartition(limited, key).testClearTxResponse("apiGetItem");

		expect(FokosError.isCode(err, CORE_INTERNAL_CODES.foreign_error)).toBe(true);
		expect(err).toMatchObject({ retryable: true });
		expect(await calls()).toBe(3);
	});

	it("does not send putItem again after a transient fault, because the put can have applied", async () => {
		const key = { hashKey: `transient-put-${crypto.randomUUID()}`, sortKey: "s" };
		const calls = await countCalls(db, [key], "apiPutItem");
		await controlledPartition(db, key).testTxResponse("apiPutItem", {
			error: "Network connection lost.",
			afterWork: true,
			fault: { retryable: true },
			times: 1,
		});

		const err = await errorOf(() => db.putItem({ ...key, data: "v" }));

		expect(err).toMatchObject({ retryable: true });
		expect(await calls()).toBe(1);
	});

	it("sends one call of queryItems again after a transient fault", async () => {
		const hashKey = `transient-query-${crypto.randomUUID()}`;
		const key = { hashKey, sortKey: "s" };
		await db.putItem({ ...key, data: "v" });
		const calls = await countCalls(db, [key], "apiQueryItems");
		await controlledPartition(db, key).testTxResponse("apiQueryItems", {
			error: "Network connection lost.",
			fault: { retryable: true },
			times: 1,
		});

		const page = await db.queryItems({ queries: [{ hashKey }] });

		expect(page.items.map((item) => item.data)).toEqual(["v"]);
		expect(await calls()).toBe(2);
	});

	it("sends one step of scanItems again after a transient fault, and sends no other step again", async () => {
		// A table of its own: the scan reads each item of the table.
		const table = makeDB({ rootTreesN: 4, controlled: true, retry: FAST_RETRY });
		const keys = keysAcrossPartitions(table, 4, `transient-scan-${crypto.randomUUID()}`);
		for (const key of keys) {
			await table.putItem({ ...key, data: key.hashKey });
		}
		const allCalls = await countCalls(table, keys, "apiScanItems");
		const faultCalls = await countCalls(table, [keys[0]], "apiScanItems");
		await controlledPartition(table, keys[0]).testTxResponse("apiScanItems", {
			error: "Network connection lost.",
			fault: { retryable: true },
			times: 1,
		});

		const page = await table.scanItems({});

		expect(new Set(page.items.map((item) => item.data))).toEqual(new Set(keys.map((key) => key.hashKey)));
		expect(page.items).toHaveLength(keys.length);
		expect(page.cursor).toBeUndefined();
		expect(await faultCalls()).toBe(2);
		expect(await allCalls()).toBe(keys.length + 1);
	});
});
