/** Shared setup of the `graphGetItems` suites: the expressions of a graph, and the repartitions of its table. */
import { expect, vi } from "vitest";
import type { FokosDB, StatusTarget } from "../src/client/index.js";
import type { FokosError } from "../src/shared/errors.js";
import { kb, TARGET_WAIT } from "./partition-do/helpers.js";
import { owningPartition, type Key } from "./transactions/tx-helpers.js";

export const data = (path?: string) => ({ ref: "data", ...(path === undefined ? {} : { path }) }) as const;
export const element = (path?: string) => ({ ref: "element", ...(path === undefined ? {} : { path }) }) as const;

/** The index of a partition in `meta` depends on the order of the calls, and on the topology. */
export const withoutPartitions = (results: unknown): unknown =>
	JSON.parse(JSON.stringify(results, (key, value: unknown) => (key === "partitionIndex" ? undefined : value)));

export async function errorOf(call: Promise<unknown>): Promise<FokosError & { meta?: { partitions: unknown[] } }> {
	try {
		await call;
	} catch (e) {
		return e as FokosError;
	}
	throw new Error("the call did not throw");
}

/**
 * Puts an item whose number `n` fails `sqlite.abs`: SQLite has no absolute value of the smallest 64-bit
 * integer. A JavaScript number cannot hold it, so the partition gets the encoded data.
 */
export async function putItemWithBadNumber(db: FokosDB, key: Key): Promise<void> {
	const { stub, pCtx } = owningPartition(db, key);
	await stub.apiPutItem(pCtx, { hashKey: kb(key.hashKey), sortKey: kb(key.sortKey), data: '{"n":-9223372036854775808}', kind: "json" });
}

/** Moves `hashKey` to a range tree, and waits until the hash partition has no copy of its items. */
export async function promoteKey(db: FokosDB, hashKey: string): Promise<void> {
	await db.admin.repartition({ kind: "key_promotion", hashKey });
	await vi.waitFor(async () => {
		const status = await db.admin.repartitionStatus({ hashKey });
		expect(status.exists && status.promotion?.state).toBe("cleaned");
	}, TARGET_WAIT);
}

/** Waits until the partition of `target` has its items and is at least `depth` levels below its root. */
export async function waitForSplit(db: FokosDB, target: StatusTarget, depth = 1): Promise<void> {
	await vi.waitFor(async () => {
		const status = await db.admin.repartitionStatus(target);
		expect(status.exists && status.import === null && status.depth).toBeGreaterThanOrEqual(depth);
	}, TARGET_WAIT);
}

/** Moves `hashKey` to a range tree, and splits it. `sortKeys` has a sort key of each range partition to wait for. */
export async function splitOverRange(db: FokosDB, hashKey: string, sortKeys: readonly string[]): Promise<void> {
	await promoteKey(db, hashKey);
	await db.admin.repartition({ kind: "range_split", target: { hashKey } });
	await Promise.all(sortKeys.map((sortKey) => waitForSplit(db, { hashKey, sortKey })));
}
