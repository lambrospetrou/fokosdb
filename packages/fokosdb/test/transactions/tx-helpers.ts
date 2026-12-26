/**
 * Shared setup for the transaction suites: a client over an isolated table, and the two key
 * selections the tests need — keys that fan out across partitions, and keys that all land in one.
 */
import { runInDurableObject } from "cloudflare:test";
import { env } from "cloudflare:workers";
import { expect, vi } from "vitest";
import { FokosDB, type FokosDBRetryOptions } from "../../src/client/db.js";
import type { FokosDBPartitionDO } from "../../src/server/do-partition.js";
import { KeyCodec } from "../../src/sharding/key-codec.js";
import { coordinatorShardGroup, createTableConfig } from "../../src/shared/partition-context.js";
import type { FokosDBLimitOverrides, FokosDBPolicy, FokosDBRouteContext, FokosDBTableConfig } from "../../src/protocol/fokosdb/policy.js";
import { txOrderTimestampNow } from "../../src/shared/transaction-limits.js";
import { testNamespaces } from "../namespaces.js";
import type { TransactionItem } from "../../src/protocol/fokosdb/transactions.js";
import type { PartitionMeta } from "../../src/protocol/fokosdb/meta.js";
import { recordedTxCalls, type ControlledPartitionDO, type TxOp, type TxRequest } from "../controlled-partition-do.js";
import type { ControlledTransactionCoordinatorDO } from "../controlled-transaction-coordinator-do.js";
import { openedRpc } from "../partition-do/helpers.js";
import { testCoordinatorRef, testPartitionStubOf } from "../stub-helpers.js";
import { FokosRouter } from "../../src/sharding/router.js";
import { FokosTransactionCancelledError } from "../../src/shared/errors-operations.js";
import type {
	TransactWriteItemsOptions,
	TransactWriteItemsResult,
	TransactWriteOperationResult,
} from "../../src/shared/transaction-api-types.js";
import { testRoutingHashSeedResolver } from "../routing-hash.js";

export type Key = { hashKey: string; sortKey: string };

/**
 * The outcome of a transaction write: the committed result, or the fields of the cancel it raised.
 * The tag is this helper's own. `transactWriteItems` returns the committed result alone and raises on
 * a cancel, so only a value that holds both needs one.
 *
 * The outcome has no `meta` and no `partitionIndex`: they name the partitions that answered one
 * request, so a replay of the token has other values.
 */
export type WriteOutcome =
	| ({ outcome: "committed" } & Omit<TransactWriteItemsResult, "meta">)
	| {
			outcome: "cancelled";
			transactionId: string;
			idempotencyToken?: string;
			results: TransactWriteOperationResult[];
	  };

/**
 * Awaits a transaction write that can commit or cancel. A cancelled `transactWriteItems` raises
 * FokosTransactionCancelledError, and a test that checks either outcome reads it back as a value here.
 */
export async function writeOutcome(write: Promise<TransactWriteItemsResult>): Promise<WriteOutcome> {
	try {
		const { meta: _meta, ...result } = await write;
		return { outcome: "committed", ...result };
	} catch (e) {
		if (!FokosTransactionCancelledError.is(e)) {
			throw e;
		}
		return {
			outcome: "cancelled",
			transactionId: e.attributes.transactionId as string,
			idempotencyToken: e.attributes.idempotencyToken as string | undefined,
			results: e.results.map(withoutPartition),
		};
	}
}

function withoutPartition(result: TransactWriteOperationResult): TransactWriteOperationResult {
	if (result.outcome !== "rejected") {
		return result;
	}
	const { partitionIndex: _partitionIndex, ...rest } = result;
	return rest;
}

/** The total wait of `writeOutcomeWithClockRetry`. It must stay well below the test timeout. */
const CLOCK_RETRY_BUDGET_MS = 3_000;

/**
 * Sends a transaction write, and sends it again after a cancel that a clock of the local runtime
 * caused: `timestamp_conflict` or `clock_skew`.
 *
 * On the two-phase path, the coordinator stamps the transaction with its own clock. A partition
 * refuses a stamp that is not above the stamp of the item (`timestamp_conflict`), or a stamp that
 * is more than `maxClockSkewMs` ahead of the partition clock (`clock_skew`). In local workerd the
 * clock of a Durable Object moves only at its I/O, so under the load of the full suite the clock of
 * one Durable Object can stay more than a second behind the clock of another, and a stamp that the
 * same wall clock made in order can arrive out of order. A cancelled transaction applies nothing,
 * thus a new attempt is safe.
 * A cancel for any other reason returns at once.
 *
 * The wait between attempts doubles from 2 ms to at most 250 ms, and the waits stop after
 * `CLOCK_RETRY_BUDGET_MS` in total. The helper adds up its own waits and does not read the clock,
 * because the clock is what can go back.
 *
 * A request with a `clientRequestToken` is refused: a replay of that token returns the same cancel.
 */
export async function writeOutcomeWithClockRetry(db: FokosDB, request: TransactWriteItemsOptions): Promise<WriteOutcome> {
	expect(request.clientRequestToken, "a replay of a token returns the same cancel").toBeUndefined();
	let outcome = await writeOutcome(db.transactWriteItems(request));
	let waitMs = 2;
	let waitedMs = 0;
	while (waitedMs < CLOCK_RETRY_BUDGET_MS && isClockCancel(outcome)) {
		await new Promise((resolve) => setTimeout(resolve, waitMs));
		waitedMs += waitMs;
		waitMs = Math.min(waitMs * 2, 250);
		outcome = await writeOutcome(db.transactWriteItems(request));
	}
	return outcome;
}

const CLOCK_CANCEL_CODES: ReadonlySet<string> = new Set(["timestamp_conflict", "clock_skew"]);

function isClockCancel(outcome: WriteOutcome): boolean {
	return (
		outcome.outcome === "cancelled" && outcome.results.some((op) => op.outcome === "rejected" && CLOCK_CANCEL_CODES.has(op.reason.code))
	);
}

export type MakeDBOptions = {
	singlePartitionFastPath?: boolean;
	maxSizeMb?: number;
	rootTreesN?: number;
	coordinatorRootsN?: number;
	/** Fixes the table name. Routing is a pure function of it, so two clients built with the same
	 *  name share one topology. Omit it for a table no other test touches. */
	tableName?: string;
	/**
	 * Puts the table on `ControlledPartitionDO` and `ControlledTransactionCoordinatorDO`, so that a
	 * test can use their test controls. The coordinator pool defaults to one root coordinator, which
	 * `controlledCoordinator` reaches.
	 */
	controlled?: boolean;
	retry?: FokosDBRetryOptions;
	partitionMigratingRetryDeadlineMs?: number;
	topologyRefreshMs?: number;
	topologyRefreshTimeoutMs?: number;
	routingHashBaseSeed?: string;
	/** The key size limits of the table. */
	limits?: FokosDBLimitOverrides;
};

/** A client over its own table, so no two tests share partitions. */
export function makeDB(opts?: MakeDBOptions) {
	const { maxSizeMb, rootTreesN, tableName, controlled, limits, ...dbOptions } = opts ?? {};
	const { coordinatorRootsN, ...clientOptions } = dbOptions;
	return new FokosDB({
		table: {
			name: tableName ?? `txtest.${crypto.randomUUID()}`,
			rootTreesN: rootTreesN ?? 100,
			hashSplitN: 2,
			coordinatorRootsN: coordinatorRootsN ?? (controlled ? 1 : undefined),
		},
		namespaces: controlled
			? testNamespaces("CONTROLLED_PARTITION_DO", "CONTROLLED_TRANSACTION_COORDINATOR_DO")
			: testNamespaces("PARTITION_DO", "TRANSACTION_COORDINATOR_DO"),
		rangeSplitN: 2,
		hashSplitConditions: { maxSizeMb: maxSizeMb ?? 100 },
		rangeSplitConditions: { maxSizeMb: 500 },
		limits,
		...clientOptions,
	});
}

/** The router of the partitions of a table, built from the options of the client as FokosDB builds it. */
export function partitionRouter(db: FokosDB): FokosRouter<FokosDBPolicy> {
	const { topology, rangeConfig, policy } = createTableConfig(db.options());
	return new FokosRouter(topology, rangeConfig, policy, undefined, testRoutingHashSeedResolver);
}

export function partitionNameOf(db: FokosDB, key: { hashKey: string; sortKey?: string }): string {
	return partitionRouter(db).rootContext(KeyCodec.encode(key.hashKey)).doName;
}

export function countDistinctPartitions(db: FokosDB, keys: Array<{ hashKey: string; sortKey?: string }>): number {
	const names = new Set<string>();
	for (const k of keys) {
		names.add(partitionNameOf(db, k));
	}
	return names.size;
}

/**
 * Return `count` keys that resolve to DISTINCT partitions, so a transaction over them fans out. With
 * more than one table, the keys are on distinct partitions in each table. All tables use the same
 * seed, but two tables can have a different `rootTreesN`, so one key can be in a different root in each.
 */
export function keysAcrossPartitions(db: FokosDB | FokosDB[], count: number, prefix: string): Key[] {
	const dbs = Array.isArray(db) ? db : [db];
	const seen = dbs.map(() => new Set<string>());
	const keys: Key[] = [];
	for (let i = 0; keys.length < count; i++) {
		const key = { hashKey: `${prefix}-${i}`, sortKey: "sk" };
		const names = dbs.map((d) => partitionNameOf(d, key));
		if (names.every((name, t) => !seen[t].has(name))) {
			names.forEach((name, t) => seen[t].add(name));
			keys.push(key);
		}
	}
	return keys;
}

/**
 * Return `count` keys that all route to the SAME partition, so the fast path applies to the whole set.
 * With more than one table, the keys share one partition in each table.
 */
export function keysInOnePartition(db: FokosDB | FokosDB[], count: number, prefix: string): Key[] {
	const dbs = Array.isArray(db) ? db : [db];
	const MAX_CANDIDATES = 2_000 * dbs.length ** 2;
	const buckets = new Map<string, Key[]>();
	for (let i = 0; ; i++) {
		expect(i, `no partition held ${count} keys within ${MAX_CANDIDATES} candidates`).toBeLessThan(MAX_CANDIDATES);
		const key = { hashKey: `${prefix}-${i}`, sortKey: "sk" };
		const id = dbs.map((d) => partitionNameOf(d, key)).join("|");
		const bucket = buckets.get(id) ?? [];
		bucket.push(key);
		buckets.set(id, bucket);
		if (bucket.length === count) {
			return bucket;
		}
	}
}

/** The `meta` entry of the root partition of `key`, as a transaction answer names it: with no counts. */
export function partitionEntryOf(db: FokosDB, key: Key): PartitionMeta {
	const name = partitionNameOf(db, key);
	return { servedByActorId: db.options().namespaces.partitions.idFromName(name).toString(), servedByActorName: name, hashDepth: 0 };
}

/** The stub and route context of the partition that owns `key`, in the namespace of the table. */
export function owningPartition(db: FokosDB, key: Key) {
	const pCtx = partitionRouter(db).rootContext(KeyCodec.encode(key.hashKey));
	const stub = testPartitionStubOf(pCtx);
	return { stub, rpc: openedRpc(stub), pCtx };
}

/** The test controls of the partition that owns `key`. The table must be `controlled`. */
export function controlledPartition(db: FokosDB, key: Key): DurableObjectStub<ControlledPartitionDO> {
	expect(db.options().namespaces.partitions, "a test control needs a table made with { controlled: true }").toBe(
		testNamespaces("CONTROLLED_PARTITION_DO").partitions,
	);
	return env.CONTROLLED_PARTITION_DO.getByName(partitionNameOf(db, key));
}

/**
 * Lets the partition that owns each of `keys` accept a transaction stamp of any distance ahead of
 * its clock. In local workerd the clock of a Durable Object moves only at its I/O, so under load it
 * can stay more than `maxClockSkewMs` behind the clock of a coordinator, and the prepare then
 * answers `clock_skew`. A test that is not about the clock uses this, and a test with a
 * `clientRequestToken` needs it: a cancelled token cannot be retried. The tests of the check give
 * the participant their own clocks. The table must be `controlled`.
 */
export async function acceptAnyClockSkew(db: FokosDB, keys: Key[]): Promise<void> {
	const partitions = new Map<string, DurableObjectStub<ControlledPartitionDO>>();
	for (const key of keys) {
		partitions.set(partitionNameOf(db, key), controlledPartition(db, key));
	}
	await Promise.all([...partitions.values()].map((partition) => partition.testConfig({ maxClockSkewMs: Number.MAX_SAFE_INTEGER })));
}

/**
 * The requests of `op` that the partition of each key received, in one list. A partition that owns
 * two of the keys counts once.
 */
export async function txCalls<Op extends TxOp>(db: FokosDB, keys: Key[], op: Op): Promise<TxRequest<Op>[]> {
	const partitions = new Map(keys.map((key) => [partitionNameOf(db, key), controlledPartition(db, key)]));
	return (await Promise.all([...partitions.values()].map((p) => recordedTxCalls(p, op)))).flat();
}

/** The configuration of the coordinator group of a table, built as FokosDB builds it: `fokos.tc.<tableName>.<fp>`. */
export function coordinatorTableConfig(db: FokosDB): FokosDBTableConfig {
	const table = createTableConfig(db.options());
	const shardGroup = coordinatorShardGroup(table.topology, table.policy.nsFp);
	return { ...table, topology: { ...table.topology, shardGroup, rootTreesN: db.options().table.coordinatorRootsN } };
}

/** The router of the coordinator group of a table. */
export function coordinatorRouter(db: FokosDB): FokosRouter<FokosDBPolicy> {
	const { topology, rangeConfig, policy } = coordinatorTableConfig(db);
	return new FokosRouter(topology, rangeConfig, policy, undefined, testRoutingHashSeedResolver);
}

/** The test controls of the one root coordinator of a `controlled` table. */
export function controlledCoordinator(db: FokosDB): DurableObjectStub<ControlledTransactionCoordinatorDO> {
	const { coordinatorRootsN } = db.options().table;
	expect(db.options().namespaces.transactionCoordinators, "a test control needs a table made with { controlled: true }").toBe(
		testNamespaces("PARTITION_DO", "CONTROLLED_TRANSACTION_COORDINATOR_DO").transactionCoordinators,
	);
	expect(coordinatorRootsN, "the coordinator test controls need a pool of one root coordinator").toBe(1);
	return env.CONTROLLED_TRANSACTION_COORDINATOR_DO.getByName(coordinatorRouter(db).allRoots()[0].doName);
}

/**
 * Holds a two-phase transaction lock on `key` and returns the release. The prepare stamps the
 * partition's own clock, so it always orders above the writes that seeded the item.
 */
export async function holdPendingLock(
	db: FokosDB,
	key: Key,
	item: Omit<TransactionItem, "opIndex" | "hashKey" | "sortKey">,
): Promise<() => Promise<unknown>> {
	const { rpc, pCtx } = owningPartition(db, key);
	const transactionId = crypto.randomUUID();
	const keys = { hashKey: KeyCodec.encode(key.hashKey), sortKey: KeyCodec.encode(key.sortKey) };
	// A write in the same millisecond stamps the item with the same timestamp, and the prepare then gets
	// `timestamp_conflict`. The timer moves the clock past that millisecond.
	await new Promise((resolve) => setTimeout(resolve, 2));
	const res = await rpc.txPrepare(pCtx, {
		transactionId,
		coordinator: testCoordinatorRef(),
		transactionTimestamp: txOrderTimestampNow(Date.now()),
		items: [{ opIndex: 0, ...keys, ...item }],
	});
	expect(res).toMatchObject({ outcome: "accepted" });
	return () => rpc.txCancel(pCtx, { transactionId, items: [keys] });
}

/**
 * Runs `read`, a two-phase `transactGetItems`, and runs `between` inside the partition that owns
 * `key` after its phase-one read and before that answer returns. `between` calls the DO instance
 * directly, so the second phase sees a real committed mutation. The table must be `controlled`.
 */
export async function betweenPhases<T>(
	db: FokosDB,
	key: Key,
	between: (instance: FokosDBPartitionDO, state: DurableObjectState, pCtx: FokosDBRouteContext) => Promise<void>,
	read: () => Promise<T>,
): Promise<T> {
	const partition = controlledPartition(db, key);
	const { pCtx } = owningPartition(db, key);
	await partition.testHoldReadPhase();
	try {
		const result = read();
		// The caller gets a failure of the read from the `await` below.
		result.catch(() => {});
		await vi.waitFor(async () => expect(await partition.testReadPhaseParked()).toBe(true), { timeout: 5000, interval: 10 });
		await runInDurableObject(partition, (instance: FokosDBPartitionDO, state: DurableObjectState) => between(instance, state, pCtx));
		await partition.testReleaseReadPhase();
		return await result;
	} finally {
		await partition.testReleaseReadPhase();
	}
}
