/**
 * Small primitives shared by the FokosDBPartitionDO suites: isolated partition setup, key encoding,
 * the admin actions, and log capture. Split, migration, and promotion drivers live in
 * `partition-harness.ts`.
 */
import { listDurableObjectIds, runInDurableObject } from "cloudflare:test";
import { env } from "cloudflare:workers";
import { vi } from "vitest";
import invariant from "../../src/shared/invariant.js";
import { testCoordinatorContext, testPartitionStub } from "../stub-helpers.js";
import { partitionRoutingHashOf, testRoutingHashSeedResolver } from "../routing-hash.js";
import { DEFAULT_STALE_TRANSACTION_MS } from "../../src/shared/transaction-limits.js";
export { conditionTree } from "../../src/shared/expression/test-fixtures.js";
import {
	createTableConfig,
	materializationTableConfig,
	type FokosTableIdentity,
	type FokosTableOptions,
} from "../../src/shared/partition-context.js";
import type { FokosDBRouteContext } from "../../src/protocol/fokosdb/policy.js";
import { materializationStubByName } from "../../src/shared/do-stubs.js";
import {
	testNamespaces,
	testResolver,
	type MaterializationNamespaceKey,
	type PartitionNamespaceKey,
	type TransactionCoordinatorNamespaceKey,
} from "../namespaces.js";
import type { FokosDBMaterializationDO } from "../../src/server/materialization/do-materialization.js";
import { KeyCodec } from "../../src/sharding/key-codec.js";
import { FokosRouter } from "../../src/sharding/router.js";
import type { FokosDBPartitionDO, PartitionOps } from "../../src/server/do-partition.js";
import type { FokosAdminTarget, RepartitionKind } from "../../src/protocol/sharding/control.js";
import { FOKOS_PROTOCOL_LEVEL } from "../../src/protocol/sharding/level.js";
import { callFokosRpc } from "../../src/sharding/client.js";
import { isHashPartition, PartitionIdHelper } from "../../src/sharding/partition-id.js";
import { refOf } from "../../src/sharding/route-context.js";
import type { DeleteItemsByQueryRpcResponse, ItemRpcPartitions, LeafMetrics } from "../../src/protocol/fokosdb/items.js";
import { PartitionStore } from "../../src/shared/partition/partition-store.js";
import type { TransactionItem } from "../../src/protocol/fokosdb/transactions.js";
import type { QueryItemsResult, SinglePartitionMeta } from "../../src/shared/types.js";
import type { PartitionMeta } from "../../src/protocol/fokosdb/meta.js";
import type { FokosEnvelope } from "../../src/protocol/sharding/envelope.js";
import { answerMeta } from "../../src/shared/partition-meta.js";
import { inspectAll } from "../inspect.js";

export const kb = (s?: string) => KeyCodec.encodeOptional(s);

// ─── opening the envelope ─────────────────────────────────────────────────────

/**
 * A partition response as a test reads it: the entries of an item or a query response folded into
 * `meta`, with the names from the routing of the envelope, as `db.ts` builds the public meta. A
 * transaction response keeps its wire list, and any other response is the value itself.
 */
export type Opened<R> = R extends { partitions: LeafMetrics[]; nextCursor: unknown }
	? Omit<R, "partitions"> & { meta: QueryItemsResult["meta"] }
	: R extends DeleteItemsByQueryRpcResponse
		? Omit<R, "partitions"> & { meta: { forwardCount: number; partitions: PartitionMeta[] } }
		: R extends { partitions: ItemRpcPartitions }
			? Omit<R, "partitions"> & { meta: SinglePartitionMeta }
			: R;

export function opened<R>(envelope: FokosEnvelope<R>): Opened<R> {
	const { value, routing } = envelope;
	if (typeof value !== "object" || value === null || !("partitions" in value)) {
		return value as Opened<R>;
	}
	const { partitions, ...rest } = value as {
		partitions: Array<LeafMetrics | ItemRpcPartitions[number]>;
		nextCursor?: unknown;
		rowsReturned?: number;
	};
	// An item or a query entry has counts. A transaction entry has none.
	if (partitions[0]?.rowsRead === undefined) {
		return value as Opened<R>;
	}
	const meta = answerMeta(partitions, routing);
	if ("nextCursor" in rest) {
		return { ...rest, meta: { ...meta, rowsReturned: rest.rowsReturned } } as Opened<R>;
	}
	return { ...rest, meta } as Opened<R>;
}

/** The node of the partition that executed the request, which an item RPC has exactly one of. */
export function executedBy(envelope: FokosEnvelope<unknown>) {
	const nodes = envelope.routing.servedBy.filter((node) => node.role === "executed");
	invariant(nodes.length === 1, `expected one executing partition, got ${nodes.map((n) => n.ref.doName).join(", ")}`);
	return nodes[0];
}

/** The bounded ancestor boundaries the executing range partition reported, or none. */
export function rangeAncestorsOf(envelope: FokosEnvelope<unknown>) {
	return executedBy(envelope)._rangeAncestors ?? [];
}

/** The RPC surface of a partition stub with every envelope opened. */
export type OpenedPartitionRpc = {
	[K in keyof PartitionOps]: (...args: Parameters<FokosDBPartitionDO[K]>) => Promise<Opened<PartitionOps[K]["res"]>>;
};

export function openedRpc(stub: DurableObjectStub<FokosDBPartitionDO>): OpenedPartitionRpc {
	return new Proxy({} as OpenedPartitionRpc, {
		get:
			(_target, op: keyof PartitionOps) =>
			async (...args: unknown[]) =>
				opened(await (stub[op] as (...a: unknown[]) => Promise<FokosEnvelope<unknown>>)(...args)),
	});
}

/**
 * Stamps the request-order opIndex onto prepare and single-shot items, as db.ts and the transaction
 * coordinator do for a real request. Every result carries the index back, so a test that omits it
 * would not exercise the merge the production paths run.
 */
export function withOpIndex(items: Omit<TransactionItem, "opIndex">[]): TransactionItem[] {
	return items.map((item, i) => ({ ...item, opIndex: i }));
}

/** The keys of the lock rows of one transaction on one partition, as `"<hash>/<sort>"`, sorted. */
export async function lockKeys(stub: DurableObjectStub<FokosDBPartitionDO>, transactionId: string): Promise<string[]> {
	return (await inspectAll(stub, "locks", { transactionId }))
		.map((lock) => `${new TextDecoder().decode(lock.hashKey)}/${new TextDecoder().decode(lock.sortKey)}`)
		.sort();
}

// ─── the admin actions ────────────────────────────────────────────────────────

/** True when a request started the Durable Object `doName` of the default partition namespace. */
export async function started(doName: string): Promise<boolean> {
	const id = env.PARTITION_DO.idFromName(doName);
	return (await listDurableObjectIds(env.PARTITION_DO)).some((each) => each.equals(id));
}

/** A partition stub, or a partition instance in `runInDurableObject`. */
type FokosRpcTarget = Parameters<typeof callFokosRpc>[0];

/** The fields of an admin request to the partition of `ctx`. A root also sends `ctx`, so a root with no identity stores it. */
function adminRequestTo(ctx: FokosDBRouteContext) {
	const root = isHashPartition(ctx) && PartitionIdHelper.depth(ctx.partitionId) === 0;
	return { protocol: FOKOS_PROTOCOL_LEVEL, target: refOf(ctx), ...(root ? { rootContext: ctx } : {}) };
}

/**
 * The `repartitionStatus` answer of the partition that `at` names, sent to the partition of `ctx`. The
 * default `at` is that partition. Null when a partition that is not a root has no identity.
 */
export async function repartitionStatus(stub: FokosRpcTarget, ctx: FokosDBRouteContext, at?: FokosAdminTarget) {
	return await callFokosRpc(stub, "repartitionStatus", { ...adminRequestTo(ctx), at: at ?? { kind: "partition", ref: refOf(ctx) } });
}

/** Sends an admin `requestRepartition` of `repartition` at `at` to the partition of `ctx`. */
export async function requestRepartition(
	stub: FokosRpcTarget,
	ctx: FokosDBRouteContext,
	repartition: RepartitionKind,
	at: FokosAdminTarget,
) {
	return await callFokosRpc(stub, "requestRepartition", { ...adminRequestTo(ctx), repartition, at, origin: "admin" });
}

/**
 * The options of a test table. The fields of `table` are flat, next to the other options. `ns`, `nsTx`
 * and `nsMat` name the `env` bindings of the namespaces, when the options give no `namespaces`.
 */
export type PartitionOptions = Partial<
	Omit<FokosTableIdentity, "name" | "coordinatorRootsN"> &
		Omit<FokosTableOptions, "table"> & {
			tableName: string;
			ns: PartitionNamespaceKey;
			nsTx: TransactionCoordinatorNamespaceKey;
			nsMat: MaterializationNamespaceKey;
		}
>;

export function makeStub(opts?: PartitionOptions) {
	const { tableName, ns, nsTx, nsMat, rootTreesN, hashSplitN, jurisdiction, namespaces, ...rest } = opts ?? {};
	const base = createTableConfig({
		table: {
			name: tableName ?? `test.${crypto.randomUUID()}`,
			rootTreesN: rootTreesN ?? 1,
			hashSplitN: hashSplitN ?? 2,
			jurisdiction,
		},
		namespaces: namespaces ?? testNamespaces(ns, nsTx, nsMat ?? (rest.captureChanges ? "MATERIALIZATION_DO" : undefined)),
		rangeSplitN: 2,
		hashSplitConditions: { maxSizeMb: 100 },
		rangeSplitConditions: { maxSizeMb: 500 },
		...rest,
	});
	const ctx = new FokosRouter(base.topology, base.rangeConfig, base.policy, base.policyVersion, testRoutingHashSeedResolver).rootContext(
		kb("dummyHashKey"),
	);
	const stub = testPartitionStub(ctx.doName, ns);
	return { ctx, stub, rpc: openedRpc(stub) };
}

/** A structured log entry as the partition DO writes it to console.error. */
export type LoggedEntry = { message?: string; transactionId?: string; [key: string]: unknown };

/**
 * Silences console.error for the test and collects what was written, so a test can assert on the
 * DO's structured logs without the entries reaching the run output.
 */
export function captureConsoleError() {
	const spy = vi.spyOn(console, "error").mockImplementation(() => {});
	return {
		spy,
		/** Every entry logged with this `message`, in the order it was logged. */
		withMessage(message: string): LoggedEntry[] {
			return spy.mock.calls.map(([entry]) => entry as LoggedEntry).filter((log) => log.message === message);
		},
	};
}

/** The materialization root that owns `hashKey`, from the route context of a base partition of the same table. */
export function materializationOf(base: FokosDBRouteContext, hashKey: string): DurableObjectStub<FokosDBMaterializationDO> {
	const mat = materializationTableConfig(
		{ topology: base.topology, rangeConfig: base.rangeConfig, policy: base.policy, policyVersion: base.policyVersion },
		base.policy.nsFp,
	);
	const ctx = new FokosRouter(mat.topology, mat.rangeConfig, mat.policy, mat.policyVersion, testRoutingHashSeedResolver).rootContext(
		kb(hashKey),
	);
	return materializationStubByName(testResolver, ctx, ctx.doName);
}

/**
 * The `vi.waitFor` options for a base change to reach a materialization partition or a target. The
 * change goes through two or three Durable Objects, and while the full suite runs, that can take more
 * than the default 1 s.
 */
export const TARGET_WAIT = { timeout: 5_000, interval: 10 };

/** The latest image of one base item in a materialization partition, or undefined when it has none. */
export async function latestImage(
	stub: DurableObjectStub<FokosDBMaterializationDO>,
	hashKey: string,
	sortKey = "s",
): Promise<{ revision: number; deleted: boolean; data: SqlStorageValue } | undefined> {
	return await runInDurableObject(stub, (_instance: FokosDBMaterializationDO, state: DurableObjectState) => {
		const row = state.storage.sql
			.exec<{
				revision: number;
				deleted_at_ms: number | null;
				data: SqlStorageValue;
			}>(`SELECT revision, deleted_at_ms, data FROM latest_items WHERE base_hk = ? AND base_sk = ?`, kb(hashKey), kb(sortKey))
			.toArray()[0];
		return row && { revision: row.revision, deleted: row.deleted_at_ms !== null, data: row.data };
	});
}

/**
 * Writes one lock row of `transactionId` directly into the storage of a partition, as a prepare that
 * the coordinator never finished leaves it. The lock is unguarded unless `guardedAt` is given, and
 * its first recovery is due `DEFAULT_STALE_TRANSACTION_MS` after `createdAt`.
 */
export function insertLock(
	state: DurableObjectState,
	transactionId: string,
	options?: {
		hashKey?: string;
		sortKey?: string;
		operation?: "put" | "check";
		data?: string;
		createdAt?: number;
		transactionTimestamp?: number;
		guardedAt?: number | null;
		coordinatorDoName?: string;
	},
): PartitionStore {
	const createdAt = options?.createdAt ?? Date.now() - 10_000;
	const operation = options?.operation ?? "put";
	const hashKey = kb(options?.hashKey ?? `lock-${transactionId}`);
	const store = new PartitionStore(state.storage);
	store.insertPendingLock({
		routingHash: partitionRoutingHashOf(state)(hashKey),
		hk: hashKey,
		sk: kb(options?.sortKey ?? "sk"),
		transaction_id: transactionId,
		transaction_ts: options?.transactionTimestamp ?? createdAt,
		operation,
		op_list: [[0, operation]],
		data: operation === "put" ? (options?.data ?? "value") : null,
		kind: operation === "put" ? "text" : null,
		ttl_epoch_utc_seconds: null,
		coordinator_json: JSON.stringify({
			v: 1,
			doName: options?.coordinatorDoName ?? testCoordinatorContext().doName,
			idempotencyToken: `token-${transactionId}`,
		}),
		created_at: createdAt,
		guarded_at: options?.guardedAt ?? null,
		next_recovery_at: createdAt + DEFAULT_STALE_TRANSACTION_MS,
	});
	return store;
}
