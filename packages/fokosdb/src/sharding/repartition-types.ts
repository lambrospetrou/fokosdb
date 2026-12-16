/**
 * The wire types of the repartition protocol, and the boundary between the flow and its application.
 *
 * The flow moves ownership. It knows about repartitions, targets, slices and route overrides, and it
 * knows nothing about items, locks or any other data the application stores. That data crosses in the
 * `host` migration phase, behind an opaque cursor and an opaque page that the flow passes through
 * without reading, which is what lets a later runtime package keep the flow unchanged while an
 * application defines its own streams.
 */
import type { FokosMigrationPageBudget } from "./runtime-config.js";
import type { KeyBytes } from "../protocol/sharding/keys.js";
import type { FokosPartitionRef, RangeAncestorInfo } from "../protocol/sharding/route-context.js";
import type {
	FokosImportState,
	FokosMigrationCursor,
	FokosShardingAction,
	FokosShardingActions,
	FokosSlice,
} from "../protocol/sharding/control.js";
import type { FokosStorageInterval } from "./runtime-types.js";

/** A point route key. The sharding layer routes on these two values only. */
export type RouteKey = { hashKey: KeyBytes; sortKey: KeyBytes };

// ─── the source plan ─────────────────────────────────────────────────────────

/**
 * The head of the plan chain of one repartition, under `__fokos/repartition/<id>/plan/00000001`.
 *
 * The queue transaction writes it with the `queued` row, so the host policy and data of queue time
 * survive a crash and reach every later hook unchanged. Planning fills `planned`. Cutover retains the
 * head. The final cleanup transaction deletes the chain before it writes `cleaned`.
 *
 * Target references and slices are not repeated here: the target rows hold them, and the mutable
 * split thresholds are never stored, because a router rebuilds every forwarded context from its own
 * current context.
 *
 * Version 1 has one item. A later version can write another object first and then set `nextKey` to
 * its key in the same transaction. Readers follow keys until `nextKey` is null.
 */
export type FokosStoredRepartitionPlan<TPolicy = unknown> = {
	schema: 1;
	queue: {
		policy: TPolicy;
		data?: unknown;
	};
	planned: null | {
		/** The depth the targets receive. A range split's children, or 0 for a promotion's range root. */
		rangeDepth?: number;
		rangeAncestors?: RangeAncestorInfo[];
	};
	/** The key of the next plan item. Version 1 always stores null. */
	nextKey: string | null;
};

// ─── the target import record ────────────────────────────────────────────────

/**
 * The target's whole durable import state, under the KV key `__fokos/import`.
 *
 * `imported` is persisted BEFORE the target acknowledges its source, so a crash or a lost reply
 * causes another acknowledgement attempt rather than a silent loss. `active` means the source
 * accepted that acknowledgement.
 *
 * `source` is a reference: the target reaches the source through its own stored route context, so
 * it needs no stored remote context. It has no DO name: the source is in the shard group of the
 * target, so the target makes the DO name from that group and the partition ID.
 */
export type FokosImportRecord = {
	schema: 2;
	state: FokosImportState;
	repartitionId: string;
	source: Pick<FokosPartitionRef, "partitionId">;
	slice: FokosSlice;
	cursor: FokosMigrationCursor | null;
	attempts: number;
	nextAttemptAt: number;
	updatedAt: number;
};

/**
 * The one control-plane RPC method, restricted to the actions `A`. Workers RPC stub types drop the
 * type parameter of a method, so a caller of a stub uses `callFokosRpc` to keep the result type.
 */
export interface FokosShardingRpcCaller<A extends FokosShardingAction = FokosShardingAction> {
	fokosRpc<K extends A>(action: K, req: FokosShardingActions[K]["req"]): Promise<FokosShardingActions[K]["res"]>;
}

/**
 * The control-plane surface. A host implements `fokosRpc` by delegation to its runtime, and the
 * runtime calls only `fokosRpc` on a peer of the host's own class.
 */
export interface FokosShardingRpc extends FokosShardingRpcCaller {
	alarm(info?: AlarmInvocationInfo): Promise<void>;
}

/** Everything one partition calls on another to run a repartition. */
export type FokosPartitionControlRpc = FokosShardingRpcCaller<"init" | "startImport" | "migrationPull" | "migrationAck" | "executeLocal">;

/** The four actions the flow itself calls. It never reads through a peer; the runtime owns that path. */
export type FokosRepartitionPeer = FokosShardingRpcCaller<"init" | "startImport" | "migrationPull" | "migrationAck">;

// ─── the application boundary ────────────────────────────────────────────────

/**
 * The application's half of the migration. `buildPage` reads the source; `applyPage` writes the
 * target inside the page transaction, so it must be synchronous and must not await.
 *
 * Both the cursor and the page are opaque to the flow. The host decides how many streams it has and
 * what each page carries; it ends the phase by answering with a null cursor.
 *
 * `belongsToTarget` is the ownership function of the slice, and the host must filter its rows with
 * it. For a `hash_child` slice it returns false for a hash key whose routingHash has a terminal
 * route override, because a range tree owns that routingHash; the child receives the override
 * pointer and no data copy. For a `range` slice it tests the routingHash and the composite
 * interval `[start, end)`. For a `promoted_routing_hash` slice it tests the routingHash.
 *
 * `budget` holds the active page budgets of the runtime. The host keeps each page inside them.
 *
 * `interval` is the storage interval of the target, its scope after the cutover. Every row of the
 * slice is inside it, so the host reads the interval in storage order and filters each row with
 * `belongsToTarget`. The host must not compute the interval from the slice alone: a hash-child slice
 * has no root and no ancestor path.
 *
 * To read only the interval, the host keeps its rows in the storage order `(routingHash, hk, sk)`:
 * the first key column is `routingHashForKey(hk)`, then the encoded hash key, then the encoded sort
 * key. An edge with no `hk` or `sk` has the empty key there, the minimum. The host then seeks to the
 * start of the interval and stops at its end. A host that reads its whole table for each page gives
 * correct pages, but it also reads the rows of every other target.
 *
 * `validatePage` runs on the target before the page transaction, and a throw delays the import with
 * no write. `inSlice` is true for a key in the slice of the target. It does not read the route
 * overrides, so it accepts each key that `belongsToTarget` accepts, and some more.
 */
export interface MigrationHost {
	buildPage(
		cursor: unknown,
		slice: FokosSlice,
		belongsToTarget: (key: RouteKey) => boolean,
		budget: FokosMigrationPageBudget,
		interval: FokosStorageInterval,
	): { page: unknown; nextCursor: unknown };
	applyPage(page: unknown, slice: FokosSlice): void;
	validatePage(cursor: unknown, page: unknown, nextCursor: unknown, inSlice: (key: RouteKey) => boolean): void;
}
