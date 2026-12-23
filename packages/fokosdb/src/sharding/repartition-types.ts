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
import type { KeyBytes, RoutingHash } from "../protocol/sharding/keys.js";
import type { FokosPartitionRef, RangeAncestorInfo } from "../protocol/sharding/route-context.js";
import type {
	FokosCopyChoice,
	FokosCopyMethod,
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
		/** The copy choice of the request. Absent: the `repartitionCopy` setting at the plan step. */
		copy?: FokosCopyChoice;
	};
	planned: null | {
		/** The depth the targets receive. A range split's children, or 0 for a promotion's range root. */
		rangeDepth?: number;
		rangeAncestors?: RangeAncestorInfo[];
		/** The copy method of each target. A target can still change to `pages`. Absent: `pages`. */
		copy?: FokosCopyMethod;
		/** The start of `copying`, in milliseconds since the Unix epoch. The deadlines of that state count from it. */
		copyingSince?: number;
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
 * `staging` exists only for a target that restored a snapshot of its source. The target has the data of
 * its slice there, and `prepare` holds the work that is left before it can own the slice.
 *
 * `source` is a reference: the target reaches the source through its own stored route context, so
 * it needs no stored remote context. It has no DO name: the source is in the shard group of the
 * target, so the target makes the DO name from that group and the partition ID.
 */
export type FokosImportRecord = {
	schema: 3;
	state: FokosImportState;
	/** How this target gets its data. It changes only from `snapshot` to `pages`. */
	copy: FokosCopyMethod;
	/** The current prepare phase in `staging`, and the position in it. Null when the target is prepared, and in each other state. */
	prepare: { phase: FokosPreparePhase; cursor: unknown } | null;
	repartitionId: string;
	source: Pick<FokosPartitionRef, "partitionId">;
	slice: FokosSlice;
	cursor: FokosMigrationCursor | null;
	attempts: number;
	nextAttemptAt: number;
	updatedAt: number;
};

/**
 * The phases that prepare a restored snapshot, in order:
 *
 * - `sharding`: the runtime deletes the copied repartition state that is not for this target.
 * - `fix`: the host changes its small tables to the state that a page copy gives.
 * - `headroom`: the host deletes rows of other partitions until the database has free space for writes.
 */
export type FokosPreparePhase = "sharding" | "fix" | "headroom";

/**
 * The KV value that a restore writes over the snapshot, under `__fokos/fork`. With it, the constructor knows
 * that the storage is a copy of the storage of the source. A restore takes only a small value, so the target
 * reads its identity from the copied repartition rows.
 */
export type FokosForkMarker = {
	schema: 1;
	repartitionId: string;
};

/**
 * The state of the trim, under `__fokos/trim`: the delete of the rows that the snapshot has and that this
 * partition does not own. The record exists from the restore until the host has no trim work left.
 */
export type FokosTrimRecord = {
	schema: 1;
	/** Data of the host: the position of the next step. Null is the start. */
	cursor: unknown;
	/** The size of the database at the restore. */
	startSize: number;
	/** The earliest time of the next background step. Requests run in the time between two steps. */
	nextStepAt: number;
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
export type FokosPartitionControlRpc = FokosShardingRpcCaller<
	"init" | "fork" | "forkReady" | "startImport" | "migrationPull" | "migrationAck" | "executeLocal"
>;

/** The actions the flow itself calls. It never reads through a peer; the runtime owns that path. */
export type FokosRepartitionPeer = FokosShardingRpcCaller<"init" | "fork" | "forkReady" | "startImport" | "migrationPull" | "migrationAck">;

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
	/** Absent: a target of this host never restores a snapshot, and each target uses the page copy. */
	fork?: MigrationForkHost;
}

/**
 * The part of the host in the copy by snapshot. A target that restored a snapshot has every row of its source.
 * `fixStep` and `trimStep` are bounded, synchronous steps that run inside a transaction of the runtime, and the
 * runtime stores `nextCursor` in the same transaction. A null cursor starts, and a null `nextCursor` ends.
 */
export interface MigrationForkHost {
	/** An estimate of the storage bytes of one routingHash. The `auto` copy choice compares it with the database size. */
	promotionBytes(routingHash: RoutingHash): number;
	/**
	 * Changes each table except the item rows to the state that a page copy gives. It runs before the target
	 * owns its slice, so its work must depend on the size of the small tables only, not on the number of items.
	 */
	fixStep(cursor: unknown, input: FokosForkInput): { nextCursor: unknown };
	/**
	 * Deletes a chunk of the item rows that the target does not own. The delete is not a change of the data:
	 * the item still exists on its owner. After `foreignRowsLeft` is false, the host can still return a cursor,
	 * for work that must not delay the cutover.
	 */
	trimStep(cursor: unknown, input: FokosForkInput): { nextCursor: unknown; foreignRowsLeft: boolean };
}

export type FokosForkInput = {
	slice: FokosSlice;
	/** The storage interval of the target. A row outside it belongs to another partition. */
	interval: FokosStorageInterval;
	/** True for a key that the target owns. It is false for a key of an inherited promotion inside `interval`. */
	belongsToTarget: (key: RouteKey) => boolean;
	/**
	 * The first inherited promotion of `interval` after `routingHash`, or the first one for null. A range tree
	 * owns each row of its routingHash.
	 */
	nextInheritedPromotion: (after: RoutingHash | null) => RoutingHash | null;
	/** The maximum number of rows and of item bytes of the step. */
	budget: { rows: number; bytes: number };
	/** The `DurableObjectId` of the source, in hex. */
	sourceActorId: string;
};
