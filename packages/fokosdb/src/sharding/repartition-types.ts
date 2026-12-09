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
import type { RoutingHash } from "./hash-primitives.js";
import type { KeyBytes } from "./key-codec.js";
import type { FokosPartitionRef, FokosRouteContext } from "./route-context.js";
import type { RangeAncestorInfo } from "./types.js";
import type { PromotedKeyCursor, RepartitionKind, RepartitionState, TargetInitialization } from "./sharding-store.js";
import type { FokosSlice } from "./repartition-slice.js";
import type { FokosEnvelope, FokosRequestPromotionResult, FokosStorageInterval } from "./runtime-types.js";

export type { FokosPartitionRef, FokosSlice };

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

export type FokosImportState = "awaiting_data" | "importing" | "imported" | "active";

/**
 * Where an import has got to. A null record cursor means the start of the `overrides` phase, and a
 * null page cursor means both phases are complete.
 *
 * The `overrides` phase moves the route overrides the flow owns. The `host` phase moves the
 * application's data behind `inner`, which the flow never reads: it starts the phase with `inner:
 * null` and repeats until the host answers with a null cursor.
 */
export type FokosMigrationCursor = { phase: "overrides"; inner: PromotedKeyCursor | null } | { phase: "host"; inner: unknown };

// ─── the control RPCs ────────────────────────────────────────────────────────

export type FokosInitRequest = {
	repartitionId: string;
	source: FokosPartitionRef;
	/** The full route context of the target: its identity plus the source's topology, range config and policy. */
	target: FokosRouteContext<unknown>;
	slice: FokosSlice;
	rangeDepth?: number;
	rangeAncestors?: RangeAncestorInfo[];
};

export type FokosStartImportRequest = {
	repartitionId: string;
	source: FokosPartitionRef;
};

export type FokosMigrationPullRequest = {
	repartitionId: string;
	target: FokosPartitionRef;
	cursor: FokosMigrationCursor | null;
};

export type FokosMigrationAckRequest = {
	repartitionId: string;
	target: FokosPartitionRef;
};

/** One bounded page of one phase. A `host` page also holds exactly one of the host's own streams. */
export type FokosMigrationPage =
	| { phase: "overrides"; overrides: { routingHash: RoutingHash }[]; nextCursor: FokosMigrationCursor | null }
	| { phase: "host"; page: unknown; nextCursor: FokosMigrationCursor | null };

/**
 * One read a still-importing target asks its source to serve, for the slice that target owns. The
 * operation name and the request are opaque here: the source finds the operation in its registry and
 * narrows both.
 */
export type FokosExecuteLocalRequest = { op: string; repartitionId: string; caller: FokosPartitionRef; request: unknown };

/**
 * Queue a key promotion on the partition that owns the key now. `target` is the receiver, validated
 * against its stored identity as a route context is. A router forwards the request to the owner.
 */
export type FokosRequestPromotionRequest = { target: FokosPartitionRef; hashKey: KeyBytes; data?: unknown };

/**
 * The control-plane actions of `FokosShardingRpc.fokosRpc`: the request and the result of each one.
 * The runtime calls only these actions on a peer of the host's own class.
 */
export type FokosShardingActions = {
	init: { req: FokosInitRequest; res: void };
	startImport: { req: FokosStartImportRequest; res: void };
	migrationPull: { req: FokosMigrationPullRequest; res: FokosMigrationPage };
	migrationAck: { req: FokosMigrationAckRequest; res: void };
	executeLocal: { req: FokosExecuteLocalRequest; res: FokosEnvelope<unknown> };
	requestPromotion: { req: FokosRequestPromotionRequest; res: FokosRequestPromotionResult };
	status: { req: FokosStatusRequest; res: FokosStatusPage };
	promotions: { req: FokosPromotionsRequest; res: FokosPromotionsPage };
	prepareDestroy: { req: FokosPrepareDestroyRequest; res: void };
	/** Cancel the schedule, delete all storage, abort. The caller reads the status and every promotions page first. */
	destroy: { req: FokosDestroyRequest; res: void };
};

export type FokosShardingAction = keyof FokosShardingActions;

/** One control-plane call, as the runtime receives it. The action selects the type of the request. */
export type FokosShardingRpcRequest = {
	[A in FokosShardingAction]: { action: A; req: FokosShardingActions[A]["req"] };
}[FokosShardingAction];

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

// ─── the administration view ─────────────────────────────────────────────────

/** One repartition, and one of its targets when it has one. */
export type FokosStatusEntry = {
	/** `routingHash` is the routingHash a promotion moves, and null for a split. */
	repartition: { id: string; seq: number; kind: RepartitionKind; state: RepartitionState; routingHash: RoutingHash | null };
	target: null | {
		index: number;
		ref: FokosPartitionRef;
		initialization: TargetInitialization;
		acknowledged: boolean;
	};
};

export type FokosStatusPage = {
	initialized: boolean;
	destroying: boolean;
	/** The identity of this partition, or null before it has one. */
	ref: FokosPartitionRef | null;
	/** The role of this partition, as `FokosLifecycle.role` gives it, or null before it has an identity. */
	role: "owner" | "router" | null;
	importState: FokosImportState | null;
	/**
	 * The split of this partition, one entry for each target in `target.index` order, or one entry with
	 * no target before the split has targets. Empty when the partition has no split. A partition splits
	 * at most one time, so this list is short. The promotions are in the `promotions` action.
	 */
	split: FokosStatusEntry[];
};

export type FokosStatusRequest = {
	rootContext?: FokosRouteContext<unknown>;
};

/** Resumes the promotions listing strictly after the repartition with this `seq`. */
export type FokosPromotionsCursor = { seq: number };

export type FokosPromotionsRequest = {
	cursor: FokosPromotionsCursor | null;
};

/**
 * One bounded page of the key promotions of a partition, in `seq` order. A promotion has at most one
 * target. A queued promotion has no target yet, and its entry has `target: null`.
 */
export type FokosPromotionsPage = {
	entries: FokosStatusEntry[];
	nextCursor: FokosPromotionsCursor | null;
};

export type FokosPrepareDestroyRequest = {
	rootContext?: FokosRouteContext<unknown>;
};

export type FokosDestroyRequest = Record<string, never>;
