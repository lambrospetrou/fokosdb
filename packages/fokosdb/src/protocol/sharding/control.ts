/**
 * The wire shapes of the control actions of `fokosRpc`. The actions are for the repartition flow, the
 * reads of an importing target, the admin requests, the administration view, and the destroy of a
 * partition.
 */
import type { FokosEnvelope } from "./envelope.js";
import type { FokosCompositeKey, KeyBytes, RoutingHash } from "./keys.js";
import type { FokosPartitionRef, FokosRouteContext, RangeAncestorInfo } from "./route-context.js";
import type { FokosProtocolField } from "./level.js";

/**
 * The part of a source partition's keyspace that one repartition target owns.
 *
 * A target reads through its source until its own copy is complete, and the source answers only for
 * the slice it handed that target. Without the slice the source would serve any key the target
 * asked for, including keys a sibling target owns and keys the source has already promoted away.
 *
 * - `hash_child`: the keys whose routingHash has the digit `childIndex` at `depth`.
 * - `range`: the keys of one routingHash in the immutable composite interval `[start, end)`
 *   of `(hk, sk)` (null = unbounded edge).
 * - `promoted_routing_hash`: every key of one routingHash.
 */
export type FokosSlice =
	| { kind: "hash_child"; childIndex: number; depth: number }
	| { kind: "range"; routingHash: RoutingHash; start: FokosCompositeKey | null; end: FokosCompositeKey | null }
	| { kind: "promoted_routing_hash"; routingHash: RoutingHash };

// ─── the repartition state ───────────────────────────────────────────────────

/** What one repartition moves: every key, one composite interval, or one routingHash. */
export type RepartitionKind = "hash_split" | "range_split" | "key_promotion";

/**
 * The source lifecycle, identical for all three kinds. In `copying`, the targets restore a snapshot of
 * the source, and the source still owns the slice. `completed` means every target acknowledged
 * and source cleanup is pending; `cleaned` means that cleanup finished and is terminal. A split has
 * nothing to reclaim, so it passes through `completed` and reaches `cleaned` on the next pass.
 */
export type RepartitionState = "queued" | "planned" | "copying" | "cutover" | "completed" | "cleaned";

/**
 * How a target gets its data. `pages`: it pulls bounded pages from its source. `snapshot`: it restores a
 * snapshot of the whole storage of its source, and then deletes the rows of the other partitions.
 */
export type FokosCopyMethod = "pages" | "snapshot";

/**
 * The copy method that a caller asks for. `snapshot` applies only when the storage and the host can copy by
 * snapshot, else the method is `pages`. `auto`: `snapshot` for a large slice, else `pages`.
 */
export type FokosCopyChoice = FokosCopyMethod | "auto";

/**
 * What the source knows of the snapshot copy of one target.
 *
 * - `none`: no restore. A target of a page copy keeps this state.
 * - `scheduled`: the target scheduled a restore and restarted.
 * - `restored`: the target restored the snapshot, but it did not prepare the data in time.
 * - `ready`: the target prepared the data.
 * - `pages`: the target could not restore the snapshot, and it uses the page copy.
 */
export type FokosTargetCopyState = "none" | "scheduled" | "restored" | "ready" | "pages";

/** Where one target stands in the source's initialization fan-out. */
export type TargetInitialization = "pending" | "initializing" | "initialized";

/** Scan checkpoint of the route-override stream, in `routing_hash` order. */
export type PromotedKeyCursor = { routingHash: RoutingHash };

/**
 * The states of the import of a target. A page copy goes through `importing`. A target that restored a
 * snapshot of its source goes through `staging`: it has the data, and it prepares it for the cutover.
 */
export type FokosImportState = "awaiting_data" | "importing" | "staging" | "imported" | "active";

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
	/** How this target gets its data. Absent: `pages`. */
	copy?: FokosCopyMethod;
};

/**
 * The `DurableObjectSnapshot` of the platform, which only a storage method reads. The generated types of a
 * Worker have that name only with the snapshot compatibility flag, so a published type cannot use it.
 */
export type FokosSnapshotHandle = object;

/**
 * Asks a target to restore a snapshot of its source, or asks for the result of an earlier restore.
 *
 * - `schedule`: the target schedules the restore of `snapshot` and restarts, so the call ends in an error.
 *   A `status` request then tells whether the restore landed.
 * - `status`: the target answers where it stands. With `final`, a target with no restored data changes to
 *   the page copy, and no later `schedule` restores it.
 */
export type FokosForkRequest = {
	repartitionId: string;
	source: FokosPartitionRef;
} & ({ kind: "schedule"; snapshot: FokosSnapshotHandle } | { kind: "status"; final: boolean });

/**
 * - `ready`: the restored data is prepared, and the source can cut over.
 * - `restored`: the target has the restored data, and still prepares it.
 * - `not_landed`: the target has no restored data. The source can send `schedule` again.
 * - `pages`: the target uses the page copy.
 */
export type FokosForkResult = { outcome: "ready" | "restored" | "not_landed" | "pages" };

/** A target that restored a snapshot tells its source that its data is prepared. */
export type FokosForkReadyRequest = {
	repartitionId: string;
	target: FokosPartitionRef;
};

/** `cutOver` is true when the target owns its slice. When it is false, the target sends the request again later. */
export type FokosForkReadyResult = { cutOver: boolean };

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
 * The source of a repartition.
 *
 * - `admin`: an operator sent a `requestRepartition` request.
 * - `auto`: the runtime queued the repartition itself, for example when the partition grew past its
 *   size cap.
 */
export type FokosRepartitionOrigin = "admin" | "auto";

/**
 * The partition that an admin request is for. There are three kinds of target:
 *
 * - `partition`: the partition with the ID `ref.partitionId`, a hash partition or a range partition.
 *   It needs no key. `ref.doName` must be the DO name of that ID in the shard group.
 * - `hash_leaf`: the hash leaf of the key. This is the hash partition with no hash children whose
 *   interval holds the routingHash of the key. When the key has a promotion, the target is still this
 *   hash partition, not the range tree of the key.
 * - `item_owner`: the partition that owns the item `(hashKey, sortKey)`. This is the partition that a
 *   point read of the item goes to: the range partition of the item when the key has a promotion, else
 *   the hash leaf.
 *
 * When `expectedPartitionId` is set and the target is a different partition, `requestRepartition`
 * queues nothing and answers `expected_partition_mismatch`. `repartitionStatus` ignores it.
 *
 * Each repartition kind takes these targets:
 *
 * - `hash_split`: `partition` with a hash partition ID, or `hash_leaf`.
 * - `key_promotion`: `hash_leaf`.
 * - `range_split`: `partition` with a range partition ID, or `item_owner`.
 */
export type FokosAdminTarget =
	| { kind: "partition"; ref: FokosPartitionRef }
	| { kind: "hash_leaf"; hashKey: KeyBytes; expectedPartitionId?: string }
	| { kind: "item_owner"; hashKey: KeyBytes; sortKey: KeyBytes; expectedPartitionId?: string };

/**
 * The fields of each admin request. The partition that receives the request forwards it down the
 * partition tree until it gets to the partition that `at` names. That partition does the action.
 */
export type FokosAdminRequest = {
	/** The partition that receives this request. The client sets the first one, and each forward sets the next one. */
	target: FokosPartitionRef;
	/** The route context of the root, only when the client sends the request to a root. A root with no identity stores it as its identity. */
	rootContext?: FokosRouteContext<unknown>;
	at: FokosAdminTarget;
};

export type FokosRequestRepartitionRequest = FokosAdminRequest & {
	repartition: RepartitionKind;
	/** A forward does not change it. */
	origin: FokosRepartitionOrigin;
	/** Replaces the `repartitionCopy` setting for this repartition. */
	copy?: FokosCopyChoice;
	/** Data of the host. The runtime does not read it. It stores it in the plan, which each hook of the repartition gets. */
	data?: unknown;
};

/**
 * The answer of `requestRepartition`.
 *
 * - `ref`: the partition that the request got to. For a `partition` target that does not exist, it is
 *   that target.
 * - `queued: true`: the partition queued the new repartition `repartitionId`.
 * - `queued: false`: the partition queued nothing, and `reason` gives the cause. When a repartition
 *   that exists caused the refusal, `repartitionId` and `state` identify it.
 */
export type FokosRequestRepartitionResult =
	| { queued: true; ref: FokosPartitionRef; repartitionId: string; state: RepartitionState }
	| { queued: false; ref: FokosPartitionRef; reason: string; repartitionId?: string; state?: RepartitionState };

/** The request of `repartitionStatus`. It ignores `expectedPartitionId`, because the answer gives the `ref` of the partition. */
export type FokosRepartitionStatusRequest = FokosAdminRequest;

/** The answer of `repartitionStatus`: the repartition state of one partition. It has no item data. */
export type FokosRepartitionStatus = {
	ref: FokosPartitionRef;
	interval:
		| { kind: "hash"; rootIndex: number; path: number[] }
		| { kind: "range"; routingHash: RoutingHash; start: FokosCompositeKey | null; end: FokosCompositeKey | null };
	/** The `policyVersion` of the stored policy: the policy that the partition enforces now. */
	policyVersion: number;
	depth: number;
	role: "owner" | "router";
	destroying: boolean;
	/** The size of the SQLite database of the partition, from `ctx.storage.sql.databaseSize`. */
	databaseSizeBytes: number;
	/** The size above which the partition splits, from the `maxSizeBytes` hook of the host. 0 when the host has no limit. */
	maxSizeBytes: number;
	/** The data import of this partition from `source`. Null when the partition imports no data. */
	import: null | { state: FokosImportState; copy: FokosCopyMethod; source: FokosPartitionRef };
	/**
	 * The delete of the rows of other partitions that a snapshot copy left. `startSizeBytes` is the size of the
	 * database at the restore. Null when no such rows are left.
	 */
	trim: null | { startSizeBytes: number };
	/** The hash split or range split of this partition. Null when the partition has no split. */
	split: null | {
		repartitionId: string;
		kind: "hash_split" | "range_split";
		state: RepartitionState;
		origin: FokosRepartitionOrigin;
		/** Null before the plan step, which selects it. */
		copy: FokosCopyMethod | null;
		/** The time of the queue, in milliseconds since the Unix epoch. */
		queuedAt: number;
		/** The children, in `index` order. The list is empty before the plan step. */
		children: NonNullable<FokosStatusEntry["target"]>[];
	};
	/** The count of key promotions in `queued`, `planned`, `copying`, or `cutover`. */
	unfinishedPromotions: number;
	/**
	 * Only for a `hash_leaf` target. The promotion of the routingHash of the key, or null when it has no
	 * promotion. `rangeRoot` is the root of the range tree of that routingHash.
	 */
	promotion?: null | {
		repartitionId: string;
		state: RepartitionState;
		origin: FokosRepartitionOrigin;
		/** Null before the plan step, which selects it. */
		copy: FokosCopyMethod | null;
		rangeRoot: FokosPartitionRef;
	};
};

/** The request and the result of each control-plane action, without the level of the sender. */
type FokosShardingActionShapes = {
	init: { req: FokosInitRequest; res: void };
	fork: { req: FokosForkRequest; res: FokosForkResult };
	forkReady: { req: FokosForkReadyRequest; res: FokosForkReadyResult };
	startImport: { req: FokosStartImportRequest; res: void };
	migrationPull: { req: FokosMigrationPullRequest; res: FokosMigrationPage };
	migrationAck: { req: FokosMigrationAckRequest; res: void };
	executeLocal: { req: FokosExecuteLocalRequest; res: FokosEnvelope<unknown> };
	requestRepartition: { req: FokosRequestRepartitionRequest; res: FokosRequestRepartitionResult };
	/** Null when the `partition` target does not exist. */
	repartitionStatus: { req: FokosRepartitionStatusRequest; res: FokosRepartitionStatus | null };
	status: { req: FokosStatusRequest; res: FokosStatusPage };
	promotions: { req: FokosPromotionsRequest; res: FokosPromotionsPage };
	prepareDestroy: { req: FokosPrepareDestroyRequest; res: void };
	/** Cancel the schedule, delete all storage, abort. The caller reads the status and every promotions page first. */
	destroy: { req: FokosDestroyRequest; res: void };
};

/**
 * The control-plane actions of `FokosShardingRpc.fokosRpc`: the request and the result of each one.
 * The runtime calls only these actions on a peer of the host's own class. Each request carries the
 * level of its sender.
 */
export type FokosShardingActions = {
	[A in keyof FokosShardingActionShapes]: {
		req: FokosShardingActionShapes[A]["req"] & FokosProtocolField;
		res: FokosShardingActionShapes[A]["res"];
	};
};

export type FokosShardingAction = keyof FokosShardingActions;

/**
 * The admin actions. Only an action in this list is an admin action. The request of each one must be a
 * `FokosAdminRequest`, and the runtime forwards it to the partition that `at` names.
 */
export type FokosAdminAction = "requestRepartition" | "repartitionStatus";

/** The request of the admin action `A`. The type check fails when that request is not a `FokosAdminRequest`. */
export type FokosAdminActionRequest<A extends FokosAdminAction> = AdminRequest<FokosShardingActions[A]["req"]>;
/** Gives `T`. Its constraint makes the type check of `FokosAdminActionRequest`. */
type AdminRequest<T extends FokosAdminRequest> = T;

/** One control-plane call, as the runtime receives it. The action selects the type of the request. */
export type FokosShardingRpcRequest = {
	[A in FokosShardingAction]: { action: A; req: FokosShardingActions[A]["req"] };
}[FokosShardingAction];

// ─── the administration view ─────────────────────────────────────────────────

/** One repartition, and one of its targets when it has one. */
export type FokosStatusEntry = {
	/** `routingHash` is the routingHash a promotion moves, and null for a split. */
	repartition: {
		id: string;
		seq: number;
		kind: RepartitionKind;
		state: RepartitionState;
		routingHash: RoutingHash | null;
		origin: FokosRepartitionOrigin;
	};
	target: null | {
		index: number;
		ref: FokosPartitionRef;
		initialization: TargetInitialization;
		copyState: FokosTargetCopyState;
		acknowledged: boolean;
	};
};

export type FokosStatusPage = {
	initialized: boolean;
	destroying: boolean;
	/** The size of the SQLite database, from `ctx.storage.sql.databaseSize`. A partition with no identity also gives it. */
	databaseSizeBytes: number;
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

export type FokosDestroyRequest = Record<never, never>;

/**
 * One registered job of the scheduler of a partition, as `FokosShardingRuntime.inspectJobs` reads it.
 * The read writes nothing, so a deadline that throws stays in `error` and does not mark the job.
 */
export type FokosJobView = {
	name: string;
	/** The earliest run that the scheduler knows: its scheduled run, or its own durable work. Null when it has none. */
	dueAt: number | null;
	/** True when the job can run now. A job that cannot run does not run when it is due. */
	canRun: boolean;
	/** True when the last step failed. The scheduled run is then the retry, and the own work of the job does not count. */
	failed: boolean;
	/** The error of a `canRun` or a `deadline` read that threw. */
	error?: string;
};
