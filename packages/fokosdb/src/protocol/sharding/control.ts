/**
 * The wire shapes of the control actions of `fokosRpc`: the repartition flow, the read-through of an
 * importing target, the key promotion, the administration view, and the destroy of a partition.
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
 * The source lifecycle, identical for all three kinds. `completed` means every target acknowledged
 * and source cleanup is pending; `cleaned` means that cleanup finished and is terminal. A split has
 * nothing to reclaim, so it passes through `completed` and reaches `cleaned` on the next pass.
 */
export type RepartitionState = "queued" | "planned" | "cutover" | "completed" | "cleaned";

/** Where one target stands in the source's initialization fan-out. */
export type TargetInitialization = "pending" | "initializing" | "initialized";

/** Scan checkpoint of the route-override stream, in `routing_hash` order. */
export type PromotedKeyCursor = { routingHash: RoutingHash };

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

export type FokosRequestPromotionResult = { owner: FokosPartitionRef } & (
	| { queued: true; state: RepartitionState }
	/** The owner already tracks the key. `state` is the state of that promotion. */
	| { queued: false; reason: "already_promoted"; state: RepartitionState }
	/** A split row exists on the owner, so the key moves soon. */
	| { queued: false; reason: "split_in_progress" }
);

/** The request and the result of each control-plane action, without the level of the sender. */
type FokosShardingActionShapes = {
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

/** One control-plane call, as the runtime receives it. The action selects the type of the request. */
export type FokosShardingRpcRequest = {
	[A in FokosShardingAction]: { action: A; req: FokosShardingActions[A]["req"] };
}[FokosShardingAction];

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
