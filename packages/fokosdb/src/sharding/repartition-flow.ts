/**
 * One durable flow for hash splits, range splits and key promotions.
 *
 * All three move ownership from one source to one or more targets, and all three do the same work:
 * choose what moves, create the targets, change routing, copy the state, collect the acknowledgements
 * and clean the source. They used to run as three state models over two storage keys and a table,
 * which could not arbitrate between each other atomically — a split record and a promotion record for
 * one key could both exist. Here one SQL model holds all three, so one transaction decides every
 * queue request and every cutover.
 *
 * The source and the target run separate state machines:
 *
 *   source: (none) -> queued -> planned -> cutover -> completed -> cleaned               (a page copy)
 *   source: (none) -> queued -> planned -> copying -> cutover -> completed -> cleaned    (a snapshot)
 *   target: init -> awaiting_data -> importing -> imported -> active      (a page copy)
 *   target: init -> awaiting_data -> staging -> imported -> active        (a snapshot of the source)
 *
 * The source persists the plan and every target before it sends the `init` action, persists `initializing`
 * before each call, and changes routing only once every target is `initialized`. The target commits
 * one bounded page with its cursor at a time, persists `imported` before it acknowledges, and then
 * retries that acknowledgement until the source accepts it.
 *
 * A source that copies by snapshot stops the writes of the slice in `copying`, and still serves its reads. It
 * takes the snapshot, sends it to each target with the `fork` action, and cuts over when each target is
 * ready, or at a deadline. A target that cannot restore the snapshot pulls pages after the cutover.
 *
 * A target of a snapshot restores the storage of its source with the `fork` action, and restarts. Its
 * constructor finds the fork marker, takes its own identity from the copied plan (`adoptFork`), and goes
 * to `staging`. It then prepares the copy, and asks the source with `forkReady` whether it owns its slice.
 * It deletes most rows of the other partitions after the cutover (`trimStep`).
 *
 * The two roles are two classes, both in this file. They share no in-memory state and never call each
 * other: the only thing they have in common is the `FokosShardingStore`. A partition holds one of each,
 * because a hash child is a target first and a source later, and the request path joins them at the
 * Durable Object rather than inside either class. Neither holds a stub or makes an RPC of its own —
 * the DO passes `getPeer` down (boundary rule: only DO classes and FokosDB hold stubs).
 *
 * `RepartitionSource.servePage` is the last member of the source and `RepartitionTarget.importOnePage`
 * is the first of the target, so the two ends of the migration protocol stay next to each other across
 * the class boundary — as do the overrides page they build and apply.
 */
import { collectBatch } from "./batch-scan.js";
import { isForkRestart } from "../shared/cf-utils.js";
import type { FokosPlatform, FokosTimer } from "../shared/platform.js";
import { jitterBackoff } from "durable-utils/retries";
import invariant from "../shared/invariant.js";
import { KeyCodec } from "./key-codec.js";
import type { FokosCompositeKey, RoutingHash } from "../protocol/sharding/keys.js";

import { refOf, type FokosPartitionIdentity } from "./route-context.js";
import type { FokosPartitionRef, FokosRouteContext } from "../protocol/sharding/route-context.js";
import {
	identityDepth,
	PartitionIdHelper,
	partitionRefOf,
	resolveHashChildPartitionContexts,
	resolveRangePartitionContext,
} from "./partition-id.js";
import { selectRangeAncestors } from "./range-ancestors.js";
import { FokosInternalError, FokosUnavailableError, FokosError } from "../shared/errors.js";
import { SHARDING_INTERNAL_CODES, SHARDING_UNAVAILABLE_CODES } from "./errors.js";
import { FOKOS_KV_KEYS } from "./sharding-store.js";
import type { FokosShardingStore, RepartitionRow, RepartitionSlice, RepartitionStatusRow, RepartitionTargetRow } from "./sharding-store.js";
import type {
	FokosCopyChoice,
	FokosCopyMethod,
	FokosForkReadyRequest,
	FokosForkReadyResult,
	FokosForkRequest,
	FokosForkResult,
	FokosImportState,
	FokosInitRequest,
	FokosMigrationAckRequest,
	FokosMigrationCursor,
	FokosMigrationPage,
	FokosMigrationPullRequest,
	FokosPromotionsCursor,
	FokosRepartitionOrigin,
	FokosSlice,
	FokosSnapshotHandle,
	FokosStartImportRequest,
	FokosStatusEntry,
	FokosTargetCopyState,
	PromotedKeyCursor,
	RepartitionKind,
	RepartitionState,
} from "../protocol/sharding/control.js";
import { hashStorageInterval, rangeStorageInterval, sliceIncludesRoutingHash, sliceIncludesItem } from "./repartition-slice.js";
import { compareRoutingHashes, routingHashOf, type RoutingHashSeedResolver } from "./hash-primitives.js";
import type {
	FokosForkInput,
	FokosForkMarker,
	FokosImportRecord,
	FokosPreparePhase,
	FokosRepartitionPeer,
	FokosStoredRepartitionPlan,
	RouteKey,
} from "./repartition-types.js";
import type { FokosSnapshotStorage } from "./snapshot-storage.js";
import type { FokosRepartitionPlan, FokosShardingHooks, FokosStorageInterval } from "./runtime-types.js";
import type { FokosMigrationPageBudget, FokosRuntimeConfig } from "./runtime-config.js";
import { FOKOS_PROTOCOL_LEVEL } from "../protocol/sharding/level.js";

/** The stored form of an unbounded ancestor edge: the empty hash key, which `KeyCodec` never makes for a real key. */
const UNBOUNDED_BOUNDARY: FokosCompositeKey = { hk: KeyCodec.encodeOptional(undefined), sk: KeyCodec.encodeOptional(undefined) };

/**
 * The Workers runtime allows six simultaneous outgoing connections per request, so one source step
 * calls at most six targets. A wider fan-out would queue behind that limit and hold the step open.
 */
export const REPARTITION_RPC_CONCURRENCY = 6;

/** This partition's own route context, as the last request left it, and its immutable identity. */
export type RepartitionIdentity = {
	ctx: FokosRouteContext<unknown>;
	identity: FokosPartitionIdentity;
};

/**
 * What both halves need: the peer factory, the host hooks, and this partition's own identity.
 *
 * The source reads `hooks.computeRangeBoundaries`, `beforeCutover`, `onRepartitionPause`, `onRepartitionCutover`,
 * `beforeComplete`, `cleanupSourceStep`, `migration.buildPage`, and `migration.fork.promotionBytes`. The target reads
 * `migration.applyPage`, `migration.validatePage`, and the steps of `migration.fork`. Every hook is synchronous,
 * and six of them run inside a transaction.
 */
export type RepartitionCommonDeps = {
	/** Resolves a peer for one remote participant. Only the host acquires stubs. */
	getPeer: (ref: FokosPartitionRef) => FokosRepartitionPeer;
	hooks: FokosShardingHooks<unknown>;
	/** This partition's own route context and identity. */
	identity: () => RepartitionIdentity;
	scheduleWork: () => void;
	logParams: () => Record<string, unknown>;
	snapshots: FokosSnapshotStorage;
	/** The platform resets this object when the callback throws, or when it takes 30 seconds. */
	blockConcurrencyWhile: DurableObjectState["blockConcurrencyWhile"];
	databaseSize: () => number;
	/** The active runtime settings: the retry intervals and the page budgets. Read at each use. */
	config: () => FokosRuntimeConfig;
	/** The routingHash seed resolver of the shard group. See `FokosRuntimeOptions.routingHashSeedResolver`. */
	routingHashSeedResolver: RoutingHashSeedResolver;
	platform: FokosPlatform;
	/** Sets the alarm to `targetMs` when no alarm exists or the existing one is later. */
	ensureAlarmSet: (targetMs: number) => Promise<void>;
	/** Runs inside the completion transaction, after `beforeComplete`. Synchronous. */
	onCompleted?: (plan: FokosRepartitionPlan, completedAt: number) => void;
	/**
	 * The runtime's own step of a cutover and of the start of a write pause, not a host hook: the runtime
	 * increments its ownership epoch here, so a walk that planned before plans its next local visit again. Host
	 * code uses `hooks.onRepartitionCutover` and `hooks.onRepartitionPause`. It runs inside the transaction,
	 * after the state changes. Synchronous.
	 */
	runtimeInternalNewEpoch?: () => void;
};

export type RepartitionSourceDeps = RepartitionCommonDeps;

export type RepartitionTargetDeps = RepartitionCommonDeps & {
	/** Whether this partition has a stored context at all. A target with one and no import record is a conflict. */
	hasIdentity: () => boolean;
	/**
	 * Writes this partition's identity, depth and ancestors. Synchronous: it runs inside the init
	 * transaction. It returns the step that puts the new identity in memory, which the caller takes
	 * after that transaction commits.
	 */
	applyTargetIdentity: (req: FokosInitRequest) => () => void;
	fork: {
		/** Aborts this instance, so that the next one starts with the scheduled restore. */
		restart: () => void;
		/** The `DurableObjectId` of this object, in hex. */
		actorId: string;
		/** The `DurableObjectId` of a partition of the shard group of `ctx`, in hex. */
		actorIdOf: (ctx: FokosRouteContext<unknown>, ref: FokosPartitionRef) => string;
		/** The size limit of this partition, or 0 when it has no limit. */
		maxSizeBytes: () => number;
	};
};

/** What one source or target step did, so the caller can decide whether to keep going. */
export type StepOutcome = "idle" | "progressed" | "stopped";

/**
 * The source half: the partition that gives ownership away.
 *
 * It arbitrates every queue request, plans the move, creates and initializes the targets, changes
 * routing at cutover, collects the acknowledgements, and reclaims what it no longer owns. It also
 * serves the three requests a target makes of it while that target catches up — a migration page, an
 * acknowledgement, and a read of the slice the target does not hold yet.
 */
export class RepartitionSource {
	constructor(
		private readonly store: FokosShardingStore,
		private readonly deps: RepartitionSourceDeps,
	) {}

	/** The reference of the target `partitionId`. A target is in the shard group of its source. */
	#targetRef(partitionId: string): FokosPartitionRef {
		return partitionRefOf(this.#shardGroup(), partitionId);
	}

	#shardGroup(): string {
		return this.deps.identity().identity.topology.shardGroup;
	}

	/** The split this source queued, if it ever queued one. */
	splitRepartition(): RepartitionRow | undefined {
		return this.store.getSplitRepartition();
	}

	/**
	 * Whether this partition has become a pure router. A split source owns no key from cutover onwards:
	 * its targets do, and serving a local copy would answer with data that has moved on.
	 */
	routerRole(): boolean {
		const row = this.store.getSplitRepartition();
		if (!row) {
			return false;
		}
		return cutOver(row.state);
	}

	/**
	 * The split's targets in `target_index` order — the order range children tile their interval.
	 * Called on the hot path of every request in a range partition.
	 **/
	splitTargets(): RepartitionTargetRow[] {
		const row = this.store.getSplitRepartition();
		if (!row) {
			return [];
		}
		return this.store.listRepartitionTargets(row.id, row.kind);
	}

	/**
	 * How far the promotion of one routingHash has got, or undefined when this partition still
	 * owns it. One indexed join on the point-read path.
	 */
	overrideFor(routingHash: RoutingHash): RepartitionState | undefined {
		return this.store.routeOverrideFor(routingHash)?.state;
	}

	/** Whether the range tree, not this partition, owns the routingHash. True from cutover onwards. */
	ownedByRangeTree(routingHash: RoutingHash): boolean {
		const state = this.overrideFor(routingHash);
		return state !== undefined && cutOver(state);
	}

	/**
	 * Says whether a queue request can pass arbitration now, without a write. The queue transaction
	 * repeats the check, so a request that passes here can still be refused there.
	 */
	canQueue(kind: "hash_split" | "range_split"): boolean {
		return !this.store.getSplitRepartition() && (kind === "range_split" || !this.store.hasUnfinishedPromotion());
	}

	/**
	 * Decides one queue request and writes it, in one transaction that reads every row the decision
	 * depends on. Returns the new repartition, or undefined when arbitration refused it.
	 *
	 * An unfinished promotion blocks a hash split, and a split row in ANY state blocks every later
	 * promotion on that source. Keeping the two mutually exclusive is what removes the need for a
	 * target cancellation protocol and for transaction-wide key-size reservations.
	 *
	 * The transaction also writes the plan head with the host policy and data of this moment, so every
	 * later hook reads the values of queue time. An absent `origin` is `auto`.
	 */
	queue(
		request: { kind: RepartitionKind; routingHash?: RoutingHash; data?: unknown; origin?: FokosRepartitionOrigin; copy?: FokosCopyChoice },
		now = this.deps.platform.now(),
	): RepartitionRow | undefined {
		const { ctx, identity } = this.deps.identity();
		const row = this.store.transactionSync((): RepartitionRow | undefined => {
			if (this.store.getSplitRepartition()) {
				return undefined;
			}

			switch (request.kind) {
				case "hash_split":
					if (identity.kind !== "hash") {
						return undefined;
					}
					// A promotion that has not finished still owns its key's move; a split would have to
					// abandon or carry it, and neither is possible without a cancellation fence.
					if (this.store.hasUnfinishedPromotion()) {
						return undefined;
					}
					break;
				case "range_split":
					if (identity.kind !== "range") {
						return undefined;
					}
					break;
				case "key_promotion":
					if (identity.kind !== "hash") {
						return undefined;
					}
					invariant(request.routingHash, "fokos/repartition.queue: a key promotion needs its routingHash");
					if (this.store.hasRouteOverride(request.routingHash)) {
						return undefined;
					}
					break;
			}

			const seq = this.store.nextRepartitionSeq();
			const id = `r${seq}`;
			this.store.insertRepartition({
				id,
				seq,
				kind: request.kind,
				state: "queued",
				routingHash: request.routingHash ?? null,
				queuedAt: now,
				nextAttemptAt: now,
				...(request.origin === "admin" ? { debugInfo: { origin: "admin" } } : {}),
			});
			// The override exists from the moment the promotion is queued, so a second request for the
			// same routingHash finds it and no routingHash is ever queued twice.
			if (request.kind === "key_promotion") {
				this.store.insertRouteOverride(request.routingHash!, id);
			}
			this.store.putPlanHead(id, {
				schema: 1,
				queue: {
					policy: ctx.policy,
					...(request.data === undefined ? {} : { data: request.data }),
					...(request.copy === undefined ? {} : { copy: request.copy }),
				},
				planned: null,
				nextKey: null,
			});
			return this.store.getRepartition(id);
		});
		return row;
	}

	/**
	 * The plan a hook receives: the head of queue time, the row, and the target rows, read again on
	 * every call. The hook plan is never stored whole, because the target rows already hold the
	 * references and the slices. A row with no head takes the live policy, so a missing head cannot
	 * hold a repartition at `completed` for ever.
	 */
	#hookPlan(row: RepartitionRow): FokosRepartitionPlan {
		const { ctx } = this.deps.identity();
		const head = this.store.getPlanHead(row.id);
		return {
			id: row.id,
			kind: row.kind,
			source: refOf(ctx),
			targets: this.store.listRepartitionTargets(row.id, row.kind).map((t) => ({
				ref: this.#targetRef(t.partitionId),
				slice: this.materializeSlice(t.slice),
			})),
			sourceAfterCutover: row.kind === "key_promotion" ? "retains_others" : "router",
			policy: head ? head.queue.policy : ctx.policy,
			...(head?.queue.data === undefined ? {} : { data: head.queue.data }),
		};
	}

	#head(repartitionId: string): FokosStoredRepartitionPlan {
		const head = this.store.getPlanHead(repartitionId);
		invariant(head, () => `fokos/repartition: no plan head for ${repartitionId}`);
		return head;
	}

	/** `beforeCutover` holds a plan when it returns false. An absent hook holds nothing. */
	#cutoverAllowed(row: RepartitionRow): boolean {
		return this.deps.hooks.beforeCutover?.(this.#hookPlan(row)) ?? true;
	}

	/**
	 * Advances one due repartition by one bounded step. It selects a single row by
	 * `(next_attempt_at, seq)`, so a row that keeps failing falls behind another due row and cannot
	 * starve it.
	 */
	async sourceStep(now = this.deps.platform.now()): Promise<StepOutcome> {
		const row = this.store.selectDueRepartition(now);
		if (!row) {
			return "idle";
		}
		switch (row.state) {
			case "queued":
				return this.#plan(row, now);
			case "planned":
				return await this.#advancePlanned(row, now);
			case "copying":
				return await this.#forkTargets(row, now);
			case "cutover":
				return await this.#notifyStart(row, now);
			default:
				return "idle";
		}
	}

	/** Fills the plan head, writes every target row, and moves the row to `planned`, in one transaction. */
	#plan(row: RepartitionRow, now: number): StepOutcome {
		const { ctx, identity } = this.deps.identity();
		const depth = identityDepth(identity);
		const head = this.#head(row.id);
		const planned: NonNullable<FokosStoredRepartitionPlan["planned"]> = {
			copy: this.#chooseCopy(row, head.queue.copy ?? this.deps.config().repartitionCopy),
		};
		let targets: Array<{ ref: FokosPartitionRef; slice: RepartitionSlice }>;

		switch (row.kind) {
			case "hash_split": {
				const children = resolveHashChildPartitionContexts(ctx);
				invariant(children.length === ctx.topology.hashSplitN, "fokos/repartition.plan: unexpected hash child count");
				targets = children.map((child) => ({
					ref: { partitionId: child.partitionId, doName: child.doName },
					slice: { kind: "hash_child", childIndex: PartitionIdHelper.lastChildIdx(Uint8Array.fromHex(child.partitionId)) },
				}));
				break;
			}
			case "range_split": {
				const rp = identity.range;
				invariant(rp, "fokos/repartition.plan: a range split needs a range identity");
				const n = ctx.rangeConfig.rangeSplitN;
				invariant(n >= 2, "fokos/repartition.plan: rangeSplitN must be at least 2");
				const boundaries =
					this.deps.hooks.computeRangeBoundaries?.({
						routingHash: rp.routingHash,
						start: rp.start,
						end: rp.end,
						childCount: n,
						policy: head.queue.policy,
					}) ?? null;
				if (!boundaries) {
					// A size-triggered split can find fewer than N items in its interval, because each child
					// needs one. Only a new write can change that, so the retry backs off to `sourceRetryMaxMs`.
					const { sourceRetryBaseMs, sourceRetryMaxMs } = this.deps.config();
					this.#deferSource(row, now, jitterBackoff(row.attempts, sourceRetryBaseMs, sourceRetryMaxMs, this.deps.platform));
					return "progressed";
				}
				// The children tile [start, end) with these boundaries. A boundary out of order or out of the
				// interval gives a key no owner, or two owners. The hook is host code, so the flow checks it.
				invariant(boundaries.length === n - 1, () => `fokos/repartition.plan: ${boundaries.length} boundaries for ${n} children`);
				boundaries.forEach((b, i) => {
					const previous = i === 0 ? rp.start : boundaries[i - 1];
					invariant(
						(previous === null || KeyCodec.compareComposite(b, previous) > 0) &&
							(rp.end === null || KeyCodec.compareComposite(b, rp.end) < 0),
						() => `fokos/repartition.plan: boundary ${i} (${KeyCodec.compositeForLog(b)}) is out of order or outside the interval`,
					);
					// A boundary of the routingHash must hold a hash key of it, or a child would own no key.
					invariant(
						compareRoutingHashes(routingHashOf(b.hk, ctx.topology.shardGroup, this.deps.routingHashSeedResolver), rp.routingHash) === 0 ||
							b.sk.length === 0,
						() =>
							`fokos/repartition.plan: boundary ${i} (${KeyCodec.compositeForLog(b)}) has a hash key of another routingHash and a sort key`,
					);
				});
				const starts: (FokosCompositeKey | null)[] = [rp.start, ...boundaries];
				const ends: (FokosCompositeKey | null)[] = [...boundaries, rp.end];
				planned.rangeDepth = depth + 1;
				planned.rangeAncestors = selectRangeAncestors(
					depth,
					rp.ancestors,
					{ depth, startBoundary: rp.start ?? UNBOUNDED_BOUNDARY, endBoundary: rp.end ?? UNBOUNDED_BOUNDARY },
					ctx.rangeConfig.rangeAncestors,
				);
				targets = starts.map((start, i) => {
					const child = resolveRangePartitionContext(ctx, rp.routingHash, start, ends[i]);
					return {
						ref: { partitionId: child.partitionId, doName: child.doName },
						slice: { kind: "range", routingHash: rp.routingHash, start, end: ends[i] },
					};
				});
				break;
			}
			case "key_promotion": {
				const routingHash = row.routingHash;
				invariant(routingHash, "fokos/repartition.plan: a key promotion needs its routingHash");
				const root = resolveRangePartitionContext(ctx, routingHash, null, null);
				planned.rangeDepth = 0;
				planned.rangeAncestors = [];
				targets = [
					{
						ref: { partitionId: root.partitionId, doName: root.doName },
						slice: { kind: "promoted_routing_hash", routingHash },
					},
				];
				break;
			}
		}

		const names = new Set(targets.map((t) => t.ref.doName));
		invariant(names.size === targets.length, "fokos/repartition.plan: duplicate target names");

		this.store.transactionSync(() => {
			const current = this.store.getRepartition(row.id);
			if (current?.state !== "queued") {
				return;
			}
			this.store.putPlanHead(row.id, { ...head, planned });
			targets.forEach((t, index) => {
				this.store.insertRepartitionTarget({
					repartitionId: row.id,
					kind: row.kind,
					partitionId: t.ref.partitionId,
					targetIndex: index,
					slice: t.slice,
					nextAttemptAt: now,
				});
			});
			if (planned.copy === "snapshot") {
				this.store.setSnapshotCopy(row.id);
			}
			this.store.setRepartitionState(row.id, "planned");
			this.store.refreshRepartitionDue(row.id, now);
		});
		return "progressed";
	}

	/** The copy method of a plan. A small slice copies faster by pages, because the time of a restore does not depend on the size. */
	#chooseCopy(row: RepartitionRow, choice: FokosCopyChoice): FokosCopyMethod {
		const { fork } = this.deps.hooks.migration;
		if (choice === "pages" || !fork || !this.deps.snapshots.canSnapshot()) {
			return "pages";
		}
		if (choice === "snapshot") {
			return "snapshot";
		}
		const { ctx } = this.deps.identity();
		const { snapshotMinShare, snapshotMinPages, migrationPageBytes } = this.deps.config();
		const databaseSize = this.deps.databaseSize();
		const sliceBytes =
			row.kind === "key_promotion"
				? fork.promotionBytes(row.routingHash!)
				: databaseSize / (row.kind === "hash_split" ? ctx.topology.hashSplitN : ctx.rangeConfig.rangeSplitN);
		// Each target restores the whole database and deletes the rest, so a small share costs more by snapshot.
		return sliceBytes >= Math.max(snapshotMinShare * databaseSize, snapshotMinPages * migrationPageBytes) ? "snapshot" : "pages";
	}

	async #advancePlanned(row: RepartitionRow, now: number): Promise<StepOutcome> {
		const counts = this.store.countRepartitionTargets(row.id);
		if (counts.total > 0 && counts.initialized === counts.total) {
			return this.#leavePlanned(row, now);
		}
		return await this.#initializeTargets(row, now);
	}

	/**
	 * Initializes up to six due targets. Each target moves to `initializing` BEFORE its call, so a
	 * call that is in flight or lost its reply is indistinguishable from one that never started, and
	 * the retry repeats the same idempotent `init` action.
	 */
	async #initializeTargets(row: RepartitionRow, now: number): Promise<StepOutcome> {
		// Consulted before the FIRST target exists, so a key that cannot move yet gets no range root. The
		// targets stay `pending`, and the plan asks again after `cutoverHoldRetryMs`.
		if (this.store.countRepartitionTargets(row.id).initialized === 0 && !this.#cutoverAllowed(row)) {
			this.#deferTargets(row, now, this.deps.config().cutoverHoldRetryMs);
			return "progressed";
		}

		const due = this.store.selectDueTargets(row.id, row.kind, "init", now, REPARTITION_RPC_CONCURRENCY);
		if (due.length === 0) {
			this.store.transactionSync(() => this.store.refreshRepartitionDue(row.id, now));
			return "idle";
		}

		const planned = this.#head(row.id).planned;
		invariant(planned, () => `fokos/repartition.initializeTargets: ${row.id} has no planned head`);
		const source = this.deps.identity();

		this.store.transactionSync(() => {
			for (const target of due) {
				if (target.initialization !== "pending") {
					continue;
				}
				this.store.setTargetInitialization(row.id, target.partitionId, "initializing", target.attempts, target.nextAttemptAt);
			}
		});

		// allSettled, not all: one unreachable target must not skip the five beside it. Every target
		// keeps its own durable retry state, so a success advances even when a sibling fails.
		const results = await Promise.allSettled(
			due.map(async (target) => {
				const peer = this.deps.getPeer(this.#targetRef(target.partitionId));
				await peer.fokosRpc("init", { protocol: FOKOS_PROTOCOL_LEVEL, ...targetInitRequest(source, row.id, target, planned) });
			}),
		);

		results.forEach((result, i) => {
			const target = due[i];
			this.store.transactionSync(() => {
				if (result.status === "fulfilled") {
					this.store.setTargetInitialization(row.id, target.partitionId, "initialized", 0, now);
				} else {
					const attempts = target.attempts + 1;
					this.store.setTargetAttempt(
						row.id,
						target.partitionId,
						attempts,
						now + retryDelay(this.deps.platform, result.reason, attempts, this.deps.config()),
					);
				}
				this.store.refreshRepartitionDue(row.id, now);
			});
			if (result.status === "rejected") {
				this.#logStepFailure("init", row, target, result.reason);
			}
		});
		return "progressed";
	}

	/** Cuts over a page plan, or starts the write pause of a snapshot plan. Every target is `initialized` at this point. */
	#leavePlanned(row: RepartitionRow, now: number): StepOutcome {
		return this.store.transactionSync((): StepOutcome => {
			const current = this.store.getRepartition(row.id);
			if (current?.state !== "planned") {
				return "idle";
			}
			const counts = this.store.countRepartitionTargets(row.id);
			if (counts.total === 0 || counts.initialized !== counts.total) {
				return "idle";
			}

			// Consulted again here, not only before initialization: the condition the hook tests can
			// change while the targets are created, and moving ownership then would strand host state on
			// the wrong partition.
			if (!this.#cutoverAllowed(current)) {
				this.store.setRepartitionAttempt(row.id, current.attempts, now + this.deps.config().cutoverHoldRetryMs);
				return "progressed";
			}

			const head = this.#head(row.id);
			if (head.planned?.copy === "snapshot") {
				this.deps.hooks.onRepartitionPause?.(this.#hookPlan(current));
				this.store.putPlanHead(row.id, { ...head, planned: { ...head.planned, copyingSince: now } });
				this.store.setRepartitionState(row.id, "copying");
				this.store.refreshRepartitionDue(row.id, now);
			} else {
				this.#cutover(current, now);
			}
			return "progressed";
		});
	}

	/**
	 * Moves routing to the targets, inside the transaction of the caller. The plan head stays, because the
	 * completion and cleanup hooks read the policy and data of queue time from it.
	 */
	#cutover(row: RepartitionRow, now: number): void {
		this.deps.hooks.onRepartitionCutover?.(this.#hookPlan(row));
		this.store.setRepartitionState(row.id, "cutover", { cutoverAt: now });
		this.deps.runtimeInternalNewEpoch?.();
		this.store.refreshRepartitionDue(row.id, now);
	}

	/**
	 * One step of the snapshot copy. The writes of the slice wait in this state, so it must end. It ends when no
	 * target needs a call, and at the latest after `copyHardMaxMs`.
	 *
	 * The step does not wait for a restore to land, because this partition runs one step at a time. A target
	 * that prepared its copy sends `forkReady`. The `status` calls find a target whose restore or whose message
	 * was lost.
	 */
	async #forkTargets(row: RepartitionRow, now: number): Promise<StepOutcome> {
		const { copyDeadlineMs, copyHardMaxMs, forkCallTimeoutMs, sourceRetryBaseMs, sourceRetryMaxMs } = this.deps.config();
		const since = this.#head(row.id).planned?.copyingSince;
		invariant(since !== undefined, () => `fokos/repartition.forkTargets: ${row.id} has no start of its copy`);
		const states = this.store.targetCopyStates(row.id);
		const waiting = [...states].filter(([, state]) => state === "none" || state === "scheduled");
		const hardMax = since + copyHardMaxMs;
		if (waiting.length === 0 || now >= hardMax) {
			if (waiting.length > 0) {
				// The restore of such a target can still land. Until then, its slice can be unavailable.
				console.error({
					...this.deps.logParams(),
					message: "fokos/repartition: the source cuts over with targets that gave no answer.",
					repartitionId: row.id,
					targets: waiting.map(([partitionId]) => partitionId),
				});
			}
			this.store.transactionSync(() => {
				// The wait of the last call must not delay the `startImport` action.
				this.store.resetTargetAttempts(row.id, now);
				this.#cutover(row, now);
			});
			console.log({
				...this.deps.logParams(),
				message: "fokos/repartition: the source cut over after a snapshot copy.",
				repartitionId: row.id,
				writePauseMs: now - since,
				copyStates: [...states.values()],
			});
			return "progressed";
		}

		const deadline = since + copyDeadlineMs;
		const final = now >= deadline;
		const due = this.store.selectDueTargets(row.id, row.kind, "copy", now, REPARTITION_RPC_CONCURRENCY);
		// The next attempt is never after the next deadline of the state, so the step at that time always runs.
		this.store.transactionSync(() => {
			for (const target of due) {
				const attempts = target.attempts + 1;
				const retryAt = now + jitterBackoff(attempts, sourceRetryBaseMs, sourceRetryMaxMs, this.deps.platform);
				// From the deadline, one lost answer must not make the pause longer by a long backoff.
				const latest = final ? Math.min(hardMax, now + forkCallTimeoutMs) : deadline;
				this.store.setTargetAttempt(row.id, target.partitionId, attempts, Math.min(retryAt, latest));
			}
			this.store.refreshRepartitionDue(row.id, now);
		});

		let snapshot: FokosSnapshotHandle | undefined;
		let timedOut = false;
		if (!final && this.deps.snapshots.canSnapshot() && due.some((t) => states.get(t.partitionId) === "none")) {
			// No other event writes between the commit of the earlier writes and the snapshot. The reads also wait
			// for this block, so the time limit is inside it. An error must not leave it.
			snapshot = await this.deps.blockConcurrencyWhile(async () => {
				try {
					const taken = await this.#inTime(this.deps.snapshots.snapshot());
					timedOut = taken === undefined;
					return taken;
				} catch (error) {
					console.error({
						...this.deps.logParams(),
						message: "fokos/repartition: the source could not take a snapshot.",
						repartitionId: row.id,
						error: String(error),
					});
					return undefined;
				}
			});
		}
		// Each attempt that times out blocks all the requests of this partition, so it gets no retry.
		if (timedOut || (!final && !this.deps.snapshots.canSnapshot())) {
			this.store.transactionSync(() => {
				this.store.useTargetPages(row.id);
				this.store.refreshRepartitionDue(row.id, now);
			});
		}
		await Promise.all(
			due.map(async (target) => {
				try {
					const schedule = states.get(target.partitionId) === "none" && !final;
					if (schedule && !snapshot) {
						return;
					}
					const copyState = await this.#forkTarget(row, target, schedule ? snapshot : undefined, final);
					if (copyState !== undefined) {
						this.#setCopyState(row, target, copyState);
					}
				} catch (error) {
					this.#logStepFailure("fork", row, target, error);
				}
			}),
		);
		return "progressed";
	}

	/** Schedules the restore of `snapshot` on one target, or asks where it stands. Returns its new copy state, or undefined for no change. */
	async #forkTarget(
		row: RepartitionRow,
		target: RepartitionTargetRow,
		snapshot: FokosSnapshotHandle | undefined,
		final: boolean,
	): Promise<FokosTargetCopyState | undefined> {
		// Each call gets its own peer, because the restart of the target breaks the stub of the call before it.
		const peer = () => this.deps.getPeer(this.#targetRef(target.partitionId));
		const base = { protocol: FOKOS_PROTOCOL_LEVEL, repartitionId: row.id, source: refOf(this.deps.identity().ctx) };
		let result: FokosForkResult | undefined;
		if (snapshot) {
			result = await this.#forkCall(peer().fokosRpc("fork", { ...base, kind: "schedule", snapshot }));
			if (result === undefined) {
				this.#setCopyState(row, target, "scheduled");
				console.log({
					...this.deps.logParams(),
					message: "fokos/repartition: a target restarts to restore the snapshot.",
					repartitionId: row.id,
					target: target.partitionId,
				});
			}
		}
		// After a restart, this call starts the target: the restore deleted its alarm, and no route points at it.
		result ??= await this.#forkCall(peer().fokosRpc("fork", { ...base, kind: "status", final }));
		switch (result?.outcome) {
			case "ready":
			case "pages":
				return result.outcome;
			case "restored":
				return final ? "restored" : "scheduled";
			case "not_landed":
				return "none";
			case undefined:
				return undefined;
		}
	}

	/** The answer of a `fork` action, or undefined when the target restarted or gave no answer in time. */
	async #forkCall(call: Promise<FokosForkResult>): Promise<FokosForkResult | undefined> {
		try {
			return await this.#inTime(call);
		} catch (error) {
			if (isForkRestart(error)) {
				return undefined;
			}
			throw error;
		}
	}

	/** The result of `call`, or undefined after `forkCallTimeoutMs`. The write pause must end, so no call can hold it. */
	async #inTime<T>(call: Promise<T>): Promise<T | undefined> {
		const { platform } = this.deps;
		let timer: FokosTimer | undefined;
		const timeout = new Promise<undefined>((resolve) => {
			timer = platform.setTimeout(() => resolve(undefined), this.deps.config().forkCallTimeoutMs);
		});
		try {
			return await Promise.race([call, timeout]);
		} finally {
			platform.clearTimeout(timer);
		}
	}

	#setCopyState(row: RepartitionRow, target: RepartitionTargetRow, copyState: FokosTargetCopyState): void {
		this.store.transactionSync(() => {
			this.store.setTargetCopyState(row.id, target.partitionId, copyState);
			this.store.refreshRepartitionDue(row.id, this.deps.platform.now());
		});
	}

	/**
	 * Tells up to six targets to start importing. The call is an optimisation: each target has its own
	 * fallback alarm, so an import still starts when none of these calls arrives.
	 */
	async #notifyStart(row: RepartitionRow, now: number): Promise<StepOutcome> {
		const due = this.store.selectDueTargets(row.id, row.kind, "start", now, REPARTITION_RPC_CONCURRENCY);
		if (due.length === 0) {
			this.store.transactionSync(() => this.store.refreshRepartitionDue(row.id, now));
			return "idle";
		}
		const sourceRef = refOf(this.deps.identity().ctx);

		// The retry moves forward before the calls, so a crash in the middle of the fan-out still leaves
		// a deadline that is later than now and the pass cannot spin on the same targets.
		const { sourceRetryBaseMs, sourceRetryMaxMs } = this.deps.config();
		this.store.transactionSync(() => {
			for (const target of due) {
				const attempts = target.attempts + 1;
				this.store.setTargetAttempt(
					row.id,
					target.partitionId,
					attempts,
					now + jitterBackoff(attempts, sourceRetryBaseMs, sourceRetryMaxMs, this.deps.platform),
				);
			}
			this.store.refreshRepartitionDue(row.id, now);
		});

		const results = await Promise.allSettled(
			due.map(async (target) => {
				const peer = this.deps.getPeer(this.#targetRef(target.partitionId));
				await peer.fokosRpc("startImport", { protocol: FOKOS_PROTOCOL_LEVEL, repartitionId: row.id, source: sourceRef });
			}),
		);

		results.forEach((result, i) => {
			const target = due[i];
			if (result.status === "fulfilled") {
				this.store.transactionSync(() => {
					this.store.setTargetStartNotified(row.id, target.partitionId, now);
					this.store.refreshRepartitionDue(row.id, now);
				});
			} else {
				this.#logStepFailure("startImport", row, target, result.reason);
			}
		});
		return "progressed";
	}

	/**
	 * Runs one cleanup step for one completed repartition, whatever its kind. The host decides what a
	 * step reclaims; a host without the hook keeps its data, so the step finishes at once. The last
	 * step deletes the plan chain before it writes `cleaned`.
	 */
	sourceCleanupStep(now = this.deps.platform.now()): StepOutcome {
		const row = this.store.selectDueCleanup(now);
		if (!row) {
			return "idle";
		}
		return this.store.transactionSync((): StepOutcome => {
			const current = this.store.getRepartition(row.id);
			if (current?.state !== "completed") {
				return "idle";
			}
			const done = this.deps.hooks.cleanupSourceStep?.(this.#hookPlan(current)) ?? true;
			if (done) {
				this.store.deletePlanChain(row.id);
				this.store.setRepartitionState(row.id, "cleaned");
			} else {
				this.store.setRepartitionAttempt(row.id, current.attempts, now + this.deps.config().cleanupRetryMs);
			}
			return "progressed";
		});
	}

	/** The earliest durable deadline of any source work, or null when the source has none left. */
	sourceDeadline(): number | null {
		const step = this.store.earliestRepartitionDeadline();
		const cleanup = this.store.earliestCleanupDeadline();
		if (step === null) {
			return cleanup;
		}
		if (cleanup === null) {
			return step;
		}
		return Math.min(step, cleanup);
	}

	materializeSlice(stored: RepartitionSlice): FokosSlice {
		return materializeSlice(stored, this.deps.identity().identity);
	}

	#deferSource(row: RepartitionRow, now: number, delayMs: number): void {
		this.store.transactionSync(() => this.store.setRepartitionAttempt(row.id, row.attempts + 1, now + delayMs));
	}

	/** Holds every target that still needs a call at a flat interval, without counting an attempt. */
	#deferTargets(row: RepartitionRow, now: number, delayMs: number): void {
		this.store.transactionSync(() => {
			for (const target of this.store.listRepartitionTargets(row.id, row.kind)) {
				if (target.initialization === "initialized") {
					continue;
				}
				this.store.setTargetAttempt(row.id, target.partitionId, target.attempts, now + delayMs);
			}
			this.store.refreshRepartitionDue(row.id, now);
		});
	}

	#logStepFailure(operation: string, row: RepartitionRow, target: RepartitionTargetRow, error: unknown): void {
		console.error({
			...this.deps.logParams(),
			message: "fokos/repartition: a source step failed for one target.",
			operation,
			repartitionId: row.id,
			kind: row.kind,
			state: row.state,
			target: { ...this.#targetRef(target.partitionId), index: target.targetIndex },
			attempts: target.attempts + 1,
			error: String(error),
		});
	}

	/** The split of this partition with its targets, as `FokosStatusPage.split` gives it. */
	splitEntries(): FokosStatusEntry[] {
		const shardGroup = this.#shardGroup();
		return this.store.querySplitStatusRows().map((r) => toStatusEntry(r, shardGroup));
	}

	/**
	 * One bounded page of the key promotions, in `seq` order.
	 *
	 * Two limits bound a page: the row count the caller asks for, and `maxBytes` over the estimated
	 * serialized size. An unbounded promotion count then cannot build a reply that the RPC layer
	 * refuses. The first entry always goes out, because a page with no entry makes no progress.
	 */
	promotionEntries(
		cursor: FokosPromotionsCursor | null,
		limit: number,
		maxBytes = this.deps.config().promotionsPageBytes,
	): { entries: FokosStatusEntry[]; nextCursor: FokosPromotionsCursor | null } {
		const rows = this.store.queryPromotionStatusPage(cursor?.seq ?? null, limit);
		const entries: FokosStatusEntry[] = [];
		const shardGroup = this.#shardGroup();
		let bytes = 0;
		for (const r of rows) {
			const entry = toStatusEntry(r, shardGroup);
			bytes += statusEntryBytes(entry);
			if (bytes > maxBytes && entries.length > 0) {
				break;
			}
			entries.push(entry);
		}
		const last = rows[entries.length - 1];
		// The listing is drained when the store ran out of rows AND the byte budget held all of them.
		const drained = entries.length === rows.length && rows.length < limit;
		const nextCursor = !last || drained ? null : { seq: last.seq };
		return { entries, nextCursor };
	}

	/**
	 * Records one target's acknowledgement, and completes the repartition once every target has sent
	 * one. Membership is checked before the mark, so an unknown name cannot consume an entry and fail
	 * the count later.
	 *
	 * While the cleanup of the completed repartition is pending, each acknowledgement arms the alarm at
	 * its deadline. A source in cutover can have no armed alarm, and the fast path is lost with this
	 * instance. When the alarm write fails, the target sends its acknowledgement again, and that call
	 * arms the alarm.
	 */
	async acceptAck(req: FokosMigrationAckRequest, now = this.deps.platform.now()): Promise<void> {
		const cleanupAt = this.store.transactionSync((): number | null => {
			const { row } = this.#requireTarget(req.repartitionId, req.target);
			if (!cutOver(row.state)) {
				throw notCutOver(row.id);
			}
			// A repeated acknowledgement in cutover, completed or cleaned is a success: the target retries
			// until the source answers, and it cannot know which attempt landed.
			if (row.state === "completed") {
				return row.nextAttemptAt;
			}
			if (row.state !== "cutover") {
				return null;
			}

			this.store.setTargetAcknowledged(row.id, req.target.partitionId);
			const counts = this.store.countRepartitionTargets(row.id);
			if (counts.acknowledged < counts.total) {
				return null;
			}
			// The cutover needs every target initialized. The completion lets the source drop the state it
			// kept for its targets, so a target that was never initialized loses its slice.
			invariant(
				counts.total > 0 && counts.initialized === counts.total,
				() => `fokos/repartition.acceptAck: ${row.id} completes with ${counts.initialized} of ${counts.total} targets initialized`,
			);

			this.store.setRepartitionState(row.id, "completed", { completedAt: now });
			const plan = this.#hookPlan(row);
			// Every target now holds its own copy of the slice, so the host can drop what it kept for them.
			this.deps.hooks.beforeComplete?.(plan);
			this.deps.onCompleted?.(plan, now);
			this.store.setRepartitionAttempt(row.id, 0, now);
			return now;
		});
		try {
			if (cleanupAt !== null) {
				await this.deps.ensureAlarmSet(cleanupAt);
			}
		} finally {
			this.deps.scheduleWork();
		}
	}

	/**
	 * Records that a target prepared its snapshot, and tells it whether it owns its slice. The last target makes
	 * the cutover due. When the alarm write fails, the target sends its message again.
	 */
	async acceptForkReady(req: FokosForkReadyRequest, now = this.deps.platform.now()): Promise<FokosForkReadyResult> {
		const { row, target } = this.#requireTarget(req.repartitionId, req.target);
		if (row.state === "copying") {
			this.#setCopyState(row, target, "ready");
			try {
				await this.deps.ensureAlarmSet(now);
			} finally {
				this.deps.scheduleWork();
			}
		}
		return { cutOver: cutOver(row.state) };
	}

	/**
	 * The slice a read-through caller owns. The source answers only for it, so a target cannot read a
	 * sibling's keys or keys this partition has already given to a range tree.
	 */
	resolveCallerSlice(repartitionId: string, caller: FokosPartitionRef): FokosSlice {
		const { row, target } = this.#requireTarget(repartitionId, caller);
		if (!cutOver(row.state)) {
			throw notCutOver(row.id);
		}
		// A split source keeps its item rows for life, so it can still answer a read from them. A
		// promotion gives the rows of its key back after every target acknowledges. From that moment
		// its local copies are stale or already gone.
		//
		// The state machines make this case unreachable. A promotion has one target. It reaches
		// `completed` only after that target acknowledges, and a target acknowledges only from
		// `imported`, where it serves its own reads and reads through no more. The guard stays because
		// this method answers the one read path with no lifecycle gate, so a wrong answer here is
		// silent. The error is internal and not retryable, because a reclaimed slice never comes back
		// and a caller that retried would loop until it gave up.
		if (row.kind === "key_promotion" && (row.state === "completed" || row.state === "cleaned")) {
			throw new FokosInternalError(SHARDING_INTERNAL_CODES.repartition_slice_reclaimed, {
				message: "the promoted key's rows have been reclaimed; read it through the range tree",
				attributes: { repartitionId: row.id, state: row.state },
			});
		}
		return this.materializeSlice(target.slice);
	}

	#requireTarget(repartitionId: string, ref: FokosPartitionRef): { row: RepartitionRow; target: RepartitionTargetRow } {
		const row = this.store.getRepartition(repartitionId);
		if (!row) {
			throw new FokosInternalError(SHARDING_INTERNAL_CODES.repartition_unknown, {
				message: "no repartition with this id on this partition",
				attributes: { repartitionId, caller: ref.doName },
			});
		}
		const target = this.store.getRepartitionTarget(repartitionId, ref.partitionId, row.kind);
		// Both halves must match. A doName alone is a value the caller chose, and an id alone does not
		// prove which DO is asking. The DO name of a target comes from the shard group of this source and
		// the partition ID of the target.
		if (!target || this.#targetRef(target.partitionId).doName !== ref.doName) {
			throw new FokosInternalError(SHARDING_INTERNAL_CODES.repartition_target_unknown, {
				message: "the caller is not a target of this repartition",
				attributes: { repartitionId, caller: ref.doName, callerPartitionId: ref.partitionId },
			});
		}
		return { row, target };
	}

	/**
	 * Serves one bounded page. The checks run in order, and each one names a different condition the
	 * caller must handle: an unknown repartition or target is a protocol defect, a source before
	 * cutover still owns the slice and will serve later, and a source past completion may already have
	 * given the rows back.
	 */
	servePage(req: FokosMigrationPullRequest): FokosMigrationPage {
		const { row, target } = this.#requireTarget(req.repartitionId, req.target);
		if (!cutOver(row.state)) {
			throw notCutOver(row.id);
		}
		if (row.state === "completed" || row.state === "cleaned") {
			throw new FokosUnavailableError(SHARDING_UNAVAILABLE_CODES.partition_migrating, {
				message: "the repartition is complete and the source no longer serves its pages",
				attributes: { repartitionId: row.id, state: row.state },
			});
		}

		const slice = this.materializeSlice(target.slice);
		const cursor: FokosMigrationCursor = req.cursor ?? { phase: "overrides", inner: null };
		if (cursor.phase === "overrides") {
			return this.#buildOverridesPage(row, target.partitionId, cursor.inner);
		}

		const config = this.deps.config();
		const budget: FokosMigrationPageBudget = {
			pageBytes: config.migrationPageBytes,
			pageRows: config.migrationPageRows,
			scanRows: config.migrationScanRows,
		};
		const interval = targetInterval(slice, target.partitionId, this.deps.identity().ctx.topology);
		const { page, nextCursor } = this.deps.hooks.migration.buildPage(cursor.inner, slice, this.belongsToTarget(slice), budget, interval);
		return { phase: "host", page, nextCursor: nextCursor === null ? null : { phase: "host", inner: nextCursor } };
	}

	belongsToTarget(slice: FokosSlice): (key: RouteKey) => boolean {
		return targetOwnership(this.store, slice, this.deps.identity().ctx.topology, this.deps.routingHashSeedResolver);
	}

	/**
	 * The route overrides inside the target's slice. Only a hash split has any to give: a range or
	 * promoted-key slice is itself inside a range tree, which holds no overrides of its own. The slice
	 * of a hash child is its node interval, so the read seeks to that interval.
	 */
	#buildOverridesPage(row: RepartitionRow, targetPartitionId: string, inner: PromotedKeyCursor | null): FokosMigrationPage {
		if (row.kind !== "hash_split") {
			return { phase: "overrides", overrides: [], nextCursor: { phase: "host", inner: null } };
		}

		const { start, end } = PartitionIdHelper.routingHashInterval(targetPartitionId, this.deps.identity().ctx.topology);
		const config = this.deps.config();
		const { rows, nextCursor } = collectBatch<{ routingHash: RoutingHash }, PromotedKeyCursor>({
			fetchPage: (c, pageSize) => this.store.queryTerminalRouteOverridesPage(c, pageSize, start, end),
			advanceCursor: (r) => ({ routingHash: r.routingHash }),
			estimateBytes: (r) => r.routingHash.byteLength + 64,
			budgetBytes: config.migrationPageBytes,
			maxItems: config.migrationPageRows,
			maxScannedRows: config.migrationScanRows,
			pageSize: config.migrationPageRows,
			startCursor: inner,
		});
		return {
			phase: "overrides",
			overrides: rows,
			nextCursor: nextCursor ? { phase: "overrides", inner: nextCursor } : { phase: "host", inner: null },
		};
	}
}

/**
 * The target half: the partition that receives ownership.
 *
 * It is created by the `init` action, pulls one bounded page at a time until its copy is complete, persists
 * `imported` BEFORE it acknowledges, and then retries that acknowledgement until its source accepts
 * it. It never reads a repartition row of its own; the only row it writes is the promotion it adopts
 * from an overrides page, which its own source half reads later through the same store.
 */
export class RepartitionTarget {
	constructor(
		private readonly store: FokosShardingStore,
		private readonly deps: RepartitionTargetDeps,
	) {}

	/** The reference of the source of `rec`. The source is in the shard group of this target. */
	sourceRef(rec: FokosImportRecord): FokosPartitionRef {
		return partitionRefOf(this.deps.identity().identity.topology.shardGroup, rec.source.partitionId);
	}

	/**
	 * Pulls one page and commits it with its cursor. One step applies at most one page and never
	 * prefetches: two decoded 20 MiB pages would not fit beside each other in a 128 MB isolate, and the
	 * durable cursor stays the only record of progress.
	 */
	async importOnePage(now = this.deps.platform.now()): Promise<StepOutcome> {
		const rec = this.importRecord();
		if (!rec || !importsPages(rec.state)) {
			return "idle";
		}
		if (rec.nextAttemptAt > now) {
			return "idle";
		}

		const peer = this.deps.getPeer(this.sourceRef(rec));
		let page: FokosMigrationPage;
		try {
			page = await peer.fokosRpc("migrationPull", {
				protocol: FOKOS_PROTOCOL_LEVEL,
				repartitionId: rec.repartitionId,
				target: refOf(this.deps.identity().ctx),
				cursor: rec.cursor,
			});
		} catch (error) {
			this.#deferImport(rec, now, error);
			return "stopped";
		}

		const requested: FokosMigrationCursor = rec.cursor ?? { phase: "overrides", inner: null };
		// Checked before the transaction opens: a page of the wrong phase, or one whose cursor moves
		// backwards, must change nothing at all.
		if (page.phase !== requested.phase) {
			this.#deferImport(rec, now, new Error(`asked for the ${requested.phase} phase and received ${page.phase}`));
			return "stopped";
		}
		if (page.nextCursor !== null && PHASE_ORDER[page.nextCursor.phase] < PHASE_ORDER[requested.phase]) {
			this.#deferImport(rec, now, new Error(`the page cursor moves back from ${requested.phase} to ${page.nextCursor.phase}`));
			return "stopped";
		}
		// A cursor that does not move forward makes the target pull the same page again and again.
		if (
			requested.phase === "overrides" &&
			page.nextCursor?.phase === "overrides" &&
			!overridesCursorAfter(page.nextCursor.inner, requested.inner)
		) {
			this.#deferImport(rec, now, new Error("the overrides cursor of the page does not move forward"));
			return "stopped";
		}
		// A row outside the slice of this target belongs to a sibling or to the source, and two partitions
		// would then own it.
		const topology = this.deps.identity().ctx.topology;
		if (page.phase === "overrides" && !page.overrides.every((o) => sliceIncludesRoutingHash(rec.slice, o.routingHash, topology))) {
			this.#deferImport(rec, now, new Error("the overrides page holds a hash key outside the slice of this target"));
			return "stopped";
		}
		if (page.phase === "host") {
			try {
				this.deps.hooks.migration.validatePage(
					requested.inner,
					page.page,
					page.nextCursor?.phase === "host" ? page.nextCursor.inner : null,
					(key) => sliceIncludesItem(rec.slice, key.hashKey, key.sortKey, topology, this.deps.routingHashSeedResolver),
				);
			} catch (error) {
				this.#deferImport(rec, now, error);
				return "stopped";
			}
		}

		const applied = this.store.transactionSync(() => {
			// The page outlived the decision to fetch it. A second run of this import, or this instance
			// revived after eviction, can hold a page the durable cursor has already moved past; applying
			// it would re-insert rows a user deleted after the import finished.
			const current = this.importRecord();
			if (!current || !importsPages(current.state)) {
				return false;
			}
			if (current.repartitionId !== rec.repartitionId || !cursorsEqual(current.cursor, rec.cursor)) {
				return false;
			}

			if (page.phase === "overrides") {
				this.#applyOverrides(page.overrides, now);
			} else {
				this.deps.hooks.migration.applyPage(page.page, current.slice);
			}

			this.#putImport({
				...current,
				state: page.nextCursor === null ? "imported" : "importing",
				copy: "pages",
				cursor: page.nextCursor,
				attempts: 0,
				nextAttemptAt: now,
				updatedAt: now,
			});
			return true;
		});

		if (!applied) {
			console.warn({
				...this.deps.logParams(),
				message: "fokos/repartition: the durable import moved on while a page was in flight; dropping it.",
				repartitionId: rec.repartitionId,
				phase: page.phase,
			});
			return "stopped";
		}
		if (page.nextCursor === null) {
			this.#optimizeAfterImport();
		}
		return "progressed";
	}

	/**
	 * The import filled the tables of this partition from empty, or the trim deleted most of a snapshot, so
	 * the query planner statistics are old. The end of that work is already durable, so a failure here only logs.
	 */
	#optimizeAfterImport(): void {
		try {
			this.store.optimize();
		} catch (error) {
			console.warn({
				...this.deps.logParams(),
				message: "fokos/repartition: PRAGMA optimize failed after the import.",
				repartitionId: this.importRecord()?.repartitionId,
				error: String(error),
			});
		}
	}

	/**
	 * Adopts the promotions the source already finished, for the routingHashes this target now owns.
	 *
	 * The child receives the forward pointer and no item copy: the data lives in a range tree that
	 * neither partition owns. The row exists so routing, status and destroy traversal can all see the
	 * link — which is why it is written as a finished promotion rather than as a bare override.
	 */
	#applyOverrides(overrides: readonly { routingHash: RoutingHash }[], now: number): void {
		if (overrides.length === 0) {
			return;
		}
		const { ctx } = this.deps.identity();
		for (const { routingHash } of overrides) {
			if (this.store.hasRouteOverride(routingHash)) {
				continue;
			}
			const seq = this.store.nextRepartitionSeq();
			const id = `r${seq}`;
			this.store.insertRepartition({
				id,
				seq,
				kind: "key_promotion",
				state: "cleaned",
				routingHash,
				queuedAt: now,
				cutoverAt: now,
				completedAt: now,
				nextAttemptAt: now,
			});
			const root = resolveRangePartitionContext(ctx, routingHash, null, null);
			this.store.insertRepartitionTarget({
				repartitionId: id,
				kind: "key_promotion",
				partitionId: root.partitionId,
				targetIndex: 0,
				slice: { kind: "promoted_routing_hash", routingHash },
				initialization: "initialized",
				startNotified: true,
				acknowledged: true,
				nextAttemptAt: now,
			});
			this.store.insertRouteOverride(routingHash, id);
		}
	}

	importRecord(): FokosImportRecord | undefined {
		return this.store.getImport();
	}

	/** The import state the request gate reads, or null when this partition is not a target. */
	importState(): FokosImportState | null {
		return this.importRecord()?.state ?? null;
	}

	/** True while this partition's copy is incomplete: it cannot serve its own reads or accept a write. */
	isImporting(): boolean {
		const state = this.importState();
		return state !== null && (importsPages(state) || state === "staging");
	}

	/**
	 * Creates this partition as a target, or confirms an identical earlier call.
	 *
	 * It restores the fallback alarm every time, including on a retry, because a lost reply leaves the
	 * source believing the target is initialized while the target may have no alarm to start itself.
	 */
	async initAsTarget(req: FokosInitRequest, now = this.deps.platform.now()): Promise<void> {
		const existing = this.importRecord();
		// `applyTargetIdentity` hands back the step that puts the new identity in memory, and this call
		// takes it only after the transaction commits: a rollback must not leave a partition that
		// believes it has an identity its storage does not hold.
		let commitIdentity: () => void = () => {};
		if (existing) {
			this.#assertInitMatches(existing, req);
			// The policy inside the context is mutable and the source may have newer values; the identity
			// and the slice are not, and the check above has already proved they are unchanged.
			this.store.transactionSync(() => {
				commitIdentity = this.deps.applyTargetIdentity(req);
				this.#putImport({ ...existing, source: { partitionId: req.source.partitionId }, updatedAt: now });
			});
		} else {
			if (this.deps.hasIdentity()) {
				throw new FokosInternalError(SHARDING_INTERNAL_CODES.partition_context_mismatch, {
					message: "this partition already has a context and is not a target of any import",
					attributes: { repartitionId: req.repartitionId, target: req.target.doName },
				});
			}
			this.store.transactionSync(() => {
				commitIdentity = this.deps.applyTargetIdentity(req);
				this.#putImport({
					schema: 3,
					state: "awaiting_data",
					copy: req.copy ?? "pages",
					prepare: null,
					repartitionId: req.repartitionId,
					source: { partitionId: req.source.partitionId },
					slice: req.slice,
					cursor: null,
					attempts: 0,
					nextAttemptAt: now,
					updatedAt: now,
				});
			});
		}
		commitIdentity();
		// The alarm only. The source is still `planned` here, because it cuts over after EVERY target is
		// initialized. A pull now would earn a `repartition_not_cut_over` and put this target behind a
		// retry deadline for no reason. The `startImport` action starts the import, and the alarm starts it
		// when that call never arrives.
		await this.deps.ensureAlarmSet(now + this.deps.config().importRetryBaseMs);
	}

	#assertInitMatches(existing: FokosImportRecord, req: FokosInitRequest): void {
		const sameSlice = slicesEqual(existing.slice, req.slice);
		const source = this.sourceRef(existing);
		if (
			existing.repartitionId !== req.repartitionId ||
			source.partitionId !== req.source.partitionId ||
			source.doName !== req.source.doName ||
			!sameSlice
		) {
			throw new FokosInternalError(SHARDING_INTERNAL_CODES.partition_context_mismatch, {
				message: "the init action conflicts with the import this partition already holds",
				attributes: {
					repartitionId: [existing.repartitionId, req.repartitionId],
					source: [source.doName, req.source.doName],
					sliceMatches: sameSlice,
				},
			});
		}
	}

	/** Asks this target to begin importing now, instead of waiting for its own fallback alarm. */
	async startImport(req: FokosStartImportRequest, now = this.deps.platform.now()): Promise<void> {
		const rec = this.#requireImport(req.repartitionId, req.source, "startImport");
		if (rec.state === "imported" || rec.state === "active") {
			return;
		}
		// The source has cut over. That is new information, so it clears the deadline this target sits
		// behind. Without it, a target that pulled too early waits out a backoff it earned before the
		// source was ready.
		this.store.transactionSync(() => {
			const current = this.importRecord();
			if (!current || current.state === "imported" || current.state === "active") {
				return;
			}
			const next: FokosImportRecord = { ...current, attempts: 0, nextAttemptAt: now, updatedAt: now };
			if (current.state === "staging") {
				// A target that is not prepared learns of the cutover from the answer to its `forkReady`.
				this.#putImport(current.prepare === null ? { ...next, state: "imported" } : next);
			} else {
				this.#putImport({ ...next, copy: "pages" });
			}
		});
		await this.deps.ensureAlarmSet(now + this.deps.config().importRetryBaseMs);
		this.deps.scheduleWork();
	}

	/** The import of `repartitionId` from `source`. A request of another repartition or source is a defect. */
	#requireImport(repartitionId: string, source: FokosPartitionRef, action: string): FokosImportRecord {
		const rec = this.importRecord();
		if (!rec || rec.repartitionId !== repartitionId) {
			throw new FokosInternalError(SHARDING_INTERNAL_CODES.repartition_unknown, {
				message: "this partition holds no import for that repartition",
				attributes: { repartitionId },
			});
		}
		const stored = this.sourceRef(rec);
		if (stored.partitionId !== source.partitionId || stored.doName !== source.doName) {
			throw new FokosInternalError(SHARDING_INTERNAL_CODES.partition_context_mismatch, {
				message: `the ${action} action came from a different source than the stored one`,
				attributes: { repartitionId, stored: stored.doName, received: source.doName },
			});
		}
		return rec;
	}

	/**
	 * Schedules the restore of a snapshot of the source and restarts, or answers where this target stands.
	 *
	 * The restore replaces all storage of this partition. Thus only a target in `awaiting_data` with the copy
	 * method `snapshot` accepts it, because it has no data. After the target stores `pages`, no later request
	 * can replace the pages that it imports.
	 */
	async fork(req: FokosForkRequest): Promise<FokosForkResult> {
		const rec = this.#requireImport(req.repartitionId, req.source, "fork");
		if (rec.copy === "pages") {
			return { outcome: "pages" };
		}
		if (rec.state !== "awaiting_data") {
			return { outcome: rec.prepare === null ? "ready" : "restored" };
		}
		if (req.kind === "status") {
			return req.final ? this.#usePages() : { outcome: "not_landed" };
		}
		const { snapshots, blockConcurrencyWhile } = this.deps;
		const { restart } = this.deps.fork;
		if (!this.deps.hooks.migration.fork || !snapshots.canSnapshot()) {
			return this.#usePages();
		}
		// Nothing else runs between the schedule and the restart. The restart deletes each write of this time,
		// for example an imported page or the destroy fence. The platform also ends a block that hangs.
		return await blockConcurrencyWhile(async () => {
			const log = { ...this.deps.logParams(), repartitionId: rec.repartitionId };
			try {
				const marker: FokosForkMarker = { schema: 1, repartitionId: rec.repartitionId };
				const undoBookmark = await snapshots.scheduleRestore(req.snapshot, { [FOKOS_KV_KEYS.FORK]: marker });
				console.log({ ...log, message: "fokos/repartition: a restore of the source snapshot is scheduled.", undoBookmark });
			} catch (error) {
				console.warn({ ...log, message: "fokos/repartition: the restore of the source snapshot failed.", error: String(error) });
				if (!snapshots.canSnapshot()) {
					return this.#usePages();
				}
				// The failed call can have scheduled the restore, so this instance must also end.
			}
			restart();
			// The caller gets the error of the abort, and not this one.
			throw new Error("fokos/repartition.fork: the partition restarts to restore a snapshot of its source");
		});
	}

	/** Changes a target with no data to the page copy. */
	#usePages(): FokosForkResult {
		this.store.transactionSync(() => {
			const current = this.importRecord();
			invariant(current?.state === "awaiting_data", "fokos/repartition.fork: only a target with no data changes its copy method");
			this.#putImport({ ...current, copy: "pages", updatedAt: this.deps.platform.now() });
		});
		return { outcome: "pages" };
	}

	/**
	 * Changes a storage that is a copy of the source into the storage of this target. It takes the identity
	 * and the slice from the copied plan, and it deletes the state of the source that must not run here. A
	 * failed check rolls everything back, and the marker stays.
	 *
	 * It runs in the constructor, before the migrations of the host, so it changes no table of the host.
	 */
	adoptFork(marker: FokosForkMarker, source: RepartitionIdentity, now = this.deps.platform.now()): void {
		const { databaseSize } = this.deps;
		const { actorId, actorIdOf } = this.deps.fork;
		this.store.transactionSync(() => {
			const row = this.store.getRepartition(marker.repartitionId);
			invariant(row?.state === "copying", () => `fokos/repartition.adoptFork: ${marker.repartitionId} is in ${row?.state}, not in copying`);
			// The comparison uses the ID, because the platform gives no complete name for a name above 1,024 bytes.
			const target = this.store
				.listRepartitionTargets(row.id, row.kind)
				.find((t) => actorIdOf(source.ctx, partitionRefOf(source.ctx.topology.shardGroup, t.partitionId)) === actorId);
			const planned = this.store.getPlanHead(row.id)?.planned;
			invariant(target && planned, () => `fokos/repartition.adoptFork: the plan of ${row.id} has no target with the ID of this object`);
			const req = targetInitRequest(source, row.id, target, planned);

			this.store.deleteCopiedRepartition(row);
			this.store.putJobs({});
			this.store.deleteAllAdminOutbox();

			// The constructor reads the stored identity after this transaction, so the in-memory step is not necessary.
			this.deps.applyTargetIdentity(req);
			// It replaces the copied import record of the source.
			this.store.putImport({
				schema: 3,
				state: "staging",
				copy: "snapshot",
				prepare: { phase: "sharding", cursor: null },
				repartitionId: row.id,
				source: { partitionId: source.identity.ref.partitionId },
				slice: req.slice,
				cursor: null,
				attempts: 0,
				nextAttemptAt: now,
				updatedAt: now,
			});
			this.store.putTrim({ schema: 1, cursor: null, startSize: databaseSize(), nextStepAt: now });
			this.store.deleteForkMarker();
		});
	}

	/**
	 * Runs one bounded prepare step of a target in `staging`. A prepared target asks its source whether the
	 * cutover occurred, and becomes the owner of its slice when it did.
	 */
	async prepareStep(now = this.deps.platform.now()): Promise<StepOutcome> {
		const rec = this.importRecord();
		if (rec?.state !== "staging" || rec.nextAttemptAt > now) {
			return "idle";
		}
		if (rec.prepare === null) {
			return await this.#sendForkReady(rec, now);
		}
		const prepare = rec.prepare;
		this.store.transactionSync(() => {
			this.#putImport({ ...rec, prepare: this.#prepare(rec, prepare), attempts: 0, nextAttemptAt: now, updatedAt: now });
		});
		return "progressed";
	}

	/** Runs one step of a prepare phase, and returns the position after it. Null when the target is prepared. */
	#prepare(rec: FokosImportRecord, { phase, cursor }: { phase: FokosPreparePhase; cursor: unknown }): FokosImportRecord["prepare"] {
		const config = this.deps.config();
		const budget = { rows: config.prepareStepRows, bytes: config.prepareStepBytes };
		switch (phase) {
			case "sharding": {
				const nextCursor = this.#keepInheritedPromotions(rec.slice, cursor as number | null);
				return nextCursor === null ? { phase: "fix", cursor: null } : { phase, cursor: nextCursor };
			}
			case "fix": {
				const { nextCursor } = this.#forkHost().fixStep(cursor, this.#forkInput(rec, budget));
				return nextCursor === null ? { phase: "headroom", cursor: null } : { phase, cursor: nextCursor };
			}
			case "headroom": {
				const trim = this.store.getTrim();
				invariant(trim, "fokos/repartition: a target in staging has a trim record");
				const { databaseSize } = this.deps;
				const { maxSizeBytes } = this.deps.fork;
				const limit = maxSizeBytes();
				const size = databaseSize();
				const headroom = Math.min(config.prepareTrimMaxBytes, (limit * config.prepareTrimPercent) / 100);
				if (headroom === 0 || trim.startSize - size >= headroom || size <= limit - headroom) {
					return null;
				}
				const { nextCursor, foreignRowsLeft } = this.#forkHost().trimStep(trim.cursor, this.#forkInput(rec, budget));
				// The background trim deletes the record. When this step was the last one, that trim repeats it.
				this.store.putTrim({ ...trim, cursor: nextCursor ?? trim.cursor });
				return foreignRowsLeft ? { phase, cursor: null } : null;
			}
		}
	}

	/**
	 * Keeps the finished promotions of the source that this target inherits, and deletes each other copied
	 * repartition. Returns the cursor of the next batch, or null after the last one.
	 */
	#keepInheritedPromotions(slice: FokosSlice, afterSeq: number | null): number | null {
		const topology = this.deps.identity().ctx.topology;
		const rows = this.store.listRepartitionsAfter(afterSeq ?? -1, COPIED_REPARTITIONS_BATCH);
		for (const row of rows) {
			const inherited =
				row.routingHash !== null &&
				(row.state === "completed" || row.state === "cleaned") &&
				sliceIncludesRoutingHash(slice, row.routingHash, topology);
			if (!inherited) {
				this.store.deleteCopiedRepartition(row);
			} else if (row.state === "completed") {
				// The source still has to clean this promotion up. The trim deletes its rows here.
				this.store.deletePlanChain(row.id);
				this.store.setRepartitionState(row.id, "cleaned");
			}
		}
		return rows.length < COPIED_REPARTITIONS_BATCH ? null : rows[rows.length - 1].seq;
	}

	#forkHost(): NonNullable<FokosShardingHooks<unknown>["migration"]["fork"]> {
		const host = this.deps.hooks.migration.fork;
		invariant(host, "fokos/repartition: a target of a snapshot needs the fork hooks of its host");
		return host;
	}

	#forkInput(rec: FokosImportRecord, budget: FokosForkInput["budget"]): FokosForkInput {
		const { ctx } = this.deps.identity();
		return {
			slice: rec.slice,
			interval: targetInterval(rec.slice, ctx.partitionId, ctx.topology),
			belongsToTarget: targetOwnership(this.store, rec.slice, ctx.topology, this.deps.routingHashSeedResolver),
			nextInheritedPromotion: (after) => {
				if (rec.slice.kind !== "hash_child") {
					return null;
				}
				const { start, end } = PartitionIdHelper.routingHashInterval(ctx.partitionId, ctx.topology);
				return this.store.queryTerminalRouteOverridesPage(after && { routingHash: after }, 1, start, end)[0]?.routingHash ?? null;
			},
			budget,
			sourceActorId: this.deps.fork.actorIdOf(ctx, this.sourceRef(rec)),
		};
	}

	/** Tells the source that this target is prepared. The answer says whether this target owns its slice. */
	async #sendForkReady(rec: FokosImportRecord, now: number): Promise<StepOutcome> {
		let answer: FokosForkReadyResult;
		try {
			answer = await this.deps.getPeer(this.sourceRef(rec)).fokosRpc("forkReady", {
				protocol: FOKOS_PROTOCOL_LEVEL,
				repartitionId: rec.repartitionId,
				target: refOf(this.deps.identity().ctx),
			});
		} catch (error) {
			this.#deferImport(rec, now, error);
			return "stopped";
		}
		this.store.transactionSync(() => {
			const current = this.importRecord();
			// The `startImport` action can arrive during the call, and it also ends `staging`.
			if (current?.state !== "staging") {
				return;
			}
			this.#putImport({
				...current,
				...(answer.cutOver ? { state: "imported" } : {}),
				attempts: 0,
				nextAttemptAt: answer.cutOver ? now : now + this.deps.config().notCutOverRetryMs,
				updatedAt: now,
			});
		});
		return answer.cutOver ? "progressed" : "stopped";
	}

	/** Runs one bounded step of the background trim. Returns true when the trim is complete. */
	trimStep(now = this.deps.platform.now()): boolean {
		const { trimStepRows, trimStepBytes, fastPathDelayMs } = this.deps.config();
		const done = this.store.transactionSync((): boolean => {
			const rec = this.importRecord();
			const trim = this.store.getTrim();
			invariant(rec && trim, "fokos/repartition: the trim job runs only with an import record and a trim record");
			const { nextCursor } = this.#forkHost().trimStep(trim.cursor, this.#forkInput(rec, { rows: trimStepRows, bytes: trimStepBytes }));
			if (nextCursor !== null) {
				this.store.putTrim({ ...trim, cursor: nextCursor, nextStepAt: now + fastPathDelayMs });
				return false;
			}
			this.store.deleteTrim();
			return true;
		});
		if (done) {
			this.#optimizeAfterImport();
		}
		return done;
	}

	/**
	 * One acknowledgement attempt. `imported` is already durable, so a failure here costs nothing: the
	 * target keeps serving its complete copy and tries again.
	 */
	async sendAck(now = this.deps.platform.now()): Promise<StepOutcome> {
		const rec = this.importRecord();
		if (!rec || rec.state !== "imported") {
			return "idle";
		}
		if (rec.nextAttemptAt > now) {
			return "idle";
		}

		const peer = this.deps.getPeer(this.sourceRef(rec));
		try {
			await peer.fokosRpc("migrationAck", {
				protocol: FOKOS_PROTOCOL_LEVEL,
				repartitionId: rec.repartitionId,
				target: refOf(this.deps.identity().ctx),
			});
		} catch (error) {
			this.#deferImport(rec, now, error);
			return "stopped";
		}
		this.store.transactionSync(() => {
			const current = this.importRecord();
			if (current?.state !== "imported") {
				return;
			}
			this.#putImport({ ...current, state: "active", attempts: 0, nextAttemptAt: now, updatedAt: now });
		});
		return "progressed";
	}

	/** The target's own next deadline, or null when it has no import work left. */
	importDeadline(): number | null {
		const rec = this.importRecord();
		if (!rec || rec.state === "active") {
			return null;
		}
		return rec.nextAttemptAt;
	}

	/**
	 * A target imports one slice of one repartition, and its state only moves forward. A state that
	 * moves back makes a complete target refuse its requests again, or import a page a second time.
	 */
	#putImport(record: FokosImportRecord): void {
		const stored = this.importRecord();
		invariant(
			!stored || (stored.repartitionId === record.repartitionId && IMPORT_ORDER[record.state] >= IMPORT_ORDER[stored.state]),
			() =>
				`fokos/repartition: the import of ${stored?.repartitionId} in ${stored?.state} cannot become ${record.repartitionId} in ${record.state}`,
		);
		this.store.putImport(record);
	}

	#deferImport(rec: FokosImportRecord, now: number, error: unknown): void {
		const attempts = rec.attempts + 1;
		const config = this.deps.config();
		const delay = retryDelay(
			this.deps.platform,
			error,
			attempts,
			config,
			config.importRetryBaseMs,
			config.importRetryMaxMs,
			config.notCutOverRetryMs,
		);
		this.store.transactionSync(() => {
			const current = this.importRecord();
			if (!current || current.state === "active") {
				return;
			}
			this.#putImport({ ...current, attempts, nextAttemptAt: now + delay, updatedAt: now });
		});
		console.error({
			...this.deps.logParams(),
			message: "fokos/repartition: an import step failed.",
			repartitionId: rec.repartitionId,
			source: this.sourceRef(rec).doName,
			state: rec.state,
			phase: rec.cursor?.phase ?? "overrides",
			cursor: rec.cursor,
			attempts,
			nextAttemptAt: now + delay,
			error: String(error),
		});
	}
}

function retryDelay(
	platform: FokosPlatform,
	error: unknown,
	attempts: number,
	config: FokosRuntimeConfig,
	base = config.sourceRetryBaseMs,
	max = config.sourceRetryMaxMs,
	flat?: number,
): number {
	if (flat !== undefined && FokosError.isCode(error, SHARDING_UNAVAILABLE_CODES.repartition_not_cut_over)) {
		return flat;
	}
	// A protocol defect no retry can fix still keeps its state and its identifiers; it simply waits
	// long enough that it costs nothing while an operator looks at the log.
	if (
		FokosError.isCode(error, SHARDING_INTERNAL_CODES.repartition_unknown) ||
		FokosError.isCode(error, SHARDING_INTERNAL_CODES.repartition_target_unknown) ||
		FokosError.isCode(error, SHARDING_INTERNAL_CODES.partition_context_mismatch)
	) {
		return config.nonRetryableRetryMs;
	}
	return jitterBackoff(attempts, base, max, platform);
}

const PHASE_ORDER: Record<FokosMigrationCursor["phase"], number> = { overrides: 0, host: 1 };

const IMPORT_ORDER: Record<FokosImportState, number> = { awaiting_data: 0, importing: 1, staging: 2, imported: 3, active: 4 };

/** The number of copied repartitions that one prepare step reads. */
const COPIED_REPARTITIONS_BATCH = 1_000;

/** Whether the targets of a repartition own their slices. False for each state before the cutover. */
export function cutOver(state: RepartitionState): boolean {
	return state === "cutover" || state === "completed" || state === "cleaned";
}

/** Whether a target in this state pulls pages from its source. */
function importsPages(state: FokosImportState): boolean {
	return state === "awaiting_data" || state === "importing";
}

/**
 * The `init` request of one target. A target that adopts a snapshot of its source makes the same request
 * from the copied plan, so both ways give the target the same identity.
 *
 * The context of the target comes from the CURRENT context of the source and the stored immutable slice. A
 * stored context would hand the target split thresholds that an operator has since changed.
 */
function targetInitRequest(
	source: RepartitionIdentity,
	repartitionId: string,
	target: RepartitionTargetRow,
	planned: NonNullable<FokosStoredRepartitionPlan["planned"]>,
): FokosInitRequest {
	return {
		repartitionId,
		source: refOf(source.ctx),
		target: targetContext(source.ctx, target),
		slice: materializeSlice(target.slice, source.identity),
		...(planned.rangeDepth === undefined ? {} : { rangeDepth: planned.rangeDepth }),
		...(planned.rangeAncestors === undefined ? {} : { rangeAncestors: planned.rangeAncestors }),
		...(planned.copy === undefined ? {} : { copy: planned.copy }),
	};
}

function targetContext(ctx: FokosRouteContext<unknown>, target: RepartitionTargetRow): FokosRouteContext<unknown> {
	const slice = target.slice;
	if (slice.kind === "hash_child") {
		const child = resolveHashChildPartitionContexts(ctx).find((c) => c.partitionId === target.partitionId);
		invariant(child, () => `fokos/repartition: no hash child matches target ${target.partitionId}`);
		return child;
	}
	const start = slice.kind === "range" ? slice.start : null;
	const end = slice.kind === "range" ? slice.end : null;
	return resolveRangePartitionContext(ctx, slice.routingHash, start, end);
}

/**
 * Adds the depth a stored hash-child slice does not carry. The depth of a hash child is the source
 * depth plus one, which only the source knows, so it fills it in on the way out.
 */
function materializeSlice(stored: RepartitionSlice, source: FokosPartitionIdentity): FokosSlice {
	if (stored.kind !== "hash_child") {
		return stored;
	}
	return { kind: "hash_child", childIndex: stored.childIndex, depth: identityDepth(source) + 1 };
}

/**
 * The storage interval of one validated target: the node interval of a hash child, the composite
 * interval of a range slice, or every row of a promoted routingHash.
 */
function targetInterval(
	slice: FokosSlice,
	targetPartitionId: string,
	topology: FokosRouteContext<unknown>["topology"],
): FokosStorageInterval {
	switch (slice.kind) {
		case "hash_child": {
			const { start, end } = PartitionIdHelper.routingHashInterval(targetPartitionId, topology);
			return hashStorageInterval(start, end);
		}
		case "range":
			return rangeStorageInterval(slice.routingHash, slice.start, slice.end);
		case "promoted_routing_hash":
			return rangeStorageInterval(slice.routingHash, null, null);
	}
}

/**
 * The ownership function of one target slice. A key with a terminal route override belongs to a
 * range tree and not to the hash child that inherits the override: the child receives the forward
 * pointer in the overrides phase and no data copy.
 */
function targetOwnership(
	store: FokosShardingStore,
	slice: FokosSlice,
	topology: FokosRouteContext<unknown>["topology"],
	seedResolver: RoutingHashSeedResolver,
): (key: RouteKey) => boolean {
	return (key) =>
		sliceIncludesItem(slice, key.hashKey, key.sortKey, topology, seedResolver) &&
		!(slice.kind === "hash_child" && store.hasTerminalRouteOverride(routingHashOf(key.hashKey, topology.shardGroup, seedResolver)));
}

/** True when `next` is strictly after `requested` in the `routing_hash` order of the overrides stream. */
function overridesCursorAfter(next: PromotedKeyCursor | null, requested: PromotedKeyCursor | null): boolean {
	return next !== null && (requested === null || compareRoutingHashes(next.routingHash, requested.routingHash) > 0);
}

function notCutOver(repartitionId: string): FokosUnavailableError {
	return new FokosUnavailableError(SHARDING_UNAVAILABLE_CODES.repartition_not_cut_over, {
		message: "the repartition source still owns this slice; retry after cutover",
		attributes: { repartitionId },
	});
}

/** The status entry of one row. `shardGroup` is the shard group of the source, which is also the group of its targets. */
export function toStatusEntry(r: RepartitionStatusRow, shardGroup: string): FokosStatusEntry {
	return {
		repartition: { id: r.id, seq: r.seq, kind: r.kind, state: r.state, routingHash: r.routingHash, origin: r.origin },
		target:
			r.targetIndex < 0 || r.partitionId === null || r.initialization === null || r.copyState === null
				? null
				: {
						index: r.targetIndex,
						ref: partitionRefOf(shardGroup, r.partitionId),
						initialization: r.initialization,
						copyState: r.copyState,
						acknowledged: r.acknowledged,
					},
	};
}

/*
 * A conservative serialized size for one status entry. It counts fixed overhead for the keys and the
 * short enumerated values, plus 2 bytes for every character of the three identifiers. Those three are
 * the only fields whose length the partition does not choose. This estimate must never under-count.
 */
function statusEntryBytes(entry: FokosStatusEntry): number {
	const ids = entry.repartition.id.length + (entry.target ? entry.target.ref.doName.length + entry.target.ref.partitionId.length : 0);
	return 256 + 2 * ids + (entry.repartition.routingHash?.byteLength ?? 0);
}

/** Compares two migration cursors by value. Both ends survive a KV structured-clone round trip. */
function cursorsEqual(a: FokosMigrationCursor | null, b: FokosMigrationCursor | null): boolean {
	if (a === null || b === null) {
		return a === b;
	}
	if (a.phase !== b.phase) {
		return false;
	}
	if (a.phase === "overrides" && b.phase === "overrides") {
		if (a.inner === null || b.inner === null) {
			return a.inner === b.inner;
		}
		return compareRoutingHashes(a.inner.routingHash, b.inner.routingHash) === 0;
	}
	// The host cursor is opaque, so it is compared as its serialized form rather than field by field.
	return JSON.stringify(a.inner ?? null) === JSON.stringify(b.inner ?? null);
}

function slicesEqual(a: FokosSlice, b: FokosSlice): boolean {
	if (a.kind !== b.kind) {
		return false;
	}
	const keyEq = (x: FokosCompositeKey | null, y: FokosCompositeKey | null) =>
		x === null || y === null ? x === y : KeyCodec.compareComposite(x, y) === 0;
	switch (a.kind) {
		case "hash_child":
			return b.kind === "hash_child" && a.childIndex === b.childIndex && a.depth === b.depth;
		case "promoted_routing_hash":
			return b.kind === "promoted_routing_hash" && compareRoutingHashes(a.routingHash, b.routingHash) === 0;
		case "range":
			return (
				b.kind === "range" && compareRoutingHashes(a.routingHash, b.routingHash) === 0 && keyEq(a.start, b.start) && keyEq(a.end, b.end)
			);
	}
}
