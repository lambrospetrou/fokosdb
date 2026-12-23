/**
 * `FokosShardingRuntime`: the sharding layer of one Durable Object, as an owned object.
 *
 * A host class creates one runtime in its constructor, gives it hooks, registers its operations, and
 * delegates a fixed set of `fokos`-prefixed RPC methods to it. Every public RPC method of the host is
 * one `dispatch` call. The runtime validates the identity, applies the lifecycle gate, resolves the
 * owner of each key, runs the host's local handler or forwards to another partition, learns its route
 * caches, and returns an envelope around the host's result. It owns every topology transition, every
 * forwarding decision, and the Durable Object alarm. The host keeps its storage, its RPC surface, and
 * its data semantics.
 */
import { FokosError, FokosInternalError, FokosUnavailableError, FokosValidationError } from "../shared/errors.js";
import invariant from "../shared/invariant.js";
import { DESTROY_ABORT_SENTINEL, FORK_RESTART_SENTINEL } from "../shared/cf-utils.js";
import { throttleTrailing } from "../shared/tsutils.js";
import { AddResult } from "../shared/bloom-filter.js";
import { attachRouting, envelope, RouteCollector, routedError } from "./envelope.js";
import {
	isAwaitingData,
	SHARDING_INTERNAL_CODES,
	SHARDING_ROUTING_CODES,
	SHARDING_UNAVAILABLE_CODES,
	SHARDING_VALIDATION_CODES,
} from "./errors.js";
import { FOKOS_PROTOCOL_LEVEL, type FokosLevelStep } from "../protocol/sharding/level.js";
import { checkProtocolLevel, runAtLevel } from "./protocol-level.js";
import {
	asRoutingHash,
	compareRoutingHashes,
	RoutingHashDigitCursor,
	routingHashInterval,
	routingHashDigits,
	routingHashOf,
	defaultRoutingHashSeedResolver,
	inRoutingHashInterval,
	maxHashDepth,
	type RoutingHashSeedResolver,
} from "./hash-primitives.js";
import type { FokosCompositeKey, FokosStoragePosition, KeyBytes, RoutingHash } from "../protocol/sharding/keys.js";
import { HashTopology } from "./hash-topology.js";
import { KeyCodec } from "./key-codec.js";
import { PartialRangeTopology } from "./partial-range-topology.js";
import {
	decodeTargetRef,
	identityDepth,
	isHashPartition,
	isRangePartition,
	partitionIdentityFrom,
	PartitionIdHelper,
	partitionRefOf,
	resolveDescendantHashPartitionContext,
	resolveRangePartitionContext,
} from "./partition-id.js";
import { isStrictSubSlice, planRangeFrontier, segmentIntersects, startCmp, endCmp, type FrontierBase } from "./range-frontier.js";
import { cutOver, RepartitionSource, RepartitionTarget, toStatusEntry, type RepartitionCommonDeps } from "./repartition-flow.js";
import { makeSnapshotStorage } from "./snapshot-storage.js";
import { nextRoutingHash, storagePositionOf, type CompositeInterval } from "./storage-position.js";
import {
	compositeInInterval,
	hashStorageInterval,
	rangeStorageInterval,
	sliceIncludesRoutingHash,
	sliceIncludesPosition,
} from "./repartition-slice.js";
import type {
	FokosCopyChoice,
	FokosAdminTarget,
	FokosExecuteLocalRequest,
	FokosInitRequest,
	FokosPrepareDestroyRequest,
	FokosPromotionsPage,
	FokosPromotionsRequest,
	FokosRepartitionOrigin,
	FokosRepartitionStatus,
	FokosAdminRequest,
	FokosRepartitionStatusRequest,
	FokosRequestRepartitionRequest,
	FokosRequestRepartitionResult,
	FokosShardingAction,
	FokosShardingActions,
	FokosShardingRpcRequest,
	FokosSlice,
	FokosStatusPage,
	FokosJobView,
	FokosStatusRequest,
	RepartitionKind,
	RepartitionState,
} from "../protocol/sharding/control.js";
import type { FokosShardingRpc, RouteKey } from "./repartition-types.js";
import {
	refOf,
	structurallyEqual,
	topologiesEqual,
	validatePolicyVersion,
	validateRangeConfig,
	validateTopology,
	type FokosPartitionIdentity,
	type FokosStoredPolicy,
} from "./route-context.js";
import type { FokosPartitionRef, FokosRouteContext, RangeAncestorInfo } from "../protocol/sharding/route-context.js";
import type {
	FokosChild,
	FokosJob,
	FokosLifecycle,
	FokosLocalCall,
	FokosOperation,
	FokosOperationSpec,
	FokosOperations,
	FokosOwner,
	FokosExecution,
	FokosLocalOperation,
	FokosPart,
	FokosPartFailure,
	FokosRoutedOperation,
	FokosSpan,
	FokosVisit,
	FokosRepartitionCheck,
	FokosRepartitionPlan,
	FokosRuntimeOptions,
	FokosShardingHooks,
	FokosSignals,
	FokosStorageInterval,
	NormalizedPosition,
} from "./runtime-types.js";
import type { FokosEnvelope, FokosRouteNode, FokosServedRole } from "../protocol/sharding/envelope.js";
import { FokosScheduler, INIT_RETRY_ALARM_MS } from "./scheduler.js";
import { systemPlatform, type FokosPlatform } from "../shared/platform.js";
import { jitterBackoff } from "durable-utils/retries";
import { isCopyChoice, PROMOTION_BLOOM_MAX_BYTES, resolveRuntimeConfig, type FokosRuntimeConfig } from "./runtime-config.js";
import { FokosShardingStore, type LearnedRangeSlice } from "./sharding-store.js";
import { cachedHashTopology, cutTopologyHint, type TopologyEntry } from "./topology-cache.js";
import { findLeaf, TOPOLOGY_EVENT_TYPE, type FokosStoredTopologyEvent, type HashTopologyView } from "./topology-codec.js";
import { topologyEventToJson } from "./topology-encode.js";

const NO_SORT_KEY = KeyCodec.encodeOptional(undefined);
const LOCAL: OwnedResolution = { kind: "local" };
/** The in-memory step of an identity check that changed nothing. */
const NO_COMMIT = (): void => {};

/** The answer of `#adminHop` when this partition is the target. */
const HERE: unique symbol = Symbol("here");
/** The answer of `#adminHop` when the `partition` target does not exist. */
const NOT_FOUND: unique symbol = Symbol("not_found");

/** The cause of a refusal of `requestRepartition`. `row` is the repartition that causes it, when one does. */
type AdminRefusal = { reason: string; row?: { id: string; state: RepartitionState } };

/**
 * The operation name of each control-plane action, in `#guard` and in error attributes. The names are
 * constants, because `#guard` compares them on every request. A host operation cannot have one of
 * them, because the runtime refuses a host operation name with the `fokos` prefix.
 */
const RPC_OPERATION_NAMES: { readonly [A in FokosShardingAction]: `fokosRpc.${A}` } = {
	init: "fokosRpc.init",
	fork: "fokosRpc.fork",
	forkReady: "fokosRpc.forkReady",
	startImport: "fokosRpc.startImport",
	migrationPull: "fokosRpc.migrationPull",
	migrationAck: "fokosRpc.migrationAck",
	executeLocal: "fokosRpc.executeLocal",
	requestRepartition: "fokosRpc.requestRepartition",
	repartitionStatus: "fokosRpc.repartitionStatus",
	status: "fokosRpc.status",
	promotions: "fokosRpc.promotions",
	prepareDestroy: "fokosRpc.prepareDestroy",
	destroy: "fokosRpc.destroy",
};

/**
 * The level steps of the request and the answer of each control-plane action. An action that is not in
 * the table has no step.
 */
const CONTROL_LEVEL_STEPS: { readonly [A in FokosShardingAction]?: readonly FokosLevelStep[] } = {};

/** The names of the built-in jobs. They run first, in this order. */
const BUILTIN_JOBS = ["target_import", "target_ack", "trim", "source_repartition", "source_cleanup", "admin_outbox"] as const;

/** The most outbox rows that one step of the `admin_outbox` job sends. */
const ADMIN_OUTBOX_BATCH = 16;
const ADMIN_OUTBOX_TIMEOUT_MS = 5_000;
const ADMIN_OUTBOX_RETRY_BASE_MS = 1_000;
const ADMIN_OUTBOX_RETRY_MAX_MS = 5 * 60_000;

/**
 * Where a point key lives, with the facts the retry paths need: which step of the resolution chose
 * the target, the arena jump it took, and the learned range slice it used. `resolveOwner` reports the
 * public part only.
 */
type Resolution =
	| { kind: "local" }
	| {
			kind: "remote";
			target: FokosPartitionRef;
			speculative: boolean;
			via: "override" | "bloom" | "hash" | "range";
			/** The levels a hash jump skipped, when `via` is "hash". 1 is the immediate child. */
			relDepth?: number;
			/** The topology cache entry and the bitmap position of the hash target, when the topology chose it. */
			topologyHint?: { entry: TopologyEntry<HashTopologyView>; pos: number };
			/** The learned slice a range target came from, or null for the durable child or root. */
			learned: LearnedRangeSlice | null;
	  }
	| { kind: "out_of_range" };

type RemoteResolution = Extract<Resolution, { kind: "remote" }>;
type OwnedResolution = Exclude<Resolution, { kind: "out_of_range" }>;

/** The caches a resolution reads. The hash arena has no switch: each resolution reads it. */
type ResolveOptions = {
	/** Read the promotion Bloom cache. Each execution does on its first attempt. */
	bloom: boolean;
	/** Jump to the deepest learned range slice. Each execution does. */
	learnedRange: boolean;
};

/** The durable facts and the hash arena only: `owns()`. */
const EXACT: ResolveOptions = { bloom: false, learnedRange: false };
/** The first attempt of each execution, and `resolveOwner`. */
const HINTED: ResolveOptions = { bloom: true, learnedRange: true };
/**
 * Each retry of a visit whose spans have more than one routingHash. The hash arena and the learned range slices give the
 * same target to two keys of one owner, so one owner gets its keys in one sub-request. A Bloom hit
 * answers for one hash key only, and it can send the keys of one owner to two targets.
 */
const HINTED_NO_BLOOM: ResolveOptions = { bloom: false, learnedRange: true };

/**
 * The router facts of this partition, read once for one synchronous pass over many keys. No other
 * request runs until the pass yields, so one read gives the same answer as one read for each key. Do
 * not keep a view across an `await`: an owner can become a router at a cutover. The runtime keeps the
 * view of a router for all requests, so a caller must not change it.
 */
type RouterView = {
	readonly router: boolean;
	/** The direct range children. Empty on a hash partition, which routes with the hash arena. */
	readonly rangeChildren: readonly FokosChild[];
};

const NOT_ROUTER: RouterView = { router: false, rangeChildren: [] };

/**
 * One span of the footprint of a request, after normalization. `span` is the public form that the host
 * gave, which the runtime gives back to `split`, to `hooks.admit`, and to a local call.
 * `footprintIndex` is the position of the span in `footprint(req)`: `split` gets it, so the host reads
 * the part of its request that the span stands for.
 */
type NormalizedSpan = PointSpan | IntervalSpan;
/**
 * A span with one owner: an item, a position that names no item, or a hash key. A hash key routes as
 * the start of the hash key does, and the runtime refuses it inside a range tree.
 */
type PointSpan =
	| { kind: "item"; key: RouteKey; position: NormalizedPosition; span: FokosSpan; footprintIndex: number }
	| { kind: "position"; position: NormalizedPosition; span: FokosSpan; footprintIndex: number }
	| { kind: "hash_key"; position: NormalizedPosition; span: FokosSpan; footprintIndex: number };
/**
 * An interval span. `position` is its start, and `end` is its end, or null at the end of the table.
 * `routingHash` is the routingHash of the start. `interval` is the composite interval inside that
 * routingHash, or null when the interval crosses routingHashes.
 */
type IntervalSpan = {
	kind: "interval";
	routingHash: RoutingHash;
	interval: CompositeInterval | null;
	end: NormalizedPosition | null;
	position: NormalizedPosition;
	span: FokosSpan;
	footprintIndex: number;
};

/** The point spans of a request that resolved to one remote target. They share one resolution. */
type RemoteVisit = { resolution: RemoteResolution; spans: PointSpan[] };
/** The point spans of a request by target, as `#planPoints` builds them. `remote` is keyed by partition ID. */
type PointPlan = {
	local: PointSpan[];
	remote: Map<string, RemoteVisit>;
	/** The ownership epoch when the plan was made. A local run checks it (`#assertEpoch`). */
	epoch: number;
};
/** The spans of one routingHash that have a Bloom hit, each with its own resolution. */
type BloomRoutingHash = { routingHash: RoutingHash; spans: Array<{ span: PointSpan; resolution: RemoteResolution }> };
/** Where the spans of a `one_owner` request go. `many` is a set that is local and remote, or on two remote targets. */
type OneOwnerResolution = { kind: "local"; epoch: number } | { kind: "remote"; resolution: RemoteResolution } | { kind: "many" };
type FanOutParts = Array<FokosPart<unknown, unknown> | FokosPartFailure<unknown>>;
/** The parts of a `fan_out` run, and the failures that the failure policy reports. */
type FanOutRun = { parts: FanOutParts; localFailure?: { request: unknown; error: unknown }; remoteFailures: unknown[] };

/**
 * The facts of a remote target that the miss ladder reads: which step of the resolution chose it, and
 * the cache hint that it came from. A point resolution and a planned range visit both give one.
 */
type MissHint = Pick<RemoteResolution, "via" | "learned" | "relDepth" | "topologyHint">;

type AnyOperation = FokosOperation<unknown, unknown>;
type RoutedOperation = FokosRoutedOperation<unknown, unknown>;
type AnyExecution = FokosExecution<unknown, unknown>;
type FanOutExecution = Extract<AnyExecution, { kind: "fan_out" }>;
type WalkExecution = Extract<AnyExecution, { kind: "walk" }>;

/**
 * One planned visit of a walk: the visit the host gets, the base and the learned slice that the planner
 * chose it from, the interval of the request, and the hint of its target for the miss ladder.
 */
type RangePlan = {
	visit: FokosVisit;
	/** The part of the interval that the visit serves. */
	part: IntervalSpan;
	base: FrontierBase;
	learned: LearnedRangeSlice | null;
	hint: MissHint;
};

/** The visits of a walk, and the first position that they do not cover (`FokosWalkInput.resume`). */
type WalkPlan = { plans: RangePlan[]; resume: FokosStoragePosition | null };

/**
 * The most promoted routingHashes that one plan of an interval across routingHashes holds. A walk
 * resumes after them with `FokosWalkInput.resume`. A router does not count its hash children, because it
 * has at most `hashSplitN` of them.
 */
const MAX_PROMOTED_ROUTING_HASHES_PER_PLAN = 10;

/** The execution kinds that this runtime runs. */
type ExecutionKind = AnyExecution["kind"] | "local";

/**
 * The rules of each execution kind, checked once for each operation in the constructor, and the span
 * kinds that it plans, checked for each request.
 */
const EXECUTION_RULES: {
	readonly [K in ExecutionKind]: {
		readonly readSource: boolean;
		readonly needsReadOnly: boolean;
		readonly spanKinds: ReadonlyArray<FokosSpan["kind"]>;
	};
} = {
	one_owner: { readSource: true, needsReadOnly: false, spanKinds: ["item", "position", "hash_key"] },
	fan_out: { readSource: true, needsReadOnly: false, spanKinds: ["item", "position", "hash_key"] },
	walk: { readSource: true, needsReadOnly: true, spanKinds: ["interval"] },
	local: { readSource: false, needsReadOnly: false, spanKinds: [] },
};

/** One registered operation, compiled once in the constructor. */
type CompiledOperation = { descriptor: AnyOperation; kind: ExecutionKind };

/**
 * Where an execution runs. `owned`: on this partition, for its own scope. `readThrough`: on an import
 * source, for the caller slice of its target. A read-through admits nothing, runs no `beforeForward`,
 * applies no signal, and plans each span inside the caller slice.
 */
type ExecutionScope = { kind: "owned" } | { kind: "readThrough"; slice: FokosSlice };
const OWNED: ExecutionScope = { kind: "owned" };

export type FokosRuntimeConstructorOptions<TPolicy, Ops extends FokosOperationSpec> = FokosRuntimeOptions<TPolicy> & {
	ctx: DurableObjectState;
	hooks: FokosShardingHooks<TPolicy>;
	operations: FokosOperations<Ops>;
};

export class FokosShardingRuntime<TPolicy, Ops extends FokosOperationSpec> implements FokosShardingRpc {
	readonly #ctx: DurableObjectState;
	/** The id of this instance as a string. The id never changes, so it is made one time. */
	readonly #actorId: string;
	readonly #stub: FokosRuntimeOptions<TPolicy>["stub"];
	readonly #hooks: FokosShardingHooks<TPolicy>;
	readonly #ops: Record<string, AnyOperation>;
	readonly #compiled: Record<string, CompiledOperation>;
	readonly #store: FokosShardingStore;
	readonly #source: RepartitionSource;
	readonly #target: RepartitionTarget;
	readonly #scheduler: FokosScheduler;
	readonly #configOverrides: FokosRuntimeOptions<TPolicy>["config"];
	readonly #adminOutbox: FokosRuntimeOptions<TPolicy>["adminOutbox"];
	readonly #topologyCache: FokosRuntimeOptions<TPolicy>["topologyCache"];
	readonly #hostInitError: FokosRuntimeOptions<TPolicy>["hostInitError"];
	readonly #routingHashSeedResolver: RoutingHashSeedResolver;
	readonly #platform: FokosPlatform;

	/**
	 * The error of the storage step of the constructor, or of a config read. While it stands,
	 * `#guard` answers `partition_init_failed` and `runDueWork` re-arms at `INIT_RETRY_ALARM_MS`.
	 */
	#initError?: unknown;
	/** The immutable identity, from `__fokos/identity`. Absent until the first request or the `init` action. */
	#identity?: FokosPartitionIdentity;
	/** The mutable part of the last route context this partition received, from `__fokos/policy`. */
	#stored?: FokosStoredPolicy<TPolicy>;
	#routeCtx?: FokosRouteContext<TPolicy>;
	/** The bounded ancestor boundaries of a range partition, without its own slice. Empty otherwise. */
	#rangeAncestors: RangeAncestorInfo[] = [];
	#hashArena: HashTopology | null = null;
	#bloom: PartialRangeTopology | null = null;
	/**
	 * The router view, from the first read that finds this partition a router. It never changes after
	 * that: a router never becomes an owner again, and the partition ID and the slice of a split target
	 * never change. The cutover transaction reads no router view after it moves the state to `cutover`,
	 * so a cutover that rolls back cannot put a view here.
	 */
	#routerViewOfRouter: RouterView | null = null;

	/** Writes the Bloom filter at most once per `promotionBloomFlushMs`, in a timer task of its own. */
	readonly #bloomFlushThrottled: ReturnType<typeof throttleTrailing>;
	/** The plan of every visit `rangeVisits` returned, by the visit object, so `forwardRangeVisit` can fall back. */
	readonly #plans = new WeakMap<FokosVisit, RangePlan>();
	/**
	 * Counts the cutovers of this partition in this isolate. A cutover changes the owner of some keys, so
	 * a local run checks that the count did not change after its plan (`#assertEpoch`).
	 */
	#ownershipEpoch = 0;
	/** The stored `policyVersion` of the last policy conflict warning, so the warning occurs once for each version. */
	#policyConflictWarnedVersion?: number;

	constructor(opts: FokosRuntimeConstructorOptions<TPolicy, Ops>) {
		this.#ctx = opts.ctx;
		this.#actorId = opts.ctx.id.toString();
		this.#stub = opts.stub;
		this.#hooks = opts.hooks;
		this.#ops = opts.operations as Record<string, AnyOperation>;
		this.#compiled = this.#compileOperations();
		this.#configOverrides = opts.config;
		this.#adminOutbox = opts.adminOutbox;
		this.#topologyCache = opts.topologyCache;
		this.#hostInitError = opts.hostInitError;
		this.#routingHashSeedResolver = opts.routingHashSeedResolver ?? defaultRoutingHashSeedResolver;
		this.#platform = opts.platform ?? systemPlatform;
		this.#bloomFlushThrottled = throttleTrailing(this.#platform, () => this.#flushBloom());
		// The config is validated at its first read, not here: a throw degrades the object instead of
		// bricking the constructor.
		this.#store = new FokosShardingStore(opts.ctx.storage, { rangeHierarchyMaxRows: () => this.#config().rangeHierarchyMaxRows });

		const deps: RepartitionCommonDeps = {
			getPeer: (ref) => this.#peer(ref),
			hooks: this.#hooks as FokosShardingHooks<unknown>,
			identity: () => ({ ctx: this.routeContext(), identity: this.identity() }),
			scheduleWork: () => this.#scheduler.wake(),
			logParams: () => this.#logParams(),
			config: () => this.#config(),
			routingHashSeedResolver: this.#routingHashSeedResolver,
			platform: this.#platform,
			ensureAlarmSet: async (targetMs) => await this.#scheduler.ensureAlarmAtMost(targetMs),
			onCompleted: (plan, completedAt) => this.#recordCompletion(plan, completedAt),
			runtimeInternalNewEpoch: () => {
				this.#ownershipEpoch++;
			},
			snapshots: makeSnapshotStorage(opts.ctx.storage),
			blockConcurrencyWhile: (fn) => opts.ctx.blockConcurrencyWhile(fn),
			databaseSize: () => opts.ctx.storage.sql.databaseSize,
		};
		this.#source = new RepartitionSource(this.#store, deps);
		this.#target = new RepartitionTarget(this.#store, {
			...deps,
			hasIdentity: () => this.#identity !== undefined,
			applyTargetIdentity: (req) => this.#applyTargetIdentity(req),
			fork: {
				restart: () => opts.ctx.abort(FORK_RESTART_SENTINEL),
				actorId: this.#actorId,
				// The policy of a stored context is the policy of this table.
				actorIdOf: (ctx, ref) => this.#stub(ctx as FokosRouteContext<TPolicy>, ref.doName).id.toString(),
				maxSizeBytes: () => this.#maxSizeBytes(),
			},
		});
		this.#scheduler = new FokosScheduler({
			storage: opts.ctx.storage,
			platform: this.#platform,
			store: this.#store,
			fallbackAlarmMs: () => this.#config().fallbackAlarmMs,
			fastPathDelayMs: () => this.#config().fastPathDelayMs,
			isFenced: () => this.#store.isDestroying(),
			lifecycle: () => this.lifecycle(),
			jobs: () => [...this.#builtinJobs(), ...(this.#hooks.jobs ?? [])],
			logParams: () => this.#logParams(),
		});

		void opts.ctx.blockConcurrencyWhile(async () => {
			// The sharding store migrates first, before the host runs its own migrations.
			try {
				this.#store.runMigrations();
				await this.#adoptFork();
				const identity = this.#store.getIdentity();
				const stored = this.#store.getPolicy<TPolicy>();
				if (identity && stored) {
					this.#setIdentity(identity, stored);
					// The identity stays in memory, so the `status` and destroy actions still work.
					const seed = this.#routingHashSeedResolver(identity.topology.shardGroup);
					if (identity.routingHashSeed !== seed) {
						throw contextMismatch({ doName: identity.ref.doName, routingHashSeed: identity.routingHashSeed, expected: seed });
					}
				}
				const bloom = this.#store.getPromotionBloom();
				if (bloom) {
					this.#bloom = PartialRangeTopology.fromSnapshot(bloom);
				}
			} catch (error) {
				this.#initError = error;
				console.error({
					actorId: this.#actorId,
					actorName: this.#ctx.id.name,
					message: "fokos/runtime: the initialization of the partition failed.",
					error: String(error),
					errorProps: error,
				});
			}
		});
	}

	// ═══ dispatch ═══════════════════════════════════════════════════════════

	async dispatch<K extends keyof Ops & string>(
		op: K,
		routeCtx: FokosRouteContext<TPolicy>,
		req: Ops[K]["req"],
	): Promise<FokosEnvelope<Ops[K]["res"]>> {
		const compiled = this.#compiled[op];
		invariant(compiled, () => `fokos/runtime: operation ${op} is not registered`);
		let collector: RouteCollector | undefined;
		return await this.#guard(
			op,
			routeCtx,
			async (level) => {
				this.#ensureIdentity(routeCtx)();
				collector = new RouteCollector(level);
				return (await this.#dispatch(op, compiled, req, collector)) as FokosEnvelope<Ops[K]["res"]>;
			},
			() => collector,
		);
	}

	async #dispatch(op: string, compiled: CompiledOperation, req: unknown, collector: RouteCollector): Promise<FokosEnvelope<unknown>> {
		if (compiled.kind === "local") {
			const descriptor = compiled.descriptor as FokosLocalOperation<unknown, unknown>;
			if (descriptor.whileMigrating === "throw") {
				if (this.#target.isImporting()) {
					// The same gate the other shapes take, under the name of this operation: the request nudges
					// the import on before it is refused.
					await this.#nudgeImport();
					throw new FokosUnavailableError(SHARDING_UNAVAILABLE_CODES.partition_migrating, {
						message: "partition split in progress, please retry later",
						attributes: { operation: op },
					});
				}
				this.#assertSpansWritable(op, []);
			}
			const { call, signals } = this.#localCall();
			const value = await runAtLevel(descriptor.levelSteps ?? [], collector.level, req, (r) => descriptor.local(r, call));
			await this.#applySignals(signals);
			return envelope(value, collector.build());
		}

		const spans = this.#spansOf(op, compiled, req);
		if (this.#target.isImporting()) {
			return await this.#whileImporting(op, compiled, spans, req, collector);
		}
		const value = await this.#execute(op, compiled, spans, req, collector, OWNED);
		return envelope(value, collector.build());
	}

	/**
	 * Runs the executor of the operation. This is the only place that selects code by the execution
	 * kind: the import gate, the planner, the forward, the miss ladder, and the learning are the same
	 * for each kind.
	 */
	async #execute(
		op: string,
		compiled: CompiledOperation,
		spans: readonly NormalizedSpan[],
		req: unknown,
		collector: RouteCollector,
		scope: ExecutionScope,
	): Promise<unknown> {
		switch (compiled.kind) {
			case "one_owner":
				return await this.#runOneOwner(op, compiled, pointSpans(spans), req, collector, scope);
			case "fan_out":
				// A `fan_out` router builds new sub-requests with `split` and a new answer with `merge`, so it
				// converts the request up to its own level first, and the merged answer down at the end.
				return await runAtLevel(routedDescriptor(compiled).levelSteps ?? [], collector.level, req, (r) =>
					this.#runFanOut(op, compiled, pointSpans(spans), r, collector, scope),
				);
			case "walk":
				return scope.kind === "owned"
					? await this.#runWalk(op, compiled, intervalSpan(spans), req, collector)
					: await this.#runWalkReadThrough(op, compiled, intervalSpan(spans), req, collector, scope.slice);
			case "local":
				return invariant(false, "fokos/runtime: a local operation has no executor");
		}
	}

	/**
	 * The footprint of a request as normalized spans. Each span gets its position here, so a key is
	 * hashed one time for each request. A span kind that the execution does not plan is a defect of the
	 * host, so it throws `sharding_operation_invalid`.
	 */
	#spansOf(op: string, compiled: CompiledOperation, req: unknown): NormalizedSpan[] {
		if (compiled.kind === "local") {
			return [];
		}
		const allowed = EXECUTION_RULES[compiled.kind].spanKinds;
		const footprint = routedDescriptor(compiled).footprint(req);
		const spans: NormalizedSpan[] = [];
		for (const [footprintIndex, span] of footprint.entries()) {
			if (!allowed.includes(span.kind)) {
				throw invalidSpan(op, compiled.kind, span.kind);
			}
			spans.push(this.#normalizeSpan(op, span, footprintIndex));
		}
		if (compiled.kind === "walk") {
			if (spans.length !== 1) {
				throw new FokosInternalError(SHARDING_INTERNAL_CODES.sharding_operation_invalid, {
					message: "the footprint of a walk is one interval span",
					attributes: { operation: op, spans: spans.length },
				});
			}
			// Every path makes the spans here: a dispatch, an importing target before it sends the request to
			// its source, the read-through on the source, and a new plan after a miss or a cutover. So the
			// refusal holds on each path, at the first partition that gets the request.
			const [span] = spans;
			if (span.kind === "interval" && span.interval === null && walkExecution(compiled).order(req) === "desc") {
				throw new FokosInternalError(SHARDING_INTERNAL_CODES.sharding_operation_invalid, {
					message: "a walk plans an interval across routingHashes in ascending order only",
					attributes: { operation: op },
				});
			}
		}
		return spans;
	}

	#normalizeSpan(op: string, span: FokosSpan, footprintIndex: number): NormalizedSpan {
		switch (span.kind) {
			case "item":
				return { kind: "item", key: span.key, position: this.#positionOf(span.key), span, footprintIndex };
			case "position":
				return { kind: "position", position: this.#positionOf(span.position), span, footprintIndex };
			case "hash_key":
				return { kind: "hash_key", position: this.#positionOf({ hashKey: span.hashKey, sortKey: NO_SORT_KEY }), span, footprintIndex };
			case "interval": {
				const position = this.#positionOf(span.interval.start);
				const end = span.interval.end === null ? null : this.#positionOf(span.interval.end);
				const interval = compositeIntervalOf(position, end);
				return { kind: "interval", routingHash: position.routingHash, interval, end, position, span, footprintIndex };
			}
			default:
				throw invalidSpan(op, "unknown", (span as { kind: string }).kind);
		}
	}

	/**
	 * Starts a pass soon when the import is due, and restores the fallback alarm. While the import waits
	 * for a retry, a pass can do no import work: the pass that deferred the import armed the alarm at
	 * the retry time, and the fallback covers a lost alarm. So a request in that time starts no pass.
	 */
	async #nudgeImport(): Promise<void> {
		const now = this.#platform.now();
		if ((this.#target.importRecord()?.nextAttemptAt ?? now) <= now) {
			this.#scheduler.wake();
		}
		await this.#scheduler.ensureAlarmAtMost(now + this.#config().fallbackAlarmMs);
	}

	/**
	 * The lifecycle gate. An incomplete target holds only some of the rows of its slice, so a write
	 * cannot apply and a read cannot be answered locally. The request also asks for one more import
	 * step and restores the fallback alarm, so the partition makes progress even when no start
	 * notification arrived.
	 */
	async #whileImporting(
		op: string,
		compiled: CompiledOperation,
		spans: readonly NormalizedSpan[],
		req: unknown,
		collector: RouteCollector,
	): Promise<FokosEnvelope<unknown>> {
		await this.#nudgeImport();
		// `dispatch` gates a `local` operation with `whileMigrating: "throw"` before this point and runs
		// every other `local` operation without the gate, so this gate never sees one.
		const descriptor = routedDescriptor(compiled);
		const record = this.#target.importRecord();
		invariant(record, "fokos/runtime: importing without an import record");
		if (descriptor.whileMigrating === "throw") {
			// `importState` tells a sender that followed its Bloom filter here that this partition has no
			// page yet. That sender resolves the key again without the filter (see `#missLadder`).
			throw new FokosUnavailableError(SHARDING_UNAVAILABLE_CODES.partition_migrating, {
				message: "partition split in progress, please retry later",
				attributes: { operation: op, importState: record.state },
			});
		}

		// Ownership only, never a forward: a span this partition cannot own is a routing defect, and a
		// span it owns is answered by the source for as long as the import runs.
		for (const span of spans) {
			if (span.kind === "interval") {
				if (span.interval === null) {
					this.#hashScopeOf(op, span, null);
				} else {
					this.#assertCanOwnInterval(op, span.routingHash, span.interval);
				}
			} else if (!this.#ownsByTopology(span.position)) {
				throw misrouted(op, "key outside this partition");
			}
		}
		// This partition owns the scope and its source executes for it: both facts reach the caller, and
		// the source's list travels unchanged. A hash target writes its own depth on the range nodes the
		// source reached through a promotion: the target owns the promoted key, so its depth is the one a
		// router above must learn, not the shallower depth of the source that read on its behalf.
		collector.add(this.#selfNode("read_through"));
		collector.countForward();
		let result: FokosEnvelope<unknown>;
		try {
			// The source runs the request of the original sender, so the call carries the level of that sender.
			result = await this.#peer(this.#target.sourceRef(record)).fokosRpc("executeLocal", {
				protocol: collector.level,
				op,
				repartitionId: record.repartitionId,
				caller: this.identity().ref,
				request: req,
			});
		} catch (e) {
			// As in `#forwardTo`: the error carries the routing of the source and of this hop, and the
			// partition that raised the error stays at the head of the list.
			const routed = routedError(e);
			if (routed) {
				const stamp = this.#hashDepthStampForRangeNodes();
				const raiser = routed.routing.servedBy[0];
				collector.mergeForwarded(routed.routing, stamp);
				if (raiser) {
					collector.addRaiser(stamp ? stamp(raiser) : raiser);
				}
				routed.routing = collector.build();
			}
			throw e;
		}
		this.#learn(result.routing.servedBy, routingHashesOf(spans));
		collector.mergeForwarded(result.routing, this.#hashDepthStampForRangeNodes());
		return envelope(result.value, collector.build());
	}

	// ═══ the one_owner executor ═════════════════════════════════════════════

	/**
	 * Runs the whole request on the one owner of its spans.
	 * When the spans have more than one owner, the answer is `onManyOwners`.
	 */
	async #runOneOwner(
		op: string,
		compiled: CompiledOperation,
		spans: readonly PointSpan[],
		req: unknown,
		collector: RouteCollector,
		scope: ExecutionScope,
	): Promise<unknown> {
		const descriptor = routedDescriptor(compiled);
		const owner = this.#oneOwner(op, spans, HINTED, scope);
		if (owner.kind === "local") {
			this.#admitIn(scope, op, descriptor, spans);
			const before = this.#beforeForwardIn(scope, descriptor, req);
			const { value, signals } = await this.#runLocalScope(op, descriptor, req, collector, scope, owner.epoch, spans);
			await this.#applySignalsIn(scope, [...before, ...signals]);
			return value;
		}
		const before = this.#beforeForwardIn(scope, descriptor, req);
		if (owner.kind === "many") {
			// A value and not an error: on a split shard group this is the ordinary answer for such a
			// set, and it carries no side effects at any depth of a forwarding chain.
			await this.#applySignalsIn(scope, before);
			return manyOwnersAnswer(op, compiled);
		}
		const forwarded = this.#forwardOneOwner(op, compiled, spans, req, owner.resolution, collector, scope, 0);
		forwarded.catch(() => {});
		await this.#applySignalsIn(scope, before);
		return await forwarded;
	}

	/**
	 * Where the spans of a `one_owner` request go. A Bloom hit answers for one routingHash, so it can make
	 * the spans of one owner look like the spans of two partitions. Such a set resolves again with the
	 * Bloom step off before the answer is `many`.
	 */
	#oneOwner(op: string, spans: readonly PointSpan[], opts: ResolveOptions, scope: ExecutionScope): OneOwnerResolution {
		if (spans.length === 1 && scope.kind === "owned") {
			// One span has one owner, and the Bloom guard keeps the resolution of a lone routingHash, so
			// the plan is the resolution of its position. This is the path of every point request.
			const [span] = spans;
			const resolution = this.#resolvePosition(span.position, opts);
			if (resolution.kind === "out_of_range") {
				throw misrouted(op, span.kind === "position" ? "position outside this partition" : "key outside this partition");
			}
			if (span.kind === "hash_key") {
				this.#assertHashKeyRoute(op, resolution);
			}
			return resolution.kind === "local" ? { kind: "local", epoch: this.#ownershipEpoch } : { kind: "remote", resolution };
		}
		const plan = this.#plan(op, spans, opts, scope);
		if (plan.remote.size === 0) {
			return { kind: "local", epoch: plan.epoch };
		}
		const [first] = plan.remote.values();
		if (plan.remote.size === 1 && plan.local.length === 0) {
			return { kind: "remote", resolution: first.resolution };
		}
		if (opts.bloom && [...plan.remote.values()].some((visit) => isBloomHit(visit.resolution))) {
			return this.#oneOwner(op, spans, HINTED_NO_BLOOM, scope);
		}
		return { kind: "many" };
	}

	/**
	 * Forwards a `one_owner` request and falls back after a cache miss. After the fallback the spans can
	 * be local, on one remote target, or on more than one partition. A `one_owner` request never fans
	 * out, and every error that starts a fallback comes from a check before the handler, so no handler
	 * ran on the chain.
	 */
	async #forwardOneOwner(
		op: string,
		compiled: CompiledOperation,
		spans: readonly PointSpan[],
		req: unknown,
		resolution: RemoteResolution,
		collector: RouteCollector,
		scope: ExecutionScope,
		retries: number,
	): Promise<unknown> {
		const answer = await this.#forwardVisit(op, compiled, { resolution, spans }, req, collector, retries);
		if (answer.kind === "answered") {
			return answer.value;
		}
		const owner = this.#oneOwner(op, spans, answer.opts, scope);
		if (owner.kind === "many") {
			return manyOwnersAnswer(op, compiled);
		}
		if (owner.kind === "local") {
			const descriptor = routedDescriptor(compiled);
			this.#admitIn(scope, op, descriptor, spans);
			const { value, signals } = await this.#runLocalScope(op, descriptor, req, collector, scope, owner.epoch, spans);
			await this.#applySignalsIn(scope, signals);
			return value;
		}
		return await this.#forwardOneOwner(op, compiled, spans, req, owner.resolution, collector, scope, retries + 1);
	}

	// ═══ the point planner, the forward, and the miss ladder ════════════════

	/** The plan of the point spans of a request, in the scope of the execution. */
	#plan(op: string, spans: readonly PointSpan[], opts: ResolveOptions, scope: ExecutionScope): PointPlan {
		return scope.kind === "owned" ? this.#planPoints(op, spans, opts) : this.#planInCallerSlice(op, spans, scope.slice);
	}

	/**
	 * Resolves each point span, and groups the remote spans by their target. When a span has a Bloom
	 * hit, the speculation guard runs before the spans are grouped.
	 */
	#planPoints(op: string, spans: readonly PointSpan[], opts: ResolveOptions): PointPlan {
		const plan: PointPlan = { local: [], remote: new Map(), epoch: this.#ownershipEpoch };
		// The spans with a Bloom hit wait for the guard, by routingHash. The filter answers for a whole
		// routingHash, so the spans of one routingHash always go to one place.
		let bloomHits: Map<string, BloomRoutingHash> | undefined;
		const view = this.#routerView();
		for (const span of spans) {
			const resolution = this.#resolvePosition(span.position, opts, view);
			if (resolution.kind === "out_of_range") {
				throw misrouted(op, span.kind === "position" ? "position outside this partition" : "key outside this partition");
			}
			if (span.kind === "hash_key") {
				this.#assertHashKeyRoute(op, resolution);
			}
			if (!isBloomHit(resolution)) {
				addToPlan(plan, span, resolution);
				continue;
			}
			bloomHits ??= new Map();
			const id = span.position.routingHash.toHex();
			let hit = bloomHits.get(id);
			if (hit === undefined) {
				hit = { routingHash: span.position.routingHash, spans: [] };
				bloomHits.set(id, hit);
			}
			hit.spans.push({ span, resolution });
		}
		if (bloomHits) {
			this.#guardBloomHits(bloomHits, plan, view.router);
		}
		return plan;
	}

	/**
	 * The plan of a read-through on the source. Each span must be inside the caller slice. A promoted
	 * routingHash of a `hash_child` caller slice goes to its range tree, because the rows of this
	 * partition are stale copies or already collected. A range or promoted-routingHash caller slice is
	 * itself inside a range tree, so only a hash-child caller can reach one. Every other span runs here.
	 */
	#planInCallerSlice(op: string, spans: readonly PointSpan[], slice: FokosSlice): PointPlan {
		const topology = this.identity().topology;
		const plan: PointPlan = { local: [], remote: new Map(), epoch: this.#ownershipEpoch };
		for (const span of spans) {
			const { routingHash } = span.position;
			if (!sliceIncludesPosition(slice, routingHash, span.position, topology)) {
				throw misrouted(op, "key outside the caller slice");
			}
			const promoted = slice.kind === "hash_child" && this.#store.hasTerminalRouteOverride(routingHash);
			const resolution = promoted ? this.#rangeOwner(routingHash, span.position, "override", false, true) : LOCAL;
			if (span.kind === "hash_key") {
				this.#assertHashKeyRoute(op, resolution);
			}
			addToPlan(plan, span, resolution);
		}
		return plan;
	}

	/**
	 * The speculation guard of a point plan. It keeps a Bloom hit only when the hit cannot split the
	 * spans of one owner over two sub-requests.
	 *
	 * Why. The owner of a key must receive all its keys of this request in one sub-request: `txCommit`
	 * compares its keys with the lock rows of the transaction that it owns, and throws
	 * `commit_keyset_mismatch` when the two sets differ. A Bloom hit is a guess for one routingHash R,
	 * and it sends the spans of R to a range partition of R. When the guess is wrong, the range partition
	 * refuses, and the spans of R fall back to the exact target of R: the partition that owns R without
	 * the filter. When another routingHash also goes to that exact target, the owner then receives two
	 * sub-requests.
	 *
	 * How. The input is `plan`, the spans without a Bloom hit, and `bloomHits`, the spans of each
	 * routingHash R with a Bloom hit.
	 * 1. For each R, find its exact target with `#hashTopologyOwner`. R has no cut-over route override
	 *    here, because a Bloom hit comes after the override check. So the exact target is the topology
	 *    owner, `local` or a hash descendant, and the guard reads no route override again.
	 * 2. Count the Bloom routingHashes at each exact target.
	 * 3. The exact target of R is shared when another Bloom routingHash has the same exact target, or
	 *    when `plan` already has a span there. A span of `plan` belongs to another routingHash, because
	 *    the filter answers for the whole routingHash, so each span of R has a Bloom hit.
	 * 4. When the target is shared, each span of R goes to the exact target, and the owner gets all its
	 *    spans in one sub-request. Otherwise each span of R keeps its Bloom resolution. A later fallback
	 *    then reaches a partition that gets no other span of this request from this partition.
	 *
	 * The guard compares the exact target of R only with the targets that `plan` already holds. The
	 * resolution of a span without a Bloom hit is exact, or it names a range partition of its own
	 * routingHash. A range partition of another routingHash is never the exact target of R.
	 *
	 * Example. This hash leaf owns `alice` and `carol`. A commit has the keys (alice, a) and
	 * (carol, b). The filter gives a false positive for `alice`.
	 * - Without the guard, (alice, a) goes to the range root of `alice`, which does not exist, and
	 *   (carol, b) runs here. The fallback then runs (alice, a) here in a second call. The first call
	 *   has {b}, the lock rows have {a, b}, and the commit throws `commit_keyset_mismatch`.
	 * - With the guard, the exact target of `alice` is `local`, and `plan.local` holds (carol, b). The
	 *   target is shared, so (alice, a) runs here with (carol, b) in one call.
	 * - When the commit has only `alice` keys, no other routingHash shares `local`. The Bloom hit stays,
	 *   and a true positive saves the forwards to the range owner.
	 */
	#guardBloomHits(bloomHits: Map<string, BloomRoutingHash>, plan: PointPlan, router: boolean): void {
		const owners: Array<{ hit: BloomRoutingHash; owner: OwnedResolution; id: string }> = [];
		const routingHashesAt = new Map<string, number>();
		for (const hit of bloomHits.values()) {
			const owner = this.#hashTopologyOwner(hit.routingHash, router);
			const id = owner.kind === "local" ? "local" : owner.target.partitionId;
			owners.push({ hit, owner, id });
			routingHashesAt.set(id, (routingHashesAt.get(id) ?? 0) + 1);
		}
		for (const { hit, owner, id } of owners) {
			// An earlier routingHash of this loop adds spans at `id` only when two Bloom routingHashes
			// share `id`, and then the count already says that the target is shared.
			const shared = routingHashesAt.get(id)! > 1 || (id === "local" ? plan.local.length > 0 : plan.remote.has(id));
			for (const { span, resolution } of hit.spans) {
				addToPlan(plan, span, shared ? owner : resolution);
			}
		}
	}

	/**
	 * One forward of the point spans of one visit. On a cache miss it forgets the hint and the node of
	 * the target, and gives the executor the options to plan the spans of the visit again. The executor
	 * decides what the new plan means. Every error that starts a fallback comes before any handler ran
	 * on the target.
	 */
	async #forwardVisit(
		op: string,
		compiled: CompiledOperation,
		visit: { resolution: RemoteResolution; spans: readonly PointSpan[] },
		req: unknown,
		collector: RouteCollector,
		retries: number,
	): Promise<{ kind: "answered"; value: unknown } | { kind: "missed"; opts: ResolveOptions }> {
		const { target } = visit.resolution;
		const routingHashes = routingHashesOf(visit.spans);
		try {
			return { kind: "answered", value: await this.#forwardTo(collector, target, op, req, routingHashes) };
		} catch (e) {
			// The ladder forgets the hint of the miss also on the last retry, so the next request does not repeat it.
			const opts = this.#missLadder(
				routingHashes[0],
				visit.resolution,
				e,
				routedDescriptor(compiled).readOnly === true,
				oneRoutingHash(visit.spans),
			);
			if (!opts || retries >= this.#config().maxForwardRetries) {
				throw e;
			}
			collector.forget(target.partitionId);
			return { kind: "missed", opts };
		}
	}

	/**
	 * The options to plan the spans of a failed forward again with, or null when the failure is not a
	 * cache miss. It forgets the hint that caused the miss, so the next plan cannot repeat it. The spans
	 * share the target of `hint`, thus they share its hint, and one forget covers all of them.
	 * `routingHash` is the routingHash of the first span. With `bloomOnRetry`, a retry can use the Bloom
	 * step again: the spans of the visit have one routingHash, and a Bloom hit answers for a whole
	 * routingHash, so it cannot split them. Otherwise every retry turns the Bloom step off and keeps the
	 * learned range slices.
	 */
	#missLadder(routingHash: RoutingHash, hint: MissHint, e: unknown, readOnly: boolean, bloomOnRetry: boolean): ResolveOptions | null {
		const retry = (opts: ResolveOptions) => (bloomOnRetry ? opts : HINTED_NO_BLOOM);
		const notInitialized = FokosError.isCode(e, SHARDING_ROUTING_CODES.range_partition_not_initialized);
		const notCutOver = FokosError.isCode(e, SHARDING_UNAVAILABLE_CODES.repartition_not_cut_over);
		if (hint.learned && notInitialized) {
			this.#store.deleteLearnedRangeSlice(routingHash, hint.learned);
			return retry({ bloom: hint.via === "bloom", learnedRange: true });
		}
		// A Bloom hit can name the range root of a key whose promotion has not cut over. The exact
		// resolution reads the route overrides, so it names the partition that owns the key now.
		if (hint.via === "bloom" && (notInitialized || isAwaitingData(e) || (readOnly && notCutOver))) {
			return retry({ bloom: false, learnedRange: true });
		}
		if (hint.via === "hash" && (hint.relDepth ?? 1) > 1 && FokosError.isCode(e, SHARDING_ROUTING_CODES.hash_partition_not_initialized)) {
			// The hint that missed is the one at `relDepth`: the topology, the arena, or both.
			if (hint.topologyHint) {
				cutTopologyHint(hint.topologyHint.entry, hint.topologyHint.pos);
			}
			const arena = this.#arena();
			if (arena?.invalidate(routingHash, hint.relDepth!)) {
				this.#store.putHashArena(arena.toSnapshot());
			}
			return retry(HINTED);
		}
		return null;
	}

	// ═══ the fan_out executor ═══════════════════════════════════════════════

	/** Runs a `fan_out`: one sub-request for each owner, then `merge`. */
	async #runFanOut(
		op: string,
		compiled: CompiledOperation,
		spans: readonly PointSpan[],
		req: unknown,
		collector: RouteCollector,
		scope: ExecutionScope,
	): Promise<unknown> {
		const descriptor = routedDescriptor(compiled);
		const execution = fanOutExecution(compiled);
		if (spans.length === 0) {
			// A request with no spans names no owner, so the partition that gets it runs the handler.
			this.#admitIn(scope, op, descriptor, []);
			const before = this.#beforeForwardIn(scope, descriptor, req);
			if (!descriptor.readOnly) {
				this.#assertSpansWritable(op, []);
			}
			const { call, signals } = this.#localCall(sliceOf(scope));
			const value = await this.#runLocal(descriptor, req, call, collector.level);
			await this.#applySignalsIn(scope, [...before, ...signals]);
			return value;
		}

		const plan = this.#plan(op, spans, HINTED, scope);
		const remote = [...plan.remote.values()];
		const collect = execution.failurePolicy === "collect";

		// Admission, `beforeForward`, the local work, and the start of every remote call run in the same
		// synchronous block as the plan above: an outbound RPC yields only at the first await of
		// `#runParts`, so a cutover cannot interleave between the ownership decision and the write.
		// Under `collect`, the local part admits its own spans, so a refusal fails only that part.
		if (plan.local.length > 0 && !collect) {
			this.#admitIn(scope, op, descriptor, plan.local);
		}
		const signals: FokosSignals[] = this.#beforeForwardIn(scope, descriptor, req);
		const run = await this.#runParts(op, compiled, req, plan, remote, collector, 0, signals, collect, scope);
		return this.#settleFanOut(op, execution, run, remote.length);
	}

	/**
	 * The answer of a `fan_out` operation after each part settled. Under `collect`, `merge` gets every
	 * part, the failed parts included. Otherwise a failure throws: the local part is the more specific
	 * answer, and every remote part has been attempted by now.
	 */
	#settleFanOut(op: string, execution: FanOutExecution, run: FanOutRun, partCount: number): unknown {
		if (execution.failurePolicy === "collect") {
			return execution.merge(run.parts);
		}
		const { localFailure, remoteFailures } = run;
		if (localFailure) {
			throw localFailure.error;
		}
		if (remoteFailures.length > 0) {
			throw new FokosInternalError(SHARDING_INTERNAL_CODES.partition_fanout_failed, {
				message: "a remote group of the operation failed",
				cause: remoteFailures[0],
				attributes: {
					operation: op,
					failureCount: remoteFailures.length,
					groupCount: partCount,
					// `cause` is a non-enumerable own property, so it does not cross an RPC hop. The
					// caller still needs the failure it stands for, and `attributes` does cross.
					...causeAttributes(remoteFailures[0]),
				},
			});
		}
		// Only `collect` adds a failed part.
		return execution.merge(run.parts as Array<FokosPart<unknown, unknown>>);
	}

	/**
	 * Runs the local part of a `fan_out` operation and starts each remote part, in the synchronous
	 * block of the caller, then settles them by the failure policy. With `admitLocal`, the local part
	 * admits its spans itself; otherwise the caller admitted them. `signals` holds the signals of the
	 * caller, which apply with the local part. A `fail_fast` failure throws at once. An `attempt_all`
	 * failure comes back after each part settled. A `collect` failure comes back as a failed part, after
	 * each part settled.
	 */
	async #runParts(
		op: string,
		compiled: CompiledOperation,
		req: unknown,
		plan: PointPlan,
		remote: RemoteVisit[],
		collector: RouteCollector,
		retries: number,
		signals: FokosSignals[],
		admitLocal: boolean,
		scope: ExecutionScope,
	): Promise<FanOutRun> {
		const descriptor = routedDescriptor(compiled);
		const execution = fanOutExecution(compiled);
		const { local } = plan;
		const collect = execution.failurePolicy === "collect";
		const settleAll = execution.failurePolicy !== "fail_fast";
		let localCall: { request: unknown; value: unknown; signals: FokosSignals[] } | undefined;
		// An `attempt_all` or `collect` operation runs every part before it reports a failure, and that
		// includes the case where the local part is the part that failed. The report waits until the
		// remote parts have settled, so a decided transaction still reaches every partition that holds
		// a piece of it.
		let localFailure: { request: unknown; error: unknown } | undefined;
		if (local.length > 0) {
			const { call, signals: own } = this.#localCall(sliceOf(scope), local);
			const request = execution.split(req, local.map(publicSpan), local.map(footprintIndexOf));
			collector.add(this.#selfNode("executed"));
			try {
				if (admitLocal) {
					this.#admitIn(scope, op, descriptor, local);
				}
				this.#assertEpoch(plan.epoch);
				if (!descriptor.readOnly) {
					this.#assertSpansWritable(op, local);
				}
				localCall = { request, value: this.#runLocal(descriptor, request, call, collector.level), signals: own };
			} catch (error) {
				if (!settleAll) {
					throw error;
				}
				localFailure = { request, error };
			}
		}
		const remoteCalls = remote.map((visit) => {
			const promise = this.#forwardFanOutVisit(op, compiled, req, visit, collector, retries, scope);
			// A rejection that lands while the signals below run must not count as unhandled; it is
			// awaited right after.
			promise.catch(() => {});
			return promise;
		});

		if (localCall) {
			try {
				localCall.value = await localCall.value;
				signals.push(...localCall.signals);
			} catch (error) {
				if (!settleAll) {
					throw error;
				}
				localFailure = { request: localCall.request, error };
				localCall = undefined;
			}
		}
		await this.#applySignalsIn(scope, signals);

		// The merge over remote parts makes this partition a router of the request. A partition that also
		// ran the handler keeps its `executed` role.
		if (remoteCalls.length > 0) {
			collector.add(this.#selfNode("merged"));
		}
		const parts: FanOutParts = [];
		const remoteFailures: unknown[] = [];
		if (settleAll) {
			for (const [i, result] of (await Promise.allSettled(remoteCalls)).entries()) {
				if (result.status === "fulfilled") {
					parts.push(...result.value);
				} else if (collect) {
					// The part failed after its fallbacks. It is one failed part, with the sub-request that
					// its first forward sent.
					const visit = remote[i];
					const request = execution.split(req, visit.spans.map(publicSpan), visit.spans.map(footprintIndexOf));
					parts.push({ target: visit.resolution.target, request, error: result.reason });
				} else {
					remoteFailures.push(result.reason);
				}
			}
		} else {
			parts.push(...(await Promise.all(remoteCalls)).flat());
		}
		if (localCall) {
			parts.push({ target: "local", request: localCall.request, result: localCall.value });
		} else if (collect && localFailure) {
			parts.push({ target: "local", request: localFailure.request, error: localFailure.error });
		}
		return { parts, localFailure, remoteFailures };
	}

	/**
	 * Forwards one remote part of a `fan_out` operation, and falls back after a cache miss: it plans the
	 * spans of the part again, and runs them where they resolve now. The answer holds one part for each
	 * forward that answered and one for a local run.
	 *
	 * A router below the target can apply one part before another part fails, so the fallback can send
	 * a key again to an owner that applied it. Each `fan_out` operation is safe to repeat for each span.
	 */
	async #forwardFanOutVisit(
		op: string,
		compiled: CompiledOperation,
		req: unknown,
		visit: RemoteVisit,
		collector: RouteCollector,
		retries: number,
		scope: ExecutionScope,
	): Promise<FanOutParts> {
		const descriptor = routedDescriptor(compiled);
		const execution = fanOutExecution(compiled);
		const { target } = visit.resolution;
		const request = execution.split(req, visit.spans.map(publicSpan), visit.spans.map(footprintIndexOf));
		const answer = await this.#forwardVisit(op, compiled, visit, request, collector, retries);
		if (answer.kind === "answered") {
			return [{ target, request, result: answer.value }];
		}
		// The plan, the admission, the local run, and the start of each remote part run in one synchronous
		// block, as in `#runFanOut`.
		const collect = execution.failurePolicy === "collect";
		const plan = this.#plan(op, visit.spans, answer.opts, scope);
		if (plan.local.length > 0 && !collect) {
			this.#admitIn(scope, op, descriptor, plan.local);
		}
		const { parts, localFailure, remoteFailures } = await this.#runParts(
			op,
			compiled,
			req,
			plan,
			[...plan.remote.values()],
			collector,
			retries + 1,
			[],
			collect,
			scope,
		);
		if (collect) {
			return parts;
		}
		if (localFailure) {
			throw localFailure.error;
		}
		if (remoteFailures.length > 0) {
			throw remoteFailures[0];
		}
		return parts;
	}

	// ═══ the walk executor ══════════════════════════════════════════════════

	/**
	 * The read-through of a walk on the source. For an interval inside one routingHash: one visit for the
	 * part of the interval inside the caller slice. The source holds every row of the slice, so the
	 * handler answers for the whole part, and no walk runs. A promoted routingHash of a `hash_child`
	 * caller slice goes to its range root, because the rows here are stale copies or already collected;
	 * the routers below the root fan out. An interval across routingHashes is walked inside the
	 * `hash_child` caller slice, as an owner walks it.
	 */
	async #runWalkReadThrough(
		op: string,
		compiled: CompiledOperation,
		span: IntervalSpan,
		req: unknown,
		collector: RouteCollector,
		slice: FokosSlice,
	): Promise<unknown> {
		const descriptor = routedDescriptor(compiled);
		const { routingHash, interval } = span;
		if (interval === null) {
			if (slice.kind !== "hash_child") {
				throw misrouted(op, "interval across routingHashes outside a hash caller slice");
			}
			return await this.#walkPlans(op, compiled, req, this.#planAcross(op, span, slice), collector, { kind: "readThrough", slice });
		}
		if (!sliceIncludesRoutingHash(slice, routingHash, this.identity().topology)) {
			throw misrouted(op, "hash key outside the caller slice");
		}
		let request = req;
		let part = span;
		if (slice.kind === "range") {
			if (!segmentIntersects(slice.start, slice.end, interval)) {
				throw misrouted(op, "interval disjoint from the caller slice");
			}
			// The part of the interval inside the composite slice.
			part = clipIntervalSpan(span, slice.start, slice.end);
			request = walkExecution(compiled).split(req, [part.span], [part.footprintIndex]);
		}
		if (slice.kind === "hash_child" && this.#store.hasTerminalRouteOverride(routingHash)) {
			const root = refOf(resolveRangePartitionContext(this.routeContext(), routingHash, null, null));
			return await this.#forwardTo(collector, root, op, request, [routingHash]);
		}
		collector.add(this.#selfNode("executed"));
		return await this.#runLocal(descriptor, request, this.#localCall(slice, [part]).call, collector.level);
	}

	/** Runs a walk on this partition: the host walks the planned visits of the interval. */
	async #runWalk(op: string, compiled: CompiledOperation, span: IntervalSpan, req: unknown, collector: RouteCollector): Promise<unknown> {
		const plan = this.#planWalk(op, span, walkExecution(compiled).order(req), true);
		return await this.#walkPlans(op, compiled, req, plan, collector, OWNED);
	}

	/**
	 * The plan of a walk of `span` on this partition, in the owned scope. An interval inside one
	 * routingHash plans with the composite frontier, and an interval across routingHashes with
	 * `#planAcross`, in ascending order only.
	 */
	#planWalk(op: string, span: IntervalSpan, order: "asc" | "desc", bloom: boolean): WalkPlan {
		if (span.interval !== null) {
			return { plans: this.#planInterval(op, span, order, bloom), resume: null };
		}
		// `#spansOf` refuses a descending walk across routingHashes, and every span comes from it.
		invariant(order === "asc", "fokos/runtime.planWalk: a walk across routingHashes is ascending");
		return this.#planAcross(op, span, null);
	}

	/**
	 * Gives the visits of a plan to the walk of the host. In the owned scope the walk admits the spans
	 * of its local visits one time, runs `beforeForward`, and applies the signals. In a read-through it
	 * does none of these, and each local call has the caller slice.
	 */
	async #walkPlans(
		op: string,
		compiled: CompiledOperation,
		req: unknown,
		plan: WalkPlan,
		collector: RouteCollector,
		scope: ExecutionScope,
	): Promise<unknown> {
		const descriptor = routedDescriptor(compiled);
		const execution = walkExecution(compiled);
		const owned = scope.kind === "owned";
		const slice = sliceOf(scope);
		// The walk admits the parts that run here before they run: the local parts of the first plan before
		// `beforeForward`, and the local parts of a new plan after a fallback or a cutover that no earlier
		// admission covers. A partition only gives rows away, so the local parts of a new plan are inside
		// the parts of the plan before it, and the admission of a part runs one time.
		const admittedParts: IntervalSpan[] = [];
		const admitPlan = (next: WalkPlan) => {
			if (!owned) {
				return;
			}
			const parts: IntervalSpan[] = [];
			for (const p of next.plans) {
				if (p.visit.target === "local" && !admittedParts.some((a) => coversPart(a, p.part))) {
					parts.push(p.part);
				}
			}
			if (parts.length > 0) {
				this.#admit(op, descriptor, parts);
				admittedParts.push(...parts);
			}
		};
		admitPlan(plan);
		const signals = owned ? this.#beforeForward(descriptor, req) : [];
		const local = (r: unknown, spans: () => readonly NormalizedSpan[]) => {
			const { call, signals: own } = this.#localCall(slice, spans);
			collector.add(this.#selfNode("executed"));
			const out = this.#runLocal(descriptor, r, call, collector.level);
			signals.push(...own);
			return out;
		};
		// The host awaits each visit before the next one, so a cutover can come between the plan and a
		// later local visit. After a cutover this partition can own less of the interval: a local visit
		// then plans its part again, and walks the owners of now from that point. The part of the nested
		// walk has the form of a forward to a router, so the outer walk folds it unchanged.
		const walk = async (request: unknown, next: WalkPlan, epochOfPlan: number, isNewPlan = true): Promise<unknown> => {
			if (isNewPlan) {
				admitPlan(next);
			}
			return await execution.walk({
				request,
				visits: next.plans.map((p) => p.visit),
				resume: next.resume,
				local: (r) => {
					// The spans of a visit are made only when a new plan or the handler reads them.
					let spans: readonly NormalizedSpan[] | undefined;
					const spansOfVisit = () => (spans ??= this.#spansOf(op, compiled, r));
					if (owned && epochOfPlan !== this.#ownershipEpoch) {
						const epochNow = this.#ownershipEpoch;
						return walk(r, this.#planWalk(op, intervalSpan(spansOfVisit()), execution.order(r), true), epochNow);
					}
					return local(r, spansOfVisit);
				},
				forward: async (visit, r) => {
					// A walk that forwards makes this partition a router of the request. A leaf that also ran
					// the handler keeps its `executed` role, because `executed` outranks `merged`.
					collector.add(this.#selfNode("merged"));
					return await this.#forwardRangeVisit(op, compiled, visit, r, collector, (part, again) => walk(part, again, this.#ownershipEpoch));
				},
			});
		};
		// The first plan is admitted already, before `beforeForward`.
		const value = await walk(req, plan, this.#ownershipEpoch, false);
		if (owned) {
			await this.#applySignals(signals);
		}
		return value;
	}

	/**
	 * The scope of an interval across routingHashes on this hash partition: the hash interval of this
	 * partition, or of the `hash_child` caller slice. It throws `partition_misrouted` when the interval
	 * is outside the scope, or when this is a range partition.
	 */
	#hashScopeOf(op: string, span: IntervalSpan, slice: FokosSlice | null): { start: NormalizedPosition; end: NormalizedPosition | null } {
		const identity = this.identity();
		if (identity.kind !== "hash") {
			throw misrouted(op, "interval across routingHashes outside the hash tree");
		}
		const hash = identity.hash!;
		const { rootTreesN, hashSplitN } = identity.topology;
		let bounds: { start: RoutingHash; end: RoutingHash | null } = { start: hash.start, end: hash.end };
		if (slice !== null) {
			invariant(slice.kind === "hash_child", "fokos/runtime.hashScopeOf: the caller slice is a hash child");
			bounds = routingHashInterval(rootTreesN, hashSplitN, hash.rootIndex, [...hash.path, slice.childIndex]);
		}
		const start = positionAt(bounds.start);
		const end = bounds.end === null ? null : positionAt(bounds.end);
		if (comparePositions(span.position, start) < 0 || compareEnds(span.end, end) > 0) {
			throw misrouted(op, slice === null ? "interval outside this partition" : "interval outside the caller slice");
		}
		return { start, end };
	}

	/**
	 * The plan of an interval across routingHashes on a hash partition, in the owned scope or inside a
	 * `hash_child` caller slice. A router plans one visit for each hash child that the interval touches.
	 * An owner plans its rows between the cut-over route overrides as local visits, and the range tree of
	 * each promoted routingHash as the visits of that tree, up to `MAX_PROMOTED_ROUTING_HASHES_PER_PLAN`.
	 */
	#planAcross(op: string, span: IntervalSpan, slice: FokosSlice | null): WalkPlan {
		this.#hashScopeOf(op, span, slice);
		if (slice === null && this.#source.routerRole()) {
			return { plans: this.#planAcrossChildren(span), resume: null };
		}
		const plans: RangePlan[] = [];
		const { end } = span;
		// An override at the routingHash of the end touches the interval only when the end is inside that
		// routingHash, after its first position.
		const before = end === null ? null : end.hk.length > 0 || end.sk.length > 0 ? nextRoutingHash(end.routingHash) : end.routingHash;
		let pos = span.position;
		for (let promoted = 0; ; promoted++) {
			const promotedHash = this.#store.firstCutOverRouteOverride(pos.routingHash, before);
			const localEnd = promotedHash === null ? end : minEnd(end, positionAt(promotedHash));
			if (localEnd === null || comparePositions(pos, localEnd) < 0) {
				plans.push(this.#localPlan(span, pos, localEnd));
			}
			if (promotedHash === null) {
				return { plans, resume: null };
			}
			if (promoted === MAX_PROMOTED_ROUTING_HASHES_PER_PLAN) {
				return { plans, resume: positionAt(promotedHash) };
			}
			const next = nextRoutingHash(promotedHash);
			const partStart = maxPosition(pos, positionAt(promotedHash));
			const part = intervalPart(span, partStart, minEnd(end, next === null ? null : positionAt(next)));
			if (slice === null) {
				plans.push(...this.#planInterval(op, part, "asc", true));
			} else {
				// A read-through enters the range tree at its root, and the routers below it fan out.
				const root = refOf(resolveRangePartitionContext(this.routeContext(), promotedHash, null, null));
				plans.push(this.#remotePlan(part, root, { via: "override", learned: null }));
			}
			if (next === null || (end !== null && comparePositions(positionAt(next), end) >= 0)) {
				return { plans, resume: null };
			}
			pos = positionAt(next);
		}
	}

	/** One visit for each hash child of this router that the interval touches, at the deepest known partition that holds the part. */
	#planAcrossChildren(span: IntervalSpan): RangePlan[] {
		const identity = this.identity();
		const hash = identity.hash!;
		const { rootTreesN, hashSplitN } = identity.topology;
		const plans: RangePlan[] = [];
		for (let child = 0; child < hashSplitN; child++) {
			const bounds = routingHashInterval(rootTreesN, hashSplitN, hash.rootIndex, [...hash.path, child]);
			const start = maxPosition(span.position, positionAt(bounds.start));
			const end = minEnd(span.end, bounds.end === null ? null : positionAt(bounds.end));
			if (end !== null && comparePositions(start, end) >= 0) {
				continue;
			}
			const owner = this.#hashTargetHolding(start, end);
			plans.push(this.#remotePlan(intervalPart(span, start, end), owner.target, owner));
		}
		return plans;
	}

	/**
	 * The deepest hash descendant that the hash arena or the topology cache knows, and that holds the
	 * whole part `[start, end)`. The caches know the leaf of one routingHash, so the target is the deepest
	 * ancestor of the leaf of `start` whose hash interval also holds `end`.
	 */
	#hashTargetHolding(start: NormalizedPosition, end: NormalizedPosition | null): RemoteResolution {
		const owner = this.#hashTopologyOwner(start.routingHash, true);
		invariant(owner.kind === "remote", "fokos/runtime.hashTargetHolding: a router forwards");
		const identity = this.identity();
		const { rootTreesN, hashSplitN } = identity.topology;
		const depth = identityDepth(identity);
		let relDepth = owner.relDepth ?? 1;
		for (; relDepth > 1; relDepth--) {
			const digits = routingHashDigits(start.routingHash, rootTreesN, hashSplitN, depth + relDepth);
			const bounds = routingHashInterval(rootTreesN, hashSplitN, digits.root, digits.path);
			if (bounds.end === null || (end !== null && comparePositions(end, positionAt(bounds.end)) <= 0)) {
				break;
			}
		}
		if (relDepth === (owner.relDepth ?? 1)) {
			return owner;
		}
		return {
			kind: "remote",
			target: this.#hashDescendant(start.routingHash, relDepth),
			speculative: false,
			via: "hash",
			relDepth,
			learned: null,
		};
	}

	/** A local visit of the part `[start, end)` of `span`. */
	#localPlan(span: IntervalSpan, start: NormalizedPosition, end: NormalizedPosition | null): RangePlan {
		const part = intervalPart(span, start, end);
		const visit: FokosVisit = { target: "local", spans: [part.span], speculative: false };
		const plan: RangePlan = { visit, part, base: LOCAL_BASE, learned: null, hint: { via: "range", learned: null } };
		this.#plans.set(visit, plan);
		return plan;
	}

	/** A remote visit of `part` at `target`, with the hint of its resolution for the miss ladder. */
	#remotePlan(part: IntervalSpan, target: FokosPartitionRef, hint: MissHint): RangePlan {
		const visit: FokosVisit = { target, spans: [part.span], speculative: false };
		const plan: RangePlan = { visit, part, base: { target, start: null, end: null, speculative: false }, learned: null, hint };
		this.#plans.set(visit, plan);
		return plan;
	}

	// ═══ the primitive API ══════════════════════════════════════════════════

	identity(): FokosPartitionIdentity {
		if (!this.#identity) {
			throw this.#notInitialized();
		}
		return this.#identity;
	}

	/** The stored host policy: the live value that the last request updated. */
	policy(): TPolicy {
		if (!this.#stored) {
			throw this.#notInitialized();
		}
		return this.#stored.policy;
	}

	/** The stored route context of this partition: its identity plus the mutable part the last request left. */
	routeContext(): FokosRouteContext<TPolicy> {
		if (!this.#routeCtx) {
			throw this.#notInitialized();
		}
		return this.#routeCtx;
	}

	/**
	 * True once the `init` action or a first routed request gave this partition its identity, which the
	 * constructor then loads into memory and nothing clears. It reads no storage and allocates nothing,
	 * so a caller that must not touch storage asks it first: a partition with no identity holds no
	 * rows, owns no keys, and can have neither an import nor a repartition.
	 */
	initialized(): boolean {
		return this.#identity !== undefined;
	}

	/**
	 * The destroy fence on its own. `lifecycle()` reads the import record and the repartition rows to
	 * answer, which is too much for a host that only asks on every request whether it is fenced.
	 */
	isFenced(): boolean {
		return this.#store.isDestroying();
	}

	/**
	 * The mutable lifecycle facts, read from storage. Each field reads its storage only when a caller
	 * first reads it, and then keeps the answer for this result. So a check that reads 2 fields does 2
	 * reads, and checks that share one result read each fact one time. Callers that can run cold check
	 * `initialized()` first.
	 *
	 * Do not keep a result across an `await`: a field read after the `await` can come from a different
	 * state than a field read before it.
	 */
	lifecycle(): FokosLifecycle {
		const source = this.#source;
		const target = this.#target;
		const store = this.#store;
		// `undefined` means "not read yet". A read never gives `undefined`.
		let role: FokosLifecycle["role"] | undefined;
		let imported: FokosLifecycle["import"] | undefined;
		let activeRepartition: FokosLifecycle["activeRepartition"] | undefined;
		let destroying: boolean | undefined;
		return {
			get role() {
				role ??= source.routerRole() ? "router" : "owner";
				return role;
			},
			get import() {
				if (imported === undefined) {
					const record = target.importRecord();
					// The checks of the jobs read only `state`, so the DO name of the source is made only when a
					// caller reads `source`.
					imported = record
						? {
								state: record.state,
								get source() {
									return target.sourceRef(record);
								},
								slice: record.slice,
							}
						: null;
				}
				return imported;
			},
			get activeRepartition() {
				if (activeRepartition === undefined) {
					const active = store.firstActiveRepartition();
					activeRepartition =
						active && active.state !== "completed" && active.state !== "cleaned"
							? { id: active.id, kind: active.kind, state: active.state }
							: null;
				}
				return activeRepartition;
			},
			get writesPaused() {
				return store.copyingSlices().includes(null);
			},
			get snapshotCopyActive() {
				return store.copyingSlices().length > 0;
			},
			get destroying() {
				destroying ??= store.isDestroying();
				return destroying;
			},
		};
	}

	/**
	 * True when this partition owns the key now. It reads the topology and the route overrides only,
	 * never a cache, so a Bloom false positive cannot make a host sweep skip a key it owns.
	 */
	owns(key: RouteKey): boolean {
		return this.#resolve(key, EXACT).kind === "local";
	}

	/**
	 * `owns()` for many keys in one synchronous pass. It reads the router facts once. A router owns no
	 * key, and a range partition that is not a router owns every key of its interval, so neither reads
	 * storage for each key. A hash partition that is not a router reads the route override of each key.
	 * Do not keep a checker across an `await`.
	 */
	ownerCheck(): (key: RouteKey) => boolean {
		if (this.#source.routerRole()) {
			return () => false;
		}
		return (key) => this.#resolve(key, EXACT, NOT_ROUTER).kind === "local";
	}

	/**
	 * `ownerCheck()` for a caller that writes the row of the key. It is also false for an owned key whose slice
	 * the targets of a repartition copy by snapshot. The targets get those rows and do the work of the caller.
	 */
	writableCheck(): (key: RouteKey) => boolean {
		const paused = this.#pausedCheck();
		const owns = this.ownerCheck();
		return paused ? (key) => !paused(this.#routingHash(key.hashKey)) && owns(key) : owns;
	}

	/**
	 * Throws `partition_migrating` when the targets of a repartition copy the slice of the key by snapshot. The
	 * runtime checks the keys of the footprint of an operation. A handler that writes another key must call this
	 * first, in the same synchronous block.
	 */
	assertWritable(op: string, hashKey: KeyBytes): void {
		if (this.#pausedCheck()?.(this.#routingHash(hashKey))) {
			this.#refusePausedWrite(op);
		}
	}

	/**
	 * The routingHash of a hash key in this partition: the first primary-key column of its rows. The
	 * host treats it as opaque bytes, and must not keep it for a key of another call.
	 */
	routingHashForKey(hashKey: KeyBytes): RoutingHash {
		return this.#routingHash(hashKey);
	}

	/**
	 * The immutable scope of this partition in the storage order `(routingHash, hk, sk)`. A router keeps this
	 * interval, but it owns no rows in it.
	 */
	storageInterval(): FokosStorageInterval {
		const identity = this.identity();
		if (identity.kind === "hash") {
			return hashStorageInterval(identity.hash!.start, identity.hash!.end);
		}
		const { routingHash, start, end } = identity.range!;
		return rangeStorageInterval(routingHash, start, end);
	}

	/**
	 * The bounds of the rows that this partition owns, or null on a router. A moved routingHash inside the
	 * bounds stays in them, so a host must also use `owns` or `ownerCheck` before it changes a row.
	 */
	ownedStorageInterval(): FokosStorageInterval | null {
		return this.#source.routerRole() ? null : this.storageInterval();
	}

	/** The point-routing answer, caches included. A speculative remote owner is a hint, not a fact. */
	resolveOwner(key: RouteKey): FokosOwner {
		const resolution = this.#resolve(key, HINTED);
		return resolution.kind === "remote" ? { kind: "remote", target: resolution.target, speculative: resolution.speculative } : resolution;
	}

	/** This router's direct targets in `target_index` order. Empty on an owner. */
	children(): FokosChild[] {
		if (!this.#source.routerRole()) {
			return [];
		}
		return this.#splitChildren();
	}

	#splitChildren(): FokosChild[] {
		// A split target is in the shard group of this partition.
		const { shardGroup } = this.identity().topology;
		return this.#source.splitTargets().map((t) => ({
			ref: partitionRefOf(shardGroup, t.partitionId),
			start: t.slice.kind === "range" ? t.slice.start : null,
			end: t.slice.kind === "range" ? t.slice.end : null,
		}));
	}

	/** Reads the router facts once. A caller that resolves many keys in one synchronous pass passes the view to each `#resolve`. */
	#routerView(): RouterView {
		if (this.#routerViewOfRouter) {
			return this.#routerViewOfRouter;
		}
		if (!this.#source.routerRole()) {
			return NOT_ROUTER;
		}
		this.#routerViewOfRouter = { router: true, rangeChildren: this.identity().kind === "range" ? this.#splitChildren() : [] };
		return this.#routerViewOfRouter;
	}

	/**
	 * The planned visits of a `walk` request on this partition: a disjoint, ordered cover of its interval.
	 * A host that walks the visits itself forwards each remote one with `forwardVisit`.
	 */
	visitsOf<K extends keyof Ops & string>(op: K, req: Ops[K]["req"]): { visits: FokosVisit[]; resume: FokosStoragePosition | null } {
		const compiled = this.#compiled[op];
		invariant(compiled?.kind === "walk", () => `fokos/runtime: ${op} is not a walk`);
		const span = intervalSpan(this.#spansOf(op, compiled, req));
		const plan = this.#planWalk(op, span, walkExecution(compiled).order(req), true);
		return { visits: plan.plans.map((p) => p.visit), resume: plan.resume };
	}

	/** Forwards one registered operation to one target and learns its routes. The envelope is that call's own. */
	async forward<K extends keyof Ops & string>(target: FokosPartitionRef, op: K, req: Ops[K]["req"]): Promise<FokosEnvelope<Ops[K]["res"]>> {
		const compiled = this.#compiled[op];
		invariant(compiled && compiled.kind !== "local", () => `fokos/runtime: ${op} cannot be forwarded`);
		const collector = new RouteCollector(FOKOS_PROTOCOL_LEVEL);
		const value = await this.#forwardTo(collector, target, op, req, routingHashesOf(this.#spansOf(op, compiled, req)));
		return envelope(value as Ops[K]["res"], collector.build());
	}

	/** Forwards one visit that `visitsOf` planned, with the miss ladder of every forward. */
	async forwardVisit<K extends keyof Ops & string>(visit: FokosVisit, op: K, req: Ops[K]["req"]): Promise<FokosEnvelope<Ops[K]["res"]>> {
		const compiled = this.#compiled[op];
		invariant(compiled?.kind === "walk", () => `fokos/runtime: ${op} is not a walk`);
		const descriptor = routedDescriptor(compiled);
		const execution = walkExecution(compiled);
		const collector = new RouteCollector(FOKOS_PROTOCOL_LEVEL);
		const signals: FokosSignals[] = [];
		// A fallback that plans the visit again walks the new plan with the walk of the operation. A local
		// visit of it admits and signals as a planned local visit does.
		const local = (r: unknown) => {
			const spans = this.#spansOf(op, compiled, r);
			this.#admit(op, descriptor, spans);
			const { call, signals: own } = this.#localCall(null, spans);
			collector.add(this.#selfNode("executed"));
			const out = this.#runLocal(descriptor, r, call, collector.level);
			signals.push(...own);
			return out;
		};
		const walkAgain = async (part: unknown, plan: WalkPlan): Promise<unknown> =>
			await execution.walk({
				request: part,
				visits: plan.plans.map((p) => p.visit),
				resume: plan.resume,
				local,
				forward: async (next, r) => await this.#forwardRangeVisit(op, compiled, next, r, collector, walkAgain),
			});
		const value = await this.#forwardRangeVisit(op, compiled, visit, req, collector, walkAgain);
		await this.#applySignals(signals);
		return envelope(value as Ops[K]["res"], collector.build());
	}

	// ═══ signals and jobs ═══════════════════════════════════════════════════

	/** Asks `hooks.evaluateSplit` now, as a local success that signals `evaluateSplit` does. */
	requestSplitEvaluation(): void {
		void this.#applySignals([{ evaluateSplit: true }]);
	}

	/** Moves the next run of a host job earlier and arms the alarm for it when necessary. */
	async scheduleJob(name: string, runAt: number): Promise<void> {
		await this.#scheduler.scheduleJob(name, runAt);
	}

	// ═══ the read-only view ═════════════════════════════════════════════════

	/**
	 * The status of this partition, as `fokosRpc("status")` gives it without a root context. It writes
	 * nothing, and it creates no identity. Call `checkInspect` first.
	 */
	inspectStatus(): FokosStatusPage {
		return this.#status({});
	}

	/** Each registered job of the scheduler, with its deadline. It writes nothing. Call `checkInspect` first. */
	inspectJobs(): FokosJobView[] {
		return this.#scheduler.view();
	}

	/**
	 * Throws `partition_init_failed` when the initialization of the runtime or of the host failed,
	 * because a table can then be missing. The host calls it before each read of the view.
	 */
	checkInspect(): void {
		const initError = this.#initError ?? this.#hostInitError?.();
		if (initError !== undefined) {
			throw new FokosInternalError(SHARDING_INTERNAL_CODES.partition_init_failed, {
				message: "the initialization of the partition failed",
				attributes: { operation: "fokosInspect", ...causeAttributes(initError) },
			});
		}
	}

	/** One background pass. `alarm(info)` calls this and nothing else. */
	async runDueWork(): Promise<void> {
		if (this.#initError !== undefined) {
			// The interval is the constant: the read of the config that can be the failure does not run.
			try {
				await this.#scheduler.ensureAlarmAtMost(this.#platform.now() + INIT_RETRY_ALARM_MS);
			} catch {}
			try {
				console.error({
					...this.#logParams(),
					message: "fokos/runtime: the initialization failed; the alarm retries it at the init interval.",
					error: String(this.#initError as Error),
					errorProps: this.#initError,
				});
			} catch {}
			return;
		}
		await this.#scheduler.runDueWork();
	}

	// ═══ the control-plane RPCs ═════════════════════════════════════════════

	/**
	 * The one control-plane RPC. The host delegates its `fokosRpc` method to it. The action selects
	 * the handler, and every action goes through the lifecycle gate of `#guard`:
	 *
	 * - `init`: creates this partition as the target of a repartition, or confirms an identical
	 *   earlier call. Only this action creates a range partition, and only this action tells a hash
	 *   child that it exists.
	 * - `fork`: asks this target to replace its storage with a snapshot of its source and to restart, or
	 *   asks for the result of an earlier restore.
	 * - `forkReady`: a target tells this source that its restored data is prepared, and learns whether it
	 *   owns its slice.
	 * - `startImport`: asks this target to start its import now, instead of at its own fallback alarm.
	 * - `migrationPull`: serves one bounded migration page to a target that is still catching up.
	 * - `migrationAck`: records that one target holds a complete copy of its slice.
	 * - `executeLocal`: serves one read for a repartition target that is still importing from this
	 *   partition (see `#executeLocal`).
	 * - `requestRepartition`: queues one repartition on the partition that `at` names (see
	 *   `#requestRepartition`).
	 * - `repartitionStatus`: gives the repartition state of the partition that `at` names (see
	 *   `#repartitionStatus`).
	 * - `status`: the identity of this partition and its split with the target links (see `#status`).
	 * - `promotions`: one bounded page of the key promotions of this partition.
	 * - `prepareDestroy`: fences this partition for destroy (see `#prepareDestroy`).
	 * - `destroy`: cancels the schedule, deletes all storage, and aborts the instance (see `#destroy`).
	 */
	async fokosRpc<A extends FokosShardingAction>(action: A, req: FokosShardingActions[A]["req"]): Promise<FokosShardingActions[A]["res"]> {
		let collector: RouteCollector | undefined;
		// A caller of another version can send an action that this version does not know.
		const known = Object.hasOwn(RPC_OPERATION_NAMES, action);
		const result = await this.#guard(
			known ? RPC_OPERATION_NAMES[action] : `fokosRpc.${String(action)}`,
			req,
			async (level) =>
				await runAtLevel(
					(known ? CONTROL_LEVEL_STEPS[action] : undefined) ?? [],
					level,
					req,
					async (converted): Promise<FokosShardingActions[FokosShardingAction]["res"]> => {
						const call = { action, req: converted } as FokosShardingRpcRequest;
						switch (call.action) {
							case "init":
								return await this.#target.initAsTarget(call.req);
							case "fork":
								return await this.#target.fork(call.req);
							case "forkReady":
								return await this.#source.acceptForkReady(call.req);
							case "startImport":
								return await this.#target.startImport(call.req);
							case "migrationPull":
								return this.#source.servePage(call.req);
							case "migrationAck":
								return await this.#source.acceptAck(call.req);
							case "executeLocal":
								collector = new RouteCollector(level);
								return await this.#executeLocal(call.req, collector);
							case "requestRepartition":
								return await this.#requestRepartitionRpc(call.req);
							case "repartitionStatus":
								return await this.#repartitionStatus(call.req);
							case "status":
								return this.#status(call.req);
							case "promotions":
								return this.#promotions(call.req);
							case "prepareDestroy":
								return await this.#prepareDestroy(call.req);
							case "destroy":
								return await this.#destroy();
							default: {
								// The type is `never`, so an action without a case does not compile. At runtime, a caller of
								// another version can send an action that this version does not know.
								const unknownCall: never = call;
								throw new FokosInternalError(SHARDING_INTERNAL_CODES.sharding_operation_invalid, {
									message: "the control-plane action is not known",
									attributes: { action: String((unknownCall as { action: unknown }).action) },
								});
							}
						}
					},
				),
			() => collector,
		);
		return result as FokosShardingActions[A]["res"];
	}

	/**
	 * Serves one read for a repartition target that is still importing from this partition.
	 *
	 * A target cannot serve its own reads until its copy is complete, and it cannot ask this source
	 * through the ordinary API either: the source would route the request straight back to the target
	 * that sent it. This runs the local handler only, with no owner resolution and no lifecycle gate,
	 * for the slice the caller owns. A caller this partition cannot place is rejected outright.
	 */
	async #executeLocal(req: FokosExecuteLocalRequest, collector: RouteCollector): Promise<FokosEnvelope<unknown>> {
		const slice = this.#source.resolveCallerSlice(req.repartitionId, req.caller);
		const compiled = this.#compiled[req.op];
		if (!compiled || compiled.kind === "local" || routedDescriptor(compiled).readOnly !== true) {
			throw new FokosInternalError(SHARDING_INTERNAL_CODES.sharding_operation_invalid, {
				message: "the operation is not registered as a read-only operation",
				attributes: { operation: req.op },
			});
		}

		// The same executor as on the owner, in the scope of the caller slice: each span must be inside the
		// slice, a promoted routingHash goes to its range tree, and every other span runs here.
		const spans = this.#spansOf(req.op, compiled, req.request);
		const value = await this.#execute(req.op, compiled, spans, req.request, collector, { kind: "readThrough", slice });
		return envelope(value, collector.build());
	}

	/** Checks the request, then queues the repartition on the partition that `req.at` names. */
	async #requestRepartitionRpc(req: FokosRequestRepartitionRequest): Promise<FokosRequestRepartitionResult> {
		checkAdminKind(req.repartition, req.at);
		if (!this.#enterAdmin(req)) {
			return { queued: false, ref: req.target, reason: "partition_not_found" };
		}
		if (req.copy !== undefined && !isCopyChoice(req.copy)) {
			throw new FokosValidationError(SHARDING_VALIDATION_CODES.admin_repartition_invalid, {
				message: "copy must be pages, snapshot, or auto",
				attributes: { copy: req.copy },
			});
		}
		return await this.#requestRepartition(req.repartition, req.at, req.origin, req.data, req.copy);
	}

	/**
	 * The identity check of an admin request. A root with no identity stores `rootContext` as its
	 * identity. When the partition of a `partition` target has no identity, the target does not exist and
	 * this gives false. Another partition with no identity throws `hash_partition_not_initialized` or
	 * `range_partition_not_initialized`, and the client then tries a shallower partition.
	 */
	#enterAdmin(req: FokosAdminRequest): boolean {
		if (req.rootContext) {
			this.#ensureIdentity(req.rootContext as FokosRouteContext<TPolicy>)();
		}
		if (!this.#identity) {
			if (req.at.kind === "partition" && req.at.ref.doName === req.target.doName) {
				return false;
			}
			throw this.#notInitialized(req.target);
		}
		if (this.#identity.ref.partitionId !== req.target.partitionId || this.#identity.ref.doName !== req.target.doName) {
			throw contextMismatch({ doName: req.target.doName, expected: this.#identity.ref.doName });
		}
		return true;
	}

	/**
	 * Queues the promotion of the routingHash of `hashKey` on its hash leaf. A range partition does
	 * nothing, because its keys already have a promotion.
	 */
	async #requestPromotion(hashKey: KeyBytes, data: unknown): Promise<void> {
		if (this.identity().kind === "range") {
			return;
		}
		await this.#requestRepartition("key_promotion", { kind: "hash_leaf", hashKey }, "auto", data);
	}

	/**
	 * Forwards the request to the partition that `at` names. That partition queues the repartition when
	 * each check of `#repartitionRefusal` passes. A refusal is an answer, not an error.
	 *
	 * A router forwards a promotion to the hash leaf. A promotion on a router would copy rows that the
	 * router no longer owns, and these old rows would then hide the current rows in the child.
	 */
	async #requestRepartition(
		repartition: RepartitionKind,
		at: FokosAdminTarget,
		origin: FokosRepartitionOrigin,
		data: unknown,
		copy?: FokosCopyChoice,
	): Promise<FokosRequestRepartitionResult> {
		const operation = RPC_OPERATION_NAMES.requestRepartition;
		const hop = this.#adminHop(at, operation);
		if (hop === NOT_FOUND) {
			invariant(at.kind === "partition", "fokos/runtime.requestRepartition: only a partition target can be not found");
			return { queued: false, ref: at.ref, reason: "partition_not_found" };
		}
		if (hop !== HERE) {
			return await this.#peer(hop).fokosRpc("requestRepartition", {
				protocol: FOKOS_PROTOCOL_LEVEL,
				target: hop,
				repartition,
				at,
				origin,
				...(data === undefined ? {} : { data }),
				...(copy === undefined ? {} : { copy }),
			});
		}
		const ref = this.identity().ref;
		if (at.kind !== "partition" && at.expectedPartitionId !== undefined && at.expectedPartitionId !== ref.partitionId) {
			return { queued: false, ref, reason: "expected_partition_mismatch" };
		}
		// The checks need the routingHash of a key on a hash partition: of a promotion, or of a range_split
		// by item that got here because the routingHash has no promotion after its cutover.
		const routingHash = at.kind !== "partition" && this.identity().kind === "hash" ? this.#routingHash(at.hashKey) : undefined;
		const refusal = this.#repartitionRefusal(repartition, routingHash, operation);
		if (refusal) {
			return await this.#refused(ref, refusal);
		}
		// The fallback alarm moves earlier BEFORE the queue transaction, so a crash between the two
		// leaves an alarm that reads the new row. A failed alarm write creates no row.
		await this.#scheduler.ensureAlarmAtMost(this.#platform.now() + this.#config().fallbackAlarmMs);
		// Another request can queue a repartition while the alarm write waits. Thus the checks read the rows
		// again, and the queue follows with no `await` between them. The queue then finds the same rows.
		const late = this.#repartitionRefusal(repartition, routingHash, operation);
		if (late) {
			return await this.#refused(ref, late);
		}
		// Only a promotion row has a routingHash. A split moves each key of its interval.
		const promoted = repartition === "key_promotion" ? routingHash : undefined;
		const row = this.#source.queue({ kind: repartition, routingHash: promoted, data, origin, copy });
		invariant(row, "fokos/runtime.requestRepartition: the queue refused a request that passed the checks");
		console.log({
			...this.#logParams(),
			message: "fokos/runtime: repartition queued.",
			repartitionId: row.id,
			kind: row.kind,
			origin,
			...(at.kind === "partition" ? {} : { hashKey: KeyCodec.keyForLog(at.hashKey) }),
			...(promoted ? { routingHash: promoted.toHex() } : {}),
		});
		this.#scheduler.wake();
		return { queued: true, ref, repartitionId: row.id, state: row.state };
	}

	/**
	 * The checks before this partition queues a repartition of `kind`. It gives the first refusal, or null
	 * when the queue can write the row. Each check stops a row that the plan step cannot plan, or that the
	 * queue refuses. It reads no item. The `canRepartition` hook of the host can read a bounded count of
	 * items. `routingHash` is the routingHash of the key of a promotion, or of a range split that got to
	 * a hash partition.
	 */
	#repartitionRefusal(kind: RepartitionKind, routingHash: RoutingHash | undefined, operation: string): AdminRefusal | null {
		if (this.#target.isImporting() || this.#store.isDestroying()) {
			throw new FokosUnavailableError(SHARDING_UNAVAILABLE_CODES.partition_migrating, {
				message: "the partition imports or is behind the destroy fence, please retry later",
				attributes: { operation },
			});
		}
		if (this.#store.hasTrim()) {
			return { reason: "trim_in_progress" };
		}
		const identity = this.identity();
		const policy = this.policy();
		let check: FokosRepartitionCheck<TPolicy>;
		switch (kind) {
			case "hash_split": {
				const split = this.#store.getSplitRepartition();
				if (split) {
					return { reason: "already_split", row: split };
				}
				const { rootTreesN, hashSplitN } = identity.topology;
				// The plan step cannot make a child below the maximum depth, so such a row stays in `queued`.
				if (identityDepth(identity) >= maxHashDepth(rootTreesN, hashSplitN)) {
					return { reason: "max_depth" };
				}
				if (this.#store.hasUnfinishedPromotion()) {
					return { reason: "promotion_in_progress" };
				}
				check = { kind, identity, policy };
				break;
			}
			case "key_promotion": {
				invariant(identity.kind === "hash" && routingHash, "fokos/runtime: a key promotion needs a hash partition and a routingHash");
				const override = this.#store.routeOverrideFor(routingHash);
				if (override) {
					return { reason: "already_promoted", row: { id: override.repartitionId, state: override.state } };
				}
				// The split is read after the override, because the runtime asks for a promotion on each write of a large key.
				const split = this.#store.getSplitRepartition();
				if (split) {
					return { reason: "split_in_progress", row: split };
				}
				check = { kind, identity, policy, routingHash };
				break;
			}
			case "range_split": {
				if (identity.kind === "hash") {
					invariant(routingHash, "fokos/runtime: a range split on a hash partition needs the routingHash of its key");
					const override = this.#store.routeOverrideFor(routingHash);
					if (override && !cutOver(override.state)) {
						return { reason: "promotion_in_progress", row: { id: override.repartitionId, state: override.state } };
					}
					return { reason: "not_promoted" };
				}
				// Without the hook, the plan step of a range split waits with no end.
				if (!this.#hooks.computeRangeBoundaries) {
					return { reason: "not_supported" };
				}
				const split = this.#store.getSplitRepartition();
				if (split) {
					return { reason: "already_split", row: split };
				}
				const range = identity.range;
				invariant(range, "fokos/runtime: a range partition has a range interval");
				check = {
					kind,
					identity,
					policy,
					routingHash: range.routingHash,
					start: range.start,
					end: range.end,
					childCount: this.routeContext().rangeConfig.rangeSplitN,
				};
				break;
			}
		}
		const verdict = this.#hooks.canRepartition?.(check) ?? true;
		return verdict === true ? null : { reason: verdict.refuse };
	}

	/**
	 * The answer of a refusal. When the request repeats a repartition that has not completed
	 * (`already_split` or `already_promoted`), it also sets the fallback alarm and wakes the scheduler.
	 * Thus a repeated request makes the repartition continue after an eviction removed its alarm. The
	 * other refusals do not, because the runtime asks for a promotion on each write of a large key.
	 */
	async #refused(ref: FokosPartitionRef, refusal: AdminRefusal): Promise<FokosRequestRepartitionResult> {
		const row = refusal.row;
		if (!row) {
			return { queued: false, ref, reason: refusal.reason };
		}
		const repeated = refusal.reason === "already_split" || refusal.reason === "already_promoted";
		if (repeated && row.state !== "completed" && row.state !== "cleaned") {
			await this.#scheduler.ensureAlarmAtMost(this.#platform.now() + this.#config().fallbackAlarmMs);
			this.#scheduler.wake();
		}
		return { queued: false, ref, reason: refusal.reason, repartitionId: row.id, state: row.state };
	}

	/**
	 * Forwards the request to the partition that `at` names, which gives its repartition state. It reads
	 * no item. For a `partition` target that does not exist, it gives null.
	 */
	async #repartitionStatus(req: FokosRepartitionStatusRequest): Promise<FokosRepartitionStatus | null> {
		if (!this.#enterAdmin(req)) {
			return null;
		}
		const { at } = req;
		const hop = this.#adminHop(at, RPC_OPERATION_NAMES.repartitionStatus);
		if (hop === NOT_FOUND) {
			return null;
		}
		if (hop !== HERE) {
			return await this.#peer(hop).fokosRpc("repartitionStatus", { protocol: FOKOS_PROTOCOL_LEVEL, target: hop, at });
		}
		const identity = this.identity();
		const stored = this.#stored;
		invariant(stored, "fokos/runtime.repartitionStatus: a partition with an identity has a stored policy");
		const { shardGroup } = identity.topology;
		const rows = this.#store.querySplitStatusRows();
		const first = rows[0];
		const record = this.#target.importRecord();
		const keyHash = at.kind === "hash_leaf" ? this.#routingHash(at.hashKey) : undefined;
		const override = keyHash && this.#store.routeOverrideFor(keyHash);
		const trim = this.#store.getTrim();
		return {
			ref: identity.ref,
			interval: intervalOf(identity),
			policyVersion: stored.policyVersion,
			depth: identityDepth(identity),
			role: first !== undefined && cutOver(first.state) ? "router" : "owner",
			destroying: this.#store.isDestroying(),
			databaseSizeBytes: this.#ctx.storage.sql.databaseSize,
			maxSizeBytes: this.#maxSizeBytes(),
			import:
				record && record.state !== "active" ? { state: record.state, copy: record.copy, source: this.#target.sourceRef(record) } : null,
			trim: trim ? { startSizeBytes: trim.startSize } : null,
			split: first
				? {
						repartitionId: first.id,
						kind: first.kind as "hash_split" | "range_split",
						state: first.state,
						origin: first.origin,
						copy: first.copy,
						queuedAt: first.queuedAt,
						children: rows.flatMap((r) => toStatusEntry(r, shardGroup).target ?? []),
					}
				: null,
			unfinishedPromotions: this.#store.countUnfinishedPromotions(),
			...(keyHash && {
				promotion: override
					? {
							repartitionId: override.repartitionId,
							state: override.state,
							...this.#store.originAndCopy(override.repartitionId),
							rangeRoot: refOf(resolveRangePartitionContext(this.routeContext(), keyHash, null, null)),
						}
					: null,
			}),
		};
	}

	/**
	 * The next partition of an admin request, `HERE` when this partition is the target, or `NOT_FOUND`
	 * when the `partition` target does not exist. It never uses the Bloom filter, and it reads no item.
	 *
	 * - `hash_leaf`: the next hash partition toward the hash leaf of the key.
	 * - `item_owner`: the next partition toward the owner of the item, as the routing of a point read.
	 * - `partition`: the next partition that holds the first key of the target. Each ancestor of a hash
	 *   partition exists, so a hash partition at the depth of the target or deeper shows that the target
	 *   exists. The boundaries of a range split come from the data, so a range partition shows that the
	 *   target exists only when it is the target. When the range root or the range child of the first key
	 *   does not hold the whole target, or this partition owns the first key, the target does not exist.
	 */
	#adminHop(at: FokosAdminTarget, operation: string): FokosPartitionRef | typeof HERE | typeof NOT_FOUND {
		const identity = this.identity();
		switch (at.kind) {
			case "hash_leaf":
				return this.#hashHop(this.#routingHash(at.hashKey), operation) ?? HERE;
			case "item_owner": {
				const resolution = this.#resolve({ hashKey: at.hashKey, sortKey: at.sortKey }, HINTED_NO_BLOOM);
				if (resolution.kind === "out_of_range") {
					throw misrouted(operation, "key outside this partition");
				}
				return resolution.kind === "remote" ? resolution.target : HERE;
			}
			case "partition": {
				if (at.ref.doName === identity.ref.doName) {
					return HERE;
				}
				const target = decodeTargetRef(at.ref, identity.topology);
				if (target.kind === "hash") {
					if (identityDepth(identity) >= target.depth) {
						throw misrouted(operation, "the target is not below this partition");
					}
					const owner = this.#hashHop(target.first, operation);
					return owner === null ? NOT_FOUND : PartitionIdHelper.depth(owner.partitionId) >= target.depth ? at.ref : owner;
				}
				const resolution = this.#resolvePosition({ routingHash: target.routingHash, ...target.first }, EXACT);
				if (resolution.kind === "out_of_range") {
					throw misrouted(operation, "the target is not below this partition");
				}
				if (resolution.kind === "local") {
					return NOT_FOUND;
				}
				if (resolution.via === "hash") {
					return resolution.target;
				}
				const next = PartitionIdHelper.decode(PartitionIdHelper.partitionIdToBytes(resolution.target.partitionId));
				invariant(next.schema === PartitionIdHelper.SCHEMA_RANGE_V1, "fokos/runtime.adminHop: a range resolution names a range partition");
				const holds = startCmp(next.startBoundary, target.start) <= 0 && endCmp(next.endBoundary, target.end) >= 0;
				return holds ? resolution.target : NOT_FOUND;
			}
		}
	}

	/**
	 * The next hash partition toward the hash leaf of `routingHash`, as deep as the hash arena and the
	 * topology cache know, or null when this partition is that leaf. An admin request with a hash key
	 * goes only into the hash tree, so a range partition here is a defect.
	 */
	#hashHop(routingHash: RoutingHash, operation: string): FokosPartitionRef | null {
		const identity = this.identity();
		if (identity.kind === "range" || !this.#hashesHere(routingHash, identity)) {
			throw misrouted(operation, "the hash leaf of the key is not below this partition");
		}
		const owner = this.#hashTopologyOwner(routingHash, this.#source.routerRole());
		return owner.kind === "remote" ? owner.target : null;
	}

	/**
	 * The identity of this partition and its split with the target links. The key promotions are in
	 * the `promotions` action. A root request carries its context and bootstraps an empty root. A
	 * target request omits the context and never creates an empty partition.
	 */
	#status(req: FokosStatusRequest): FokosStatusPage {
		if (req.rootContext) {
			this.#ensureIdentity(req.rootContext as FokosRouteContext<TPolicy>)();
		}
		const destroying = this.#store.isDestroying();
		const databaseSizeBytes = this.#ctx.storage.sql.databaseSize;
		if (!this.#identity) {
			return { initialized: false, destroying, databaseSizeBytes, ref: null, role: null, importState: null, split: [] };
		}
		return {
			initialized: true,
			destroying,
			databaseSizeBytes,
			ref: this.#identity.ref,
			role: this.#source.routerRole() ? "router" : "owner",
			importState: this.#target.importState(),
			split: this.#source.splitEntries(),
		};
	}

	/** One bounded page of the key promotions of this partition. A partition with no identity has none. */
	#promotions(req: FokosPromotionsRequest): FokosPromotionsPage {
		if (!this.#identity) {
			return { entries: [], nextCursor: null };
		}
		const config = this.#config();
		return this.#source.promotionEntries(req.cursor, config.promotionsPageEntries, config.promotionsPageBytes);
	}

	/**
	 * Fences this partition for destroy. Every background transition stops, and no new target appears.
	 * One transaction writes the fence and the optional root bootstrap. The call then waits for the
	 * pass in flight, which re-reads the fence before each remaining step, and deletes the alarm after
	 * it. A repeated call succeeds.
	 */
	async #prepareDestroy(req: FokosPrepareDestroyRequest): Promise<void> {
		let commitIdentity = NO_COMMIT;
		this.#store.transactionSync(() => {
			if (req.rootContext) {
				commitIdentity = this.#ensureIdentity(req.rootContext as FokosRouteContext<TPolicy>);
			}
			this.#store.setDestroying();
		});
		commitIdentity();
		await this.#scheduler.inFlight();
		this.#scheduler.stop();
		await this.#ctx.storage.deleteAlarm();
	}

	/** Cancels the schedule, deletes all storage, and aborts the instance so the next caller gets a fresh one. */
	async #destroy(): Promise<void> {
		this.#scheduler.stop();
		console.warn({ ...this.#logParams(), message: "fokos/runtime: destroying the partition, deleting all storage." });
		await this.#ctx.blockConcurrencyWhile(async () => {
			// Clears every timer of the instance: setTimeout returns a numeric ID that increments on
			// each call, so the newest ID gives the upper bound to clear from.
			const highestId = setTimeout(() => {
				for (let i = Number(highestId); i >= 0; i--) {
					clearTimeout(i);
				}
			}, 0);
			// The alarm goes before the storage, so the platform does not fire it on the evicted instance.
			await this.#ctx.storage.deleteAlarm();
			await this.#ctx.storage.deleteAll();
		});
		// Evicts the instance. The caller sees a throw with the sentinel message and ignores it.
		this.#ctx.abort(DESTROY_ABORT_SENTINEL);
	}

	async alarm(info?: AlarmInvocationInfo): Promise<void> {
		console.log({ ...this.#logParams(), message: "fokos/runtime: alarm triggered.", alarmInfo: info });
		// The handler can start before the scheduled time on the clock of this object. A pass then
		// finds no work due and arms the alarm at the same time again. The platform does not deliver
		// an alarm that a handler arms at its own scheduled time, so no pass runs after that. The
		// wait moves the clock to the scheduled time, and the pass then finds the work due. The wait
		// is at most the fallback interval, so a wrong scheduled time cannot hold the handler.
		//
		// NOTE: This shouldn't happen in production, but it happens in workerd/miniflare/vitest environments
		// due to clock discrepancies and going back in time occasionally.
		try {
			const earlyMs = Math.min((info?.scheduledTime ?? 0) - this.#platform.now(), this.#config().fallbackAlarmMs);
			if (earlyMs > 0) {
				await this.#platform.wait(earlyMs);
			}
		} catch {
			// A config throw landed in `#initError`, which `runDueWork` answers. Any other read failure
			// meets the pass-level catch of the scheduler and its fallback re-arm.
		}
		await this.runDueWork();
	}

	// ═══ identity ═══════════════════════════════════════════════════════════

	/**
	 * Completes a restore. With a fork marker, the storage is a copy of the storage of the source, and it has
	 * the identity of the source.
	 *
	 * The alarm comes first, because the restore deleted it: it starts the prepare steps, and it retries the
	 * initialization when the adoption fails.
	 */
	async #adoptFork(): Promise<void> {
		const marker = this.#hooks.migration.fork && this.#store.getForkMarker();
		if (!marker) {
			return;
		}
		await this.#scheduler.ensureAlarmAtMost(this.#platform.now());
		const identity = this.#store.getIdentity();
		const stored = this.#store.getPolicy<TPolicy>();
		invariant(identity && stored, "fokos/runtime: the restored snapshot has no identity");
		this.#target.adoptFork(marker, { ctx: routeContextOf(identity, stored), identity });
		console.log({
			actorId: this.#actorId,
			actorName: this.#ctx.id.name,
			message: "fokos/runtime: the partition adopted a snapshot of its source.",
			repartitionId: marker.repartitionId,
			source: identity.ref.doName,
		});
	}

	/** The size limit that this partition enforces with its stored policy, or 0 when it has no limit. */
	#maxSizeBytes(): number {
		return this.#hooks.maxSizeBytes?.({ identity: this.identity(), policy: this.policy() }) ?? 0;
	}

	/**
	 * Validates the route context of a request against the stored identity, and stores the policy of a
	 * request with a higher `policyVersion`. A root hash partition without an identity takes it from its first request. Every other
	 * partition is created by the `init` action only. Synchronous: the `prepareDestroy` and `init` actions call
	 * it inside the transaction that writes the fence, or the import record.
	 *
	 * It returns the step that puts the new state in memory, and never takes that step itself. A caller
	 * inside a transaction takes it after that transaction commits, so a rollback cannot leave the
	 * memory of this instance ahead of its storage.
	 */
	#ensureIdentity(routeCtx: FokosRouteContext<TPolicy>): () => void {
		if (this.#ctx.id.jurisdiction !== routeCtx.topology.jurisdiction) {
			throw contextMismatch({
				doName: routeCtx.doName,
				jurisdictionReq: routeCtx.topology.jurisdiction,
				jurisdictionActual: this.#ctx.id.jurisdiction,
			});
		}
		if (!this.#identity) {
			if (isRangePartition(routeCtx)) {
				throw this.#notInitialized(routeCtx);
			}
			invariant(routeCtx.partitionId.length > 0, "fokos/runtime: partitionId must not be empty");
			if (PartitionIdHelper.depth(routeCtx.partitionId) > 0) {
				throw this.#notInitialized(routeCtx);
			}
			return this.#writeIdentity(routeCtx);
		}
		const identity = this.#identity;
		if (
			identity.ref.partitionId !== routeCtx.partitionId ||
			identity.ref.doName !== routeCtx.doName ||
			!topologiesEqual(identity.topology, routeCtx.topology)
		) {
			throw contextMismatch({ doName: routeCtx.doName, expected: identity.ref.doName });
		}
		const stored = this.#stored!;
		// A lower version comes from an older client, for example during a deploy. The request then
		// runs with the stored values.
		if (routeCtx.policyVersion < stored.policyVersion) {
			return NO_COMMIT;
		}
		// An equal version never replaces the stored values. Peers send their stored values with the
		// same version, so a replacement here would let two senders change the values on each request.
		if (routeCtx.policyVersion === stored.policyVersion) {
			this.#warnPolicyConflict(routeCtx, stored);
			return NO_COMMIT;
		}
		const next = storedPolicyOf(routeCtx);
		this.#store.transactionSync(() => this.#store.putPolicy(next));
		return () => this.#setIdentity(identity, next);
	}

	/**
	 * Logs a warning once for each stored version when a request has the stored version and other values.
	 * The request runs with the stored values, so a change of the options without a higher version has no effect.
	 */
	#warnPolicyConflict(routeCtx: FokosRouteContext<TPolicy>, stored: FokosStoredPolicy<TPolicy>): void {
		if (this.#policyConflictWarnedVersion === stored.policyVersion) {
			return;
		}
		// No allocation before the log: every request with the stored version runs these compares.
		if (structurallyEqual(stored.rangeConfig, routeCtx.rangeConfig) && structurallyEqual(stored.policy, routeCtx.policy)) {
			return;
		}
		this.#policyConflictWarnedVersion = stored.policyVersion;
		console.warn({
			...this.#logParams(),
			message:
				"fokos/runtime: a request has the stored policyVersion and other options. The partition keeps the stored options. Increase policyVersion to change them.",
			policyVersion: stored.policyVersion,
			storedRangeConfig: stored.rangeConfig,
			requestRangeConfig: routeCtx.rangeConfig,
			storedPolicy: stored.policy,
			requestPolicy: routeCtx.policy,
		});
	}

	/**
	 * Writes the identity of a target from its `init` action. It runs inside the transaction that writes
	 * the import record, so it returns the in-memory step for `initAsTarget` to take after the commit.
	 */
	#applyTargetIdentity(req: FokosInitRequest): () => void {
		const target = req.target as FokosRouteContext<TPolicy>;
		if (this.#identity) {
			return this.#ensureIdentity(target);
		}
		let range: { depth: number; ancestors: RangeAncestorInfo[] } | undefined;
		if (isRangePartition(target)) {
			invariant(req.rangeDepth !== undefined, "fokos/runtime.init: a range target needs its depth");
			const ancestors = req.rangeAncestors ?? [];
			invariant(ancestors.length === 0 || req.rangeDepth > 0, "fokos/runtime.init: only a non-root range partition has ancestors");
			range = { depth: req.rangeDepth, ancestors };
		}
		return this.#writeIdentity(target, range);
	}

	#writeIdentity(routeCtx: FokosRouteContext<TPolicy>, range?: { depth: number; ancestors: RangeAncestorInfo[] }): () => void {
		validateTopology(routeCtx.topology);
		const identity = partitionIdentityFrom(routeCtx, this.#routingHashSeedResolver, range);
		const stored = storedPolicyOf(routeCtx);
		this.#store.transactionSync(() => {
			this.#store.putIdentity(identity);
			this.#store.putPolicy(stored);
		});
		return () => this.#setIdentity(identity, stored);
	}

	/** Replaces the in-memory identity, policy and derived state together, so no reader sees one without the other. */
	#setIdentity(identity: FokosPartitionIdentity, stored: FokosStoredPolicy<TPolicy>): void {
		this.#identity = identity;
		this.#stored = stored;
		this.#routeCtx = routeContextOf(identity, stored);
		// The own slice is not in the list: a learner decodes it from the partition ID of the node.
		this.#rangeAncestors = identity.range?.ancestors ?? [];
	}

	#selfNode(role: FokosServedRole): FokosRouteNode {
		const identity = this.identity();
		const depth = identityDepth(identity);
		return {
			ref: identity.ref,
			actorId: this.#actorId,
			hashDepth: identity.kind === "hash" ? depth : 0,
			rangeDepth: identity.kind === "range" ? depth : 0,
			role,
			...(this.#rangeAncestors.length > 0 ? { _rangeAncestors: this.#rangeAncestors } : {}),
		};
	}

	/** The initialization error of the partition kind `ref` names, or of a hash partition when nothing names it. */
	#notInitialized(ref?: FokosPartitionRef): FokosInternalError {
		const doName = ref?.doName ?? this.#ctx.id.name;
		if (ref && isRangePartition(ref)) {
			return new FokosInternalError(SHARDING_ROUTING_CODES.range_partition_not_initialized, {
				message: "range partition is not initialized; route via the range root and traverse",
				attributes: { doName },
			});
		}
		return new FokosInternalError(SHARDING_ROUTING_CODES.hash_partition_not_initialized, {
			message: "hash partition is not initialized; only the init action creates a non-root hash partition",
			attributes: { doName },
		});
	}

	// ═══ owner resolution ═══════════════════════════════════════════════════

	/** The range form of the ownership check: the hash key, and the whole interval inside a range partition. */
	#assertCanOwnInterval(op: string, routingHash: RoutingHash, interval: CompositeInterval): void {
		const identity = this.identity();
		if (identity.kind === "hash") {
			if (!this.#hashesHere(routingHash, identity)) {
				throw misrouted(op, "hash key outside this partition");
			}
			return;
		}
		const range = identity.range!;
		if (compareRoutingHashes(routingHash, range.routingHash) !== 0) {
			throw misrouted(op, "hash key outside this range partition");
		}
		if (startCmp(range.start, interval.start) > 0 || endCmp(range.end, interval.end) < 0) {
			throw misrouted(op, "interval outside this range partition");
		}
	}

	/**
	 * A `hash_key` span routes as the start of its hash key does, which is the owner of the whole hash
	 * key in the hash tree. A range tree can split a hash key by sort key, so a `hash_key` span that
	 * resolves into a range tree is refused: its owner is not one partition.
	 */
	#assertHashKeyRoute(op: string, resolution: Resolution): void {
		if (this.identity().kind === "range" || (resolution.kind === "remote" && resolution.via !== "hash")) {
			throw new FokosInternalError(SHARDING_INTERNAL_CODES.sharding_operation_invalid, {
				message: "a hash_key span cannot route inside a range tree",
				attributes: { operation: op },
			});
		}
	}

	/** Hash step 1 and range step 1: can this partition own the position at all, by its identity alone. */
	#ownsByTopology(pos: NormalizedPosition): boolean {
		const identity = this.identity();
		if (identity.kind === "hash") {
			return this.#hashesHere(pos.routingHash, identity);
		}
		const range = identity.range!;
		return compareRoutingHashes(pos.routingHash, range.routingHash) === 0 && compositeInInterval(pos, range.start, range.end);
	}

	#hashesHere(routingHash: RoutingHash, identity: FokosPartitionIdentity): boolean {
		const { start, end } = identity.hash!;
		return inRoutingHashInterval(routingHash, start, end);
	}

	/** The routingHash of a hash key in the shard group of this partition. It is not kept after the call. */
	#routingHash(hashKey: KeyBytes): RoutingHash {
		return routingHashOf(hashKey, this.identity().topology.shardGroup, this.#routingHashSeedResolver);
	}

	/** The resolution of a key: the resolution of its position. */
	#resolve(key: RouteKey, opts: ResolveOptions, view?: RouterView): Resolution {
		return this.#resolvePosition(this.#positionOf(key), opts, view);
	}

	/**
	 * The position of a route key or of a storage key. A key costs one hash, which the ownership check,
	 * the override, the Bloom filter, and the topology all use. A storage key with no `hk` or `sk` gets the
	 * empty key, which is the minimum.
	 */
	#positionOf(key: RouteKey | FokosStoragePosition): NormalizedPosition {
		return storagePositionOf(key, this.identity().topology.shardGroup, this.#routingHashSeedResolver);
	}

	/** `view` is read here when the caller does not give one. A position with a cut-over override does not need it. */
	#resolvePosition(pos: NormalizedPosition, opts: ResolveOptions, view?: RouterView): Resolution {
		const identity = this.identity();
		const { routingHash } = pos;
		if (!this.#ownsByTopology(pos)) {
			return { kind: "out_of_range" };
		}

		if (identity.kind === "hash") {
			const override = this.#store.routeOverrideFor(routingHash);
			if (override && cutOver(override.state)) {
				return this.#rangeOwner(routingHash, pos, "override", false, opts.learnedRange);
			}
			if (opts.bloom && this.#bloom?.maybePromoted(routingHash)) {
				return this.#rangeOwner(routingHash, pos, "bloom", true, opts.learnedRange);
			}
			return this.#hashTopologyOwner(routingHash, (view ?? this.#routerView()).router);
		}

		const { router, rangeChildren } = view ?? this.#routerView();
		if (!router) {
			return { kind: "local" };
		}
		const range = identity.range!;
		const child = this.#rangeChildFor(pos, rangeChildren);
		const learned = opts.learnedRange ? this.#store.findDeepestKnownRangeSlice(range.routingHash, pos) : null;
		const jump = learned && isStrictSubSlice(learned, child.start, child.end) ? learned : null;
		const target = jump
			? refOf(resolveRangePartitionContext(this.routeContext(), range.routingHash, jump.startBoundary, jump.endBoundary))
			: child.ref;
		return { kind: "remote", target, speculative: false, via: "range", learned: jump };
	}

	/**
	 * The owner of a routingHash that has no cut-over route override on this hash partition: local on an
	 * owner, else the deeper of the hash descendants that the hash arena and the topology cache name.
	 * `router` is `routerRole()`, which reads SQLite, so a caller that asks for many keys reads it once.
	 *
	 * The key belongs to this partition, so the topology walk of the key goes through this partition,
	 * and its depth below this partition is the depth of the walk minus the depth of this partition. An
	 * older topology can stop above this partition, and then it gives no hint.
	 */
	#hashTopologyOwner(routingHash: RoutingHash, router: boolean): OwnedResolution {
		if (!router) {
			return { kind: "local" };
		}
		let relDepth = Math.max(1, this.#arena()?.findLeaf(routingHash) ?? 0);
		let topologyHint: RemoteResolution["topologyHint"];
		const cacheOptions = this.#topologyCache?.();
		const entry = cacheOptions && cachedHashTopology(cacheOptions, this.identity().topology);
		if (entry) {
			const { rootTreesN, hashSplitN } = this.identity().topology;
			const leaf = findLeaf(entry.view, rootTreesN, hashSplitN, routingHash, entry.cut);
			const topologyDepth = leaf.path.length - identityDepth(this.identity());
			if (topologyDepth >= relDepth) {
				relDepth = topologyDepth;
				topologyHint = { entry, pos: leaf.pos };
			}
		}
		return {
			kind: "remote",
			target: this.#hashDescendant(routingHash, relDepth),
			speculative: false,
			via: "hash",
			relDepth,
			...(topologyHint ? { topologyHint } : {}),
			learned: null,
		};
	}

	/** The range partition that serves a promoted routingHash: the deepest learned slice that holds the key, or the root. */
	#rangeOwner(
		routingHash: RoutingHash,
		key: FokosCompositeKey,
		via: "override" | "bloom",
		speculative: boolean,
		learnedRange: boolean,
	): RemoteResolution {
		const routeCtx = this.routeContext();
		const learned = learnedRange ? this.#store.findDeepestKnownRangeSlice(routingHash, key) : null;
		const jump = learned && (learned.startBoundary !== null || learned.endBoundary !== null) ? learned : null;
		const target = jump
			? refOf(resolveRangePartitionContext(routeCtx, routingHash, jump.startBoundary, jump.endBoundary))
			: refOf(resolveRangePartitionContext(routeCtx, routingHash, null, null));
		return { kind: "remote", target, speculative, via, learned: jump };
	}

	/** The hash descendant `relDepth` levels below this partition that owns a routingHash. */
	#hashDescendant(routingHash: RoutingHash, relDepth: number): FokosPartitionRef {
		const identity = this.identity();
		const { rootTreesN, hashSplitN } = identity.topology;
		const depth = identityDepth(identity);
		const idxs = routingHashDigits(routingHash, rootTreesN, hashSplitN, depth + relDepth).path.slice(depth);
		return refOf(resolveDescendantHashPartitionContext(this.routeContext(), idxs));
	}

	/** The direct range child whose interval contains `key`. The children tile the whole interval, so one always does. */
	#rangeChildFor(key: FokosCompositeKey, children: readonly FokosChild[]): FokosChild {
		let best: FokosChild | null = null;
		for (const child of children) {
			if (
				(child.start === null || KeyCodec.compareComposite(child.start, key) <= 0) &&
				(best === null || startCmp(child.start, best.start) > 0)
			) {
				best = child;
			}
		}
		invariant(best !== null, () => `fokos/runtime: no range child owns ${KeyCodec.compositeForLog(key)}`);
		return best;
	}

	/** The hash arena of a router, created the first time this partition forwards. Null on an owner. */
	#arena(): HashTopology | null {
		if (this.#hashArena) {
			return this.#hashArena;
		}
		const identity = this.identity();
		if (identity.kind !== "hash" || !this.#source.routerRole()) {
			return null;
		}
		const snapshot = this.#store.getHashArena();
		const opts = { budgetBytes: this.#config().hashArenaBytes };
		this.#hashArena = snapshot
			? HashTopology.fromSnapshot(snapshot, opts)
			: HashTopology.create(identity.topology.rootTreesN, identity.topology.hashSplitN, identityDepth(identity), opts);
		return this.#hashArena;
	}

	// ═══ the range frontier ═════════════════════════════════════════════════

	#planInterval(op: string, span: IntervalSpan, order: "asc" | "desc", bloom: boolean): RangePlan[] {
		const identity = this.identity();
		const routeCtx = this.routeContext();
		const { routingHash } = span;
		const interval = span.interval;
		invariant(interval !== null, "fokos/runtime.planInterval: the interval is inside one routingHash");
		let bases: FrontierBase[];
		let learned: LearnedRangeSlice[] = [];
		this.#assertCanOwnInterval(op, routingHash, interval);
		// The miss hint of each remote base, for the miss ladder.
		const hints = new Map<FrontierBase, MissHint>();
		const base = (b: FrontierBase, hint: MissHint): FrontierBase => {
			hints.set(b, hint);
			return b;
		};

		// The range tree of the interval, if it has one, is the tree of this routingHash.
		if (identity.kind === "hash") {
			const override = this.#store.routeOverrideFor(routingHash);
			const root = refOf(resolveRangePartitionContext(routeCtx, routingHash, null, null));
			if (override && cutOver(override.state)) {
				bases = [base({ target: root, start: null, end: null, speculative: false }, { via: "override", learned: null })];
				learned = this.#store.listLearnedRangeSlices(routingHash);
			} else if (bloom && this.#bloom?.maybePromoted(routingHash)) {
				bases = [base({ target: root, start: null, end: null, speculative: true }, { via: "bloom", learned: null })];
				learned = this.#store.listLearnedRangeSlices(routingHash);
			} else {
				// The hash key stays in the hash tree: here on an owner, or at the deepest hash descendant
				// that the hash arena and the topology cache know, as for a point.
				const owner = this.#hashTopologyOwner(routingHash, this.#source.routerRole());
				bases =
					owner.kind === "local"
						? [{ target: "local", start: null, end: null, speculative: false }]
						: [base({ target: owner.target, start: null, end: null, speculative: false }, owner)];
			}
		} else {
			const range = identity.range!;
			const { router, rangeChildren } = this.#routerView();
			if (router) {
				bases = rangeChildren.map((child) =>
					base({ target: child.ref, start: child.start, end: child.end, speculative: false }, { via: "range", learned: null }),
				);
				learned = this.#store.listLearnedRangeSlices(range.routingHash);
			} else {
				bases = [{ target: "local", start: range.start, end: range.end, speculative: false }];
			}
		}

		const planned = planRangeFrontier(bases, learned, interval, order, (slice) =>
			refOf(resolveRangePartitionContext(routeCtx, routingHash, slice.startBoundary, slice.endBoundary)),
		);
		return planned.map(({ segment, base: from, learned: slice }) => {
			// A visit serves the part of the interval inside its segment.
			const part = clipIntervalSpan(span, segment.start, segment.end);
			const visit: FokosVisit = { target: segment.target, spans: [part.span], speculative: segment.speculative };
			const baseHint = hints.get(from);
			const plan: RangePlan = {
				visit,
				part,
				base: from,
				learned: slice,
				// A visit to a learned slice misses as that slice does. The base gives the Bloom fact.
				hint: slice ? { via: baseHint?.via ?? "range", learned: slice } : (baseHint ?? { via: "range", learned: null }),
			};
			this.#plans.set(visit, plan);
			return plan;
		});
	}

	/**
	 * Forwards one planned visit, with the miss ladder of every forward. A learned slice that does not
	 * exist is forgotten, and the segment goes to its base target. A hash jump that finds no partition
	 * forgets its arena hint and plans again. A speculative visit that finds no range partition, or no
	 * cutover, plans the hash tree again with the Bloom step off: on a router the target is the hash
	 * child, and on a leaf the visit runs here. A new plan with one remote target takes the place of the
	 * failed target. `walkAgain` walks every other new plan for the part of this visit. Every retry of a
	 * cache miss goes through the same ladder, so a miss on a retry cannot skip a fallback.
	 * `maxForwardRetries` bounds the misses one call can absorb.
	 */
	async #forwardRangeVisit(
		op: string,
		compiled: CompiledOperation,
		visit: FokosVisit,
		req: unknown,
		collector: RouteCollector,
		walkAgain: (req: unknown, plan: WalkPlan) => Promise<unknown>,
	): Promise<unknown> {
		let plan: RangePlan | undefined = this.#plans.get(visit);
		invariant(plan, "fokos/runtime.forwardRangeVisit: the visit was not planned by this runtime");
		invariant(visit.target !== "local", "fokos/runtime.forwardRangeVisit: a local visit is served by the tracked local function");
		// The routingHash of the part that the visit serves. The span of the forwarded request is made only
		// for a new plan after a miss.
		const routingHashes = [plan.part.routingHash];
		let target = visit.target;
		for (let attempt = 0; ; attempt++) {
			try {
				return await this.#forwardTo(collector, target, op, req, routingHashes);
			} catch (e) {
				const base: FrontierBase = plan.base;
				const learned: LearnedRangeSlice | null = plan.learned;
				// The ladder deletes a learned slice that does not exist. Only then does the segment go to its base.
				const learnedMissed = learned !== null && FokosError.isCode(e, SHARDING_ROUTING_CODES.range_partition_not_initialized);
				// The ladder forgets the hint of the miss also on the last retry, so the next request does not repeat it.
				const opts = this.#missLadder(routingHashes[0], plan.hint, e, true, true);
				if (!opts || attempt >= this.#config().maxForwardRetries) {
					throw e;
				}
				// Every error that starts a fallback comes before any handler ran on the target.
				collector.forget(target.partitionId);
				if (learnedMissed) {
					invariant(base.target !== "local", "fokos/runtime.forwardRangeVisit: a learned slice never overlays a local base");
					target = base.target;
					plan = { visit, part: plan.part, base, learned: null, hint: { via: plan.hint.via, learned: null } };
					continue;
				}
				// The new plan of the visit: one remote target takes the place of the old one. Every other plan
				// (a local visit, or a range tree with learned slices) is walked for the part of this visit.
				// The forwarded request is the request of the visit, so its footprint is the part that the visit serves.
				const span = intervalSpan(this.#spansOf(op, compiled, req));
				const again = this.#planWalk(op, span, walkExecution(compiled).order(req), opts.bloom);
				if (again.plans.length !== 1 || again.resume !== null || again.plans[0].visit.target === "local") {
					return await walkAgain(req, again);
				}
				target = again.plans[0].visit.target;
				plan = again.plans[0];
			}
		}
	}

	// ═══ forwarding and learning ════════════════════════════════════════════

	/**
	 * One outbound RPC to a partition of the host's own class. The default calls the method named
	 * after the operation with the derived route context. The list of the answer, or of the error, is
	 * learned against `routingHashes`, of the keys or the position that the RPC carried, and merged into
	 * `collector` here, so every path that forwards pays for it once.
	 */
	async #forwardTo(
		collector: RouteCollector,
		target: FokosPartitionRef,
		op: string,
		req: unknown,
		routingHashes: readonly RoutingHash[],
	): Promise<unknown> {
		const compiled = this.#compiled[op];
		invariant(compiled && compiled.kind !== "local", () => `fokos/runtime: ${op} cannot be forwarded`);
		const descriptor = routedDescriptor(compiled);
		// A relay keeps the level of the original sender. A `fan_out` sub-request has the level of its body.
		const targetCtx: FokosRouteContext<TPolicy> = {
			...this.routeContext(),
			protocol: this.#bodyLevel(descriptor, collector.level),
			partitionId: target.partitionId,
			doName: target.doName,
		};
		const stub = this.#stub(targetCtx, target.doName);
		collector.countForward();
		const call = descriptor.forward
			? descriptor.forward(stub, targetCtx, req)
			: ((stub as unknown as Record<string, (ctx: unknown, req: unknown) => Promise<FokosEnvelope<unknown>>>)[op](
					targetCtx,
					req,
				) as Promise<FokosEnvelope<unknown>>);
		// Only the partition that enters the range tree stamps its depth. A hash-to-hash forward must
		// leave the nodes alone, or a router above would overwrite the depth of the partition that owns
		// the promoted key with its own shallower one.
		const stamp = isRangePartition(target) ? this.#hashDepthStampForRangeNodes() : undefined;
		try {
			const result = await call;
			this.#learn(result.routing.servedBy, routingHashes);
			collector.mergeForwarded(result.routing, stamp);
			return result.value;
		} catch (e) {
			// The error path learns what the success path learns, and the same error object travels on
			// with this hop added, so an error and a result that take one route carry one routing.
			const routed = routedError(e);
			if (routed) {
				// The head of the child's list is the partition that raised the error. It keeps the head
				// here too, so the byte cap can never drop it and a caller reads it from one place,
				// whatever this partition had already collected.
				const raiser = routed.routing.servedBy[0];
				try {
					this.#learn(routed.routing.servedBy, routingHashes);
				} catch {}
				collector.mergeForwarded(routed.routing, stamp);
				// Under `collect`, the error becomes a failed part, and this partition answers with a value.
				// The envelope of that value is not an error, so it gets no raiser, and the error keeps the
				// routing of the child: `merge` reads the raiser at the head of that list.
				if (!(descriptor.execution.kind === "fan_out" && descriptor.execution.failurePolicy === "collect")) {
					if (raiser) {
						collector.addRaiser(stamp ? stamp(raiser) : raiser);
					}
					routed.routing = collector.build();
				}
			}
			throw e;
		}
	}

	/**
	 * A range partition has no hash depth of its own. The hash partition that enters the range tree
	 * writes its own depth on every range node it merges, so a hash router above learns where the
	 * promoted key left the hash tree. A range partition changes nothing.
	 */
	#hashDepthStampForRangeNodes(): ((node: FokosRouteNode) => FokosRouteNode) | undefined {
		const identity = this.identity();
		if (identity.kind !== "hash") {
			return undefined;
		}
		const hashDepth = identityDepth(identity);
		return (node) => (isRangePartition(node.ref) ? { ...node, hashDepth } : node);
	}

	/**
	 * Learns from the nodes of a child envelope for the routingHashes of this request: the range
	 * boundaries and the promotion of every range node, and the depth of the deepest hash node that
	 * owns each routingHash. The identity of a node is its scope, so a hash node owns a routingHash on
	 * its path, and a range node names its hash key and its own slice itself.
	 *
	 * A slice is stored only when this partition can use it. A hash partition uses each slice below
	 * the range root. A range partition at depth d uses only a slice strictly inside one of its
	 * children, which is at depth d + 2 or deeper.
	 */
	#learn(nodes: readonly FokosRouteNode[], routingHashes: readonly RoutingHash[]): void {
		const identity = this.identity();
		const myDepth = identityDepth(identity);
		const minRangeDepth = identity.kind === "hash" ? 1 : myDepth + 2;
		const refreshMs = this.#config().rangeHierarchyRefreshMs;
		const now = this.#platform.now();
		const arena = identity.kind === "hash" ? this.#arena() : null;
		let arenaChanged = false;
		let bloomChanged = false;
		const learnDepth = (routingHash: RoutingHash, hashDepth: number) => {
			const relDepth = hashDepth - myDepth;
			if (arena && relDepth > 0) {
				arenaChanged = arena.updateFromHint(routingHash, relDepth) || arenaChanged;
			}
		};
		for (const node of nodes) {
			if (isRangePartition(node.ref)) {
				const shouldLearnNode = node.rangeDepth >= minRangeDepth;
				// A range partition uses the routingHash only to store a slice, so it skips the decode when it stores none.
				if (identity.kind !== "hash" && !shouldLearnNode && !node._rangeAncestors?.some((a) => a.depth >= minRangeDepth)) {
					continue;
				}
				let routingHash: RoutingHash;
				if (shouldLearnNode) {
					const decoded = PartitionIdHelper.decode(PartitionIdHelper.partitionIdToBytes(node.ref.partitionId));
					invariant(decoded.schema === PartitionIdHelper.SCHEMA_RANGE_V1, "fokos/runtime.learn: a range node has a hash partition ID");
					routingHash = decoded.routingHash;
					this.#store.learnRangeBoundary(routingHash, decoded.startBoundary, decoded.endBoundary, node.rangeDepth, refreshMs, now);
				} else {
					// Only the first part of the ID, because the own slice of the node is not stored.
					routingHash = PartitionIdHelper.rangeRoutingHash(node.ref.partitionId);
				}
				for (const ancestor of node._rangeAncestors ?? []) {
					if (ancestor.depth >= minRangeDepth) {
						this.#store.learnRangeBoundary(routingHash, ancestor.startBoundary, ancestor.endBoundary, ancestor.depth, refreshMs, now);
					}
				}
				if (identity.kind !== "hash") {
					continue;
				}
				// Only hash partitions are relevant for the promotions and the hash splits.
				const added = this.#bloomForLearning().learnPromotedRoutingHash(routingHash);
				if (added === AddResult.Added) {
					bloomChanged = true;
				} else if (added === AddResult.Full) {
					console.info({
						...this.#logParams(),
						message: "fokos/runtime: the promotion Bloom filter is full, cannot learn a promoted key.",
					});
				}
				learnDepth(routingHash, node.hashDepth);
				continue;
			}
			const bytes = Uint8Array.fromHex(node.ref.partitionId);
			for (const routingHash of routingHashes) {
				if (hashPathOwns(bytes, routingHash, identity.topology)) {
					learnDepth(routingHash, node.hashDepth);
				}
			}
		}
		if (arenaChanged && arena) {
			this.#store.putHashArena(arena.toSnapshot());
		}
		if (bloomChanged) {
			const bloom = this.#bloom;
			invariant(bloom, "fokos/runtime: expected a promotion Bloom filter to exist before flushing");
			const flushMs = this.#config().promotionBloomFlushMs;
			if (flushMs === 0) {
				this.#bloomFlushThrottled.forceRun();
			} else {
				this.#bloomFlushThrottled.schedule(flushMs);
			}
		}
	}

	#flushBloom(): void {
		if (!this.#bloom) {
			return;
		}
		// In a timer task of its own, this write is best-effort: `allowUnconfirmed` lets the outgoing
		// messages of other requests go without waiting for it.
		void this.#store.putPromotionBloomUnconfirmed(this.#bloom.toSnapshot()).catch((error: unknown) => {
			console.error({
				...this.#logParams(),
				message: "fokos/runtime: writing the promotion Bloom filter failed.",
				error: String(error),
				errorProps: error,
			});
		});
	}

	#bloomForLearning(): PartialRangeTopology {
		if (this.#bloom) {
			return this.#bloom;
		}
		const config = this.#config();
		this.#bloom = PartialRangeTopology.create({
			errorRate: config.promotionBloomFalsePositiveRate,
			initialCapacityN: config.promotionBloomExpectedKeys,
			maxSizeBytes: PROMOTION_BLOOM_MAX_BYTES,
		});
		return this.#bloom;
	}

	// ═══ local execution, admission, signals ════════════════════════════════

	/**
	 * A `local` or `beforeForward` call collects its signals; the caller applies them after a success.
	 * `slice` is the caller slice of a read-through, which is the scope of the call. Else the scope is the
	 * owned interval of this partition. `scoped` is false for `beforeForward`, which serves no scope.
	 */
	#localCall(
		slice: FokosSlice | null = null,
		spans: readonly NormalizedSpan[] | (() => readonly NormalizedSpan[]) = [],
		scoped = true,
	): { call: FokosLocalCall; signals: FokosSignals[] } {
		const signals: FokosSignals[] = [];
		// The public spans are made when the handler first reads them: most handlers never do.
		let served: readonly FokosSpan[] | undefined;
		// The owner check reads the router state one time. A cutover changes the epoch, and the next
		// question makes a new check, so an answer after an `await` is also current.
		let check: { epoch: number; owns: (key: RouteKey) => boolean } | undefined;
		const call: FokosLocalCall = {
			signal: (s) => signals.push(s),
			ownedSliceEnd: (pos) => this.#ownedSliceEnd(pos, slice),
			owns: (key) => {
				invariant(scoped, "fokos/runtime.owns: beforeForward serves no scope");
				if (check?.epoch !== this.#ownershipEpoch) {
					check = { epoch: this.#ownershipEpoch, owns: slice === null ? this.ownerCheck() : (k) => this.#ownsInCallerSlice(k, slice) };
				}
				return check.owns(key);
			},
			get spans() {
				served ??= (typeof spans === "function" ? spans() : spans).map(publicSpan);
				return served;
			},
		};
		return { call, signals };
	}

	/**
	 * True when the caller slice of a read-through holds the key. A `hash_child` slice checks only the
	 * digit of its depth, so the key must also be inside this partition. A promoted routingHash belongs to
	 * its range tree. A hash split starts only after each promotion completed, so each cut-over override
	 * here is a completed one, which `#planInCallerSlice` also sends to the range tree.
	 */
	#ownsInCallerSlice(key: RouteKey, slice: FokosSlice): boolean {
		const pos = this.#positionOf(key);
		if (!this.#ownsByTopology(pos) || !sliceIncludesPosition(slice, pos.routingHash, pos, this.identity().topology)) {
			return false;
		}
		if (slice.kind !== "hash_child") {
			return true;
		}
		const override = this.#store.routeOverrideFor(pos.routingHash);
		return !(override && cutOver(override.state));
	}

	/**
	 * The end of the slice of the scope that holds `pos`, which is also the start of the next slice. The kind
	 * of the scope decides the end, not the kind of this partition: a hash source can
	 * serve a range caller slice. Only a hash scope ends at a promoted routingHash, because a range scope is
	 * inside the range tree of its promoted routingHash.
	 */
	#ownedSliceEnd(pos: FokosStoragePosition, slice: FokosSlice | null): FokosStoragePosition | null {
		const identity = this.identity();
		invariant(slice !== null || !this.#source.routerRole(), "fokos/runtime.ownedSliceEnd: a router owns no slice");
		if (slice?.kind === "range" || slice?.kind === "promoted_routing_hash" || (slice === null && identity.kind === "range")) {
			const range = slice === null ? identity.range! : slice.kind === "range" ? slice : { routingHash: slice.routingHash, end: null };
			return rangeStorageInterval(range.routingHash, null, range.end).end;
		}
		const hash = identity.hash;
		invariant(hash, "fokos/runtime.ownedSliceEnd: hash identity must exist for hash scope");
		const { rootTreesN, hashSplitN } = identity.topology;
		// A hash child of a split is one level below its source.
		invariant(
			slice === null || slice.depth === hash.path.length + 1,
			"fokos/runtime.ownedSliceEnd: the caller slice is not a child of this partition",
		);
		const hashEnd =
			slice === null ? hash.end : routingHashInterval(rootTreesN, hashSplitN, hash.rootIndex, [...hash.path, slice.childIndex]).end;
		const routingHash = asRoutingHash(pos.routingHash);
		const promoted = this.#store.firstCutOverRouteOverride(routingHash, hashEnd);
		// The routing sends each position of a promoted routingHash to its range tree.
		invariant(
			promoted === null || compareRoutingHashes(promoted, routingHash) !== 0,
			"fokos/runtime.ownedSliceEnd: a position of a promoted routingHash reached its hash scope",
		);
		const endHash = promoted ?? hashEnd;
		return endHash === null ? null : { routingHash: endHash };
	}

	/**
	 * The level of the body of a request from a sender at `senderLevel`. A relay forwards the body of the
	 * sender unchanged. A `fan_out` operation converts the body up to the level of this release first, and
	 * a body from a sender at a higher level keeps the fields of that level, which this release reads.
	 */
	#bodyLevel(descriptor: RoutedOperation, senderLevel: number): number {
		return descriptor.execution.kind === "fan_out" ? Math.max(FOKOS_PROTOCOL_LEVEL, senderLevel) : senderLevel;
	}

	/**
	 * Runs the handler on a request from a sender at `level`. `#execute` converts the request of a
	 * `fan_out` operation up before it splits it, so the local part of a `fan_out` runs no step.
	 */
	#runLocal(descriptor: RoutedOperation, req: unknown, call: FokosLocalCall, level: number): unknown {
		const out = runAtLevel(descriptor.levelSteps ?? [], this.#bodyLevel(descriptor, level), req, (r) => descriptor.local(r, call));
		if ((descriptor.localMode ?? "sync") === "sync" && isThenable(out)) {
			throw new FokosInternalError(SHARDING_INTERNAL_CODES.sharding_local_must_be_sync, {
				message: 'a synchronous local handler returned a thenable; declare localMode: "async" and close the cutover race in the handler',
			});
		}
		return out;
	}

	/** Runs `beforeForward` when the descriptor has it, and returns the signals it reported. */
	#beforeForward(descriptor: RoutedOperation, req: unknown): FokosSignals[] {
		if (!descriptor.beforeForward) {
			return [];
		}
		const { call, signals } = this.#localCall(null, [], false);
		descriptor.beforeForward(req, call);
		return signals;
	}

	/**
	 * Runs the local handler and lists this partition as its executor. The node is added before the
	 * handler runs: a handler that throws still served the scope, and the error carries the node so a
	 * forwarding partition learns from the error as it learns from a result. The signals come back to
	 * the caller, because the caller decides when they apply: after the handler settled, and only when
	 * it did not throw. `epoch` is the ownership epoch of the plan that chose this partition.
	 */
	async #runLocalScope(
		op: string,
		descriptor: RoutedOperation,
		req: unknown,
		collector: RouteCollector,
		scope: ExecutionScope,
		epoch: number,
		spans: readonly NormalizedSpan[],
	): Promise<{ value: unknown; signals: FokosSignals[] }> {
		const { call, signals } = this.#localCall(sliceOf(scope), spans);
		collector.add(this.#selfNode("executed"));
		this.#assertEpoch(epoch);
		if (!descriptor.readOnly) {
			this.#assertSpansWritable(op, spans);
		}
		const value = await this.#runLocal(descriptor, req, call, collector.level);
		return { value, signals };
	}

	/**
	 * The plan that chose this partition and the local run must be in one synchronous block, so that no
	 * cutover comes between the ownership decision and the write. A cutover increments the epoch, so a
	 * changed epoch means that an executor awaited between its plan and its local run.
	 */
	#assertEpoch(epoch: number): void {
		invariant(epoch === this.#ownershipEpoch, "fokos/runtime: a cutover came between the plan and the local run");
	}

	/**
	 * Refuses an operation that can write a slice in `copying`: the targets copy a snapshot, so a later write
	 * would be lost. The check runs in the synchronous block of the handler. A split stops each write, also one
	 * that names no span.
	 */
	#assertSpansWritable(op: string, spans: readonly NormalizedSpan[]): void {
		const paused = this.#pausedCheck();
		if (paused && (paused(null) || routingHashesOf(spans).some(paused))) {
			this.#refusePausedWrite(op);
		}
	}

	/**
	 * A refused write starts a pass, so that the pause does not wait for an alarm. A restart in the pause can lose
	 * the early alarm of a pass, and the alarm that stays can then be much later.
	 */
	#refusePausedWrite(op: string): never {
		this.#scheduler.wake();
		throw writesPausedError(op);
	}

	/** Tells if the writes of a routingHash wait for a copy by snapshot, or null when no write waits. Null asks for the whole partition. */
	#pausedCheck(): ((routingHash: RoutingHash | null) => boolean) | null {
		const slices = this.#store.copyingSlices();
		if (slices.length === 0) {
			return null;
		}
		return (routingHash) =>
			slices.some((slice) => slice === null || (routingHash !== null && compareRoutingHashes(slice, routingHash) === 0));
	}

	#admit(op: string, descriptor: RoutedOperation, spans: readonly NormalizedSpan[]): void {
		if (!this.#hooks.admit) {
			return;
		}
		const decision = this.#hooks.admit({
			op,
			admissionTag: descriptor.admissionTag,
			spans: spans.map(publicSpan),
			// Every dispatch admits. A `lifecycle()` result reads its storage only for the fields that the
			// hook reads, so a host that admits on its own size or tag alone reads nothing.
			lifecycle: this.lifecycle(),
			policy: this.policy(),
		});
		if (decision !== "allow") {
			// A write that applies is the other trigger of the split decision, and a partition over its
			// admission limit applies none. The host hook runs before the throw, and the queue work runs
			// after the caller has its answer.
			this.requestSplitEvaluation();
			throw decision.reject;
		}
	}

	/** A read-through admits nothing: the target admitted the request, and a read changes nothing here. */
	#admitIn(scope: ExecutionScope, op: string, descriptor: RoutedOperation, spans: readonly NormalizedSpan[]): void {
		if (scope.kind === "owned") {
			this.#admit(op, descriptor, spans);
		}
	}

	/** A read-through runs no `beforeForward`: the target ran it. */
	#beforeForwardIn(scope: ExecutionScope, descriptor: RoutedOperation, req: unknown): FokosSignals[] {
		return scope.kind === "owned" ? this.#beforeForward(descriptor, req) : [];
	}

	/** A read-through applies no signal: its handler serves the slice of another partition. */
	async #applySignalsIn(scope: ExecutionScope, signals: readonly FokosSignals[]): Promise<void> {
		if (scope.kind === "owned") {
			await this.#applySignals(signals);
		}
	}

	/**
	 * Applies the signals of a completed local phase. The result is already committed, so a failure
	 * here is logged and does not change it: the next request repeats the checks.
	 */
	async #applySignals(signals: readonly FokosSignals[]): Promise<void> {
		try {
			for (const s of signals) {
				if (s.evaluateSplit) {
					await this.#evaluateSplit();
				}
				for (const candidate of s.promotionCandidates ?? []) {
					await this.#requestPromotion(candidate.hashKey, candidate.data);
				}
				for (const job of s.jobs ?? []) {
					await this.#scheduler.scheduleJob(job.name, job.runAt);
				}
			}
		} catch (error) {
			console.error({
				...this.#logParams(),
				message: "fokos/runtime: applying the signals of a completed operation failed.",
				error: String(error),
				errorProps: error,
			});
		}
	}

	async #evaluateSplit(): Promise<void> {
		// A split row in any state blocks every repartition here, a router included. The check runs
		// before the host decision, because on a range leaf that decision scans rows.
		if (this.#store.getSplitRepartition() !== undefined) {
			return;
		}
		// The database size includes the rows that the trim deletes, so the decision would be wrong. The end
		// of the trim signals `evaluateSplit`.
		if (this.#store.hasTrim()) {
			return;
		}
		const identity = this.identity();
		const decision = this.#hooks.evaluateSplit({ identity, policy: this.policy() });
		if (decision === false) {
			return;
		}
		if ("promote" in decision) {
			for (const hashKey of decision.promote) {
				try {
					await this.#requestPromotion(hashKey, decision.data);
				} catch (error) {
					// The other keys still get their try. The next decision tries this key again.
					console.error({
						...this.#logParams(),
						message: "fokos/runtime: the promotion of a key that the split decision named failed.",
						hashKey: KeyCodec.keyForLog(hashKey),
						error: String(error),
						errorProps: error,
					});
				}
			}
			return;
		}
		const kind = identity.kind === "hash" ? "hash_split" : "range_split";
		// The synchronous precheck rejects an ineligible attempt without an alarm write.
		if (!this.#source.canQueue(kind)) {
			return;
		}
		await this.#scheduler.ensureAlarmAtMost(this.#platform.now() + this.#config().fallbackAlarmMs);
		const row = this.#source.queue({ kind, data: decision.data });
		if (!row) {
			return;
		}
		console.log({
			...this.#logParams(),
			message: "fokos/runtime: split conditions met.",
			repartitionId: row.id,
			kind: row.kind,
			origin: "auto",
		});
		this.#scheduler.wake();
	}

	// ═══ jobs ═══════════════════════════════════════════════════════════════

	/** The active settings: the host overrides over the defaults, validated. Read at each use. */
	#config(): FokosRuntimeConfig {
		try {
			return resolveRuntimeConfig(this.#configOverrides?.());
		} catch (error) {
			// A config that cannot resolve behaves as a failed initialization: the gate answers it and
			// the alarm retries it, so a fixed deploy heals the object.
			this.#initError = error;
			throw error;
		}
	}

	#builtinJobs(): FokosJob[] {
		const canRun = () => this.#identity !== undefined;
		const importRecord = () => this.#target.importRecord();
		// The repartition rows of a restored snapshot belong to the source until the prepare steps clean them.
		// A target in `staging` always has a trim record, so no other partition reads its import record here.
		const staging = () => this.#store.hasTrim() && importRecord()?.state === "staging";
		const jobs: Record<(typeof BUILTIN_JOBS)[number], FokosJob> = {
			target_import: {
				name: "target_import",
				canRun,
				deadline: () => {
					const rec = importRecord();
					return rec && rec.state !== "imported" && rec.state !== "active" ? rec.nextAttemptAt : null;
				},
				runStep: async () => {
					const pages = this.#config().importPagesPerPass;
					for (let i = 0; i < pages; i++) {
						if (this.#store.isDestroying()) {
							break;
						}
						if ((await (staging() ? this.#target.prepareStep() : this.#target.importOnePage())) !== "progressed") {
							break;
						}
					}
					return { nextRunAt: null };
				},
			},
			target_ack: {
				name: "target_ack",
				canRun,
				deadline: () => {
					const rec = importRecord();
					return rec?.state === "imported" ? rec.nextAttemptAt : null;
				},
				runStep: async () => {
					await this.#target.sendAck();
					return { nextRunAt: null };
				},
			},
			trim: {
				name: "trim",
				canRun,
				// In `staging`, the prepare steps trim.
				deadline: () => (this.#store.hasTrim() && !staging() ? this.#store.getTrim()!.nextStepAt : null),
				runStep: async () => {
					if (this.#target.trimStep()) {
						await this.#applySignals([{ evaluateSplit: true }]);
					}
					return { nextRunAt: null };
				},
			},
			source_repartition: {
				name: "source_repartition",
				canRun,
				deadline: () => (staging() ? null : this.#store.earliestRepartitionDeadline()),
				runStep: async () => {
					await this.#source.sourceStep();
					return { nextRunAt: null };
				},
			},
			source_cleanup: {
				name: "source_cleanup",
				canRun,
				deadline: () => (staging() ? null : this.#store.earliestCleanupDeadline()),
				runStep: () => {
					this.#source.sourceCleanupStep();
					return { nextRunAt: null };
				},
			},
			admin_outbox: {
				name: "admin_outbox",
				canRun,
				deadline: () => this.#store.earliestAdminOutboxDeadline(),
				runStep: async () => {
					await this.#adminOutboxStep();
					return { nextRunAt: null };
				},
			},
		};
		return BUILTIN_JOBS.map((name) => jobs[name]);
	}

	/**
	 * Writes the report of a completed repartition to the admin outbox. It runs inside the completion
	 * transaction, so the report exists exactly when the state is `completed`. The outbox keeps its
	 * own copy of the event, because the cleanup deletes the plan before it writes `cleaned`. The copy
	 * holds no name of the table: the send adds the shard group of this partition at that time.
	 */
	#recordCompletion(plan: FokosRepartitionPlan, completedAt: number): void {
		if (!this.#adminOutbox?.()) {
			return;
		}
		const { topology } = this.routeContext();
		// The local repartition id repeats on other partitions, and the source partition ID makes it unique.
		const id = `${plan.source.partitionId}/${plan.id}`;
		const event: FokosStoredTopologyEvent = {
			schema: 1,
			id,
			kind: plan.kind,
			rootTreesN: topology.rootTreesN,
			hashSplitN: topology.hashSplitN,
			sourcePartitionId: plan.source.partitionId,
			targets: plan.targets.map((t) => ({ partitionId: t.ref.partitionId, slice: t.slice })),
			completedAt,
		};
		this.#store.insertAdminOutbox(TOPOLOGY_EVENT_TYPE, id, topologyEventToJson(event), completedAt);
	}

	/**
	 * Sends the due outbox rows, at most `ADMIN_OUTBOX_BATCH`, one at a time. The rows are read in
	 * full first, because a cursor does not stay valid across the `await` of a send. A row goes after its
	 * send resolves. A send that throws keeps the row, and its next attempt waits an exponential
	 * backoff. Without a hook, the step deletes every row.
	 */
	async #adminOutboxStep(): Promise<void> {
		if (this.#store.isDestroying()) {
			return;
		}
		const outbox = this.#adminOutbox?.();
		if (!outbox) {
			this.#store.transactionSync(() => this.#store.deleteAllAdminOutbox());
			return;
		}
		let expired = false;
		let timer: number | undefined;
		const timeout = new Promise<never>((_, reject) => {
			timer = this.#platform.setTimeout(() => {
				expired = true;
				reject(new Error("fokos/runtime: admin outbox step timed out"));
			}, ADMIN_OUTBOX_TIMEOUT_MS);
		});
		const { shardGroup } = this.routeContext().topology;
		try {
			for (const row of this.#store.selectDueAdminOutbox(this.#platform.now(), ADMIN_OUTBOX_BATCH)) {
				if (expired || this.#store.isDestroying()) {
					return;
				}
				try {
					const event = { ...(JSON.parse(row.eventJson) as FokosStoredTopologyEvent), shardGroup };
					const delivery = outbox.send({ eventType: row.eventType, id: row.id, event }).then(() => {
						if (!this.#store.isDestroying()) {
							this.#store.transactionSync(() => this.#store.deleteAdminOutbox(row.eventType, row.id, row.eventJson));
						}
					});
					this.#ctx.waitUntil(delivery.catch(() => {}));
					await Promise.race([delivery, timeout]);
				} catch (error) {
					if (this.#store.isDestroying()) {
						return;
					}
					const attempt = row.attempt + 1;
					// The base delay plus a jittered backoff, so each retry waits from 1 s to 5 min.
					const delay =
						ADMIN_OUTBOX_RETRY_BASE_MS +
						jitterBackoff(attempt, ADMIN_OUTBOX_RETRY_BASE_MS, ADMIN_OUTBOX_RETRY_MAX_MS - ADMIN_OUTBOX_RETRY_BASE_MS, this.#platform);
					const updated = this.#store.transactionSync(() =>
						this.#store.setAdminOutboxAttempt(row.eventType, row.id, attempt, this.#platform.now() + delay, row.eventJson),
					);
					if (!updated) {
						continue;
					}
					console.warn({
						...this.#logParams(),
						message: "fokos/runtime: an admin outbox send failed. The runtime sends it again later.",
						eventType: row.eventType,
						id: row.id,
						attempt,
						error: String(error),
					});
				}
			}
		} finally {
			this.#platform.clearTimeout(timer);
		}
	}

	// ═══ plumbing ═══════════════════════════════════════════════════════════

	/**
	 * Runs one entry point: the check of the protocol level in `carrier` first, then the destroy fence,
	 * then `fn` with the level of the sender. Every error that leaves is a `FokosError` that carries the
	 * routing of this partition. The `status`, `promotions`, `repartitionStatus`, `prepareDestroy`, and
	 * `destroy` actions stay available behind the fence.
	 */
	async #guard<T>(
		name: string,
		carrier: unknown,
		fn: (level: number) => Promise<T>,
		collector?: () => RouteCollector | undefined,
	): Promise<T> {
		try {
			// Before any gate and any read of the request, so a refused request had no effect.
			const level = checkProtocolLevel(carrier);
			const passesDestroyFence =
				name === RPC_OPERATION_NAMES.status ||
				name === RPC_OPERATION_NAMES.promotions ||
				name === RPC_OPERATION_NAMES.repartitionStatus ||
				name === RPC_OPERATION_NAMES.prepareDestroy ||
				name === RPC_OPERATION_NAMES.destroy;
			if (this.#store.isDestroying() && !passesDestroyFence) {
				throw new FokosUnavailableError(SHARDING_UNAVAILABLE_CODES.partition_migrating, {
					message: "partition destroy in progress, please retry later",
					attributes: { operation: name },
				});
			}
			// A failed initialization degrades every storage path. The `destroy` and `prepareDestroy`
			// actions stay live: they are the way out of a poisoned object. The `status` action stays live
			// too: it is the diagnosis path, and it reads KV before it reads any table. A failed host
			// initialization degrades the same paths, because the runtime RPCs read the host tables.
			const initError = this.#initError ?? this.#hostInitError?.();
			if (
				initError !== undefined &&
				name !== RPC_OPERATION_NAMES.status &&
				name !== RPC_OPERATION_NAMES.prepareDestroy &&
				name !== RPC_OPERATION_NAMES.destroy
			) {
				throw new FokosInternalError(SHARDING_INTERNAL_CODES.partition_init_failed, {
					message: "the initialization of the partition failed",
					attributes: { operation: name, ...causeAttributes(initError) },
				});
			}
			return await fn(level);
		} catch (e) {
			const err = FokosError.wrap(e);
			// Best effort: a failed attachment must never replace the error. A partition without an
			// identity attaches nothing, because its routing would name nothing.
			if (!routedError(err) && this.#identity) {
				try {
					const routes = collector?.() ?? new RouteCollector(FOKOS_PROTOCOL_LEVEL);
					// Admission, the lifecycle gate, and owner resolution all throw before any handler
					// runs, so the list can still be empty here. The caller must learn which partition
					// refused the request either way, and a partition that had already forwarded is the
					// router of the parts it merged.
					routes.addRaiser(this.#selfNode(routes.isEmpty ? "executed" : "merged"));
					attachRouting(err, routes.build());
				} catch {}
			}
			throw err;
		}
	}

	#peer(ref: FokosPartitionRef): FokosShardingRpc {
		return this.#stub(this.routeContext(), ref.doName) as unknown as FokosShardingRpc;
	}

	/**
	 * Compiles each operation once: its execution kind, and the facts the executor reads. It refuses a
	 * descriptor that breaks a rule of its execution kind (`EXECUTION_RULES`).
	 */
	#compileOperations(): Record<string, CompiledOperation> {
		const compiled: Record<string, CompiledOperation> = {};
		for (const [name, descriptor] of Object.entries(this.#ops)) {
			// The runtime reserves the prefix for the operation names of its control-plane actions, and
			// `#guard` answers some of them behind the destroy fence. A host operation that took one of
			// those names would answer there too.
			if (name.startsWith("fokos")) {
				throw new FokosInternalError(SHARDING_INTERNAL_CODES.sharding_operation_invalid, {
					message: "a host operation must not use the fokos prefix, which the runtime reserves for its control RPCs",
					attributes: { operation: name },
				});
			}
			const kind = descriptor.execution?.kind as ExecutionKind | undefined;
			const rules = kind === undefined ? undefined : EXECUTION_RULES[kind];
			if (rules === undefined) {
				throw new FokosInternalError(SHARDING_INTERNAL_CODES.sharding_operation_invalid, {
					message: "the execution kind of the operation is not known",
					attributes: { operation: name, execution: String(kind) },
				});
			}
			if (descriptor.execution.kind !== "local") {
				const routed = descriptor as RoutedOperation;
				const readOnly = routed.readOnly === true;
				if (rules.needsReadOnly && !readOnly) {
					throw new FokosInternalError(SHARDING_INTERNAL_CODES.sharding_operation_invalid, {
						message: "the execution of the operation needs readOnly",
						attributes: { operation: name, execution: kind },
					});
				}
				if (routed.whileMigrating === "read_source" && (!readOnly || !rules.readSource)) {
					throw new FokosInternalError(SHARDING_INTERNAL_CODES.sharding_operation_invalid, {
						message: "a read_source operation must be readOnly, and its execution must allow a read-through",
						attributes: { operation: name, execution: kind, readOnly: routed.readOnly },
					});
				}
			}
			compiled[name] = { descriptor, kind: kind! };
		}
		return compiled;
	}

	#logParams(): Record<string, unknown> {
		const identity = this.#identity;
		// A source is in the shard group of its target, and a partition with an import has an identity.
		const importSource = identity && this.#target.importRecord()?.source;
		return {
			actorId: this.#actorId,
			actorName: this.#ctx.id.name,
			partitionId: identity?.ref.partitionId,
			doName: identity?.ref.doName,
			kind: identity?.kind,
			depth: identity ? identityDepth(identity) : undefined,
			range: rangeForLog(identity),
			...(importSource ? { importSource: partitionRefOf(identity.topology.shardGroup, importSource.partitionId).doName } : {}),
		};
	}
}

/** The mutable part of a route context, validated, as a partition stores it under `__fokos/policy`. */
function storedPolicyOf<TPolicy>(routeCtx: FokosRouteContext<TPolicy>): FokosStoredPolicy<TPolicy> {
	validateRangeConfig(routeCtx.rangeConfig);
	validatePolicyVersion(routeCtx.policyVersion);
	return { rangeConfig: routeCtx.rangeConfig, policy: routeCtx.policy, policyVersion: routeCtx.policyVersion };
}

function routeContextOf<TPolicy>(identity: FokosPartitionIdentity, stored: FokosStoredPolicy<TPolicy>): FokosRouteContext<TPolicy> {
	return { protocol: FOKOS_PROTOCOL_LEVEL, ...identity.ref, topology: identity.topology, ...stored };
}

function isThenable(value: unknown): value is PromiseLike<unknown> {
	return typeof value === "object" && value !== null && typeof (value as { then?: unknown }).then === "function";
}

/** True when the digits of a routingHash follow the whole path a hash partition id encodes: the root index, then one child index per level. */
function hashPathOwns(idBytes: Uint8Array, routingHash: RoutingHash, topology: { rootTreesN: number; hashSplitN: number }): boolean {
	const decoded = PartitionIdHelper.decode(idBytes);
	if (decoded.schema !== PartitionIdHelper.SCHEMA_HASH_V1) {
		return false;
	}
	const digits = new RoutingHashDigitCursor(routingHash, topology.rootTreesN);
	if (digits.root !== decoded.rootIdx) {
		return false;
	}
	for (let d = 0; d < decoded.depth; d++) {
		if (digits.next(topology.hashSplitN) !== idBytes[4 + d]) {
			return false;
		}
	}
	return true;
}

function isBloomHit(resolution: Resolution): resolution is RemoteResolution {
	return resolution.kind === "remote" && resolution.via === "bloom";
}

function addToPlan(plan: PointPlan, span: PointSpan, resolution: OwnedResolution): void {
	if (resolution.kind === "local") {
		plan.local.push(span);
		return;
	}
	const visit = plan.remote.get(resolution.target.partitionId);
	if (visit) {
		visit.spans.push(span);
	} else {
		plan.remote.set(resolution.target.partitionId, { resolution, spans: [span] });
	}
}

function routedDescriptor(compiled: CompiledOperation): RoutedOperation {
	invariant(compiled.kind !== "local", "fokos/runtime: a local operation has no executor");
	return compiled.descriptor as RoutedOperation;
}

function fanOutExecution(compiled: CompiledOperation): FanOutExecution {
	const { execution } = routedDescriptor(compiled);
	invariant(execution.kind === "fan_out", "fokos/runtime: the operation is not a fan_out");
	return execution;
}

function walkExecution(compiled: CompiledOperation): WalkExecution {
	const { execution } = routedDescriptor(compiled);
	invariant(execution.kind === "walk", "fokos/runtime: the operation is not a walk");
	return execution;
}

/** The answer of a `one_owner` request whose spans have more than one owner. */
function manyOwnersAnswer(op: string, compiled: CompiledOperation): unknown {
	const { execution } = routedDescriptor(compiled);
	if (execution.kind === "one_owner" && execution.onManyOwners) {
		return execution.onManyOwners.answer;
	}
	throw misrouted(op, "the spans of the request have more than one owner");
}

/** The spans of a point executor. It checks them, and makes no copy: this runs for every request. */
function pointSpans(spans: readonly NormalizedSpan[]): readonly PointSpan[] {
	for (const span of spans) {
		invariant(span.kind !== "interval", "fokos/runtime: a point executor got an interval span");
	}
	return spans as readonly PointSpan[];
}

function intervalSpan(spans: readonly NormalizedSpan[]): IntervalSpan {
	const [span] = spans;
	invariant(spans.length === 1 && span.kind === "interval", "fokos/runtime: a walk has one interval span");
	return span;
}

/** The public form of a span, as the host gave it or as the planner clipped it. */
function publicSpan(span: NormalizedSpan): FokosSpan {
	return span.span;
}

/** The position of a span in the footprint of its request. */
function footprintIndexOf(span: NormalizedSpan): number {
	return span.footprintIndex;
}

function writesPausedError(op: string): FokosUnavailableError {
	return new FokosUnavailableError(SHARDING_UNAVAILABLE_CODES.partition_migrating, {
		message: "the writes wait for the copy of a repartition, please retry later",
		attributes: { operation: op, writesPaused: true },
	});
}

/** The routingHashes that a forward learns against: one for each span. */
function routingHashesOf(spans: readonly NormalizedSpan[]): RoutingHash[] {
	return spans.map((span) => span.position.routingHash);
}

/** True when every span has the routingHash of the first span. */
function oneRoutingHash(spans: readonly NormalizedSpan[]): boolean {
	const first = spans[0]?.position.routingHash;
	return spans.every((span) => compareRoutingHashes(span.position.routingHash, first) === 0);
}

/**
 * The composite interval of an interval inside the routingHash of its start, or null when the interval
 * crosses routingHashes. An end in the same routingHash, at the start of the next routingHash, or at the
 * end of the table when the start is in the last routingHash, keeps the interval inside one routingHash.
 */
function compositeIntervalOf(start: NormalizedPosition, end: NormalizedPosition | null): CompositeInterval | null {
	if (end === null) {
		// The end of the table is the end of the last routingHash.
		return nextRoutingHash(start.routingHash) === null ? { start, end: null } : null;
	}
	if (compareRoutingHashes(end.routingHash, start.routingHash) === 0) {
		return { start, end: { hk: end.hk, sk: end.sk } };
	}
	const next = nextRoutingHash(start.routingHash);
	return next !== null && end.hk.length === 0 && end.sk.length === 0 && compareRoutingHashes(end.routingHash, next) === 0
		? { start, end: null }
		: null;
}

/** The part of an interval span inside `[start, end)` of its routingHash, which the interval intersects. */
function clipIntervalSpan(span: IntervalSpan, start: FokosCompositeKey | null, end: FokosCompositeKey | null): IntervalSpan {
	const { interval } = span;
	invariant(interval !== null, "fokos/runtime.clipIntervalSpan: the interval is inside one routingHash");
	const from = startCmp(start, interval.start) > 0 ? start! : interval.start;
	const to = endCmp(end, interval.end) < 0 ? end : interval.end;
	const position: NormalizedPosition = { routingHash: span.routingHash, hk: from.hk, sk: from.sk };
	const toPosition = to === null ? nextPositionOf(span.routingHash) : { routingHash: span.routingHash, hk: to.hk, sk: to.sk };
	return {
		kind: "interval",
		routingHash: span.routingHash,
		interval: { start: position, end: to },
		end: toPosition,
		position,
		span: withHostDataOf(span.span, { kind: "interval", interval: rangeStorageInterval(span.routingHash, from, to) }),
		footprintIndex: span.footprintIndex,
	};
}

/** The part `[start, end)` of an interval span, as a span of its own. */
function intervalPart(span: IntervalSpan, start: NormalizedPosition, end: NormalizedPosition | null): IntervalSpan {
	return {
		kind: "interval",
		routingHash: start.routingHash,
		interval: compositeIntervalOf(start, end),
		end,
		position: start,
		span: withHostDataOf(span.span, { kind: "interval", interval: { start: publicPosition(start), end: end && publicPosition(end) } }),
		footprintIndex: span.footprintIndex,
	};
}

/** True when the part `a` holds the whole part `b`. */
function coversPart(a: IntervalSpan, b: IntervalSpan): boolean {
	return comparePositions(a.position, b.position) <= 0 && compareEnds(b.end, a.end) <= 0;
}

/**
 * Gives `span`, a new span that is a part of `from`, the `hostData` reference of `from`. The callers make
 * `span` for this call, so setting the field changes no other value. A span with no host data stays as it
 * is, so a host that uses none sees the same spans as before.
 */
function withHostDataOf(from: FokosSpan, span: FokosSpan): FokosSpan {
	if (from.hostData !== undefined) {
		span.hostData = from.hostData;
	}
	return span;
}

/** The public form of a position: the first position of a routingHash names only the routingHash. */
function publicPosition(pos: NormalizedPosition): FokosStoragePosition {
	return pos.hk.length === 0 && pos.sk.length === 0 ? { routingHash: pos.routingHash } : pos;
}

/** The first position of a routingHash. */
function positionAt(routingHash: RoutingHash): NormalizedPosition {
	return { routingHash, hk: NO_SORT_KEY, sk: NO_SORT_KEY };
}

/** The first position after every position of a routingHash, or null after the last routingHash. */
function nextPositionOf(routingHash: RoutingHash): NormalizedPosition | null {
	const next = nextRoutingHash(routingHash);
	return next === null ? null : positionAt(next);
}

/** The order of two positions in the storage order `(routingHash, hk, sk)`. */
function comparePositions(a: NormalizedPosition, b: NormalizedPosition): number {
	return compareRoutingHashes(a.routingHash, b.routingHash) || KeyCodec.compareComposite(a, b);
}

/** The order of two ends, where null is the end of the table. */
function compareEnds(a: NormalizedPosition | null, b: NormalizedPosition | null): number {
	if (a === null || b === null) {
		return a === b ? 0 : a === null ? 1 : -1;
	}
	return comparePositions(a, b);
}

function minEnd(a: NormalizedPosition | null, b: NormalizedPosition | null): NormalizedPosition | null {
	return compareEnds(a, b) <= 0 ? a : b;
}

function maxPosition(a: NormalizedPosition, b: NormalizedPosition): NormalizedPosition {
	return comparePositions(a, b) >= 0 ? a : b;
}

/** The base of a local visit, which the miss ladder never reads. */
const LOCAL_BASE: FrontierBase = { target: "local", start: null, end: null, speculative: false };

/** A span kind that the execution does not plan: a defect of the host. */
function invalidSpan(op: string, execution: string, kind: string): FokosInternalError {
	return new FokosInternalError(SHARDING_INTERNAL_CODES.sharding_operation_invalid, {
		message: "the execution of the operation does not plan this span kind",
		attributes: { operation: op, execution, span: kind },
	});
}

/** The slice that is the scope of a local call: the caller slice of a read-through, or null for the owned scope. */
function sliceOf(scope: ExecutionScope): FokosSlice | null {
	return scope.kind === "readThrough" ? scope.slice : null;
}

/** Never transient: the key reached a partition that can neither own nor route it. */
function misrouted(operation: string, reason: string): FokosInternalError {
	return new FokosInternalError(SHARDING_ROUTING_CODES.partition_misrouted, {
		message: "mis-routed key this partition can neither own nor route",
		attributes: { operation, reason },
	});
}

/**
 * The identity of a failure, as attributes of the error that reports it. `cause` holds the object
 * itself for a log line in this isolate, but it is a non-enumerable own property of `Error` and an
 * RPC hop drops it, so the code and the error id of the original travel here instead.
 */
function causeAttributes(reason: unknown): Record<string, unknown> {
	if (!FokosError.is(reason)) {
		return { causeMessage: String(reason) };
	}
	return { causeCode: reason.code, causeErrorId: reason.error_id, causeMessage: reason.message };
}

/**
 * Refuses a repartition whose target does not match its kind:
 *
 * - a hash split needs a hash partition or a key;
 * - a promotion needs a key (`hash_leaf`);
 * - a range split needs a range partition or an item.
 */
function checkAdminKind(kind: RepartitionKind, at: FokosAdminTarget): void {
	switch (kind) {
		case "hash_split":
			if (at.kind === "hash_leaf" || (at.kind === "partition" && isHashPartition(at.ref))) {
				return;
			}
			break;
		case "key_promotion":
			if (at.kind === "hash_leaf") {
				return;
			}
			break;
		case "range_split":
			if (at.kind === "item_owner" || (at.kind === "partition" && isRangePartition(at.ref))) {
				return;
			}
			break;
	}
	// A sender of another version can also send a kind that this version does not know.
	throw new FokosValidationError(SHARDING_VALIDATION_CODES.admin_repartition_invalid, {
		message: `the repartition kind ${String(kind)} does not take the target kind ${at.kind}`,
	});
}

/** The interval of the partition of `identity`, in the form of `FokosRepartitionStatus`. */
function intervalOf(identity: FokosPartitionIdentity): FokosRepartitionStatus["interval"] {
	if (identity.hash) {
		return { kind: "hash", rootIndex: identity.hash.rootIndex, path: [...identity.hash.path] };
	}
	invariant(identity.range, "fokos/runtime: a partition identity has a hash or a range interval");
	const { routingHash, start, end } = identity.range;
	return { kind: "range", routingHash, start, end };
}

function contextMismatch(attributes: Record<string, unknown>): FokosInternalError {
	return new FokosInternalError(SHARDING_INTERNAL_CODES.partition_context_mismatch, { message: "partition context mismatch", attributes });
}

/** The range a partition owns, rendered for a log line. KeyBytes never appear as bare Uint8Array. */
function rangeForLog(identity: FokosPartitionIdentity | undefined): Record<string, unknown> | undefined {
	const range = identity?.range;
	if (!range) {
		return undefined;
	}
	return {
		routingHash: range.routingHash.toHex(),
		start: KeyCodec.compositeForLog(range.start),
		end: KeyCodec.compositeForLog(range.end),
		depth: range.depth,
	};
}
