import { isDestroyAbortError } from "../shared/cf-utils.js";
import { FokosError, type FokosCodeDef } from "../shared/errors.js";
import invariant from "../shared/invariant.js";
import { routedError } from "./envelope.js";
import { systemPlatform, type FokosPlatform } from "../shared/platform.js";
import { tryWhile } from "durable-utils/retries";
import { SHARDING_ROUTING_CODES, SHARDING_UNAVAILABLE_CODES } from "./errors.js";
import { KeyCodec } from "./key-codec.js";
import type { FokosStoragePosition, KeyBytes, RoutingHash } from "../protocol/sharding/keys.js";
import {
	compareRoutingHashes,
	routingHashInterval,
	routingHashOf,
	RoutingHashDigitCursor,
	type RoutingHashSeedResolver,
} from "./hash-primitives.js";
import type { FokosShardingRpc, RouteKey } from "./repartition-types.js";
import type {
	FokosAdminAction,
	FokosAdminActionRequest,
	FokosAdminTarget,
	FokosImportState,
	FokosPromotionsCursor,
	FokosPromotionsPage,
	FokosShardingAction,
	FokosShardingActions,
	FokosStatusEntry,
	RepartitionKind,
} from "../protocol/sharding/control.js";
import {
	decodeTargetRef,
	isHashPartition,
	isRangePartition,
	PartitionIdHelper,
	resolveDescendantHashPartitionContext,
	resolveRangePartitionContext,
} from "./partition-id.js";
import { refOf, validateIntegerOption } from "./route-context.js";
import type { FokosPartitionRef, FokosRangeConfig, FokosRouteContext, FokosTopology } from "../protocol/sharding/route-context.js";
import { nextRoutingHash, storagePositionOf } from "./storage-position.js";
import { FokosRouter, publicRouting } from "./router.js";
import type { FokosOperationSpec, FokosPublicRouting, FokosSpan, FokosStorageInterval, NormalizedPosition } from "./runtime-types.js";
import type { FokosEnvelope } from "../protocol/sharding/envelope.js";
import { cachedHashTopology, cachedRangeTopology, cutTopologyHint, type FokosTopologyCacheOptions } from "./topology-cache.js";
import {
	findLeaf,
	isPromotedRoutingHash,
	rangeBoundaryAt,
	rangeCutKey,
	rangeIntervalLookup,
	rangePointLookup,
	type RangeTarget,
	type RangeTopologyView,
} from "./topology-codec.js";
import { FOKOS_PROTOCOL_LEVEL } from "../protocol/sharding/level.js";

export type FokosRetryPolicy = {
	/** Called after each failed attempt. `nextAttempt` is 2 for the first retry. */
	shouldRetry(this: void, err: unknown, nextAttempt: number): boolean;
	/** An integer of at least 1. Default 100. Must be less than `maxDelayMs`, as `tryWhile` requires. */
	baseDelayMs?: number;
	/** An integer of at least 1. Default 2_000. */
	maxDelayMs?: number;
};

export type FokosCallOptions = {
	/** Replaces the retry policy of the client for this call. */
	retry?: FokosRetryPolicy;
};

export type FokosShardingClientOptions<TPolicy> = {
	topology: FokosTopology;
	rangeConfig: FokosRangeConfig;
	policy: TPolicy;
	/** The version of `rangeConfig` and `policy`. See `FokosRouteContext.policyVersion`. Default: 0. */
	policyVersion?: number;
	/** The contract of `FokosRuntimeOptions.stub`. The stub must also have the `FokosShardingRpc` methods. */
	stub(this: void, ctx: FokosRouteContext<TPolicy>, doName: string): DurableObjectStub;
	/** Absent: the client sends each request once. */
	retry?: FokosRetryPolicy;
	/**
	 * The encoded topology of the shard group. With it, a request enters at the deepest known
	 * partition of its key. Absent: every request enters at a root.
	 */
	topologyCache?: FokosTopologyCacheOptions;
	/**
	 * The seed of the routingHashes of a shard group, as 16 lowercase hex characters. It must be the
	 * `routingHashSeedResolver` of the runtime of the shard group, or a request goes to a partition that does not
	 * own its key. Default: `defaultRoutingHashSeedResolver`.
	 */
	routingHashSeedResolver?: RoutingHashSeedResolver;
	/** The clock and the timers of the retry backoff. Default `systemPlatform`. */
	platform?: FokosPlatform;
};

/** The cost of one client call over every attempt. */
export type FokosCallCost = {
	/** The RPCs that the client sent: the first send and each retry. */
	clientRpcs: number;
	/** The sum of `forwardCount` over every attempt, the failed attempts included. */
	totalForwardCount: number;
};

export type FokosCallResult<T> = FokosCallCost & { value: T; routing: FokosPublicRouting };

/** One entry of a plan: a partition that a request goes to first, and the spans that go there. */
export type FokosPlannedEntry<TPolicy> = {
	ctx: FokosRouteContext<TPolicy>;
	/** The positions of the spans of this entry in the span list of `plan`, in input order. */
	footprintIndexes: number[];
};

/** One part of a `fanOut`: its entry, the request that it sent there, and how the call settled. */
export type FokosFanOutPart<TPolicy, Req, Res> = FokosPlannedEntry<TPolicy> & { request: Req } & (
		| { status: "fulfilled"; value: FokosCallResult<Res> }
		| { status: "rejected"; reason: unknown }
	);

export type FokosWalkNode<TPolicy> = {
	ctx: FokosRouteContext<TPolicy>;
	kind: "hash" | "range";
	role: "owner" | "router";
	/** How the walk reached this partition. Null for a root. */
	parent: { ref: FokosPartitionRef; via: RepartitionKind } | null;
	importState: FokosImportState | null;
};

type OperationStub = Record<string, (ctx: unknown, req: unknown) => Promise<FokosEnvelope<unknown>>>;

/**
 * Removes the fields of `FokosCallCost` that a failed call put on `e`. A caller that stores an error, or
 * passes it on as its own, calls it first: `FokosError.wrap` copies the own properties of a foreign
 * error into `attributes`.
 */
export function dropCallCost(e: unknown): void {
	if (typeof e === "object" && e !== null) {
		delete (e as Partial<FokosCallCost>).clientRpcs;
		delete (e as Partial<FokosCallCost>).totalForwardCount;
	}
}

/** A status entry with its target. */
type LinkedEntry = FokosStatusEntry & { target: NonNullable<FokosStatusEntry["target"]> };

/** The range lookup of one request: a point lookup of a sort key, or a lookup of a whole interval. */
type RangeLookup = (view: RangeTopologyView, cut: ReadonlySet<number>) => RangeTarget | null;

export type FokosResolveOptions = {
	/** False: give only a partition that exists. Default: true. */
	speculative?: boolean;
};

/** The entry to send to after a miss at an entry that came from the topology, or null when the error is not that miss. */
type MissFallback<TPolicy> = (e: unknown) => FokosRouteContext<TPolicy> | null;

/**
 * The most topology fallbacks of one call. Each fallback goes to a shallower partition of the same
 * topology version, so a real tree needs fewer. A refresh between two fallbacks can give a deeper
 * entry again, and the bound stops that loop.
 */
const MAX_TOPOLOGY_FALLBACKS = 16;

/** True when the partition `doName` answered that it has no identity. Nothing ran on it. */
function notInitializedAt(e: unknown, code: FokosCodeDef, doName: string): boolean {
	return FokosError.isCode(e, code) && e.attributes.doName === doName;
}

/** True when a target in `awaiting_data` refused the request before any handler ran. */
function awaitingData(e: unknown): boolean {
	return FokosError.isCode(e, SHARDING_UNAVAILABLE_CODES.partition_migrating) && e.attributes.importState === "awaiting_data";
}

/** The empty key: the minimum `hk` or `sk` of a position. */
const NO_KEY = KeyCodec.encodeOptional(undefined);

/** A range lookup that finds nothing. With it, `#resolveKey` resolves in the hash tree only. */
const NO_RANGE_LOOKUP: RangeLookup = () => null;

/**
 * The caller side of one shard group. It resolves the entry partition of a request, gets the stub,
 * sends the operation, retries by the policy of the caller, and removes the internal route hints.
 *
 * Without a topology cache every entry is a root, and the partitions forward from there. With one, a
 * request enters at the deepest known partition of its key, and a miss there sends it again to the
 * nearest known ancestor. A topology hint changes the latency only, never the result.
 *
 * The client never retries by itself: a refusal does not prove that nothing applied, and only the
 * caller knows if its operation is idempotent. A client is cheap to make, so a caller can make one
 * for each request.
 */
export class FokosShardingClient<TPolicy, Ops extends FokosOperationSpec> {
	#router: FokosRouter<TPolicy>;
	#stub: FokosShardingClientOptions<TPolicy>["stub"];
	#retry: FokosRetryPolicy | undefined;
	readonly #platform: FokosPlatform;
	#firstRoot: FokosRouteContext<TPolicy> | undefined;
	#topologyCache: FokosTopologyCacheOptions | undefined;
	/** The fallback of each entry that came from the topology, by the context object that `resolve` returned. */
	#fallbacks = new WeakMap<FokosRouteContext<TPolicy>, { root: FokosRouteContext<TPolicy>; next: MissFallback<TPolicy> }>();

	constructor(opts: FokosShardingClientOptions<TPolicy>) {
		this.#router = new FokosRouter(opts.topology, opts.rangeConfig, opts.policy, opts.policyVersion, opts.routingHashSeedResolver);
		this.#stub = opts.stub;
		this.#retry = opts.retry;
		this.#platform = opts.platform ?? systemPlatform;
		this.#topologyCache = opts.topologyCache;
	}

	// ─── resolve: no I/O, local only ──────────────────────────────────────────────────

	/**
	 * The deepest known partition that holds the whole span: the first partition that a request of this
	 * span goes to. It reads the topology cache, and does no I/O.
	 *
	 * `speculative` false gives only a partition that exists: it does not send a key with a Bloom hit
	 * and no cached range entry to the range root of the key. Use it for an address that another
	 * client instance sends to later, because only this instance can fall back after a miss.
	 *
	 * A position with no `hk` or `sk` gets the empty key, which is the minimum, so in a range tree it
	 * resolves to the partition that holds the minimum. A hash key resolves as the start of the hash key,
	 * as the runtime routes it. An interval must stay inside the routingHash of its start.
	 */
	entryOf(span: FokosSpan, opts?: FokosResolveOptions): FokosRouteContext<TPolicy> {
		const speculative = opts?.speculative ?? true;
		if (span.kind === "interval") {
			return this.#entryOfInterval(span.interval, speculative);
		}
		let key: RouteKey | FokosStoragePosition;
		if (span.kind === "item") {
			key = span.key;
		} else if (span.kind === "position") {
			key = span.position;
		} else {
			invariant(span.kind === "hash_key", "fokos/client.entryOf: an unknown span kind");
			key = { hashKey: span.hashKey, sortKey: NO_KEY };
		}
		const pos = storagePositionOf(key, this.#router.topology.shardGroup, this.#router.routingHashSeedResolver);
		return this.#resolveKey(pos.routingHash, (view, cut) => rangePointLookup(view, pos, cut), true, speculative);
	}

	#entryOfInterval(interval: FokosStorageInterval, speculative: boolean): FokosRouteContext<TPolicy> {
		const { shardGroup } = this.#router.topology;
		const start = storagePositionOf(interval.start, shardGroup, this.#router.routingHashSeedResolver);
		const end = interval.end === null ? null : storagePositionOf(interval.end, shardGroup, this.#router.routingHashSeedResolver);
		if (end !== null && compareRoutingHashes(end.routingHash, start.routingHash) === 0) {
			const composite = { start, end: { hk: end.hk, sk: end.sk } };
			return this.#resolveKey(start.routingHash, (view, cut) => rangeIntervalLookup(view, composite, cut), true, speculative);
		}
		if (endsBy(end, nextRoutingHash(start.routingHash))) {
			// The end of the routingHash of the start.
			return this.#resolveKey(start.routingHash, (view, cut) => rangeIntervalLookup(view, { start, end: null }, cut), true, speculative);
		}
		return this.#entryAcross(start.routingHash, end);
	}

	/**
	 * The deepest known hash partition that holds an interval across routingHashes: the deepest ancestor
	 * of the cached leaf of the start whose hash interval holds the end. An interval across roots has no
	 * such partition, so a caller cuts it at the roots.
	 */
	#entryAcross(start: RoutingHash, end: NormalizedPosition | null): FokosRouteContext<TPolicy> {
		const root = this.#router.rootContextOf(start);
		const opts = this.#topologyCache;
		const { rootTreesN, hashSplitN } = this.#router.topology;
		const hash = opts && cachedHashTopology(opts, this.#router.topology);
		if (!hash) {
			return root;
		}
		const leaf = findLeaf(hash.view, rootTreesN, hashSplitN, start, hash.cut);
		for (let depth = leaf.path.length; depth > 0; depth--) {
			const path = leaf.path.slice(0, depth);
			if (endsBy(end, routingHashInterval(rootTreesN, hashSplitN, leaf.root, path).end)) {
				const ctx = resolveDescendantHashPartitionContext(root, path);
				// The topology records only partitions that a completed split made, so a miss means a stale
				// cache: the request goes to the root.
				this.#fallbacks.set(ctx, {
					root,
					next: (e) => (notInitializedAt(e, SHARDING_ROUTING_CODES.hash_partition_not_initialized, ctx.doName) ? root : null),
				});
				return ctx;
			}
		}
		return root;
	}

	/** The routingHash of a hash key in the shard group of this client: the first part of its position. */
	routingHashOf(hashKey: KeyBytes): RoutingHash {
		return routingHashOf(hashKey, this.#router.topology.shardGroup, this.#router.routingHashSeedResolver);
	}

	/**
	 * The end of the deepest known hash partition of `routingHash`: of its leaf in the topology cache, or
	 * of its root without one. Null after the last routingHash. No partition holds an interval across
	 * roots, so a caller that walks an interval across routingHashes cuts it there, and each call enters
	 * at the partition that serves it. A stale cache only moves the cut: a leaf that split since is a
	 * router that walks its children, and a leaf that does not exist sends the call to the root.
	 */
	knownHashPartitionEnd(routingHash: RoutingHash): FokosStoragePosition | null {
		const topology = this.#router.topology;
		const { rootTreesN, hashSplitN } = topology;
		const opts = this.#topologyCache;
		const hash = opts && cachedHashTopology(opts, topology);
		const leaf = hash
			? findLeaf(hash.view, rootTreesN, hashSplitN, routingHash, hash.cut)
			: { root: new RoutingHashDigitCursor(routingHash, rootTreesN).root, path: [] };
		const { end } = routingHashInterval(rootTreesN, hashSplitN, leaf.root, leaf.path);
		return end === null ? null : { routingHash: end };
	}

	/** The shard group of this client. */
	get shardGroup(): string {
		return this.#router.topology.shardGroup;
	}

	/**
	 * A key with a hit in the promoted set enters its range tree: at the deepest known range
	 * partition, or at the range root when the range entry has no segment. Only an exact hit from the
	 * `promoted` list uses the range root when the entry is in the cache with no segment; for a Bloom
	 * hit, such an entry shows a false positive. Every other key enters at the deepest known hash
	 * partition. `bloom` false skips the range tree, after the range root answered that it does not
	 * exist or has no data yet. `speculative` false skips the range root of a key with a Bloom hit and
	 * no range entry, because the hit can be a false positive. Every other entry names a partition
	 * that exists, because the keeper records only completed repartitions. The hash leaf of a promoted
	 * key forwards to its range tree.
	 */
	#resolveKey(routingHash: RoutingHash, rangeLookup: RangeLookup, bloom: boolean, speculative: boolean): FokosRouteContext<TPolicy> {
		const root = this.#router.rootContextOf(routingHash);
		const opts = this.#topologyCache;
		if (!opts) {
			return root;
		}
		const topology = this.#router.topology;
		const hash = cachedHashTopology(opts, topology);
		if (!hash) {
			return root;
		}
		// A promotion moves the whole routingHash of a key, so the promoted set and the range
		// entries are by routingHash.
		const hit = bloom ? isPromotedRoutingHash(hash.view, routingHash) : false;
		if (hit) {
			const cached = cachedRangeTopology(opts, topology.shardGroup, routingHash);
			// A range entry with no segment comes from a Bloom false positive, or from a promoted
			// routingHash whose range body the keeper did not build yet. Both cases have no range
			// boundaries to use, so the code below uses the entry only when it has a segment.
			const range = cached && cached.view.depths.length > 0 ? cached : undefined;
			// The hit is "exact" when it came from the `promoted` list, and "maybe" when it came
			// from the Bloom filter, which can give a false positive.
			//
			// Four cases decide if the key goes to its range tree:
			// 1. The range entry has a segment. The key goes to the deepest known range partition.
			// 2. The range entry has no segment, and the hit is "maybe". The entry shows that the hit
			//    was a false positive, so the key goes to its hash partition.
			// 3. The range entry is not in the cache or has no segment, and the hit is "exact". The
			//    keeper records only completed promotions, so the range root exists. The key goes to
			//    the range root, also when `speculative` is false.
			// 4. The range entry is not in the cache, and the hit is "maybe". The range root possibly
			//    does not exist. The key goes to the range root only when `speculative` is true.
			if (range || hit === "exact" || (!cached && speculative)) {
				const target = range ? rangeLookup(range.view, range.cut) : { start: 0, end: 1, rank: 0 };
				if (target) {
					const start = range ? rangeBoundaryAt(range.view, target.start) : null;
					const end = range ? rangeBoundaryAt(range.view, target.end) : null;
					const ctx = resolveRangePartitionContext(root, routingHash, start, end);
					this.#fallbacks.set(ctx, {
						root,
						next: (e) => {
							const missing = notInitializedAt(e, SHARDING_ROUTING_CODES.range_partition_not_initialized, ctx.doName);
							if (target.rank === 0 && (missing || awaitingData(e))) {
								return this.#resolveKey(routingHash, rangeLookup, false, speculative);
							}
							if (!missing || !range) {
								return null;
							}
							cutTopologyHint(range, rangeCutKey(range.view, target));
							return this.#resolveKey(routingHash, rangeLookup, bloom, speculative);
						},
					});
					return ctx;
				}
			}
		}
		const leaf = findLeaf(hash.view, topology.rootTreesN, topology.hashSplitN, routingHash, hash.cut);
		if (leaf.path.length === 0) {
			return root;
		}
		const ctx = resolveDescendantHashPartitionContext(root, leaf.path);
		this.#fallbacks.set(ctx, {
			root,
			next: (e) => {
				if (!notInitializedAt(e, SHARDING_ROUTING_CODES.hash_partition_not_initialized, ctx.doName)) {
					return null;
				}
				cutTopologyHint(hash, leaf.pos);
				return this.#resolveKey(routingHash, rangeLookup, bloom, speculative);
			},
		});
		return ctx;
	}

	/**
	 * Groups the spans by the entry that `entryOf` gives, in the order of the first span of each entry.
	 * The spans of one entry keep their input order. An entry can hold spans of different owners, so the
	 * operation must fan out below the entry.
	 */
	plan(spans: readonly FokosSpan[], opts?: FokosResolveOptions): FokosPlannedEntry<TPolicy>[] {
		const entries = new Map<string, FokosPlannedEntry<TPolicy>>();
		spans.forEach((span, index) => {
			const ctx = this.entryOf(span, opts);
			const entry = entries.get(ctx.doName);
			if (entry) {
				entry.footprintIndexes.push(index);
			} else {
				entries.set(ctx.doName, { ctx, footprintIndexes: [index] });
			}
		});
		return [...entries.values()];
	}

	// ─── call, send, fan out, retry, unwrap ───────────────────────────────────

	/** Sends a request whose footprint is the one `span` to the entry of the span. */
	async call<K extends keyof Ops & string>(
		op: K,
		span: FokosSpan,
		req: Ops[K]["req"],
		opts?: FokosCallOptions,
	): Promise<FokosCallResult<Ops[K]["res"]>> {
		return await this.send(op, this.entryOf(span), req, opts);
	}

	/**
	 * Sends one request to each entry of `plan(spans)`, in parallel, and gives back each part when every
	 * call settled. `requestOf` builds the request of one entry from the positions of its spans in
	 * `spans`, for example `(at) => ({ items: at.map((i) => items[i]) })`. A failed call is a part with
	 * `status: "rejected"`: the caller decides what a failed part means for its items.
	 */
	async fanOut<K extends keyof Ops & string>(
		op: K,
		spans: readonly FokosSpan[],
		requestOf: (footprintIndexes: readonly number[]) => Ops[K]["req"],
		opts?: FokosCallOptions & FokosResolveOptions,
	): Promise<Array<FokosFanOutPart<TPolicy, Ops[K]["req"], Ops[K]["res"]>>> {
		return await Promise.all(
			this.plan(spans, opts).map(async (entry) => {
				const request = requestOf(entry.footprintIndexes);
				try {
					return { ...entry, request, status: "fulfilled" as const, value: await this.send(op, entry.ctx, request, opts) };
				} catch (reason) {
					return { ...entry, request, status: "rejected" as const, reason };
				}
			}),
		);
	}

	/**
	 * Sends to an entry that the caller selected. An entry that `entryOf` or `plan` gave falls back to a
	 * shallower partition after a miss of its topology hint.
	 *
	 * On an error, the client replaces the `routing` of the error with the public form, adds the
	 * fields of `FokosCallCost` to the error object, and throws the same error.
	 */
	async send<K extends keyof Ops & string>(
		op: K,
		entry: FokosRouteContext<TPolicy>,
		req: Ops[K]["req"],
		opts?: FokosCallOptions,
	): Promise<FokosCallResult<Ops[K]["res"]>> {
		const cost: FokosCallCost = { clientRpcs: 0, totalForwardCount: 0 };
		try {
			const result = await this.#attempts(entry, opts?.retry ?? this.#retry, async (target) => {
				cost.clientRpcs += 1;
				const stub = this.#stub(target, target.doName) as unknown as OperationStub;
				try {
					const envelope = (await stub[op](target, req)) as FokosEnvelope<Ops[K]["res"]>;
					cost.totalForwardCount += envelope.routing.forwardCount;
					return envelope;
				} catch (e) {
					cost.totalForwardCount += routedError(e)?.routing.forwardCount ?? 0;
					throw e;
				}
			});
			return { ...this.#router.unwrap(result), ...cost };
		} catch (e) {
			if (typeof e === "object" && e !== null) {
				Object.assign(e, cost);
			}
			throw e;
		}
	}

	/**
	 * Sends an admin action to the entry partition of its target, with the fallback of `send`:
	 *
	 * - `hash_leaf`: the deepest hash partition of the key that the topology cache knows. The client
	 *   ignores the promotions in the cache here. The runtime forwards the request down to the hash leaf.
	 * - `item_owner`: the deepest partition of the item that the topology cache knows. The runtime
	 *   forwards the request down to the owner of the item.
	 * - `partition`: for a hash target, the deepest known hash partition that holds the first key of the
	 *   target. For a range target, the deepest known partition that holds the whole target. When that
	 *   partition shows that the target exists, the entry is the target. Else the runtime
	 *   forwards the request down, and it answers that the target does not exist when no partition below
	 *   holds the target.
	 *
	 * Each entry comes from the cache with `speculative: false`, so it exists, except in the cache lifetime
	 * after `destroy`. Thus no request starts a Durable Object that does not exist. When the entry is a
	 * root, the request has the root context, so a root with no identity can store it.
	 *
	 * Only `opts.retry` retries. The retry policy of the client is for data operations, and a retry is
	 * safe only for an action that gives the same result a second time. For example, a retry of a
	 * `requestRepartition` to a key target can split a child of the first split.
	 */
	async sendAdmin<A extends FokosAdminAction>(
		action: A,
		req: Omit<FokosAdminActionRequest<A>, "protocol" | "target" | "rootContext">,
		opts?: FokosCallOptions,
	): Promise<FokosShardingActions[A]["res"]> {
		return await this.#attempts(this.#adminEntry(req.at), opts?.retry, async (target) => {
			const root = isHashPartition(target) && PartitionIdHelper.depth(target.partitionId) === 0;
			const request = { ...req, protocol: FOKOS_PROTOCOL_LEVEL, target: refOf(target), ...(root ? { rootContext: target } : {}) };
			return (await this.#rpc(target).fokosRpc(action, request as FokosAdminActionRequest<A>)) as FokosShardingActions[A]["res"];
		});
	}

	#adminEntry(at: FokosAdminTarget): FokosRouteContext<TPolicy> {
		switch (at.kind) {
			case "hash_leaf":
				return this.#resolveKey(this.routingHashOf(at.hashKey), NO_RANGE_LOOKUP, false, false);
			case "item_owner":
				return this.entryOf({ kind: "item", key: { hashKey: at.hashKey, sortKey: at.sortKey } }, { speculative: false });
			case "partition": {
				const target = decodeTargetRef(at.ref, this.#router.topology);
				const entry =
					target.kind === "hash"
						? this.#resolveKey(target.first, NO_RANGE_LOOKUP, false, false)
						: this.#resolveKey(
								target.routingHash,
								(view, cut) => rangeIntervalLookup(view, { start: target.first, end: target.end }, cut),
								true,
								false,
							);
				// The hash entry holds the first key of the target, so at the depth of the target or deeper it is
				// the target or below it. The range entry holds the whole target. Each ancestor of a hash
				// partition exists, but the boundaries of a range split come from the data, so only the range
				// target itself shows that it exists.
				const shows = target.kind === "hash" ? PartitionIdHelper.depth(entry.partitionId) >= target.depth : entry.doName === at.ref.doName;
				return shows ? this.#targetContext(at.ref) : entry;
			}
		}
	}

	/**
	 * Runs `call` at `entry`. After a miss of a topology hint, it runs `call` again at the shallower
	 * partition that the fallback of the entry gives. When `policy` retries the error, it runs all of this
	 * again. The error that it throws has the public form of its routing.
	 */
	async #attempts<T>(
		entry: FokosRouteContext<TPolicy>,
		policy: FokosRetryPolicy | undefined,
		call: (target: FokosRouteContext<TPolicy>) => Promise<T>,
	): Promise<T> {
		// A miss at an entry from the topology moves the entry to a shallower partition. A retry of the
		// policy starts at the entry that the last miss gave.
		let target = entry;
		let fallbacks = 0;
		validateIntegerOption("retry.baseDelayMs", policy?.baseDelayMs, 1);
		validateIntegerOption("retry.maxDelayMs", policy?.maxDelayMs, 1);
		const attempt = async (): Promise<T> => {
			for (;;) {
				try {
					return await call(target);
				} catch (e) {
					// The partition that raised the miss ran no handler. A walk that writes can have served other
					// visits before it, and each of them is safe to repeat. A fallback that names the same
					// partition again (the cut set is full) or that goes past the bound ends the fallback.
					const fallback = this.#fallbacks.get(target);
					const next = fallback?.next(e);
					if (!fallback || !next) {
						throw e;
					}
					target = fallbacks >= MAX_TOPOLOGY_FALLBACKS || next.doName === target.doName ? fallback.root : next;
					fallbacks += 1;
				}
			}
		};
		try {
			return policy
				? await tryWhile(attempt, policy.shouldRetry, {
						baseDelayMs: policy.baseDelayMs ?? 100,
						maxDelayMs: policy.maxDelayMs ?? 2_000,
						platform: this.#platform,
					})
				: await attempt();
		} catch (e) {
			const routed = routedError(e);
			if (routed) {
				Object.assign(routed, { routing: publicRouting(routed.routing) });
			}
			throw e;
		}
	}

	// ─── traversal ────────────────────────────────────────────────────────────

	/**
	 * Reads the partition tree and changes nothing. It yields a parent before its children, and the
	 * caller can stop early. The result is a best-effort snapshot: a split during the walk can add a
	 * target that the walk does not see.
	 *
	 * The walk sends the `status` action without a root context, so it never creates an identity, and it
	 * skips a partition that has none. The status action still starts a cold Durable Object.
	 *
	 * `scope: "owners"` yields only the partitions that own a slice now: no router, and no target
	 * whose repartition has not cut over. A walk is never a source of row totals, because the stored
	 * rows do not match ownership while a repartition runs.
	 */
	async *walk(opts: { scope?: "all" | "owners" } = {}): AsyncGenerator<FokosWalkNode<TPolicy>> {
		const seen = new Set<string>();
		for (const root of this.#router.allRoots()) {
			yield* this.#walkFrom(root, null, true, opts.scope === "owners", seen);
		}
	}

	async *#walkFrom(
		ctx: FokosRouteContext<TPolicy>,
		parent: FokosWalkNode<TPolicy>["parent"],
		cutOver: boolean,
		ownersOnly: boolean,
		seen: Set<string>,
	): AsyncGenerator<FokosWalkNode<TPolicy>> {
		// One range root can be the promotion target of more than one hash partition.
		if (seen.has(ctx.doName)) {
			return;
		}
		seen.add(ctx.doName);
		const stub = this.#rpc(ctx);
		const status = await stub.fokosRpc("status", { protocol: FOKOS_PROTOCOL_LEVEL });
		if (!status.initialized) {
			return;
		}
		const role = status.role;
		invariant(role, "fokos/client.walk: a partition with an identity has a role");
		if (!ownersOnly || (role === "owner" && cutOver)) {
			yield { ctx, kind: isRangePartition(ctx) ? "range" : "hash", role, parent, importState: status.importState };
		}
		for await (const { repartition, target } of this.#targets(stub, status.split)) {
			const via = { ref: refOf(ctx), via: repartition.kind };
			const targetCutOver = repartition.state !== "queued" && repartition.state !== "planned";
			yield* this.#walkFrom(this.#targetContext(target.ref), via, targetCutOver, ownersOnly, seen);
		}
	}

	/**
	 * Fences and deletes every partition: routers, owners, and targets before their cutover. For every
	 * root, and then post-order for every target: fence the partition with the `prepareDestroy` action
	 * (with the root context on a root only), read the `status` and every `promotions` page after the
	 * fence is set, visit each target, then send the `destroy` action.
	 *
	 * The fence comes first, so nothing adds a target after the traversal reads the last page. A
	 * destroy that stops halfway can run again, because each parent that remains still knows its
	 * children.
	 *
	 * `beforeDestroy` runs after the targets of a partition are gone and before its `destroy` action,
	 * with the routingHashes of its promotions. When it throws, the traversal stops, and the
	 * partition keeps its promotions for the next destroy.
	 */
	async destroy(
		opts: {
			onDestroyed?(ref: FokosPartitionRef): void;
			beforeDestroy?(ref: FokosPartitionRef, promoted: RoutingHash[]): Promise<void>;
		} = {},
	): Promise<void> {
		const visited = new Set<string>();

		const destroyPartition = async (ctx: FokosRouteContext<TPolicy>, rootContext?: FokosRouteContext<TPolicy>): Promise<void> => {
			// One range root can be the promotion target of more than one hash partition.
			if (visited.has(ctx.doName)) {
				return;
			}
			visited.add(ctx.doName);
			const stub = this.#rpc(ctx);
			await stub.fokosRpc("prepareDestroy", { protocol: FOKOS_PROTOCOL_LEVEL, rootContext });
			const status = await stub.fokosRpc("status", { protocol: FOKOS_PROTOCOL_LEVEL, rootContext });
			const promoted: RoutingHash[] = [];
			for await (const { repartition, target } of this.#targets(stub, status.split)) {
				await destroyPartition(this.#targetContext(target.ref));
				if (repartition.routingHash !== null) {
					promoted.push(repartition.routingHash);
				}
			}
			await opts.beforeDestroy?.(refOf(ctx), promoted);
			try {
				await stub.fokosRpc("destroy", { protocol: FOKOS_PROTOCOL_LEVEL });
			} catch (e) {
				if (!isDestroyAbortError(e)) {
					throw e;
				}
			}
			opts.onDestroyed?.(refOf(ctx));
		};

		for (const root of this.#router.allRoots()) {
			await destroyPartition(root, root);
		}
	}

	/**
	 * The entries with a target: the split targets first, then each promotion target. The promotions
	 * pages are read one at a time, so a caller that stops early reads no more pages.
	 */
	async *#targets(stub: FokosShardingRpc, split: FokosStatusEntry[]): AsyncGenerator<LinkedEntry> {
		const withTarget = (e: FokosStatusEntry): e is LinkedEntry => e.target !== null;
		yield* split.filter(withTarget);
		let cursor: FokosPromotionsCursor | null = null;
		do {
			const page: FokosPromotionsPage = await stub.fokosRpc("promotions", { protocol: FOKOS_PROTOCOL_LEVEL, cursor });
			yield* page.entries.filter(withTarget);
			cursor = page.nextCursor;
		} while (cursor !== null);
	}

	#rpc(ctx: FokosRouteContext<TPolicy>): FokosShardingRpc {
		return this.#stub(ctx, ctx.doName) as unknown as FokosShardingRpc;
	}

	/** The context of a partition below a root. The shard group config is the same for every partition. */
	#targetContext(ref: FokosPartitionRef): FokosRouteContext<TPolicy> {
		this.#firstRoot ??= this.#router.allRoots()[0];
		return { ...this.#firstRoot, ...refOf(ref) };
	}
}

/**
 * Sends one control-plane action to a Durable Object stub of a host, with the request and result
 * types of the action. Workers RPC stub types drop the type parameter of `fokosRpc`, so a call on the
 * stub itself returns the union of all the results.
 */
export async function callFokosRpc<A extends FokosShardingAction>(
	stub: { fokosRpc: (...args: never) => unknown },
	action: A,
	req: FokosShardingActions[A]["req"],
): Promise<FokosShardingActions[A]["res"]> {
	return await (stub as FokosShardingRpc).fokosRpc(action, req);
}

/** True if an interval that ends at `end` ends at or before the start of routingHash `bound` (null: after the last). */
function endsBy(end: NormalizedPosition | null, bound: RoutingHash | null): boolean {
	if (bound === null || end === null) {
		return bound === null;
	}
	const c = compareRoutingHashes(end.routingHash, bound);
	return c < 0 || (c === 0 && end.hk.length === 0 && end.sk.length === 0);
}
