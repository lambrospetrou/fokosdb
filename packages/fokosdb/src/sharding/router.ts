import { PartitionIdHelper } from "./partition-id.js";
import { RoutingHashDigitCursor, routingHashOf, defaultRoutingHashSeedResolver, type RoutingHashSeedResolver } from "./hash-primitives.js";
import type { KeyBytes, RoutingHash } from "../protocol/sharding/keys.js";
import { validatePolicyVersion, validateRangeConfig, validateTopology } from "./route-context.js";
import type { FokosRangeConfig, FokosRouteContext, FokosTopology } from "../protocol/sharding/route-context.js";
import type { FokosPublicRoute, FokosPublicRouting } from "./runtime-types.js";
import type { FokosEnvelope, FokosRouteNode, FokosRouting } from "../protocol/sharding/envelope.js";
import { FOKOS_PROTOCOL_LEVEL } from "../protocol/sharding/level.js";

/**
 * The Worker-side router of one shard group. It hashes a hash key to a root partition and builds
 * the route context of that root; the partitions forward from there. It caches nothing but the
 * root contexts, so a Worker can build one per request.
 */
export class FokosRouter<TPolicy> {
	#roots: Map<number, FokosRouteContext<TPolicy>> = new Map();

	constructor(
		readonly topology: FokosTopology,
		readonly rangeConfig: FokosRangeConfig,
		readonly policy: TPolicy,
		readonly policyVersion: number = 0,
		/** The routingHash seed resolver. See `FokosShardingClientOptions.routingHashSeedResolver`. */
		readonly routingHashSeedResolver: RoutingHashSeedResolver = defaultRoutingHashSeedResolver,
	) {
		validateTopology(topology);
		validateRangeConfig(rangeConfig);
		validatePolicyVersion(policyVersion);
	}

	/** The root partition that owns `hashKey`. Keys arrive already encoded. */
	rootContext(hashKey: KeyBytes): FokosRouteContext<TPolicy> {
		return this.rootContextOf(routingHashOf(hashKey, this.topology.shardGroup, this.routingHashSeedResolver));
	}

	/** The root partition of a routingHash. */
	rootContextOf(routingHash: RoutingHash): FokosRouteContext<TPolicy> {
		return this.#root(new RoutingHashDigitCursor(routingHash, this.topology.rootTreesN).root);
	}

	/** Every root partition. A whole-tree traversal starts from these. */
	allRoots(): FokosRouteContext<TPolicy>[] {
		return Array.from({ length: this.topology.rootTreesN }, (_, i) => this.#root(i));
	}

	#root(idx: number): FokosRouteContext<TPolicy> {
		const cached = this.#roots.get(idx);
		if (cached) {
			return cached;
		}
		const { doName, opaque } = PartitionIdHelper.hashId(this.topology.shardGroup, idx);
		const ctx: FokosRouteContext<TPolicy> = {
			protocol: FOKOS_PROTOCOL_LEVEL,
			partitionId: opaque,
			doName,
			topology: this.topology,
			rangeConfig: this.rangeConfig,
			policy: this.policy,
			policyVersion: this.policyVersion,
		};
		this.#roots.set(idx, ctx);
		return ctx;
	}

	/**
	 * Opens an envelope at the Worker boundary. The internal hints stop here: they are
	 * partition-to-partition routing state, and a client has no use for them.
	 */
	unwrap<T>(envelope: FokosEnvelope<T>): { value: T; routing: FokosPublicRouting } {
		return { value: envelope.value, routing: publicRouting(envelope.routing) };
	}
}

/** The routing without the internal hints. */
export function publicRouting(routing: FokosRouting): FokosPublicRouting {
	return { servedBy: routing.servedBy.map(publicRoute), forwardCount: routing.forwardCount };
}

function publicRoute(node: FokosRouteNode): FokosPublicRoute {
	const { ref, actorId, hashDepth, rangeDepth, role } = node;
	return { ref, actorId, hashDepth, rangeDepth, role };
}
