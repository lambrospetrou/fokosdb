/**
 * The identity that a partition stores, and the checks of a route context. The wire shape of the route
 * context is in `protocol/sharding/route-context.ts`.
 */
import type { FokosCompositeKey, RoutingHash } from "../protocol/sharding/keys.js";
import type { FokosPartitionRef, FokosRangeConfig, FokosTopology, RangeAncestorInfo } from "../protocol/sharding/route-context.js";
import { FokosValidationError } from "../shared/errors.js";
import { SHARDING_VALIDATION_CODES } from "./errors.js";
import { SHARD_GROUP_SEPARATOR } from "./partition-id.js";

/**
 * The identity of a partition in memory. The partition stores it under `__fokos/identity` as a
 * `FokosStoredPartitionIdentity`, written once at bootstrap or by the `init` action.
 */
export type FokosPartitionIdentity = {
	schema: 1;
	ref: FokosPartitionRef;
	kind: "hash" | "range";
	/**
	 * Hash: the root index and the child path, decoded from `ref.partitionId`, and the routingHash
	 * interval `[start, end)` of the node. `depth` is `path.length`, and a null `end` has no upper bound.
	 */
	hash?: { rootIndex: number; path: number[]; depth: number; start: RoutingHash; end: RoutingHash | null };
	/**
	 * Range: the promoted routingHash of the range tree, and the composite interval
	 * `[start, end)` of this node inside it. A null edge is unbounded.
	 */
	range?: {
		routingHash: RoutingHash;
		start: FokosCompositeKey | null;
		end: FokosCompositeKey | null;
		depth: number;
		/** The bounded ancestor set from the `init` action. Immutable. */
		ancestors: RangeAncestorInfo[];
	};
	topology: FokosTopology;
	/**
	 * `routingHashSeedResolver(topology.shardGroup)` of the host when the identity was written. A partition whose
	 * stored seed differs from the seed that the code computes now refuses all work, because its
	 * stored rows and its routes use the stored seed.
	 */
	routingHashSeed: string;
};

/**
 * The identity as `__fokos/identity` stores it. It has no DO name: the DO name comes from
 * `topology.shardGroup` and `ref.partitionId`, so a reader makes it again.
 */
export type FokosStoredPartitionIdentity = Omit<FokosPartitionIdentity, "ref"> & { ref: Pick<FokosPartitionRef, "partitionId"> };

/** The mutable part of the last route context a partition received, under `__fokos/policy`. */
export type FokosStoredPolicy<TPolicy> = { rangeConfig: FokosRangeConfig; policy: TPolicy; policyVersion: number };

export function refOf(ctx: FokosPartitionRef): FokosPartitionRef {
	return { partitionId: ctx.partitionId, doName: ctx.doName };
}

export function invalidPartitionContextOption(option: string, value: unknown, message: string): FokosValidationError {
	return new FokosValidationError(SHARDING_VALIDATION_CODES.partition_context_options_invalid, { message, attributes: { option, value } });
}

/** Throws when an option is present and is not an integer of at least `min`. */
export function validateIntegerOption(option: string, value: number | undefined, min: number): void {
	if (value !== undefined && (!Number.isSafeInteger(value) || value < min)) {
		throw invalidPartitionContextOption(option, value, `${option} must be an integer of at least ${min}`);
	}
}

/**
 * The maximum number of root partitions of a shard group. The partition ID keeps the root index in
 * two bytes, so the value must stay below 65536.
 */
export const FOKOS_HASH_PARTITIONS_MAX = 65_000;

export function validateTopology(topology: FokosTopology): void {
	if (typeof topology.shardGroup !== "string" || topology.shardGroup.length === 0) {
		throw invalidPartitionContextOption("shardGroup", topology.shardGroup, "shardGroup must be a non-empty string");
	}
	if (topology.shardGroup.includes(SHARD_GROUP_SEPARATOR)) {
		throw invalidPartitionContextOption("shardGroup", topology.shardGroup, `shardGroup must not contain "${SHARD_GROUP_SEPARATOR}"`);
	}
	if (!Number.isInteger(topology.rootTreesN) || topology.rootTreesN < 1 || topology.rootTreesN > FOKOS_HASH_PARTITIONS_MAX) {
		throw invalidPartitionContextOption("rootTreesN", topology.rootTreesN, `rootTreesN must be between 1 and ${FOKOS_HASH_PARTITIONS_MAX}`);
	}
	if (!Number.isInteger(topology.hashSplitN) || topology.hashSplitN < 2 || topology.hashSplitN > 255) {
		throw invalidPartitionContextOption("hashSplitN", topology.hashSplitN, "hashSplitN must be between 2 and 255");
	}
}

export function validateRangeConfig(rangeConfig: FokosRangeConfig): void {
	if (!Number.isInteger(rangeConfig.rangeSplitN) || rangeConfig.rangeSplitN < 2 || rangeConfig.rangeSplitN > 255) {
		throw invalidPartitionContextOption("rangeSplitN", rangeConfig.rangeSplitN, "rangeSplitN must be between 2 and 255");
	}
	const { fromRoot, fromLeaf } = rangeConfig.rangeAncestors;
	if (!Number.isInteger(fromRoot) || fromRoot < 0 || fromRoot > 10) {
		throw invalidPartitionContextOption("rangeAncestors.fromRoot", fromRoot, "rangeAncestors.fromRoot must be between 0 and 10");
	}
	if (!Number.isInteger(fromLeaf) || fromLeaf < 0 || fromLeaf > 10) {
		throw invalidPartitionContextOption("rangeAncestors.fromLeaf", fromLeaf, "rangeAncestors.fromLeaf must be between 0 and 10");
	}
}

export function validatePolicyVersion(policyVersion: number): void {
	if (!Number.isSafeInteger(policyVersion) || policyVersion < 0) {
		throw invalidPartitionContextOption("policyVersion", policyVersion, "policyVersion must be a non-negative integer");
	}
}

/**
 * Exhaustive over the type: adding a field to `FokosTopology` without a compare here is a compile
 * error, so a new field cannot slip past the identity check.
 */
export function topologiesEqual(a: FokosTopology, b: FokosTopology): boolean {
	for (const key of TOPOLOGY_KEYS) {
		if (a[key] !== b[key]) {
			return false;
		}
	}
	return true;
}

// Made one time, so a compare allocates nothing.
const TOPOLOGY_KEYS = Object.keys({
	shardGroup: true,
	rootTreesN: true,
	hashSplitN: true,
	jurisdiction: true,
} satisfies Record<keyof FokosTopology, true>) as ReadonlyArray<keyof FokosTopology>;

/**
 * Structural equality over JSON-like values. A key whose value is `undefined` counts as absent, so
 * an object built with and one built without the optional field compare equal.
 */
export function structurallyEqual(a: unknown, b: unknown): boolean {
	if (a === b) {
		return true;
	}
	if (typeof a !== "object" || typeof b !== "object" || a === null || b === null) {
		return false;
	}
	const isArray = Array.isArray(a);
	if (isArray !== Array.isArray(b)) {
		return false;
	}
	// Loops without arrays or closures: every request runs this compare.
	if (isArray) {
		const other = b as unknown[];
		if (a.length !== other.length) {
			return false;
		}
		for (let i = 0; i < a.length; i++) {
			if (!structurallyEqual(a[i], other[i])) {
				return false;
			}
		}
		return true;
	}
	const ra = a as Record<string, unknown>;
	const rb = b as Record<string, unknown>;
	// Each defined key of `a` must be equal, and so defined, in `b`. Then the same count of defined
	// keys means the same keys.
	let defined = 0;
	for (const k in ra) {
		if (!Object.hasOwn(ra, k) || ra[k] === undefined) {
			continue;
		}
		defined++;
		if (!structurallyEqual(ra[k], rb[k])) {
			return false;
		}
	}
	for (const k in rb) {
		if (Object.hasOwn(rb, k) && rb[k] !== undefined) {
			defined--;
		}
	}
	return defined === 0;
}
