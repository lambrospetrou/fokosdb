/**
 * The route context that every request to a partition carries, and the identity a partition stores.
 *
 * A Durable Object takes no parameters at creation, so every request carries what the partition
 * needs: its own identity, the immutable topology of its shard group, the range split parameters,
 * and the host policy. The sharding code reads the first three and treats the policy as an opaque
 * value that it stores, compares, and forwards.
 */
import type { FokosCompositeKey } from "./keys.js";

/**
 * The immutable topology of a shard group. `shardGroup`, `rootTreesN`, and `hashSplitN` must never
 * change after initialization, because they decide the partition of each stored hash key.
 *
 * Each hash key maps to a 64-bit routingHash. Read as a fraction in `[0, 1)`, its first digit
 * in base `rootTreesN` selects the root, and each next digit in base `hashSplitN` selects the child
 * at one level. Thus each hash partition owns one interval of routingHashes.
 *
 * Use a power of two for both `rootTreesN` and `hashSplitN`. Then each node interval is an exact
 * binary fraction of 2^64: all siblings have the same size, and the interval edges need no rounding.
 * Other values are correct, but sibling sizes can differ by one routingHash. Also, at the depth
 * limit some leaves can hold two routingHashes, and such a leaf cannot split.
 */
export type FokosTopology = {
	/**
	 * The name of the shard group, for example a table, a GSI, or a coordinator group. It names the
	 * Durable Objects of the group, and the routingHash seed resolver of the host gives the seed of its
	 * routingHash from it (`FokosRuntimeOptions.routingHashSeedResolver`). It must not be empty and must not contain `SHARD_GROUP_SEPARATOR`.
	 */
	shardGroup: string;
	/**
	 * The number of root partitions, from 1 to `FOKOS_HASH_PARTITIONS_MAX`. All roots exist from the
	 * start, so set it for the write load before the first split. A power of two is best (see above).
	 */
	rootTreesN: number;
	/**
	 * The number of children of each hash split, from 2 to 255. The depth limit is the largest
	 * depth `d` with `rootTreesN * hashSplitN^d <= 2^64`, and at most `MAX_HASH_DEPTH`
	 * (`maxHashDepth`). A power of two is best (see above).
	 */
	hashSplitN: number;
	/**
	 * The Durable Object jurisdiction of every partition of this shard group. It is part of the
	 * identity of the group: a jurisdiction that changes names a different set of objects.
	 */
	jurisdiction?: DurableObjectJurisdiction;
};

export type FokosRangeConfig = {
	/** The child count of the next range split. Range children are named by their boundaries, so it can change. */
	rangeSplitN: number;
	/** The bounded ancestor set a new range child receives: the shallowest `fromRoot` and the deepest `fromLeaf`. */
	rangeAncestors: { fromRoot: number; fromLeaf: number };
};

export type FokosRouteContext<TPolicy> = {
	/**
	 * The protocol level of the sender. A router that relays the request keeps the level of the
	 * original sender (`FOKOS_PROTOCOL_LEVEL`).
	 */
	protocol: number;
	/**
	 * Immutable identity of the target partition, the wire format of `PartitionIdHelper`: hex text for
	 * a hash partition, and `"01"` and two base64url parts for a range partition.
	 */
	partitionId: string;
	/** `<shardGroup>~h.<root>[.<child>...]` or `<shardGroup>~r.<routingHash hex>.<start>.<end>`. */
	doName: string;
	/** Immutable topology of the shard group. Persisted at creation. A later mismatch is an error. */
	topology: FokosTopology;
	/** Read when a range split is planned. Mutable, and `policyVersion` orders its changes. */
	rangeConfig: FokosRangeConfig;
	/** Host policy. Opaque to the sharding code. Mutable, and `policyVersion` orders its changes. */
	policy: TPolicy;
	/**
	 * The version of `rangeConfig` and `policy`, a non-negative integer. A partition stores the request
	 * values when this version is higher than the stored one, and ignores them when it is equal or lower.
	 * So two senders with the same version and different values do not replace the stored values on each
	 * request. A change of the values needs a higher version.
	 */
	policyVersion: number;
};

/** The immutable identity of one partition. A name alone is a value the caller chose. */
export type FokosPartitionRef = Pick<FokosRouteContext<unknown>, "partitionId" | "doName">;

/**
 * INTERNAL ONLY - never reaches a public response.
 * The boundaries of a range partition's ancestors, used to seed the routing cache that lets a later
 * request skip the router chain. A boundary is a composite key in its encoded form. An unbounded
 * edge has the empty hash key, which `KeyCodec` never makes for a real key.
 */
export type RangeAncestorInfo = {
	depth: number;
	startBoundary: FokosCompositeKey;
	endBoundary: FokosCompositeKey;
};
