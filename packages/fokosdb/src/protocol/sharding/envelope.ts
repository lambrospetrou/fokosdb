/** The envelope around the answer of each routed operation: the value, and the partitions that served it. */
import type { FokosPartitionRef, RangeAncestorInfo } from "./route-context.js";

/** What a partition did for the request. A partition that only forwarded is not in the list. */
export type FokosServedRole =
	/** Ran the local handler for its scope. */
	| "executed"
	/** Ran `merge` or `walk` over parts from other partitions. A router. */
	| "merged"
	/** Owns the scope but still imports it: its source ran the handler on its behalf. */
	| "read_through";

/**
 * One partition that served a scope of the request. Its identity is its scope: a hash `partitionId`
 * decodes to the root index and the child path, and a range `partitionId` to the hash key and the
 * interval it owns, so a router tests the keys of its own request against the node and needs no scope list.
 */
export type FokosRouteNode = {
	ref: FokosPartitionRef;
	actorId: string;
	/**
	 * The hash depth of this partition, or, for a range partition, of the hash partition that entered
	 * its tree. A range partition has no hash depth of its own, so the hash partition that forwards
	 * into its tree supplies the value, and a hash router above learns the depth of that partition.
	 */
	hashDepth: number;
	rangeDepth: number;
	role: FokosServedRole;
	/** Internal. The bounded ancestor boundaries of a range partition. A consumer must drop it. */
	_rangeAncestors?: RangeAncestorInfo[];
};

export type FokosRouting = {
	/** Every partition that served a scope of this request, once each, keyed by `ref.partitionId`. */
	servedBy: FokosRouteNode[];
	/** Total outbound partition RPCs in this response tree, forwards and read-throughs alike. */
	forwardCount: number;
	/** True when the byte cap dropped one or more nodes from `servedBy`. */
	servedByTruncated: boolean;
};

export type FokosEnvelope<T> = { value: T; routing: FokosRouting };
