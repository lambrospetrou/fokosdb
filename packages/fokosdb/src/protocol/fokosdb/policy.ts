/** The policy of a FokosDB table, which travels in the route context of each request. */
import type { FokosRangeConfig, FokosRouteContext, FokosTopology } from "../sharding/route-context.js";

/**
 * The key size limits of a table, measured on the encoded key bytes. Only the client checks them, so
 * every client of a table must use the same values.
 */
export type FokosDBLimits = Readonly<{
	/** The largest hash key. Never decrease it after items with larger hash keys exist. */
	maxHashKeyBytes: number;
	/** The largest sort key. Never decrease it after items with larger sort keys exist. */
	maxSortKeyBytes: number;
}>;

/** The limits that a table overrides. Only the overrides travel in the policy of the table. */
export type FokosDBLimitOverrides = Partial<FokosDBLimits>;

export type SplitConditions = {
	/** The size in megabytes that makes the partition split. `0` or absent is no limit. */
	maxSizeMb?: number;
};

/** The families of sort keys that a range split tries to keep on one partition. Each kind has its own fields. */
export type RangeBoundaryRestriction = {
	kind: "delimiter";
	/** The bytes that separate the parts of a sort key. A string is its UTF-8 bytes. */
	delimiter: string | Uint8Array;
	/** The family of a sort key is the part before delimiter number `depth`, counted from 1. */
	depth: number;
};

export type RangeSplitConditions =
	| (SplitConditions & { boundaryRestriction?: undefined })
	| {
			/** The size in megabytes that makes the partition split. `0` is no limit. */
			maxSizeMb: number;
			/**
			 * Keeps related sort keys together, for example an order and its lines. A range split puts a boundary
			 * between two families when it can keep the children balanced, and cuts a family when it cannot. So
			 * do not use it for correctness. It does not apply to a GSI.
			 */
			boundaryRestriction: RangeBoundaryRestriction;
	  };

/** One table configuration: what `FokosRouter` is built from. */
export type FokosDBTableConfig = {
	topology: FokosTopology;
	rangeConfig: FokosRangeConfig;
	policy: FokosDBPolicy;
	policyVersion: number;
};

/**
 * What FokosDB needs on every partition and coordinator, beside the topology. Only a request with a
 * higher `policyVersion` replaces it. The exception is `nsFp`, `nsTxFp` and `nsMatFp`: a change to those
 * selects another Durable Object namespace, which an object inside the old namespace cannot detect,
 * so a shard group must keep them for life.
 */
export type FokosDBPolicy = {
	/** The fingerprint of the `FokosDBPartitionDO` namespace. */
	nsFp: string;
	/** The fingerprint of the `FokosDBTransactionCoordinatorDO` namespace. */
	nsTxFp: string;
	/** The fingerprint of the `FokosDBMaterializationDO` namespace. Present when the table has one. Never change it. */
	nsMatFp?: string;
	/**
	 * The location hint for the Durable Objects of this table. It is best-effort placement advice for
	 * the first time each object spawns. It is not part of the identity of an object.
	 */
	locationHint?: DurableObjectLocationHint;
	hashSplitConditions: SplitConditions;
	rangeSplitConditions: RangeSplitConditions;
	/**
	 * The key size limits that the table overrides. Absent when the table uses the defaults, so a table
	 * with no overrides sends no extra bytes. Only the client reads it, through `resolveLimits`.
	 */
	limits?: FokosDBLimitOverrides;
	/**
	 * True when each partition records its item changes for export. Absent when false, so a table
	 * without capture sends no extra bytes.
	 */
	captureChanges?: true;
	/** The fingerprint of the `FokosDBAutoAdminDO` namespace. Absent: no partition or coordinator reports its repartitions. */
	nsAdminFp?: string;
	/** The export name of the `FokosDBTopologyCache` entrypoint. Absent: no caller reads the topology. Needs `nsAdminFp`. */
	topologyEntrypoint?: string;
};

export type FokosDBRouteContext = FokosRouteContext<FokosDBPolicy>;
