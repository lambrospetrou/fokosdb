/**
 * The FokosDB half of the route context: the policy the two Durable Object classes read, and the
 * function that validates the options of a table.
 *
 * The sharding code treats the policy as an opaque value. Everything FokosDB-specific that a request
 * must carry is here: the two namespace bindings, the location hint, and the split thresholds.
 */
// Type-only imports: the emit erases them, so this module carries no runtime dependency on the
// Durable Object implementations. The namespace-key filter below needs them to match by class
// identity. A structural alternative collapses to `any` when TypeScript resolves it mid-cycle from
// do-partition.ts itself.
import type { FokosDBPartitionDO } from "../server/do-partition.js";
import type { FokosDBTransactionCoordinatorDO } from "../server/do-transaction-coordinator.js";
import type { FokosDBMaterializationDO } from "../server/materialization/do-materialization.js";
import type { FokosDBAutoAdminDO } from "../server/do-auto-admin.js";
import type { FokosRangeConfig, FokosRouteContext, FokosTopology } from "../sharding/route-context.js";
import {
	GOLDEN_RATIO_BIGINT,
	hash64,
	routingHashSeedOf,
	type RoutingHash,
	type RoutingHashSeedResolver,
} from "../sharding/hash-primitives.js";
import { validatePolicyVersion, validateRangeConfig, validateTopology } from "../sharding/route-context.js";
import { FokosValidationError, VALIDATION_CODES } from "./errors.js";
import { SHARDING_VALIDATION_CODES } from "../sharding/errors.js";
import invariant from "./invariant.js";
import { resolveLimits, type FokosDBLimitOverrides, type FokosDBLimits } from "./transaction-limits.js";

export type SplitConditions = {
	/** The size in megabytes that makes the partition split. */
	maxSizeMb?: number;
};

export type PartitionNamespaceKey = {
	[K in keyof Env]: Env[K] extends DurableObjectNamespace<FokosDBPartitionDO> ? K : never;
}[keyof Env];

export type TransactionCoordinatorNamespaceKey = {
	[K in keyof Env]: Env[K] extends DurableObjectNamespace<FokosDBTransactionCoordinatorDO> ? K : never;
}[keyof Env];

export type MaterializationNamespaceKey = {
	[K in keyof Env]: Env[K] extends DurableObjectNamespace<FokosDBMaterializationDO> ? K : never;
}[keyof Env];

export type AdminNamespaceKey = {
	[K in keyof Env]: Env[K] extends DurableObjectNamespace<FokosDBAutoAdminDO> ? K : never;
}[keyof Env];

/**
 * What FokosDB needs on every partition and coordinator, beside the topology. Only a request with a
 * higher `policyVersion` replaces it. The exception is `ns`, `nsTx` and `nsMat`: a change to those
 * selects another Durable Object namespace, which an object inside the old namespace cannot detect,
 * so a shard group must keep them for life.
 */
export type FokosDBPolicy = {
	ns: PartitionNamespaceKey;
	nsTx: TransactionCoordinatorNamespaceKey;
	/** The binding of the `FokosDBMaterializationDO` namespace. Present when the table has one. Never change it. */
	nsMat?: MaterializationNamespaceKey;
	/**
	 * The location hint for the Durable Objects of this table. It is best-effort placement advice for
	 * the first time each object spawns. It is not part of the identity of an object.
	 */
	locationHint?: DurableObjectLocationHint;
	hashSplitConditions: SplitConditions;
	rangeSplitConditions: SplitConditions;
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
	/** The binding of the `FokosDBAutoAdminDO` namespace. Absent: no partition or coordinator reports its repartitions. */
	nsAdmin?: AdminNamespaceKey;
	/** The export name of the `FokosDBTopologyCache` entrypoint. Absent: no caller reads the topology. Needs `nsAdmin`. */
	topologyEntrypoint?: string;
};

export type FokosDBRouteContext = FokosRouteContext<FokosDBPolicy>;

/**
 * FokosDB names its own shard groups with this prefix, so a table name must not start with it. The
 * partition group of a table is `fokos.p.<tableName>`, and its coordinator group is
 * `fokos.tc.<tableName>.<fp>`.
 */
export const RESERVED_SHARD_GROUP_PREFIX = "fokos.";

/**
 * The length of a namespace fingerprint: the base64url form, with no padding, of the 32 bytes of a
 * Durable Object ID. The alphabet has no "." and no "~".
 */
export const NAMESPACE_FINGERPRINT_LENGTH = 43;

const PARTITION_SHARD_GROUP_PREFIX = `${RESERVED_SHARD_GROUP_PREFIX}p.`;
const COORDINATOR_SHARD_GROUP_PREFIX = `${RESERVED_SHARD_GROUP_PREFIX}tc.`;
const MATERIALIZATION_SHARD_GROUP_PREFIX = `${RESERVED_SHARD_GROUP_PREFIX}m.`;

/**
 * The coordinator group of a table, `fokos.tc.<tableName>.<fp>`, from the partition group of the table.
 * `fp` is the fingerprint of the `ns` namespace of the table. Two tables with the same name on two `ns`
 * namespaces thus get different coordinators, also when they share one `nsTx` namespace.
 */
export function coordinatorShardGroup(topology: FokosTopology, fp: string): string {
	return `${COORDINATOR_SHARD_GROUP_PREFIX}${tableNameOf(topology)}.${checkedFingerprint(fp)}`;
}

/**
 * The partition group of a table, `fokos.p.<tableName>`, from its coordinator group
 * `fokos.tc.<tableName>.<fp>`. The fingerprint has a fixed length, so a table name with "." is safe.
 */
export function partitionShardGroupOfCoordinator(coordinatorGroup: string): string {
	const tableNameEnd = coordinatorGroup.length - NAMESPACE_FINGERPRINT_LENGTH - 1;
	invariant(
		coordinatorGroup.startsWith(COORDINATOR_SHARD_GROUP_PREFIX) &&
			tableNameEnd > COORDINATOR_SHARD_GROUP_PREFIX.length &&
			coordinatorGroup[tableNameEnd] === ".",
		() => `fokos/partition-context: ${coordinatorGroup} is not a coordinator group "${COORDINATOR_SHARD_GROUP_PREFIX}<tableName>.<fp>"`,
	);
	return `${PARTITION_SHARD_GROUP_PREFIX}${coordinatorGroup.slice(COORDINATOR_SHARD_GROUP_PREFIX.length, tableNameEnd)}`;
}

/**
 * The materialization group of a table, `fokos.m.<tableName>.<fp>`, from the partition group of the
 * table. `fp` is the fingerprint of the `ns` namespace of the table, as in `coordinatorShardGroup`.
 */
export function materializationShardGroup(topology: FokosTopology, fp: string): string {
	return `${MATERIALIZATION_SHARD_GROUP_PREFIX}${tableNameOf(topology)}.${checkedFingerprint(fp)}`;
}

/**
 * The configuration of the materialization group of a table. It has the topology, the range
 * configuration, and the policy of the partition group, with its own shard group name.
 */
export function materializationTableConfig(table: FokosDBTableConfig, fp: string): FokosDBTableConfig {
	return { ...table, topology: { ...table.topology, shardGroup: materializationShardGroup(table.topology, fp) } };
}

/**
 * The name of the admin Durable Object that holds the topology of `shardGroup`:
 * `fokos.topo.<shardGroup without "fokos.">~<fp>`. `fp` is the fingerprint of the namespace that holds
 * the shard group. A shard group has no "~", so the name has one form for each pair of values.
 */
export function topologyAdminName(shardGroup: string, fp: string): string {
	invariant(
		shardGroup.startsWith(RESERVED_SHARD_GROUP_PREFIX),
		`fokos/partition-context: a FokosDB shard group must start with "${RESERVED_SHARD_GROUP_PREFIX}"`,
	);
	return `${RESERVED_SHARD_GROUP_PREFIX}topo.${shardGroup.slice(RESERVED_SHARD_GROUP_PREFIX.length)}~${checkedFingerprint(fp)}`;
}

/**
 * The name of the admin Durable Object that holds the range topology of one promoted routingHash
 * of `shardGroup`: `topologyAdminName(shardGroup, fp)` + `.rh.` + the 16 hex characters of the
 * routingHash. A fingerprint has no ".", so the name has one form for each set of values, and no
 * name of a shard group is the same as the name of a routingHash.
 */
export function routingHashTopologyAdminName(shardGroup: string, fp: string, routingHash: RoutingHash): string {
	return `${topologyAdminName(shardGroup, fp)}.rh.${routingHash.toHex()}`;
}

function checkedFingerprint(fp: string): string {
	invariant(fp.length === NAMESPACE_FINGERPRINT_LENGTH, "fokos/partition-context: a namespace fingerprint has 43 characters");
	return fp;
}

/**
 * The shard group of a GSI, `fokos.gsiv1.<n>.<tableName>.<indexName>`, from the partition group or the
 * materialization group of the table. `<n>` is the length of the table name, so each pair of names
 * gives one shard group. The name is the address of the GSI data, so it must never change.
 */
export function gsiShardGroup(topology: FokosTopology, indexName: string): string {
	const tableName = baseTableName(topology);
	return `${RESERVED_SHARD_GROUP_PREFIX}gsiv1.${tableName.length}.${tableName}.${indexName}`;
}

/** A materialization target id is not empty and has no `~`, because a GSI shard group ends with it. */
export function isValidTargetId(targetId: unknown): targetId is string {
	return typeof targetId === "string" && targetId.length > 0 && !targetId.includes("~");
}

/** Throws `gsi_index_name_invalid` when `indexName` cannot be the `targetId` of a GSI target. */
export function validateGsiIndexName(indexName: string): void {
	if (!isValidTargetId(indexName)) {
		throw new FokosValidationError(VALIDATION_CODES.gsi_index_name_invalid, {
			message: 'indexName must be a non-empty string with no "~"',
			attributes: { indexName },
		});
	}
}

/** True for the shard group of a GSI. */
export function isGsiShardGroup(shardGroup: string): boolean {
	return shardGroup.startsWith(GSI_SHARD_GROUP_PREFIX);
}

/** The index name of the shard group of a GSI, or undefined for another shard group. */
export function gsiIndexNameOf(shardGroup: string): string | undefined {
	return isGsiShardGroup(shardGroup) ? shardGroup.slice(gsiIndexNameStart(shardGroup)) : undefined;
}

/**
 * The key limits of a GSI table. `h` and `s` are the limits of the base table. The physical sort key
 * holds the tag byte, the escaped GSI sort key, base hash key, and base sort key (each 0x00 can double),
 * three separators, and the longest suffix: a raw copy of the GSI sort key, its length, and two bytes.
 */
export function gsiLimits(base: FokosDBLimits): FokosDBLimits {
	const h = base.maxHashKeyBytes;
	const s = base.maxSortKeyBytes;
	return { maxHashKeyBytes: h, maxSortKeyBytes: 1 + 2 * (2 * s + h) + 6 + s + String(s).length + 2 };
}

/**
 * The configuration of the GSI table `indexName`. It has the topology, the range configuration, and
 * the policy of the base table, with its own shard group, the GSI key limits, no change capture, and
 * no materialization group.
 */
export function gsiTableConfig(table: FokosDBTableConfig, indexName: string): FokosDBTableConfig {
	const { captureChanges: _capture, nsMat: _nsMat, ...policy } = table.policy;
	return {
		...table,
		topology: { ...table.topology, shardGroup: gsiShardGroup(table.topology, indexName) },
		policy: { ...policy, limits: gsiLimits(resolveLimits(table.policy.limits)) },
	};
}

const GSI_SHARD_GROUP_PREFIX = `${RESERVED_SHARD_GROUP_PREFIX}gsiv1.`;

/**
 * The seed scope of a FokosDB shard group: the part of its name that its routingHash seed comes
 * from. The scope has the kind of the group, and the index name for a GSI. It has no table name and
 * no namespace fingerprint, so the stored routingHashes of a table stay valid in another table or in
 * another namespace.
 *
 * | Shard group | Seed scope |
 * | --- | --- |
 * | `fokos.p.<tableName>` | `fokos.p` |
 * | `fokos.tc.<tableName>.<fp>` | `fokos.tc` |
 * | `fokos.m.<tableName>.<fp>` | `fokos.m` |
 * | `fokos.gsiv1.<n>.<tableName>.<indexName>` | `fokos.gsiv1.<length of indexName>.<indexName>` |
 *
 * Every stored routingHash depends on the scope, so the scope of a shard group must never change.
 * Throws for a shard group of an unknown format.
 */
export function fokosDBSeedScopeOf(shardGroup: string): string {
	if (shardGroup.startsWith(PARTITION_SHARD_GROUP_PREFIX)) {
		return PARTITION_SEED_SCOPE;
	}
	if (shardGroup.startsWith(COORDINATOR_SHARD_GROUP_PREFIX)) {
		return COORDINATOR_SEED_SCOPE;
	}
	if (shardGroup.startsWith(MATERIALIZATION_SHARD_GROUP_PREFIX)) {
		return MATERIALIZATION_SEED_SCOPE;
	}
	invariant(shardGroup.startsWith(GSI_SHARD_GROUP_PREFIX), () => `fokos/partition-context: "${shardGroup}" is not a FokosDB shard group`);
	const start = gsiIndexNameStart(shardGroup);
	return `${GSI_SHARD_GROUP_PREFIX}${shardGroup.length - start}.${shardGroup.slice(start)}`;
}

const PARTITION_SEED_SCOPE = `${RESERVED_SHARD_GROUP_PREFIX}p`;
const COORDINATOR_SEED_SCOPE = `${RESERVED_SHARD_GROUP_PREFIX}tc`;
const MATERIALIZATION_SEED_SCOPE = `${RESERVED_SHARD_GROUP_PREFIX}m`;
/**
 * The index of the index name in `fokos.gsiv1.<n>.<tableName>.<indexName>`, with `<n>` the length
 * of the table name. It reads the characters in place, so it allocates nothing: a one-character
 * ASCII string comes from the shared table of the engine.
 */
function gsiIndexNameStart(shardGroup: string): number {
	const digits = GSI_SHARD_GROUP_PREFIX.length;
	const dot = shardGroup.indexOf(".", digits);
	let valid = dot > digits;
	let n = 0;
	for (let i = digits; valid && i < dot; i++) {
		const c = shardGroup[i];
		valid = c >= "0" && c <= "9";
		n = n * 10 + +c;
	}
	// `<n>.<tableName>.` comes before the index name. A length that is too large puts `start` after the end.
	const start = dot + 1 + n + 1;
	invariant(
		valid && start < shardGroup.length && shardGroup[start - 1] === ".",
		() => `fokos/partition-context: "${shardGroup}" is not the shard group of a GSI`,
	);
	return start;
}

const PARTITION_SEED = routingHashSeedOf(PARTITION_SEED_SCOPE);
const COORDINATOR_SEED = routingHashSeedOf(COORDINATOR_SEED_SCOPE);
const MATERIALIZATION_SEED = routingHashSeedOf(MATERIALIZATION_SEED_SCOPE);

/**
 * The routingHash seed resolver of FokosDB with no `routingHashBaseSeed`: the seed of a shard group
 * comes from its seed scope (`fokosDBSeedScopeOf`) and the default base seed. The seeds of the
 * partition, coordinator, and materialization scopes are computed once, so only a GSI group
 * allocates: its scope and its seed.
 */
export const fokosDBRoutingHashSeedResolver: RoutingHashSeedResolver = (shardGroup) => {
	const scope = fokosDBSeedScopeOf(shardGroup);
	switch (scope) {
		case PARTITION_SEED_SCOPE:
			return PARTITION_SEED;
		case COORDINATOR_SEED_SCOPE:
			return COORDINATOR_SEED;
		case MATERIALIZATION_SEED_SCOPE:
			return MATERIALIZATION_SEED;
		default:
			return routingHashSeedOf(scope);
	}
};

/** The resolver of each `routingHashBaseSeed`, so the clients of all requests share one seed cache. */
const baseSeedResolvers = new Map<string, RoutingHashSeedResolver>();
const BASE_SEED_RESOLVERS_MAX = 16;

/**
 * The routingHash seed resolver of FokosDB for a deployment. With no `routingHashBaseSeed`, it is
 * `fokosDBRoutingHashSeedResolver`. With a value, the base seed is `hash64(routingHashBaseSeed)`, and
 * the seed of a shard group is `routingHashSeedOf(fokosDBSeedScopeOf(shardGroup), baseSeed)`. Every
 * stored routingHash depends on the value, so it must never change in a deployment.
 */
export function fokosDBRoutingHashSeedResolverOf(routingHashBaseSeed: string | undefined): RoutingHashSeedResolver {
	if (routingHashBaseSeed === undefined) {
		return fokosDBRoutingHashSeedResolver;
	}
	let resolver = baseSeedResolvers.get(routingHashBaseSeed);
	if (resolver === undefined) {
		const baseSeed = hash64(routingHashBaseSeed, GOLDEN_RATIO_BIGINT);
		resolver = (shardGroup) => routingHashSeedOf(fokosDBSeedScopeOf(shardGroup), baseSeed);
		// The oldest resolver goes. A deployment has one value, so this happens only on a misuse.
		if (baseSeedResolvers.size >= BASE_SEED_RESOLVERS_MAX) {
			baseSeedResolvers.delete(baseSeedResolvers.keys().next().value!);
		}
		baseSeedResolvers.set(routingHashBaseSeed, resolver);
	}
	return resolver;
}

/** True when `value` is a valid `routingHashBaseSeed`: absent, or a string that is not empty. */
export function isValidRoutingHashBaseSeed(value: unknown): boolean {
	return value === undefined || (typeof value === "string" && value.length > 0);
}

/** The table name, from the partition group or the materialization group of the table. */
export function baseTableName(topology: FokosTopology): string {
	return topology.shardGroup.startsWith(MATERIALIZATION_SHARD_GROUP_PREFIX)
		? topology.shardGroup.slice(MATERIALIZATION_SHARD_GROUP_PREFIX.length, -(NAMESPACE_FINGERPRINT_LENGTH + 1))
		: tableNameOf(topology);
}

function tableNameOf(topology: FokosTopology): string {
	invariant(
		topology.shardGroup.startsWith(PARTITION_SHARD_GROUP_PREFIX),
		`fokos/partition-context: the partition shard group must start with "${PARTITION_SHARD_GROUP_PREFIX}"`,
	);
	return topology.shardGroup.slice(PARTITION_SHARD_GROUP_PREFIX.length);
}

/** The part of a route context that selects a namespace and a stub: enough for a Worker with no partition in mind. */
export type FokosDBStubContext = Pick<FokosDBRouteContext, "topology" | "policy">;

/** One table configuration: what `FokosRouter` is built from. */
export type FokosDBTableConfig = {
	topology: FokosTopology;
	rangeConfig: FokosRangeConfig;
	policy: FokosDBPolicy;
	policyVersion: number;
};

/**
 * The identity of a table. FokosDB derives the Durable Object names of the table from these values,
 * so they must never change after the table has data.
 *
 * A change to `name`, `ns`, `nsTx` or `jurisdiction` sends every request to other, empty Durable
 * Objects. A change to `rootTreesN`, `hashSplitN` or `coordinatorRootsN` makes the existing partitions
 * or coordinators reject each request with `partition_context_mismatch`. In each case the data of the
 * table does not change, but the client can no longer reach it.
 */
export type FokosTableIdentity = {
	/** The name of the table. It must not start with `"fokos."`. */
	readonly name: string;
	/** The binding of the `FokosDBPartitionDO` namespace. */
	readonly ns: PartitionNamespaceKey;
	/** The binding of the `FokosDBTransactionCoordinatorDO` namespace. */
	readonly nsTx: TransactionCoordinatorNamespaceKey;
	/** The binding of the `FokosDBMaterializationDO` namespace. Required when `captureChanges` is true. */
	readonly nsMat?: MaterializationNamespaceKey;
	/** The number of root partitions, from 1 to 65,000. A hash of the hash key selects one. */
	readonly rootTreesN: number;
	/** The number of children of each hash split, from 2 to 255. */
	readonly hashSplitN: number;
	/**
	 * The number of root transaction coordinators. Default: two per root partition, at most 65,000.
	 * Each root splits by hash when it grows larger than `hashSplitConditions.maxSizeMb`.
	 */
	readonly coordinatorRootsN?: number;
	/**
	 * The Durable Object jurisdiction of every partition and coordinator of the table. Cloudflare gives
	 * different object IDs in different jurisdictions.
	 */
	readonly jurisdiction?: DurableObjectJurisdiction;
};

/** The options of a table. Only the options in `table` are permanent; the others can change. */
export type FokosTableOptions = {
	/**
	 * WARNING:: DO NOT EVER change the values of `table` after the table has data.
	 *
	 * The identity of the table. Never change these values after the table has data.
	 **/
	table: FokosTableIdentity;

	/**
	 * The location hint for the Durable Objects of this table. It is best-effort placement advice for
	 * the first time each object spawns.
	 */
	locationHint?: DurableObjectLocationHint;

	/** Default: `{ maxSizeMb: 500 }`. */
	hashSplitConditions?: SplitConditions;
	/** The number of children of the next range split, from 2 to 255. It applies to later splits only. Default: 4. */
	rangeSplitN?: number;
	/** Default: `{ maxSizeMb: 500 }`. */
	rangeSplitConditions?: SplitConditions;
	/**
	 * The ancestors that a new range child keeps, part of responses too for ancestors to learn about splits.
	 * Default: `{ fromRoot: 0, fromLeaf: 3 }`.
	 **/
	rangeAncestorsConfig?: { fromRoot: number; fromLeaf: number };
	/**
	 * The key size limits of the table. Every client of the table must use the same values. Never
	 * decrease a key size limit after items with larger keys exist.
	 */
	limits?: FokosDBLimitOverrides;
	/**
	 * Records each item change in the partition, for the export to the global secondary indexes and
	 * the push targets. Default: false.
	 *
	 * Set it only when the table is created. A partition records only the changes after it receives
	 * the value, so a table that turns it on when it has data never exports its older items.
	 */
	captureChanges?: boolean;
	/**
	 * The binding of the `FokosDBAutoAdminDO` namespace, for example `"FOKOS_ADMIN_DO"`. With it, each
	 * partition and coordinator reports its completed repartitions to the admin Durable Object of its
	 * shard group, `topologyAdminName(shardGroup)`, and `destroy` resets the topology. Keep the same
	 * value for the life of the table.
	 */
	nsAdmin?: AdminNamespaceKey;
	/**
	 * The export name of the `FokosDBTopologyCache` entrypoint, for example `"FokosDBTopologyCache"`. The
	 * Worker must re-export the entrypoint from its main module, and use a compatibility date of
	 * 2025-11-17 or later (or the `enable_ctx_exports` compatibility flag). With it, the clients, the partitions and the coordinators read the encoded
	 * topology of the table, and send each request to the deepest known partition. It needs `nsAdmin`.
	 */
	topologyEntrypoint?: string;
	/**
	 * The version of the options above, a non-negative integer. Default: 0.
	 *
	 * Each partition and coordinator stores the options of the requests it receives. It stores them
	 * when the version is higher than the stored version, and ignores them when it is equal or lower.
	 * Increase the version each time you change these options, or the stored options stay. A partition
	 * logs a warning when a request has the stored version and other options. To go back to earlier options, deploy
	 * them with a higher version: a lower version has no effect on partitions that saw the higher one.
	 */
	policyVersion?: number;
};

/** Validates the options of a table, applies the defaults, and splits them into the parts of a route context. */
export function createTableConfig(opts: FokosTableOptions): FokosDBTableConfig {
	const { table } = opts;
	// Each option defaults on its own, so a value the caller gives is never replaced. The caller's
	// object stays unchanged.
	const hashSplitConditions = opts.hashSplitConditions ?? { maxSizeMb: 500 };
	const rangeSplitN = opts.rangeSplitN ?? 4;
	const rangeSplitConditions = opts.rangeSplitConditions ?? { maxSizeMb: 500 };
	const rangeAncestors = opts.rangeAncestorsConfig ?? { fromRoot: 0, fromLeaf: 3 };
	const invalid = (option: string, value: unknown, message: string) =>
		new FokosValidationError(SHARDING_VALIDATION_CODES.partition_context_options_invalid, { message, attributes: { option, value } });

	// No default: `hashSplitN` is part of the topology and must never change, so the caller states it.
	if (!table.hashSplitN) {
		throw invalid("table.hashSplitN", table.hashSplitN, "table.hashSplitN must be provided");
	}

	if (typeof table.name !== "string" || table.name.length === 0) {
		throw invalid("table.name", table.name, "table.name must be a non-empty string");
	}
	if (table.name.startsWith(RESERVED_SHARD_GROUP_PREFIX)) {
		throw invalid("table.name", table.name, `table.name must not start with "${RESERVED_SHARD_GROUP_PREFIX}"`);
	}
	if (opts.captureChanges !== undefined && typeof opts.captureChanges !== "boolean") {
		throw invalid("captureChanges", opts.captureChanges, "captureChanges must be a boolean");
	}
	if (opts.captureChanges === true && !table.nsMat) {
		throw invalid("table.nsMat", table.nsMat, "table.nsMat must be provided when captureChanges is true");
	}
	const topology: FokosTopology = {
		shardGroup: `${PARTITION_SHARD_GROUP_PREFIX}${table.name}`,
		rootTreesN: table.rootTreesN,
		hashSplitN: table.hashSplitN,
		// A table that selects no jurisdiction stores a topology byte-identical to one built without
		// the option, so an existing record and a new one compare equal.
		...(table.jurisdiction === undefined ? {} : { jurisdiction: table.jurisdiction }),
	};
	validateTopology(topology);

	const rangeConfig: FokosRangeConfig = { rangeSplitN, rangeAncestors };
	validateRangeConfig(rangeConfig);

	validateSplitConditions("hashSplitConditions", hashSplitConditions, invalid);
	validateSplitConditions("rangeSplitConditions", rangeSplitConditions, invalid);

	// Only the known overrides travel. An override equal to the default stays, so a pinned value does
	// not change when a later version changes the default.
	const maxHashKeyBytes = opts.limits?.maxHashKeyBytes;
	const maxSortKeyBytes = opts.limits?.maxSortKeyBytes;
	let limits: FokosDBLimitOverrides | undefined;
	if (maxHashKeyBytes !== undefined || maxSortKeyBytes !== undefined) {
		limits = {
			...(maxHashKeyBytes === undefined ? {} : { maxHashKeyBytes }),
			...(maxSortKeyBytes === undefined ? {} : { maxSortKeyBytes }),
		};
	}
	if (limits !== undefined) {
		resolveLimits(limits);
	}
	if (opts.topologyEntrypoint !== undefined && opts.nsAdmin === undefined) {
		throw invalid("topologyEntrypoint", opts.topologyEntrypoint, "topologyEntrypoint needs nsAdmin");
	}

	const policy: FokosDBPolicy = {
		ns: table.ns,
		nsTx: table.nsTx,
		...(table.nsMat === undefined ? {} : { nsMat: table.nsMat }),
		hashSplitConditions,
		rangeSplitConditions,
		...(opts.locationHint === undefined ? {} : { locationHint: opts.locationHint }),
		...(limits === undefined ? {} : { limits }),
		...(opts.captureChanges === true ? { captureChanges: true as const } : {}),
		...(opts.nsAdmin === undefined ? {} : { nsAdmin: opts.nsAdmin }),
		...(opts.topologyEntrypoint === undefined ? {} : { topologyEntrypoint: opts.topologyEntrypoint }),
	};
	const policyVersion = opts.policyVersion ?? 0;
	validatePolicyVersion(policyVersion);
	return { topology, rangeConfig, policy, policyVersion };
}

function validateSplitConditions(
	name: string,
	conditions: SplitConditions,
	invalid: (option: string, value: unknown, message: string) => FokosValidationError,
): void {
	if (conditions.maxSizeMb && conditions.maxSizeMb <= 0) {
		throw invalid(`${name}.maxSizeMb`, conditions.maxSizeMb, `${name}.maxSizeMb must be greater than 0`);
	}
}
