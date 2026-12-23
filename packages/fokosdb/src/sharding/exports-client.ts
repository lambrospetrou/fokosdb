/**
 * The export list of `fokosdb/sharding/client`. Both sharding entries re-export this module, so the
 * list exists in one place and the bundler does not emit an empty chunk for the client entry.
 */

// ─── The client ───────────────────────────────────────────────────────────────

export { callFokosRpc, FokosShardingClient } from "./client.js";
export type {
	FokosCallCost,
	FokosCallOptions,
	FokosCallResult,
	FokosFanOutPart,
	FokosPlannedEntry,
	FokosRetryPolicy,
	FokosResolveOptions,
	FokosShardingClientOptions,
	FokosWalkNode,
} from "./client.js";
export { FokosRouter } from "./router.js";

// ─── Keys and hashing ─────────────────────────────────────────────────────────

export { KeyCodec } from "./key-codec.js";
export type { FokosCompositeKey, KeyBytes } from "../protocol/sharding/keys.js";
export {
	asRoutingHash,
	GOLDEN_RATIO,
	GOLDEN_RATIO_BIGINT,
	ROUTING_HASH_BYTES,
	hash32,
	hash64,
	routingHash,
	routingHashDigits,
	routingHashSeedOf,
	defaultRoutingHashSeedResolver,
} from "./hash-primitives.js";
export type { RoutingHashSeedResolver } from "./hash-primitives.js";
export type { RoutingHash } from "../protocol/sharding/keys.js";

// ─── Identity and context ─────────────────────────────────────────────────────

export { refOf, structurallyEqual, topologiesEqual, validateRangeConfig, validateTopology } from "./route-context.js";
export type { FokosPartitionIdentity, FokosStoredPolicy } from "./route-context.js";
export type { FokosPartitionRef, FokosRangeConfig, FokosRouteContext, FokosTopology } from "../protocol/sharding/route-context.js";
export {
	PartitionIdHelper,
	RANGE_MAX,
	RANGE_MIN,
	identityDepth,
	isHashPartition,
	isRangePartition,
	partitionIdentityFrom,
	resolveDescendantHashPartitionContext,
	resolveHashChildPartitionContexts,
	resolveRangePartitionContext,
} from "./partition-id.js";
export type { PartitionNodeId } from "./types.js";
export type { RangeAncestorInfo } from "../protocol/sharding/route-context.js";

// ─── Envelopes, routing, and operations ───────────────────────────────────────

export type {
	FokosOperationSpec,
	FokosPublicRoute,
	FokosPublicRouting,
	FokosFootprint,
	FokosSpan,
	FokosStorageInterval,
	FokosVisit,
} from "./runtime-types.js";
export type { FokosEnvelope, FokosRouteNode, FokosRouting, FokosServedRole } from "../protocol/sharding/envelope.js";
export type { FokosStoragePosition } from "../protocol/sharding/keys.js";
export type { FokosAdminOutbox } from "./runtime-types.js";
export type { RouteKey } from "./repartition-types.js";
export type { FokosImportState } from "../protocol/sharding/control.js";
export type {
	FokosAdminAction,
	FokosAdminActionRequest,
	FokosAdminRequest,
	FokosAdminTarget,
	FokosCopyChoice,
	FokosCopyMethod,
	FokosRepartitionOrigin,
	FokosRepartitionStatus,
	FokosRequestRepartitionResult,
	FokosTargetCopyState,
	RepartitionKind,
} from "../protocol/sharding/control.js";

// ─── Encoded topology ─────────────────────────────────────────────────────────

export { TOPOLOGY_EVENT_TYPE } from "./topology-codec.js";
export type { FokosStoredTopologyEvent } from "./topology-codec.js";
export type { FokosTopologyEvent } from "../protocol/sharding/topology.js";
export { TOPOLOGY_CACHE_BUDGET_BYTES, topologyGetForRangePath, topologyGetPath } from "./topology-cache.js";
export type { FokosTopologyCacheOptions } from "./topology-cache.js";

// ─── Storage intervals ────────────────────────────────────────────────────────

export { hashKeyInterval, itemSpan, sortKeysOf } from "./storage-position.js";

// ─── Errors ───────────────────────────────────────────────────────────────────

export {
	FOKOS_SHARDING_CODE_TABLES,
	SHARDING_INTERNAL_CODES,
	SHARDING_ROUTING_CODES,
	SHARDING_UNAVAILABLE_CODES,
	SHARDING_VALIDATION_CODES,
	isFokosShardingError,
} from "./errors.js";
export type { FokosShardingError } from "./errors.js";
export {
	CORE_INTERNAL_CODES,
	FokosError,
	FokosInternalError,
	FokosThrottledError,
	FokosUnavailableError,
	FokosValidationError,
	isRuntimeRetryableError,
	THROTTLED_CODES,
} from "../shared/errors.js";
export type { FokosErrorOrigin, FokosErrorWire } from "../protocol/sharding/errors.js";
export { systemPlatform } from "../shared/platform.js";
export type { FokosPlatform, FokosTimer } from "../shared/platform.js";
