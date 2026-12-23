/**
 * Server entry point: the Durable Object classes.
 *
 * A Worker that uses them must re-export each from its own entry module, otherwise wrangler cannot
 * find the classes its bindings name.
 */
export { FokosDBPartitionDO } from "./do-partition.js";
/** The types of the custom operations that a subclass returns from `fokosCustomOperations()`, and the argument of `fokosTrimStep()`. */
export type {
	FokosCustomOperation,
	FokosCustomOperationContext,
	FokosCustomOperations,
	FokosCustomOperationSpec,
	FokosLocalItemsAPI,
	FokosLocalItemsReader,
	FokosTrimStep,
} from "../shared/custom-operation-types.js";
/** The return types of the `fokosConfig()` hook of each Durable Object class. */
export type {
	MaterializationDOConfigOverrides,
	PartitionDOConfigOverrides,
	TransactionCoordinatorDOConfigOverrides,
} from "./host-config.js";
/** The return type of the `fokosRuntimeConfig()` hook of each Durable Object class. */
export type { FokosRuntimeConfigOverrides } from "../sharding/runtime-config.js";
/** The options that the `keeperOptions()` hook of `FokosDBAutoAdminDO` returns a part of. */
export type { FokosTopologyKeeperOptions } from "../sharding/topology-keeper.js";
/** The return type of the `fokosGetColoInfo()` hook of `FokosDBPartitionDO`. */
export type { ColoInfo } from "../shared/cf-utils.js";
/** The request and the result type of the `fokosNamespace()` override of each class. */
export type { AnyDurableObjectNamespace, FokosNamespaceRequest, FokosNamespaceRole } from "../shared/namespaces.js";
/** The clock, the timers, and the random values that a Durable Object class reads through `fokosPlatform`. */
export { systemPlatform } from "../shared/platform.js";
export type { FokosPlatform, FokosTimer } from "../shared/platform.js";

export { FokosDBTransactionCoordinatorDO } from "./do-transaction-coordinator.js";

export { FokosDBMaterializationDO } from "./materialization/do-materialization.js";
export type {
	FokosTargetDefinition,
	GsiTargetDefinition,
	PushSinkTargetDefinition,
	PushTargetBatch,
	PushTargetItem,
	PushTargetResult,
} from "./materialization/do-materialization.js";
/** The admin Durable Object of the topology. Give its namespace in `namespaces.admin` of the table options. */
export { FokosDBAutoAdminDO } from "./do-auto-admin.js";
/** The cached topology entrypoint. Re-export it, enable its cache, and name it in the `topologyEntrypoint` table option. */
export { FokosDBTopologyCache } from "./topology-entrypoint.js";
