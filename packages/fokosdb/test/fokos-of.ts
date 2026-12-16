/**
 * The sharding runtime of a fokosdb Durable Object instance, for tests. `fokos` is `protected` on the
 * classes, and TypeScript checks `protected` at compile time only, so the running instance still has
 * the field. A test reads it through this helper, and production code cannot.
 */
import type { FokosDBPartitionDO, PartitionOps } from "../src/server/do-partition.js";
import type { FokosDBTransactionCoordinatorDO } from "../src/server/do-transaction-coordinator.js";
import type { CoordinatorOps, MaterializationOps } from "../src/protocol/fokosdb/operations.js";
import type { FokosDBMaterializationDO } from "../src/server/materialization/do-materialization.js";
import type { FokosDBPolicy } from "../src/protocol/fokosdb/policy.js";
import type { FokosShardingRuntime } from "../src/sharding/runtime.js";

export function fokosOf(instance: FokosDBPartitionDO): FokosShardingRuntime<FokosDBPolicy, PartitionOps>;
export function fokosOf(instance: FokosDBTransactionCoordinatorDO): FokosShardingRuntime<FokosDBPolicy, CoordinatorOps>;
export function fokosOf(instance: FokosDBMaterializationDO): FokosShardingRuntime<FokosDBPolicy, MaterializationOps>;
export function fokosOf(instance: object): unknown {
	return (instance as { fokos: unknown }).fokos;
}
