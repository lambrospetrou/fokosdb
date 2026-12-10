/**
 * Entrypoint for the library test worker (root wrangler.jsonc).
 *
 * Durable Object classes must be exported from the worker `main` module, so this
 * file re-exports the library classes for the bindings the tests use. It is not
 * deployed; the fetch handler exists only because wrangler expects a default export.
 */
import { DurableObject } from "cloudflare:workers";
import { FokosDBPartitionDO } from "../src/server/do-partition.js";
import { FOKOS_ERROR_CATEGORIES, FokosError, FokosInternalError, type FokosCodeDef } from "../src/shared/errors.js";
import { FOKOS_LIBRARY_CODE_TABLES, type FokosErrorCode } from "../src/shared/errors-operations.js";
import { SHARDING_INTERNAL_CODES } from "../src/sharding/errors.js";
import type { PartitionDOConfigOverrides } from "../src/server/host-config.js";
import { TEST_ROUTING_HASH_BASE_SEED } from "./routing-hash.js";
import { testCustomOperations } from "./custom-ops.js";

/** Every code definition of the library by its code. */
export const CODE_DEFS: Record<FokosErrorCode, FokosCodeDef> = Object.assign({}, ...FOKOS_LIBRARY_CODE_TABLES);

export { FokosDBPartitionDO } from "../src/server/do-partition.js";
export { FokosDBTransactionCoordinatorDO } from "../src/server/do-transaction-coordinator.js";
export { FokosDBMaterializationDO } from "../src/server/materialization/do-materialization.js";
// A materialization class with a push target, and the push target that it sends to.
export { PushMaterializationDO, PushSinkDO } from "./materialization-do/push-target-host.js";
// Materialization classes with GSI targets.
export { GsiMaterializationDO, KeyAlignedGsiMaterializationDO } from "./materialization-do/gsi-target-host.js";
export { FokosDBAutoAdminDO } from "../src/server/do-auto-admin.js";
export { FokosDBTopologyCache } from "../src/server/topology-entrypoint.js";

// db.test.ts runs its whole suite over CUSTOM_PARTITION_DO as well, so that a
// subclassed FokosDBPartitionDO stays covered. It has the custom operations of the tests.
export class CustomPartitionDO extends FokosDBPartitionDO {
	protected fokosCustomOperations() {
		return testCustomOperations();
	}
}

// The partition class of a deployment with its own `routingHashBaseSeed`. The value lives in the
// code, so it stays the same after a restart, as a value from a Worker variable does.
export class BaseSeedPartitionDO extends FokosDBPartitionDO {
	protected override fokosConfig(): PartitionDOConfigOverrides {
		return { routingHashBaseSeed: TEST_ROUTING_HASH_BASE_SEED };
	}
}

// Partition tests that must hold, count, answer, or fail one call use this class. The module lists its test controls.
export { ControlledPartitionDO } from "./controlled-partition-do.js";
export { ControlledTransactionCoordinatorDO } from "./controlled-transaction-coordinator-do.js";

// A partition with a local fake of the snapshot API, which workerd does not implement locally.
export { SnapshotPartitionDO } from "./snapshot/snapshot-partition-do.js";
export { SnapshotStoreDO } from "./snapshot/snapshot-store-do.js";

// The example host of the sharding runtime. It uses no FokosDB module.
export { CounterPartitionDO } from "./sharding/counter-host.js";
// The topology admin of the sharding tests. It builds soon after a report.
export { TestTopologyAdminDO } from "./sharding/topology-admin.js";

export default {
	async fetch(): Promise<Response> {
		return new Response("fokos library test worker", { status: 404 });
	},
} satisfies ExportedHandler<Env>;

/**
 * Probe used by `test/tagged-error-rpc.test.ts`. It raises errors so the test can observe what a
 * Workers RPC hop keeps and what it drops. It stores nothing.
 */
export class ErrorProbeDO extends DurableObject<Env> {
	async raise(code: FokosErrorCode, attributes: Record<string, unknown>): Promise<never> {
		const def = CODE_DEFS[code];
		const Category = FOKOS_ERROR_CATEGORIES.get(def.tag)!;
		throw new Category(def, { message: "probe failed", attributes });
	}

	async raiseWithCause(): Promise<never> {
		throw new FokosInternalError(SHARDING_INTERNAL_CODES.partition_fanout_failed, { message: "outer", cause: new Error("inner") });
	}

	async raiseForeign(): Promise<never> {
		throw Object.assign(new Error("platform fault"), { retryable: true, overloaded: false });
	}

	/** A second hop: calls another probe and rethrows what it receives, the way a forwarding partition does. */
	async relay(target: string, code: FokosErrorCode): Promise<never> {
		try {
			await this.env.ERROR_PROBE_DO.getByName(target).raise(code, {});
		} catch (e) {
			throw FokosError.wrap(e);
		}
		throw new Error("the probe did not throw");
	}
}
