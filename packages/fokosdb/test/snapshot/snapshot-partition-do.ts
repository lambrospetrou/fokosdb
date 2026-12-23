/**
 * A `FokosDBPartitionDO` that uses the fake snapshot API of `fake-snapshots.ts`, with the custom operations
 * of the tests. Its test controls call the same `ctx.storage` methods that the production code calls.
 */
import { FokosDBPartitionDO } from "../../src/server/do-partition.js";
import type { FokosShardingAction, FokosShardingActions } from "../../src/protocol/sharding/control.js";
import type { FokosTrimStep } from "../../src/shared/custom-operation-types.js";
import type { FokosRuntimeConfigOverrides } from "../../src/sharding/runtime-config.js";
import { testCustomOperations } from "../custom-ops.js";
import type { FakeSnapshotHandle } from "./fake-snapshots.js";
import { installSnapshotControls, snapshotTestSettings, type SnapshotStorage } from "./snapshot-controls.js";

export class SnapshotPartitionDO extends FokosDBPartitionDO {
	/** Tells a restarted instance from the earlier one. */
	readonly instanceId = crypto.randomUUID();

	constructor(ctx: DurableObjectState, env: Env) {
		installSnapshotControls(ctx);
		super(ctx, env);
	}

	protected override fokosRuntimeConfig(): FokosRuntimeConfigOverrides {
		return snapshotTestSettings.get(this.ctx.id.name!)?.runtimeConfig ?? super.fokosRuntimeConfig();
	}

	override async fokosRpc<A extends FokosShardingAction>(
		action: A,
		req: FokosShardingActions[A]["req"],
	): Promise<FokosShardingActions[A]["res"]> {
		const run = async () => await super.fokosRpc(action, req);
		return (await (snapshotTestSettings.get(this.ctx.id.name!)?.fokosRpc?.(action, run) ?? run())) as FokosShardingActions[A]["res"];
	}

	protected override fokosTrimStep(step: FokosTrimStep<unknown>) {
		return snapshotTestSettings.get(this.ctx.id.name!)?.trimStep?.(step, this.ctx.storage) ?? null;
	}

	protected override fokosCustomOperations() {
		return testCustomOperations();
	}

	#storage(): SnapshotStorage {
		return this.ctx.storage as unknown as SnapshotStorage;
	}

	async debugSnapshot(): Promise<FakeSnapshotHandle> {
		return await this.#storage().snapshot();
	}

	async debugRestoreFrom(snapshot: FakeSnapshotHandle, kvData?: Record<string, unknown>): Promise<string> {
		return await this.#storage().onNextSessionRestore(snapshot, { kvData });
	}

	/** Evicts this instance, as a restart does. The next call starts a new instance. */
	async debugRestart(): Promise<void> {
		this.ctx.abort("snapshot test restart");
	}
}
