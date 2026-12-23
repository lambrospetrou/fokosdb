/**
 * A `FokosDBPartitionDO` that uses the fake snapshot API of `fake-snapshots.ts`, with the custom operations
 * of the tests. It applies a scheduled restore before the production constructor runs, and its test
 * controls call the same `ctx.storage` methods that the production code calls.
 */
import { FokosDBPartitionDO } from "../../src/server/do-partition.js";
import type { FokosShardingAction, FokosShardingActions } from "../../src/protocol/sharding/control.js";
import type { FokosRuntimeConfigOverrides } from "../../src/sharding/runtime-config.js";
import { testCustomOperations } from "../custom-ops.js";
import { installFakeSnapshots, type FakeSnapshotHandle } from "./fake-snapshots.js";

type SnapshotStorage = {
	snapshot(): Promise<FakeSnapshotHandle>;
	onNextSessionRestore(target: FakeSnapshotHandle, options?: { kvData?: Record<string, unknown> }): Promise<string>;
};

/**
 * The test settings of one partition, by DO name. They are in the module, because a restart makes a new
 * instance. `snapshot`, `restore`, and `fokosRpc` run in the place of `snapshot()`, `onNextSessionRestore()`, and
 * the control RPC. Each one gets the call that it replaces.
 */
export type SnapshotTestSettings = {
	runtimeConfig?: FokosRuntimeConfigOverrides;
	snapshot?: (take: () => Promise<FakeSnapshotHandle>) => Promise<FakeSnapshotHandle>;
	restore?: (schedule: () => Promise<string>) => Promise<string>;
	fokosRpc?: (action: FokosShardingAction, run: () => Promise<unknown>) => Promise<unknown>;
};
export const snapshotTestSettings = new Map<string, SnapshotTestSettings>();

export class SnapshotPartitionDO extends FokosDBPartitionDO {
	/** Tells a restarted instance from the earlier one. */
	readonly instanceId = crypto.randomUUID();

	constructor(ctx: DurableObjectState, env: Env) {
		installFakeSnapshots(ctx);
		const { storage } = ctx as unknown as { storage: SnapshotStorage };
		const take = storage.snapshot.bind(storage);
		storage.snapshot = () => snapshotTestSettings.get(ctx.id.name!)?.snapshot?.(take) ?? take();
		const restore = storage.onNextSessionRestore.bind(storage);
		storage.onNextSessionRestore = (target, options) => {
			const schedule = () => restore(target, options);
			return snapshotTestSettings.get(ctx.id.name!)?.restore?.(schedule) ?? schedule();
		};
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
