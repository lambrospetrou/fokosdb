/**
 * A `FokosDBPartitionDO` that uses the fake snapshot API of `fake-snapshots.ts`. The class adds no
 * behavior. It applies a scheduled restore before the production constructor runs, and its test
 * controls call the same `ctx.storage` methods that the production code calls.
 */
import { FokosDBPartitionDO } from "../../src/server/do-partition.js";
import type { FokosRuntimeConfigOverrides } from "../../src/sharding/runtime-config.js";
import { installFakeSnapshots, type FakeSnapshotHandle } from "./fake-snapshots.js";

type SnapshotStorage = {
	snapshot(): Promise<FakeSnapshotHandle>;
	onNextSessionRestore(target: FakeSnapshotHandle, options?: { kvData?: Record<string, unknown> }): Promise<string>;
};

/**
 * The test settings of one partition, by DO name. They are in the module, because a restart makes a new
 * instance. `restore` runs in the place of `onNextSessionRestore()`, and `schedule` is the call that it replaces.
 */
export type SnapshotTestSettings = {
	runtimeConfig?: FokosRuntimeConfigOverrides;
	restore?: (schedule: () => Promise<string>) => Promise<string>;
};
export const snapshotTestSettings = new Map<string, SnapshotTestSettings>();

export class SnapshotPartitionDO extends FokosDBPartitionDO {
	constructor(ctx: DurableObjectState, env: Env) {
		installFakeSnapshots(ctx);
		const { storage } = ctx as unknown as { storage: SnapshotStorage };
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
