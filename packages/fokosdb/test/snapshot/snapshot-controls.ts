/**
 * The controls of the test classes that use the fake snapshot API of `fake-snapshots.ts`. A class calls
 * `installSnapshotControls` before the production constructor, so that a scheduled restore applies first.
 */
import type { FokosShardingAction } from "../../src/protocol/sharding/control.js";
import type { FokosTrimStep } from "../../src/shared/custom-operation-types.js";
import type { FokosRuntimeConfigOverrides } from "../../src/sharding/runtime-config.js";
import { installFakeSnapshots, type FakeSnapshotHandle } from "./fake-snapshots.js";

export type SnapshotStorage = {
	snapshot(): Promise<FakeSnapshotHandle>;
	onNextSessionRestore(target: FakeSnapshotHandle, options?: { kvData?: Record<string, unknown> }): Promise<string>;
};

/**
 * The test settings of one Durable Object, by DO name. They are in the module, because a restart makes a new
 * instance. `snapshot`, `restore`, and `fokosRpc` run in the place of `snapshot()`, `onNextSessionRestore()`, and
 * the control RPC. Each one gets the call that it replaces.
 */
export type SnapshotTestSettings = {
	runtimeConfig?: FokosRuntimeConfigOverrides;
	snapshot?: (take: () => Promise<FakeSnapshotHandle>) => Promise<FakeSnapshotHandle>;
	restore?: (schedule: () => Promise<string>) => Promise<string>;
	fokosRpc?: (action: FokosShardingAction, run: () => Promise<unknown>) => Promise<unknown>;
	/** The `fokosTrimStep` of a partition. */
	trimStep?: (step: FokosTrimStep<any>, storage: DurableObjectStorage) => { cursor: unknown } | null;
};
export const snapshotTestSettings = new Map<string, SnapshotTestSettings>();

/** Runtime settings with short waits. */
const FAST: FokosRuntimeConfigOverrides = {
	cleanupRetryMs: 1,
	fallbackAlarmMs: 20,
	fastPathDelayMs: 1,
	sourceRetryBaseMs: 5,
	sourceRetryMaxMs: 20,
	forkCallTimeoutMs: 500,
};

/** The settings of a target whose trim runs only beside the traffic, in many small steps. */
export const SMALL_TRIM: FokosRuntimeConfigOverrides = { ...FAST, prepareTrimPercent: 0, prepareStepRows: 7, trimStepRows: 5 };

/** Adds `settings` to the settings of a Durable Object. The first call also gives it the `FAST` settings. */
export function configure({ doName }: { doName: string }, settings: SnapshotTestSettings): void {
	const current = snapshotTestSettings.get(doName);
	snapshotTestSettings.set(doName, {
		...current,
		...settings,
		runtimeConfig: { ...FAST, ...current?.runtimeConfig, ...settings.runtimeConfig },
	});
}

/** Holds a source in `copying`, until the test calls the function that it returns. */
export function holdSnapshot(source: { doName: string }): () => void {
	let held = true;
	configure(source, { snapshot: async (take) => (held ? await Promise.reject(new Error("The test holds the snapshot.")) : await take()) });
	return () => {
		held = false;
	};
}

export function installSnapshotControls(ctx: DurableObjectState): void {
	installFakeSnapshots(ctx);
	const { storage } = ctx as unknown as { storage: SnapshotStorage };
	const take = storage.snapshot.bind(storage);
	storage.snapshot = () => snapshotTestSettings.get(ctx.id.name!)?.snapshot?.(take) ?? take();
	const restore = storage.onNextSessionRestore.bind(storage);
	storage.onNextSessionRestore = (target, options) => {
		const schedule = () => restore(target, options);
		return snapshotTestSettings.get(ctx.id.name!)?.restore?.(schedule) ?? schedule();
	};
}
