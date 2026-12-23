/**
 * The two storage methods that copy the whole storage of one Durable Object to another one. A Worker has
 * them only with a compatibility flag, and with the flag they still throw when the back-end does not
 * implement them.
 */
import type { FokosSnapshotHandle } from "../protocol/sharding/control.js";

export interface FokosSnapshotStorage {
	/** False when the storage has no snapshot methods, or after a call that threw because the back-end has no snapshots. */
	canSnapshot(): boolean;
	/**
	 * A snapshot of the storage of this object, which another object can restore. It has each write from before
	 * the call. Call it only when `canSnapshot()` is true.
	 */
	snapshot(): Promise<FokosSnapshotHandle>;
	/**
	 * Schedules a restore for the next start of this object. It replaces all storage, then writes `kvData`,
	 * and it deletes the alarm. It returns the bookmark that undoes the restore. Call it only when
	 * `canSnapshot()` is true.
	 */
	scheduleRestore(snapshot: FokosSnapshotHandle, kvData: Record<string, unknown>): Promise<string>;
}

/** The snapshot methods of the platform. The generated types have them only with the compatibility flag. */
type PlatformSnapshotStorage = {
	snapshot?(): Promise<FokosSnapshotHandle>;
	onNextSessionRestore?(snapshot: FokosSnapshotHandle, options: { kvData: Record<string, unknown> }): Promise<string>;
};

export function makeSnapshotStorage(storage: DurableObjectStorage): FokosSnapshotStorage {
	const platform = storage as unknown as PlatformSnapshotStorage;
	// Only in memory: the platform can give snapshots to this object later.
	let unsupported = false;
	const attempt = async <T>(call: () => Promise<T>): Promise<T> => {
		try {
			return await call();
		} catch (error) {
			// The platform gives no error code for a back-end without snapshots.
			unsupported ||= String(error).includes("storage back-end does not implement");
			throw error;
		}
	};
	return {
		canSnapshot: () => !unsupported && typeof platform.snapshot === "function" && typeof platform.onNextSessionRestore === "function",
		snapshot: () =>
			attempt(async () => {
				// Both calls make sure that each earlier write is committed, so the snapshot has it.
				await storage.sync();
				await storage.getCurrentBookmark();
				return await platform.snapshot!();
			}),
		scheduleRestore: (snapshot, kvData) => attempt(async () => await platform.onNextSessionRestore!(snapshot, { kvData })),
	};
}
