import { FokosShardingAutoAdminDO, type FokosTopologyKeeper, type FokosTopologyKeeperOptions } from "../../src/sharding/index-server.js";

/** The test build delay: short, so a test waits little for a build. */
export const TEST_BUILD_DELAY_MS = 50;

/** A short topology refresh time: a test waits little for a new topology, but a refresh is not instant. */
export const TEST_TOPOLOGY_REFRESH_MS = 1_000;

/** `FokosShardingAutoAdminDO` with a short build delay. A test reaches the keeper through `runInDurableObject`. */
export class TestTopologyAdminDO extends FokosShardingAutoAdminDO<Env> {
	protected keeperOptions(): Omit<FokosTopologyKeeperOptions, "scheduleBuild" | "platform"> {
		return { buildDelayMs: TEST_BUILD_DELAY_MS };
	}

	/** The keeper, for a test that calls it directly inside the object. */
	get testKeeper(): FokosTopologyKeeper {
		return this.keeper;
	}
}
