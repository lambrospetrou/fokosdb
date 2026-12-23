/** A `FokosDBTransactionCoordinatorDO` that uses the fake snapshot API of `fake-snapshots.ts`. */
import type { FokosRuntimeConfigOverrides } from "../../src/sharding/runtime-config.js";
import { FokosDBTransactionCoordinatorDO } from "../../src/server/do-transaction-coordinator.js";
import type { TransactionCoordinatorDOConfigOverrides } from "../../src/server/host-config.js";
import { installSnapshotControls, SMALL_TRIM, snapshotTestSettings } from "./snapshot-controls.js";

export class SnapshotTransactionCoordinatorDO extends FokosDBTransactionCoordinatorDO {
	constructor(ctx: DurableObjectState, env: Env) {
		installSnapshotControls(ctx);
		super(ctx, env);
	}

	protected override fokosRuntimeConfig(): FokosRuntimeConfigOverrides {
		return snapshotTestSettings.get(this.ctx.id.name!)?.runtimeConfig ?? SMALL_TRIM;
	}

	/**
	 * A small batch, so that a deletion of copied rows needs more than one step. A short recovery step, so that
	 * a participant that refuses each call does not hold the step of the split for seconds.
	 */
	protected override fokosConfig(): TransactionCoordinatorDOConfigOverrides {
		return { sweepBatchRows: 2, alarmRecoveryBudgetMs: 100 };
	}
}
