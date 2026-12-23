/** A `FokosDBMaterializationDO` that uses the fake snapshot API of `fake-snapshots.ts`, with one push target. */
import type { FokosRuntimeConfigOverrides } from "../../src/sharding/runtime-config.js";
import { FokosDBMaterializationDO } from "../../src/server/materialization/do-materialization.js";
import type { FokosTargetDefinition, PushTargetBatch, PushTargetResult } from "../../src/server/materialization/targets.js";
import type { MaterializationDOConfigOverrides } from "../../src/server/host-config.js";
import { installSnapshotControls, SMALL_TRIM, snapshotTestSettings } from "./snapshot-controls.js";

/** The push target of the tests, by table name. A table with no entry applies each item. */
export const pushSinks = new Map<string, (batch: PushTargetBatch) => Promise<PushTargetResult[]> | PushTargetResult[]>();

export class SnapshotMaterializationDO extends FokosDBMaterializationDO {
	constructor(ctx: DurableObjectState, env: Env) {
		installSnapshotControls(ctx);
		super(ctx, env);
	}

	protected override fokosRuntimeConfig(): FokosRuntimeConfigOverrides {
		return snapshotTestSettings.get(this.ctx.id.name!)?.runtimeConfig ?? SMALL_TRIM;
	}

	protected override fokosConfig(): MaterializationDOConfigOverrides {
		return { targetRunner: { probeIntervalMs: 20 } };
	}

	protected override fokosTargets(): readonly FokosTargetDefinition[] {
		return [{ kind: "push_sink", targetId: "sink", binding: "SINK", method: "push" }];
	}

	protected override fokosPushTargetBinding(): unknown {
		return {
			push: async (batch: PushTargetBatch) =>
				(await pushSinks.get(batch.tableName)?.(batch)) ?? batch.items.map(() => ({ outcome: "applied" }) as const),
		};
	}
}
