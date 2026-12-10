import * as v from "valibot";
import { FokosDB, type SplitConditions } from "fokosdb/client";
import type { CounterOps } from "./counters/operations.js";

/** The Hono environment of the `/api` routes. */
export type AppEnv = { Bindings: Env; Variables: { dbItemMeta?: object } };

const SplitConditionsSchema = v.object({
	maxSizeMb: v.optional(v.number()),
});

export const PartitionOptionsSchema = v.optional(
	v.object({
		rootTreesN: v.optional(v.number()),
		hashSplitN: v.optional(v.number()),
		rangeSplitN: v.optional(v.number()),
		hashSplitConditions: v.optional(SplitConditionsSchema),
		rangeSplitConditions: v.optional(SplitConditionsSchema),
	}),
);

const DEFAULT_PARTITION_OPTIONS = {
	rootTreesN: 10,
	hashSplitN: 4,
	rangeSplitN: 4,
	hashSplitConditions: { maxSizeMb: 500 } as SplitConditions,
	rangeSplitConditions: { maxSizeMb: 500 } as SplitConditions,
};

export type PartitionOptionsInput = v.InferOutput<typeof PartitionOptionsSchema>;

/** The client of a table of `CUSTOM_PARTITION_DO`, whose class has the custom operations of `CounterOps`. */
export function makeFokosDB(env: Env, tableName: string, partitionOptions?: PartitionOptionsInput): FokosDB<CounterOps> {
	return new FokosDB<CounterOps>({
		table: {
			name: tableName,
			rootTreesN: partitionOptions?.rootTreesN ?? DEFAULT_PARTITION_OPTIONS.rootTreesN,
			hashSplitN: partitionOptions?.hashSplitN ?? DEFAULT_PARTITION_OPTIONS.hashSplitN,
		},
		rangeSplitN: partitionOptions?.rangeSplitN ?? DEFAULT_PARTITION_OPTIONS.rangeSplitN,
		hashSplitConditions: partitionOptions?.hashSplitConditions ?? DEFAULT_PARTITION_OPTIONS.hashSplitConditions,
		rangeSplitConditions: partitionOptions?.rangeSplitConditions ?? DEFAULT_PARTITION_OPTIONS.rangeSplitConditions,
		namespaces: {
			partitions: env.CUSTOM_PARTITION_DO,
			transactionCoordinators: env.TRANSACTION_COORDINATOR_DO,
			admin: env.FOKOS_ADMIN_DO,
		},
		topologyEntrypoint: "FokosDBTopologyCache",
	});
}
