import * as v from "valibot";
import { FokosDB, type FokosDBOptions, type RangeSplitConditions, type SplitConditions } from "fokosdb/client";
import type { CounterOps } from "./counters/operations.js";

/** The Hono environment of the `/api` routes. */
export type AppEnv = { Bindings: Env; Variables: { dbItemMeta?: object } };

const SplitConditionsSchema = v.object({
	maxSizeMb: v.optional(v.number()),
});

/** The delimiter is a string only, because JSON has no byte array. */
const RangeSplitConditionsSchema = v.object({
	...SplitConditionsSchema.entries,
	boundaryRestriction: v.optional(v.object({ kind: v.literal("delimiter"), delimiter: v.string(), depth: v.number() })),
});

export const PartitionOptionsSchema = v.optional(
	v.object({
		rootTreesN: v.optional(v.number()),
		hashSplitN: v.optional(v.number()),
		rangeSplitN: v.optional(v.number()),
		hashSplitConditions: v.optional(SplitConditionsSchema),
		rangeSplitConditions: v.optional(RangeSplitConditionsSchema),
	}),
);

const DEFAULT_PARTITION_OPTIONS = {
	rootTreesN: 10,
	hashSplitN: 4,
	rangeSplitN: 4,
	hashSplitConditions: { maxSizeMb: 500 } as SplitConditions,
	rangeSplitConditions: { maxSizeMb: 500 } as RangeSplitConditions,
};

export type PartitionOptionsInput = v.InferOutput<typeof PartitionOptionsSchema>;

/** The client of a table of `CUSTOM_PARTITION_DO`, whose class has the custom operations of `CounterOps`. */
export function makeFokosDB(
	env: Env,
	tableName: string,
	partitionOptions?: PartitionOptionsInput,
	clientOptions?: Pick<FokosDBOptions, "retry" | "partitionMigratingRetryDeadlineMs">,
): FokosDB<CounterOps> {
	return new FokosDB<CounterOps>({
		...clientOptions,
		table: {
			name: tableName,
			rootTreesN: partitionOptions?.rootTreesN ?? DEFAULT_PARTITION_OPTIONS.rootTreesN,
			hashSplitN: partitionOptions?.hashSplitN ?? DEFAULT_PARTITION_OPTIONS.hashSplitN,
		},
		rangeSplitN: partitionOptions?.rangeSplitN ?? DEFAULT_PARTITION_OPTIONS.rangeSplitN,
		hashSplitConditions: partitionOptions?.hashSplitConditions ?? DEFAULT_PARTITION_OPTIONS.hashSplitConditions,
		// The client refuses a `boundaryRestriction` with no `maxSizeMb`, so the schema does not check it.
		rangeSplitConditions:
			(partitionOptions?.rangeSplitConditions as RangeSplitConditions) ?? DEFAULT_PARTITION_OPTIONS.rangeSplitConditions,
		namespaces: {
			partitions: env.CUSTOM_PARTITION_DO,
			transactionCoordinators: env.TRANSACTION_COORDINATOR_DO,
			admin: env.FOKOS_ADMIN_DO,
		},
		topologyEntrypoint: "FokosDBTopologyCache",
	});
}
