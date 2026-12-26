import * as v from "valibot";
import type {
	ConditionExpression,
	ExpressionReference,
	ExpressionValue,
	JsonValue,
	ProjectionExpression,
	UpdateAction,
	UpdateExpression,
	UpdateTarget,
} from "fokosdb/client";
import { PartitionOptionsSchema } from "../shared.js";

const JsonValueSchema: v.GenericSchema<JsonValue> = v.lazy(() =>
	v.union([v.string(), v.number(), v.boolean(), v.null(), v.array(JsonValueSchema), v.record(v.string(), JsonValueSchema)]),
);

const ExpressionReferenceSchema: v.GenericSchema<ExpressionReference> = v.union([
	v.strictObject({ ref: v.literal("hashKey") }),
	v.strictObject({ ref: v.literal("sortKey") }),
	v.strictObject({ ref: v.literal("version") }),
	v.strictObject({ ref: v.literal("ttlAt") }),
	v.strictObject({ ref: v.literal("data"), path: v.optional(v.string()) }),
]);

const ExpressionValueSchema: v.GenericSchema<ExpressionValue> = v.lazy(() =>
	v.union([
		v.strictObject({ val: JsonValueSchema }),
		v.strictObject({ b64: v.string() }),
		ExpressionReferenceSchema,
		v.strictObject({ fn: v.string(), args: v.array(ExpressionValueSchema) }),
	]),
);

const ConditionExpressionSchema: v.GenericSchema<ConditionExpression> = v.lazy(() =>
	v.variant("op", [
		v.strictObject({
			op: v.union([v.literal("eq"), v.literal("ne"), v.literal("lt"), v.literal("lte"), v.literal("gt"), v.literal("gte")]),
			args: v.tuple([ExpressionValueSchema, ExpressionValueSchema]),
		}),
		v.strictObject({ op: v.literal("between"), args: v.tuple([ExpressionValueSchema, ExpressionValueSchema, ExpressionValueSchema]) }),
		v.strictObject({ op: v.literal("in"), args: v.tupleWithRest([ExpressionValueSchema], ExpressionValueSchema) }),
		v.strictObject({
			op: v.union([v.literal("and"), v.literal("or")]),
			args: v.array(v.lazy(() => ConditionExpressionSchema)),
		}),
		v.strictObject({ op: v.literal("not"), args: v.tuple([v.lazy(() => ConditionExpressionSchema)]) }),
		v.strictObject({
			op: v.union([v.literal("exists"), v.literal("not_exists")]),
			args: v.tuple([ExpressionReferenceSchema]),
		}),
		v.strictObject({
			op: v.union([v.literal("begins_with"), v.literal("contains")]),
			args: v.tuple([ExpressionValueSchema, ExpressionValueSchema]),
		}),
	]),
);

const ProjectionEntrySchema: v.GenericSchema<ProjectionExpression> = v.strictObject({
	expr: ExpressionValueSchema,
	as: v.optional(v.string()),
});

const ReturnValuesOnConditionCheckFailureSchema = v.optional(v.picklist(["none", "all_old"]));
const ReturnValuesSchema = v.optional(v.picklist(["none", "all_old"]));
const UpdateReturnValuesSchema = v.optional(v.picklist(["none", "all_old", "all_new"]));

export const PutItemBodySchema = v.strictObject({
	hashKey: v.string(),
	sortKey: v.optional(v.string()),
	ttlAt: v.optional(v.number()),
	data: v.string(),
	condition: v.optional(ConditionExpressionSchema),
	returnValuesOnConditionCheckFailure: ReturnValuesOnConditionCheckFailureSchema,
	returnValues: ReturnValuesSchema,
	partitionOptions: PartitionOptionsSchema,
});

export const GetItemBodySchema = v.object({
	hashKey: v.string(),
	sortKey: v.optional(v.string()),
	projection: v.optional(v.array(ProjectionEntrySchema)),
	partitionOptions: PartitionOptionsSchema,
});

export const DeleteItemBodySchema = v.strictObject({
	hashKey: v.string(),
	sortKey: v.optional(v.string()),
	condition: v.optional(ConditionExpressionSchema),
	returnValuesOnConditionCheckFailure: ReturnValuesOnConditionCheckFailureSchema,
	returnValues: ReturnValuesSchema,
	partitionOptions: PartitionOptionsSchema,
});

const UpdateTargetSchema: v.GenericSchema<UpdateTarget> = v.union([
	v.strictObject({ ref: v.literal("data"), path: v.string() }),
	v.strictObject({ ref: v.literal("ttlAt") }),
]);

const UpdateActionSchema: v.GenericSchema<UpdateAction> = v.variant("action", [
	v.strictObject({
		action: v.literal("set"),
		target: UpdateTargetSchema,
		value: ExpressionValueSchema,
	}),
	v.strictObject({
		action: v.literal("remove"),
		target: UpdateTargetSchema,
	}),
]);

const UpdateExpressionSchema: v.GenericSchema<UpdateExpression> = v.array(UpdateActionSchema);

export const UpdateItemBodySchema = v.strictObject({
	hashKey: v.string(),
	sortKey: v.optional(v.string()),
	update: UpdateExpressionSchema,
	ttlAt: v.optional(v.number()),
	condition: v.optional(ConditionExpressionSchema),
	returnValuesOnConditionCheckFailure: ReturnValuesOnConditionCheckFailureSchema,
	returnValues: UpdateReturnValuesSchema,
	partitionOptions: PartitionOptionsSchema,
});

// Mirrors the `TransactWriteItem` union. `strictObject` turns a field belonging to another variant —
// data on a delete — into a 400 that names it, instead of silently stripping it.
const TransactWriteItemBodySchema = v.variant("operation", [
	v.strictObject({
		operation: v.literal("put"),
		hashKey: v.string(),
		sortKey: v.optional(v.string()),
		data: v.string(),
		ttlAt: v.optional(v.number()),
		condition: v.optional(ConditionExpressionSchema),
	}),
	v.strictObject({
		operation: v.literal("delete"),
		hashKey: v.string(),
		sortKey: v.optional(v.string()),
		condition: v.optional(ConditionExpressionSchema),
	}),
	v.strictObject({
		operation: v.literal("check"),
		hashKey: v.string(),
		sortKey: v.optional(v.string()),
		condition: ConditionExpressionSchema,
	}),
	v.strictObject({
		operation: v.literal("update"),
		hashKey: v.string(),
		sortKey: v.optional(v.string()),
		update: UpdateExpressionSchema,
		ttlAt: v.optional(v.number()),
		condition: v.optional(ConditionExpressionSchema),
	}),
]);

export const TransactWriteItemsBodySchema = v.object({
	items: v.array(TransactWriteItemBodySchema),
	clientRequestToken: v.optional(v.string()),
	executionMode: v.optional(v.picklist(["standard", "ordered_per_item"])),
	partitionOptions: PartitionOptionsSchema,
});

export const TransactGetItemsBodySchema = v.object({
	items: v.array(
		v.object({ hashKey: v.string(), sortKey: v.optional(v.string()), projection: v.optional(v.array(ProjectionEntrySchema)) }),
	),
	partitionOptions: PartitionOptionsSchema,
});

export const BatchGetItemsBodySchema = v.object({
	items: v.array(
		v.strictObject({ hashKey: v.string(), sortKey: v.optional(v.string()), projection: v.optional(v.array(ProjectionEntrySchema)) }),
	),
	projection: v.optional(v.array(ProjectionEntrySchema)),
	maxResponseBytes: v.optional(v.pipe(v.number(), v.integer(), v.minValue(1))),
	partitionOptions: PartitionOptionsSchema,
});

// Mirrors the `BatchWriteItem` union: a batch write has no update.
export const BatchWriteItemsBodySchema = v.object({
	items: v.array(
		v.variant("operation", [
			v.strictObject({
				operation: v.literal("put"),
				hashKey: v.string(),
				sortKey: v.optional(v.string()),
				data: v.string(),
				ttlAt: v.optional(v.number()),
				condition: v.optional(ConditionExpressionSchema),
				returnValuesOnConditionCheckFailure: ReturnValuesOnConditionCheckFailureSchema,
			}),
			v.strictObject({
				operation: v.literal("delete"),
				hashKey: v.string(),
				sortKey: v.optional(v.string()),
				condition: v.optional(ConditionExpressionSchema),
				returnValuesOnConditionCheckFailure: ReturnValuesOnConditionCheckFailureSchema,
			}),
		]),
	),
	partitionOptions: PartitionOptionsSchema,
});

// FIXME: the HTTP API only accepts string keys; support Uint8Array (binary) keys via a
// keyEncoding discriminator or base64-encoded binary form.

// `strictObject` refuses an unknown field. `v.object` drops it, so a misspelled bound would silently
// select more items, and a delete would then delete them.
const SortKeyBoundSchema = v.strictObject({ value: v.string(), inclusive: v.boolean() });
const SortKeyConditionSchema = v.variant("op", [
	v.strictObject({ op: v.picklist(["eq", "lt", "lte", "gt", "gte"]), value: v.string() }),
	v.strictObject({ op: v.literal("between"), lower: v.string(), upper: v.string() }),
	v.strictObject({ op: v.literal("begins_with"), prefix: v.string() }),
	v.strictObject({ op: v.literal("range"), lower: v.optional(SortKeyBoundSchema), upper: v.optional(SortKeyBoundSchema) }),
]);
const QueriesSchema = v.array(
	v.strictObject({
		hashKey: v.string(),
		sortKeyCondition: v.optional(SortKeyConditionSchema),
		scanIndexForward: v.optional(v.boolean()),
	}),
);

const PositiveIntSchema = v.pipe(v.number(), v.integer(), v.minValue(1));

export const QueryItemsBodySchema = v.object({
	queries: QueriesSchema,
	limit: v.optional(PositiveIntSchema),
	maxResponseBytes: v.optional(PositiveIntSchema),
	cursor: v.optional(v.string()),
	select: v.optional(v.union([v.literal("projection"), v.literal("count")])),
	filter: v.optional(ConditionExpressionSchema),
	projection: v.optional(v.array(ProjectionEntrySchema)),
	partitionOptions: PartitionOptionsSchema,
});

// One page of a delete. `strictObject` is important here: without it, a body with a misspelled `filter`
// would delete each item that `queries` select.
export const DeleteItemsByQueryBodySchema = v.strictObject({
	queries: QueriesSchema,
	filter: v.optional(ConditionExpressionSchema),
	limit: v.optional(PositiveIntSchema),
	cursor: v.optional(v.string()),
	partitionOptions: PartitionOptionsSchema,
});
