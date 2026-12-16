import type { JsonValue } from "../../protocol/fokosdb/json.js";
import type { DataKind } from "../../protocol/fokosdb/items.js";
import type { ExpressionLimitName } from "./limits.js";
import type { ConditionExpression, ProjectionExpression, QueryExpressions, UpdateExpression } from "../../protocol/fokosdb/expressions.js";

// Each function below returns its argument. A test writes an expression tree in place, and the
// parameter type keeps the literal types of the tree.
export const conditionTree = (condition: ConditionExpression): ConditionExpression => condition;
export const updateTree = (update: UpdateExpression): UpdateExpression => update;
export const projectionTree = (projection: readonly ProjectionExpression[]): readonly ProjectionExpression[] => projection;
export const queryTree = (query: QueryExpressions): QueryExpressions => query;

export type ExpressionSemanticItem = {
	hashKey: string | Uint8Array;
	sortKey?: string | Uint8Array;
	v: number;
	ttlAt?: number;
	data: string | Uint8Array | JsonValue;
	kind: DataKind;
};

export type ConditionSemanticFixture = {
	name: string;
	item: ExpressionSemanticItem | null;
	condition: ConditionExpression;
	expected: boolean;
};

export type ProjectionPresenceFixture = {
	name: string;
	item: ExpressionSemanticItem;
	projection: ProjectionExpression;
	expected: { present: false } | { present: true; value: JsonValue | Uint8Array };
};

export type ExpressionLimitFixture = {
	name: ExpressionLimitName;
	atLimit: number;
	aboveLimit: number;
};

const jsonItem = (data: JsonValue): ExpressionSemanticItem => ({ hashKey: "hk", v: 1, data, kind: "json" });
const textItem: ExpressionSemanticItem = { hashKey: "hk", v: 1, data: "text", kind: "text" };
const bytesItem: ExpressionSemanticItem = { hashKey: new Uint8Array([1]), v: 1, data: new Uint8Array([2]), kind: "bytes" };

export const MISSING_NULL_SEMANTIC_FIXTURES = [
	{ name: "true is true for a missing item", item: null, condition: { op: "true" }, expected: true },
	{ name: "false is false for a missing item", item: null, condition: { op: "false" }, expected: false },
	{ name: "true is true for an item", item: textItem, condition: { op: "true" }, expected: true },
	{ name: "false is false for an item", item: textItem, condition: { op: "false" }, expected: false },
	{
		name: "exists is false for a missing item",
		item: null,
		condition: { op: "exists", args: [{ ref: "hashKey" }] },
		expected: false,
	},
	{
		name: "not_exists is true for a missing item",
		item: null,
		condition: { op: "not_exists", args: [{ ref: "hashKey" }] },
		expected: true,
	},
	{
		name: "null does not equal a missing item reference",
		item: null,
		condition: { op: "eq", args: [{ ref: "data" }, { val: null }] },
		expected: false,
	},
	{
		name: "an absent sort key is missing",
		item: textItem,
		condition: { op: "not_exists", args: [{ ref: "sortKey" }] },
		expected: true,
	},
	{
		name: "an absent TTL is missing",
		item: textItem,
		condition: { op: "not_exists", args: [{ ref: "ttlAt" }] },
		expected: true,
	},
	{
		name: "a JSON path on text data is missing",
		item: textItem,
		condition: { op: "not_exists", args: [{ ref: "data", path: "$.value" }] },
		expected: true,
	},
	{
		name: "a JSON path on byte data is missing",
		item: bytesItem,
		condition: { op: "not_exists", args: [{ ref: "data", path: "$.value" }] },
		expected: true,
	},
	{
		name: "exists is true for JSON null",
		item: jsonItem({ value: null }),
		condition: { op: "exists", args: [{ ref: "data", path: "$.value" }] },
		expected: true,
	},
	{
		name: "not_exists is false for JSON null",
		item: jsonItem({ value: null }),
		condition: { op: "not_exists", args: [{ ref: "data", path: "$.value" }] },
		expected: false,
	},
	{
		name: "JSON null equals null",
		item: jsonItem({ value: null }),
		condition: { op: "eq", args: [{ ref: "data", path: "$.value" }, { val: null }] },
		expected: true,
	},
	{
		name: "exists is false for a missing JSON path",
		item: jsonItem({}),
		condition: { op: "exists", args: [{ ref: "data", path: "$.value" }] },
		expected: false,
	},
	{
		name: "not_exists is true for a missing JSON path",
		item: jsonItem({}),
		condition: { op: "not_exists", args: [{ ref: "data", path: "$.value" }] },
		expected: true,
	},
	{
		name: "null does not equal a missing JSON path",
		item: jsonItem({}),
		condition: { op: "eq", args: [{ ref: "data", path: "$.value" }, { val: null }] },
		expected: false,
	},
] as const satisfies readonly ConditionSemanticFixture[];

export const PROJECTION_PRESENCE_FIXTURES = [
	{
		name: "a direct projection omits a missing path",
		item: jsonItem({}),
		projection: { expr: { ref: "data", path: "$.value" } },
		expected: { present: false },
	},
	{
		name: "a direct projection includes JSON null",
		item: jsonItem({ value: null }),
		projection: { expr: { ref: "data", path: "$.value" } },
		expected: { present: true, value: null },
	},
	{
		name: "a direct projection includes a JSON Boolean",
		item: jsonItem({ value: true }),
		projection: { expr: { ref: "data", path: "$.value" } },
		expected: { present: true, value: true },
	},
	{
		name: "a direct projection includes a nested object",
		item: jsonItem({ value: { a: 1 } }),
		projection: { expr: { ref: "data", path: "$.value" } },
		expected: { present: true, value: { a: 1 } },
	},
	{
		name: "a direct projection omits a path on text data",
		item: textItem,
		projection: { expr: { ref: "data", path: "$.value" } },
		expected: { present: false },
	},
	{
		name: "a direct projection omits an absent TTL",
		item: textItem,
		projection: { expr: { ref: "ttlAt" } },
		expected: { present: false },
	},
	{
		name: "a direct projection includes a TTL",
		item: { ...textItem, ttlAt: 2_000_000_000 },
		projection: { expr: { ref: "ttlAt" } },
		expected: { present: true, value: 2_000_000_000 },
	},
] as const satisfies readonly ProjectionPresenceFixture[];

export const VALID_CONDITION_SHAPE_FIXTURES = [
	{ name: "true", condition: { op: "true" } },
	{ name: "false", condition: { op: "false" } },
	{ name: "not true", condition: { op: "not", args: [{ op: "true" }] } },
	{ name: "and with false", condition: { op: "and", args: [{ op: "false" }, { op: "exists", args: [{ ref: "version" }] }] } },
	{ name: "eq", condition: { op: "eq", args: [{ ref: "version" }, { val: 1 }] } },
	{ name: "ne", condition: { op: "ne", args: [{ ref: "version" }, { val: 1 }] } },
	{ name: "lt", condition: { op: "lt", args: [{ ref: "version" }, { val: 1 }] } },
	{ name: "lte", condition: { op: "lte", args: [{ ref: "version" }, { val: 1 }] } },
	{ name: "gt", condition: { op: "gt", args: [{ ref: "version" }, { val: 1 }] } },
	{ name: "gte", condition: { op: "gte", args: [{ ref: "version" }, { val: 1 }] } },
	{ name: "between", condition: { op: "between", args: [{ ref: "version" }, { val: 1 }, { val: 3 }] } },
	{ name: "in without a choice", condition: { op: "in", args: [{ ref: "version" }] } },
	{ name: "in with one choice", condition: { op: "in", args: [{ ref: "version" }, { val: 1 }] } },
	{ name: "and with no conditions", condition: { op: "and", args: [] } },
	{ name: "and with one condition", condition: { op: "and", args: [{ op: "exists", args: [{ ref: "version" }] }] } },
	{ name: "or with no conditions", condition: { op: "or", args: [] } },
	{ name: "or with one condition", condition: { op: "or", args: [{ op: "exists", args: [{ ref: "version" }] }] } },
	{
		name: "and with two conditions",
		condition: {
			op: "and",
			args: [
				{ op: "gte", args: [{ ref: "version" }, { val: 1 }] },
				{ op: "lte", args: [{ ref: "version" }, { val: 3 }] },
			],
		},
	},
	{
		name: "or with two conditions",
		condition: {
			op: "or",
			args: [
				{ op: "eq", args: [{ ref: "version" }, { val: 1 }] },
				{ op: "eq", args: [{ ref: "version" }, { val: 2 }] },
			],
		},
	},
	{ name: "not", condition: { op: "not", args: [{ op: "exists", args: [{ ref: "ttlAt" }] }] } },
	{ name: "exists", condition: { op: "exists", args: [{ ref: "data", path: "$.value" }] } },
	{ name: "not_exists", condition: { op: "not_exists", args: [{ ref: "sortKey" }] } },
	{ name: "begins_with", condition: { op: "begins_with", args: [{ ref: "data" }, { val: "prefix" }] } },
	{ name: "contains", condition: { op: "contains", args: [{ ref: "data", path: "$.tags" }, { val: "tag" }] } },
] as const satisfies readonly { name: string; condition: ConditionExpression }[];

export const INVALID_CONDITION_SHAPE_FIXTURES = [
	{ name: "null root", condition: null },
	{ name: "unknown operator", condition: { op: "unknown", args: [] } },
	{ name: "unknown condition field", condition: { op: "exists", args: [{ ref: "version" }], extra: true } },
	{ name: "true with empty args", condition: { op: "true", args: [] } },
	{ name: "false with empty args", condition: { op: "false", args: [] } },
	{ name: "true with an argument", condition: { op: "true", args: [{ val: true }] } },
	{ name: "false with an unknown field", condition: { op: "false", extra: true } },
	{ name: "a Boolean op", condition: { op: true } },
	{ name: "comparison with one argument", condition: { op: "eq", args: [{ ref: "version" }] } },
	{ name: "comparison with three arguments", condition: { op: "eq", args: [{ ref: "version" }, { val: 1 }, { val: 2 }] } },
	{ name: "between with two arguments", condition: { op: "between", args: [{ ref: "version" }, { val: 1 }] } },
	{ name: "between with four arguments", condition: { op: "between", args: [{ ref: "version" }, { val: 1 }, { val: 2 }, { val: 3 }] } },
	{ name: "in without a value", condition: { op: "in", args: [] } },
	{ name: "not with no condition", condition: { op: "not", args: [] } },
	{
		name: "not with two conditions",
		condition: {
			op: "not",
			args: [
				{ op: "exists", args: [{ ref: "version" }] },
				{ op: "exists", args: [{ ref: "ttlAt" }] },
			],
		},
	},
	{ name: "exists with no reference", condition: { op: "exists", args: [] } },
	{ name: "exists with two references", condition: { op: "exists", args: [{ ref: "version" }, { ref: "ttlAt" }] } },
	{ name: "not_exists with no reference", condition: { op: "not_exists", args: [] } },
	{ name: "not_exists with two references", condition: { op: "not_exists", args: [{ ref: "version" }, { ref: "ttlAt" }] } },
	{ name: "exists with a value", condition: { op: "exists", args: [{ val: 1 }] } },
	{ name: "begins_with with one argument", condition: { op: "begins_with", args: [{ ref: "data" }] } },
	{ name: "begins_with with three arguments", condition: { op: "begins_with", args: [{ ref: "data" }, { val: "a" }, { val: "b" }] } },
	{ name: "contains with one argument", condition: { op: "contains", args: [{ ref: "data" }] } },
	{ name: "contains with three arguments", condition: { op: "contains", args: [{ ref: "data" }, { val: "a" }, { val: "b" }] } },
] as const satisfies readonly { name: string; condition: unknown }[];

export const EXPRESSION_LIMIT_FIXTURES = [
	{ name: "operatorsAndFunctions", atLimit: 300, aboveLimit: 301 },
	{ name: "astDepth", atLimit: 32, aboveLimit: 33 },
	{ name: "jsonPathDereferences", atLimit: 32, aboveLimit: 33 },
	{ name: "inChoices", atLimit: 100, aboveLimit: 101 },
	{ name: "projectionEntries", atLimit: 48, aboveLimit: 49 },
	{ name: "functionArguments", atLimit: 32, aboveLimit: 33 },
	{ name: "patternBytes", atLimit: 50, aboveLimit: 51 },
	{ name: "projectionAliasBytes", atLimit: 256, aboveLimit: 257 },
	{ name: "jsonPathBytes", atLimit: 4 * 1024, aboveLimit: 4 * 1024 + 1 },
	{ name: "canonicalPayloadBytes", atLimit: 512 * 1024, aboveLimit: 512 * 1024 + 1 },
] as const satisfies readonly ExpressionLimitFixture[];
