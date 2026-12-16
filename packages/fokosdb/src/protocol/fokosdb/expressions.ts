/**
 * The expression trees of a condition, an update, a projection, and a query plan, and the positional
 * row of a projection. Only a partition compiles an expression tree.
 */
import type { JsonValue } from "./json.js";

export const EXPRESSION_NATIVE_TYPES = ["missing", "null", "boolean", "number", "text", "bytes", "array", "object"] as const;

export type ExpressionNativeType = (typeof EXPRESSION_NATIVE_TYPES)[number];

export type ExpressionReference =
	| { ref: "hashKey" }
	| { ref: "sortKey" }
	| { ref: "version" }
	| { ref: "ttlAt" }
	| { ref: "data"; path?: string };

export type ExpressionValue = { val: JsonValue } | { b64: string } | ExpressionReference | { fn: string; args: readonly ExpressionValue[] };

export type ConditionExpression =
	| { op: "true" | "false" }
	| {
			op: "eq" | "ne" | "lt" | "lte" | "gt" | "gte";
			args: readonly [left: ExpressionValue, right: ExpressionValue];
	  }
	| {
			op: "between";
			args: readonly [value: ExpressionValue, lower: ExpressionValue, upper: ExpressionValue];
	  }
	| {
			op: "in";
			args: readonly [value: ExpressionValue, ...choices: ExpressionValue[]];
	  }
	| {
			op: "and" | "or";
			args: readonly ConditionExpression[];
	  }
	| { op: "not"; args: readonly [condition: ConditionExpression] }
	| { op: "exists" | "not_exists"; args: readonly [reference: ExpressionReference] }
	| {
			op: "begins_with";
			args: readonly [value: ExpressionValue, prefix: ExpressionValue];
	  }
	| {
			op: "contains";
			args: readonly [value: ExpressionValue, search: ExpressionValue];
	  };

export type ProjectionExpression = {
	expr: ExpressionValue;
	as?: string;
};

/**
 * What an update action writes: a JSON path of the item data, or the TTL of the item. A `set` of
 * `ttlAt` needs an integer greater than zero, and a `remove` of `ttlAt` clears the TTL.
 */
export type UpdateTarget = { ref: "data"; path: string } | { ref: "ttlAt" };

export type UpdateAction = { action: "set"; target: UpdateTarget; value: ExpressionValue } | { action: "remove"; target: UpdateTarget };

export type UpdateExpression = readonly UpdateAction[];

/** The filter and the projection of a query request. A request carries one of them or both. */
export type QueryExpressions = { filter?: ConditionExpression; projection?: readonly ProjectionExpression[] };

export type ProjectedWireCell = undefined | null | boolean | number | string | Uint8Array | { json: string };

export type ProjectedWireRow = ProjectedWireCell[];
