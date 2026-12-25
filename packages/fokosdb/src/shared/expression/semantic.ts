import type { JsonPrimitive } from "../../protocol/fokosdb/json.js";
import { getActionDefinition } from "./action-registry.js";
import { decodeByteLiteral } from "./byte-literal.js";
import { ExpressionError } from "./errors.js";
import { EXPRESSION_LIMITS } from "./limits.js";
import { validateScalarLiteral } from "./literal.js";
import {
	type ExpressionContext,
	type ValueFacts,
	EXPRESSION_CONTEXT_ALL,
	arraySearchTypes,
	booleanValue,
	byteLiteralValue,
	dataPathValue,
	dataValue,
	emptyTextValue,
	equalityTypes,
	getOperationDefinition,
	hashKeyValue,
	matchesContext,
	nullValue,
	numberValue,
	orderedTypes,
	prefixTypes,
	sortKeyValue,
	textValue,
	ttlValue,
	versionValue,
} from "./operation-registry.js";
import { type PathSegment, isParentPath, pathsEqual, validateReadJsonPath, validateWriteJsonPath } from "./path.js";
import { EXPRESSION_NATIVE_TYPES, type ExpressionNativeType } from "../../protocol/fokosdb/expressions.js";
import { utf8ByteLength, utf8WithinLimit } from "./utf8.js";

export const EXPRESSION_REQUIRED_COLUMNS = ["hk", "sk", "v", "ttl_epoch_utc_seconds", "data_kind", "data"] as const;

export type ExpressionRequiredColumn = (typeof EXPRESSION_REQUIRED_COLUMNS)[number];

export type ExpressionValueAnalysis = {
	nativeTypes: readonly ExpressionNativeType[];
	requiredColumns: readonly ExpressionRequiredColumn[];
};

export type ConditionExpressionAnalysis = {
	requiredColumns: readonly ExpressionRequiredColumn[];
};

export type UpdateExpressionAnalysis = {
	requiredColumns: readonly ExpressionRequiredColumn[];
};

export type ProjectionExpressionAnalysis = {
	names: readonly string[];
	requiredColumns: readonly ExpressionRequiredColumn[];
};

type AnalysisContext = {
	operatorsAndFunctions: number;
	/** The UTF-8 bytes of all text literals and all base64 literals of the expression. */
	literalBytes: number;
	requiredColumns: Set<ExpressionRequiredColumn>;
	expressionContext: ExpressionContext;
	/** True when `{ ref: "element" }` is a value of the expression. */
	element: boolean;
};

export function analyzeExpressionValue(expression: unknown, expressionContext: ExpressionContext = "condition"): ExpressionValueAnalysis {
	const context = createContext(expressionContext);
	const facts = analyzeValue(expression, 1, context);
	return { nativeTypes: orderedTypesFrom(facts.types), requiredColumns: requiredColumnsFrom(context) };
}

export function validateConditionExpression(
	expression: unknown,
	expressionContext: ExpressionContext = "condition",
): ConditionExpressionAnalysis {
	const context = createContext(expressionContext);
	analyzeCondition(expression, 1, context);
	return { requiredColumns: requiredColumnsFrom(context) };
}

export function validateUpdateExpression(expression: unknown): UpdateExpressionAnalysis {
	const context = createContext("update-value");
	analyzeUpdate(expression, context);
	return { requiredColumns: requiredColumnsFrom(context) };
}

/**
 * Validates a projection list and resolves the output name of every entry.
 *
 * One analysis context serves the whole list, so the operator and function budget counts across
 * entries, exactly as it does across the actions of one update. Each entry runs `analyzeValue`
 * before its name resolves, so a malformed node fails as an expression error, not a naming error.
 *
 * With `jsonDocument`, the projection builds one JSON document, so an entry whose only non-null
 * type is bytes fails, with the rule of an update value.
 */
export function validateProjectionExpression(expression: unknown, options: { jsonDocument?: boolean } = {}): ProjectionExpressionAnalysis {
	assertEntries(expression);
	const context = createContext("projection");
	const names = new Set<string>();
	for (const entry of expression) {
		assertNode(entry, "invalid projection entry");
		assertFields(entry, "expr", undefined, "as");
		const facts = analyzeValue(entry.expr, 1, context);
		if (options.jsonDocument === true) {
			assertJsonValueTypes(facts, "a projection value of a JSON document");
		}
		const name = projectionEntryName(entry);
		if (names.has(name)) {
			throw new ExpressionError("invalid_ast", "duplicate projection name");
		}
		names.add(name);
	}
	return { names: [...names], requiredColumns: requiredColumnsFrom(context) };
}

/**
 * Validates the columns of a graph step read. One analysis context serves the whole list, as for a
 * projection. With `element`, a column can read the current element of an array.
 */
export function validateStepColumns(columns: unknown, options: { element?: boolean } = {}): ProjectionExpressionAnalysis {
	assertEntries(columns);
	const context = createContext("projection");
	context.element = options.element === true;
	for (const column of columns) {
		assertNode(column, "invalid column");
		if (Object.hasOwn(column, "when")) {
			assertFields(column, "when");
			analyzeColumnCondition(column.when, context);
		} else if (Object.hasOwn(column, "storedData")) {
			assertFields(column, "storedData");
			context.requiredColumns.add("data_kind");
			context.requiredColumns.add("data");
		} else {
			assertFields(column, "expr", undefined, "unless");
			analyzeValue(column.expr, 1, context);
			if (column.unless !== undefined) {
				analyzeColumnCondition(column.unless, context);
			}
		}
	}
	return { names: columns.map((_, index) => String(index)), requiredColumns: requiredColumnsFrom(context) };
}

/** The result of a condition stays in the statement, so the condition of a column has the rules of a filter. */
function analyzeColumnCondition(condition: unknown, context: AnalysisContext): void {
	context.expressionContext = "filter";
	analyzeCondition(condition, 1, context);
	context.expressionContext = "projection";
}

function assertEntries(expression: unknown): asserts expression is readonly unknown[] {
	if (!Array.isArray(expression) || expression.length === 0) {
		throw new ExpressionError("invalid_ast", "projection must contain at least one entry");
	}
	if (expression.length > EXPRESSION_LIMITS.projectionEntries) {
		throw new ExpressionError("complexity_limit", "projection entry limit exceeded");
	}
}

function projectionEntryName(entry: Record<string, unknown>): string {
	if (entry.as !== undefined) {
		if (typeof entry.as !== "string") {
			throw new ExpressionError("invalid_ast", "projection alias must be a string");
		}
		if (entry.as.length === 0) {
			throw new ExpressionError("invalid_ast", "projection alias must not be empty");
		}
		if (!utf8WithinLimit(entry.as, EXPRESSION_LIMITS.projectionAliasBytes)) {
			throw new ExpressionError("complexity_limit", "projection alias exceeds the alias limit");
		}
		return entry.as;
	}
	const expr = entry.expr as Record<string, unknown>;
	if (expr.ref === "data" && Object.hasOwn(expr, "path")) {
		return expr.path as string;
	}
	if (typeof expr.ref === "string") {
		return expr.ref;
	}
	throw new ExpressionError("invalid_ast", "projection alias is required for a computed value");
}

function createContext(expressionContext: ExpressionContext = "condition"): AnalysisContext {
	return { operatorsAndFunctions: 0, literalBytes: 0, requiredColumns: new Set(), expressionContext, element: false };
}

function requiredColumnsFrom(context: AnalysisContext): readonly ExpressionRequiredColumn[] {
	return EXPRESSION_REQUIRED_COLUMNS.filter((column) => context.requiredColumns.has(column));
}

function orderedTypesFrom(types: ReadonlySet<ExpressionNativeType>): readonly ExpressionNativeType[] {
	return EXPRESSION_NATIVE_TYPES.filter((type) => types.has(type));
}

function assertDepth(depth: number): void {
	if (depth > EXPRESSION_LIMITS.astDepth) {
		throw new ExpressionError("complexity_limit", "AST depth exceeds the limit");
	}
}

function countOperation(context: AnalysisContext): void {
	context.operatorsAndFunctions++;
	if (context.operatorsAndFunctions > EXPRESSION_LIMITS.operatorsAndFunctions) {
		throw new ExpressionError("complexity_limit", "operator and function limit exceeded");
	}
}

/**
 * Adds the UTF-8 bytes of one text or base64 literal to the total of the expression. A literal is a bound
 * value and not SQL text, so the limits of the compiled SQL do not bound it. This limit bounds the
 * values that one expression makes a partition hold and bind.
 */
function countLiteral(bytes: number, context: AnalysisContext): void {
	context.literalBytes += bytes;
	if (context.literalBytes > EXPRESSION_LIMITS.canonicalPayloadBytes) {
		throw new ExpressionError("complexity_limit", "expression literals exceed the payload limit");
	}
}

function assertNode(value: unknown, message: string): asserts value is Record<string, unknown> {
	if (typeof value !== "object" || value === null || Array.isArray(value)) {
		throw new ExpressionError("invalid_ast", message);
	}
}

function assertFields(record: Record<string, unknown>, required1: string, required2?: string, optional?: string): void {
	if (!Object.hasOwn(record, required1) || (required2 !== undefined && !Object.hasOwn(record, required2))) {
		throw new ExpressionError("invalid_ast", "invalid expression fields");
	}
	for (const field in record) {
		if (Object.hasOwn(record, field) && field !== required1 && field !== required2 && field !== optional) {
			throw new ExpressionError("invalid_ast", "invalid expression fields");
		}
	}
}

function assertArgs(value: unknown): asserts value is readonly unknown[] {
	if (!Array.isArray(value)) {
		throw new ExpressionError("invalid_ast", "expression args must be an array");
	}
}

function assertArity(args: readonly unknown[], minimum: number, maximum = minimum): void {
	if (args.length < minimum || args.length > maximum) {
		throw new ExpressionError("invalid_arity", "invalid expression argument count");
	}
}

function analyzeCondition(expression: unknown, depth: number, context: AnalysisContext): void {
	assertDepth(depth);
	assertNode(expression, "invalid condition expression");
	if (expression.op === "true" || expression.op === "false") {
		// A constant has no operands, so it has no args field.
		assertFields(expression, "op");
		countOperation(context);
		return;
	}
	assertFields(expression, "op", "args");
	if (typeof expression.op !== "string") {
		throw new ExpressionError("invalid_ast", "invalid condition operator");
	}
	assertArgs(expression.args);
	const args = expression.args;
	countOperation(context);

	switch (expression.op) {
		case "eq":
		case "ne":
		case "lt":
		case "lte":
		case "gt":
		case "gte": {
			assertArity(args, 2);
			const left = analyzeValue(args[0], depth + 1, context);
			const right = analyzeValue(args[1], depth + 1, context);
			assertNoEmptyKeyLiteral(left, right);
			assertCompatible(left, right, expression.op === "eq" || expression.op === "ne" ? equalityTypes : orderedTypes);
			return;
		}
		case "between": {
			assertArity(args, 3);
			const value = analyzeValue(args[0], depth + 1, context);
			const lower = analyzeValue(args[1], depth + 1, context);
			const upper = analyzeValue(args[2], depth + 1, context);
			assertNoEmptyKeyLiteral(value, lower);
			assertNoEmptyKeyLiteral(value, upper);
			if (!hasCommonType3(value, lower, upper, orderedTypes)) {
				throw new ExpressionError("invalid_type", "incompatible expression types");
			}
			return;
		}
		case "in": {
			if (args.length < 1) {
				throw new ExpressionError("invalid_arity", "invalid expression argument count");
			}
			if (args.length - 1 > EXPRESSION_LIMITS.inChoices) {
				throw new ExpressionError("complexity_limit", "in choice limit exceeded");
			}
			const target = analyzeValue(args[0], depth + 1, context);
			let byteChoice = false;
			let scalarChoice = false;
			for (let i = 1; i < args.length; i++) {
				const choice = analyzeValue(args[i], depth + 1, context);
				assertNoEmptyKeyLiteral(target, choice);
				assertCompatible(target, choice, equalityTypes);
				if (choice.byteLiteral) {
					byteChoice = true;
				} else if (Object.hasOwn(args[i] as object, "val")) {
					scalarChoice = true;
				}
			}
			if (byteChoice && scalarChoice) {
				throw new ExpressionError("invalid_type", "in choices must not mix byte and scalar literals");
			}
			return;
		}
		case "and":
		case "or":
			for (const arg of args) {
				analyzeCondition(arg, depth + 1, context);
			}
			return;
		case "not":
			assertArity(args, 1);
			analyzeCondition(args[0], depth + 1, context);
			return;
		case "exists":
		case "not_exists":
			assertArity(args, 1);
			analyzeReference(args[0], depth + 1, context);
			return;
		case "begins_with": {
			assertArity(args, 2);
			const left = analyzeValue(args[0], depth + 1, context);
			const right = analyzeValue(args[1], depth + 1, context);
			assertNoEmptyKeyLiteral(left, right);
			assertCompatible(left, right, prefixTypes);
			return;
		}
		case "contains": {
			assertArity(args, 2);
			const container = analyzeValue(args[0], depth + 1, context);
			const search = analyzeValue(args[1], depth + 1, context);
			assertNoEmptyKeyLiteral(container, search);
			if (!canContain(container.types, search.types)) {
				throw new ExpressionError("invalid_type", "incompatible contains types");
			}
			return;
		}
		default:
			throw new ExpressionError("invalid_ast", "unknown condition operator");
	}
}

// The types a JSON document can hold. `null` and `missing` are absent on purpose: neither is a value
// that decides whether an expression can produce a document member, and `null` is written as JSON null.
const JSON_VALUE_TYPES: readonly ExpressionNativeType[] = ["boolean", "number", "text", "array", "object"];

/**
 * Refuses a `set` value, or a projection value of a JSON document, that a JSON document can never hold.
 *
 * JSON has no byte type. A value whose only non-null outcome is bytes — a byte literal, or `unhex` —
 * can never write a valid document, so it fails here, at compile time, with a message the caller can
 * act on. A value that is bytes for SOME items only — a key reference, which is text for a text key
 * and bytes for a binary one — passes here. For a `set` value, the compiler carries a per-item type
 * test into `applicableSql` instead. A GSI projection makes each such item a violation.
 *
 * A byte literal is still a valid ARGUMENT: `size` over one is a number, and that is a valid value.
 * The test is therefore over the type of the whole value, never over the nodes inside it.
 */
function assertJsonValueTypes(facts: ValueFacts, valueName: string): void {
	if (facts.types.has("bytes") && !JSON_VALUE_TYPES.some((type) => facts.types.has(type))) {
		throw new ExpressionError("invalid_type", `${valueName} must not be bytes`);
	}
}

function analyzeUpdate(expression: unknown, context: AnalysisContext): void {
	if (!Array.isArray(expression) || expression.length === 0) {
		throw new ExpressionError("invalid_ast", "update expression must contain at least one action");
	}
	if (expression.length > EXPRESSION_LIMITS.updateActions) {
		throw new ExpressionError("complexity_limit", "update action limit exceeded");
	}

	context.requiredColumns.add("data_kind");
	context.requiredColumns.add("data");

	type ParsedTarget = {
		action: string;
		segments: readonly PathSegment[];
	};
	const targets: ParsedTarget[] = [];
	let ttlTargets = 0;

	for (const item of expression) {
		assertNode(item, "invalid update action");
		if (typeof item.action !== "string") {
			throw new ExpressionError("invalid_ast", "invalid update action");
		}
		const actionDef = getActionDefinition(item.action);
		if (!actionDef) {
			throw new ExpressionError("invalid_ast", "unknown update action");
		}
		if (actionDef.hasValue) {
			if (!Object.hasOwn(item, "value")) {
				throw new ExpressionError("invalid_ast", "set action requires value");
			}
			assertFields(item, "action", "target", "value");
		} else {
			assertFields(item, "action", "target");
		}
		assertNode(item.target, "invalid update target");
		if (item.target.ref === "ttlAt") {
			assertFields(item.target, "ref");
			ttlTargets++;
			if (ttlTargets > 1) {
				throw new ExpressionError("invalid_ast", "an update must have at most one action on ttlAt");
			}
			if (actionDef.hasValue) {
				// The TTL column holds a number only. A value with no possible number type can never apply.
				const facts = analyzeValue(item.value, 1, context);
				if (!facts.types.has("number")) {
					throw new ExpressionError("invalid_type", "a ttlAt value must be a number");
				}
			}
			continue;
		}
		assertFields(item.target, "ref", "path");
		if (item.target.ref !== "data" || typeof item.target.path !== "string") {
			throw new ExpressionError("invalid_ast", "invalid update target");
		}
		const segments = validateWriteJsonPath(item.target.path, { allowAppend: actionDef.allowAppend });
		if (segments.length === 0) {
			throw new ExpressionError("invalid_path", "target path must not be root");
		}
		targets.push({ action: item.action, segments });

		if (actionDef.hasValue) {
			assertJsonValueTypes(analyzeValue(item.value, 1, context), "an update value");
		}
	}

	for (let i = 0; i < targets.length; i++) {
		for (let j = i + 1; j < targets.length; j++) {
			if (pathsEqual(targets[i].segments, targets[j].segments)) {
				throw new ExpressionError("invalid_path", "duplicate target path");
			}
			if (isParentPath(targets[i].segments, targets[j].segments) || isParentPath(targets[j].segments, targets[i].segments)) {
				throw new ExpressionError("invalid_path", "overlapping target paths");
			}
		}
	}

	const removalsByParent: { parent: readonly PathSegment[]; hasPlain: boolean; hasReverse: boolean }[] = [];
	for (const t of targets) {
		if (t.action !== "remove") {
			continue;
		}
		const last = t.segments[t.segments.length - 1];
		if (last.kind !== "index" && last.kind !== "reverseIndex") {
			continue;
		}
		const parent = t.segments.slice(0, -1);
		let entry = removalsByParent.find((e) => pathsEqual(e.parent, parent));
		if (!entry) {
			entry = { parent, hasPlain: false, hasReverse: false };
			removalsByParent.push(entry);
		}
		if (last.kind === "index") {
			entry.hasPlain = true;
		}
		if (last.kind === "reverseIndex") {
			entry.hasReverse = true;
		}
		if (entry.hasPlain && entry.hasReverse) {
			throw new ExpressionError("invalid_path", "cannot mix plain and reverse index removals under the same parent");
		}
	}
}

function analyzeValue(expression: unknown, depth: number, context: AnalysisContext): ValueFacts {
	assertDepth(depth);
	assertNode(expression, "invalid expression value");
	if (Object.hasOwn(expression, "val")) {
		assertFields(expression, "val");
		const literal = validateScalarLiteral(expression.val);
		if (typeof literal === "string") {
			countLiteral(utf8ByteLength(literal), context);
		}
		return literalFacts(literal);
	}
	if (Object.hasOwn(expression, "b64")) {
		assertFields(expression, "b64");
		decodeByteLiteral(expression as { b64: unknown });
		// Base64 text is ASCII, so its length is its byte count.
		countLiteral((expression.b64 as string).length, context);
		return byteLiteralValue;
	}
	if (Object.hasOwn(expression, "ref")) {
		return analyzeReferenceNode(expression, context);
	}
	if (Object.hasOwn(expression, "fn")) {
		return analyzeFunction(expression, depth, context);
	}
	throw new ExpressionError("invalid_ast", "invalid expression value");
}

function analyzeReference(expression: unknown, depth: number, context: AnalysisContext): ValueFacts {
	assertDepth(depth);
	assertNode(expression, "invalid expression reference");
	return analyzeReferenceNode(expression, context);
}

function analyzeReferenceNode(expression: Record<string, unknown>, context: AnalysisContext): ValueFacts {
	assertFields(expression, "ref", undefined, "path");
	if (typeof expression.ref !== "string") {
		throw new ExpressionError("invalid_ast", "invalid expression reference");
	}
	const hasPath = Object.hasOwn(expression, "path");

	switch (expression.ref) {
		case "hashKey":
			if (hasPath) {
				throw new ExpressionError("invalid_ast", "only data references can have a path");
			}
			context.requiredColumns.add("hk");
			return hashKeyValue;
		case "sortKey":
			if (hasPath) {
				throw new ExpressionError("invalid_ast", "only data references can have a path");
			}
			context.requiredColumns.add("sk");
			return sortKeyValue;
		case "version":
			if (hasPath) {
				throw new ExpressionError("invalid_ast", "only data references can have a path");
			}
			context.requiredColumns.add("v");
			return versionValue;
		case "ttlAt":
			if (hasPath) {
				throw new ExpressionError("invalid_ast", "only data references can have a path");
			}
			context.requiredColumns.add("ttl_epoch_utc_seconds");
			return ttlValue;
		case "data":
			context.requiredColumns.add("data_kind");
			context.requiredColumns.add("data");
			if (!hasPath) {
				return dataValue;
			}
			validateReadJsonPath(expression.path);
			return dataPathValue;
		case "element":
			if (!context.element) {
				throw new ExpressionError("invalid_ast", "an element reference is valid only in a forEach");
			}
			context.requiredColumns.add("data_kind");
			context.requiredColumns.add("data");
			if (hasPath) {
				validateReadJsonPath(expression.path);
			}
			return dataPathValue;
		default:
			throw new ExpressionError("invalid_ast", "unknown expression reference");
	}
}

function analyzeFunction(expression: Record<string, unknown>, depth: number, context: AnalysisContext): ValueFacts {
	assertFields(expression, "fn", "args");
	if (typeof expression.fn !== "string") {
		throw new ExpressionError("invalid_ast", "invalid function name");
	}
	assertArgs(expression.args);
	const args = expression.args;
	countOperation(context);

	const operation = getOperationDefinition(expression.fn);
	if (!operation || !matchesContext(operation.contexts ?? EXPRESSION_CONTEXT_ALL, context.expressionContext)) {
		if (expression.fn.startsWith("sqlite.")) {
			throw new ExpressionError("invalid_function", "SQLite function is not allowed");
		}
		throw new ExpressionError("invalid_function", "unknown expression function");
	}

	if (operation.name.startsWith("sqlite.") && args.length > EXPRESSION_LIMITS.functionArguments) {
		throw new ExpressionError("complexity_limit", "SQLite function argument limit exceeded");
	}
	assertArity(args, operation.arity[0], operation.arity[1]);

	const argFacts: ValueFacts[] = [];
	for (let i = 0; i < args.length; i++) {
		argFacts.push(analyzeValue(args[i], depth + 1, context));
	}

	// A SQLite function reads the stored form of a value, and `if_not_exists` returns its argument
	// unchanged. For a JSON item the stored form of the complete data is the JSONB blob, which must
	// never reach a caller or a document. A projection returns its values and an update writes them,
	// so both forbid the complete data as a direct argument of either. A condition and a filter keep
	// accepting it because their result never leaves the statement.
	const sqliteFunction = operation.name.startsWith("sqlite.");
	const valueLeavesStatement = context.expressionContext === "projection" || context.expressionContext === "update-value";
	if (valueLeavesStatement && (sqliteFunction || operation.name === "if_not_exists")) {
		for (const arg of args) {
			if (typeof arg === "object" && arg !== null && (arg as { ref?: unknown }).ref === "data" && !Object.hasOwn(arg, "path")) {
				const where = context.expressionContext === "projection" ? "a projection" : "an update value";
				throw new ExpressionError(
					"invalid_type",
					`${sqliteFunction ? "a SQLite function" : "if_not_exists"} must not take the complete data in ${where}`,
				);
			}
		}
	}

	return operation.typeRule(argFacts, args);
}

function literalFacts(value: JsonPrimitive): ValueFacts {
	if (value === null) {
		return nullValue;
	}
	if (typeof value === "boolean") {
		return booleanValue;
	}
	if (typeof value === "number") {
		return numberValue;
	}
	return value.length === 0 ? emptyTextValue : textValue;
}

function assertNoEmptyKeyLiteral(left: ValueFacts, right: ValueFacts): void {
	if ((isKeyReference(left) && right.emptyStringLiteral) || (isKeyReference(right) && left.emptyStringLiteral)) {
		throw new ExpressionError("invalid_literal", "empty key literal is not allowed");
	}
}

function isKeyReference(value: ValueFacts): boolean {
	return value.directReference === "hashKey" || value.directReference === "sortKey";
}

function assertCompatible(left: ValueFacts, right: ValueFacts, allowed: ReadonlySet<ExpressionNativeType>): void {
	for (const type of allowed) {
		if (left.types.has(type) && right.types.has(type)) {
			return;
		}
	}
	throw new ExpressionError("invalid_type", "incompatible expression types");
}

function hasCommonType3(first: ValueFacts, second: ValueFacts, third: ValueFacts, allowed: ReadonlySet<ExpressionNativeType>): boolean {
	for (const type of allowed) {
		if (first.types.has(type) && second.types.has(type) && third.types.has(type)) {
			return true;
		}
	}
	return false;
}

function hasAnyType(actual: ReadonlySet<ExpressionNativeType>, accepted: ReadonlySet<ExpressionNativeType>): boolean {
	for (const type of accepted) {
		if (actual.has(type)) {
			return true;
		}
	}
	return false;
}

function canContain(container: ReadonlySet<ExpressionNativeType>, search: ReadonlySet<ExpressionNativeType>): boolean {
	if (container.has("text") && search.has("text")) {
		return true;
	}
	if (container.has("bytes") && search.has("bytes")) {
		return true;
	}
	if (container.has("array") && hasAnyType(search, arraySearchTypes)) {
		return true;
	}
	return false;
}
