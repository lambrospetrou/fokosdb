/**
 * Expression compiler.
 *
 * This file turns a condition expression or an update expression into a compiled plan. A compiled
 * plan contains the SQL that Workers SQLite runs, the parameters that the SQL binds, and the extra
 * checks that decide if the expression applies to an item.
 *
 * The main flow is:
 *
 * 1. Validate the expression tree. This checks syntax, argument counts, and types, and records the
 *    JSON paths the expression reads from data.
 * 2. Build a compile context. The context collects parameter bindings and tracks which data paths
 *    are used.
 * 3. Render the expression into SQL fragments. Literals become bound parameters, references become
 *    column reads or JSON path lookups, and operations become SQL expressions.
 * 4. Produce a compiled plan. A condition plan has a `sql` fragment that evaluates to the condition
 *    result, and parameter descriptors. An update plan has a `documentSql` fragment that builds the
 *    new JSONB document, an `applicableSql` guard that decides whether the update may run at all, a
 *    `valueTypeSql` fragment that names one cause of an inapplicable update, and parameter
 *    descriptors. A projection plan has one value fragment and one type fragment per entry, and a
 *    query plan pairs a filter fragment with projection fragments. These two plans bind their
 *    descriptors through the pool layout: one JSON array parameter that each fragment reads with
 *    `json_extract(?P, '$[i]')`.
 *
 * At run time the caller binds the compiled parameters and executes the SQL. The plan is built once
 * and can be reused for many items because the per-item values are supplied through the bound
 * parameters, not through the SQL text.
 */

import type { JsonPrimitive } from "../../protocol/fokosdb/json.js";
import { materializeExpressionBindings } from "./bindings.js";
import { decodeByteLiteral } from "./byte-literal.js";
import { ExpressionError } from "./errors.js";
import { EXPRESSION_LIMITS, STATEMENT_LIMITS } from "./limits.js";
import {
	type ExpressionContext,
	type OperationRenderers,
	EXPRESSION_CONTEXT_ALL,
	getOperationDefinition,
	matchesContext,
} from "./operation-registry.js";
import { parentJsonPath, validateReadJsonPath, validateWriteJsonPath } from "./path.js";
import {
	composeConditionStatement,
	composeElementsStatement,
	composeProjectionStatement,
	composeQueryStatement,
	composeUpdateProbeStatement,
	composeUpdateWriteStatement,
	CONDITION_FIXED_BINDING_COUNT,
	CONDITION_PLAN_VERSION,
	POOL_PARAM,
	PROJECTION_FIXED_BINDING_COUNT,
	PROJECTION_PLAN_VERSION,
	QUERY_MAX_TRAILING_BINDING_COUNT,
	QUERY_PLAN_VERSION,
	QUERY_WIDEST_SCAN_CONDITIONS,
	UPDATE_FIXED_BINDING_COUNT,
	UPDATE_MAX_TRAILING_BINDING_COUNT,
	UPDATE_PLAN_VERSION,
	UPDATE_STORED_TTL_SQL,
	type CompiledConditionPlan,
	type CompiledElementsPlan,
	type CompiledProjectionPlan,
	type CompiledQueryPlan,
	type CompiledUpdatePlan,
	type ExpressionBindingDescriptor,
	type ExpressionBindingLayout,
} from "./plan.js";
import {
	EXPRESSION_REQUIRED_COLUMNS,
	type ProjectionExpressionAnalysis,
	validateConditionExpression,
	validateProjectionExpression,
	validateStepColumns,
	validateUpdateExpression,
} from "./semantic.js";
import { joinBalanced } from "./sql-join.js";
import { DATA_KINDS } from "../../protocol/fokosdb/items.js";
import type {
	ConditionExpression,
	ExpressionReference,
	ExpressionValue,
	ProjectionExpression,
	StepArray,
	StepColumn,
	UpdateAction,
	UpdateExpression,
	UpdateTarget,
} from "../../protocol/fokosdb/expressions.js";
import { utf8WithinLimit } from "./utf8.js";

type CompileContext = {
	bindings: ExpressionBindingDescriptor[];
	/** For each descriptor kind, the binding index of each bound value. A kind gets its map at its first binding. */
	bindingIndexes: { [Kind in ExpressionBindingDescriptor["kind"]]?: Map<JsonPrimitive, number> };
	bindingLayout: ExpressionBindingLayout;
	/** The statement parameter that carries the pool array under the "pool" layout; unused otherwise. */
	poolParam: number;
	paramOffset: number;
	completeData: boolean;
	paths: Set<string>;
	expressionContext: ExpressionContext;
	preImage: PreImage;
	/** The callbacks that an operation renders its arguments through. Made at the first function node. */
	renderers: OperationRenderers | undefined;
	/** True on a GSI table: `i.sk` is the physical GSI sort key, and `{ ref: "sortKey" }` reads the GSI sort key in it. */
	gsiSortKey: boolean;
};

/**
 * The SQL that every renderer reads the item through, so that one definition decides what an absent
 * row means for a whole expression.
 *
 * A condition and an update disagree on that answer, and both answers are correct for their caller.
 * A condition reports the item as it is stored, so an absent row makes every reference `missing` and
 * `not_exists` passes. An update of an absent row creates the item, so it reads the empty document
 * instead and its actions write into it.
 */
type PreImage = {
	/** The item document the expression reads, and that an update writes into. */
	data: string;
	/** True when the pre-image is a JSON document that a path can address. Parenthesized: it is a
	 * term of larger predicates, and `a OR b` would otherwise bind past its own operands. */
	isJson: string;
	/** True when the whole `data` value exists. */
	dataPresent: string;
};

type ValueMode = "logical" | "key" | "sqlite" | "json";

// The on-disk data_kind codes. DATA_KINDS is the ONE source: its index is the stored code, so these
// cannot drift from what PartitionStore writes. Each is a fixed integer, safe to interpolate into SQL.
const BYTES_KIND = DATA_KINDS.indexOf("bytes");
const TEXT_KIND = DATA_KINDS.indexOf("text");
const JSON_KIND = DATA_KINDS.indexOf("json");
/** The stored row, and nothing when the row is absent. What a condition compares against. */
const STORED_PRE_IMAGE: PreImage = {
	data: "i.data",
	isJson: `(i.hk IS NOT NULL AND i.data_kind = ${JSON_KIND})`,
	dataPresent: "i.hk IS NOT NULL",
};

/**
 * The stored row, or the empty document when the row is absent. What an update applies to.
 *
 * `items.data` is NOT NULL, so a NULL here means one thing only: the row is absent. Every statement
 * that runs an update plan must therefore reach an absent row through a LEFT JOIN, and never simply
 * select no row.
 */
const UPDATE_PRE_IMAGE: PreImage = {
	data: `COALESCE(i.data, jsonb('{}'))`,
	isJson: `(i.hk IS NULL OR i.data_kind = ${JSON_KIND})`,
	dataPresent: "1",
};

/**
 * True when a path can address the current row `e` of `json_each`. The value of a text element is the
 * plain text, and a JSON function over it fails, or reads JSON text as a document.
 */
const ELEMENT_HAS_PATHS = "e.type IN ('object', 'array')";

const EQUALITY_TYPE_NAMES: readonly string[] = ["null", "boolean", "number", "text", "bytes"];
const ORDERED_TYPE_NAMES: readonly string[] = ["number", "text", "bytes"];
const PREFIX_TYPE_NAMES: readonly string[] = ["text", "bytes"];
const ARRAY_SEARCH_TYPE_NAMES: readonly string[] = ["null", "boolean", "number", "text"];
const DIGITS = "0123456789";
const DIRECT_PARAMETER_PATTERN = /\?(\d+)/g;
const JSON_EACH_TYPE_SQL =
	"CASE je.type WHEN 'null' THEN 'null' WHEN 'true' THEN 'boolean' WHEN 'false' THEN 'boolean' WHEN 'integer' THEN 'number' WHEN 'real' THEN 'number' WHEN 'text' THEN 'text' ELSE 'missing' END";

export function compileConditionExpression(
	condition: ConditionExpression,
	fixedBindingCount = CONDITION_FIXED_BINDING_COUNT,
): CompiledConditionPlan {
	const analysis = validateConditionExpression(condition);
	const context = createContext("condition", STORED_PRE_IMAGE, "direct", fixedBindingCount);
	const sql = compactParameters(compileCondition(condition, context), context);
	if (!utf8WithinLimit(composeConditionStatement(sql), STATEMENT_LIMITS.compiledSqlBytes)) {
		throw new ExpressionError("sql_limit", "compiled SQL exceeds the SQL limit");
	}
	const completeBindingCount = fixedBindingCount + context.bindings.length;
	if (completeBindingCount > STATEMENT_LIMITS.completeStatementBindings) {
		throw new ExpressionError("sql_limit", "complete statement exceeds the binding limit");
	}
	return {
		version: CONDITION_PLAN_VERSION,
		kind: "condition",
		sql,
		bindings: context.bindings,
		bindingCount: context.bindings.length,
		completeBindingCount,
		requiredColumns: analysis.requiredColumns,
		dataDependencies: { completeData: context.completeData, paths: [...context.paths] },
		result: { nativeTypes: ["boolean"], canBeMissing: false },
	};
}

export function compileUpdateExpression(update: UpdateExpression): CompiledUpdatePlan {
	const analysis = validateUpdateExpression(update);
	// validateUpdateExpression allows at most one action on ttlAt. An update with no such action
	// holds data actions only, so it needs no filtered copy.
	const ttlAction = update.find((action) => action.target.ref === "ttlAt");
	const orderedActions = orderUpdateActions(
		ttlAction === undefined ? (update as readonly DataUpdateAction[]) : update.filter(isDataAction),
	);
	// The keys take ?1 and ?2 and the routingHash ?3 in every statement that runs this plan, as they do for a condition.
	const context = createContext("update-value", UPDATE_PRE_IMAGE, "direct", UPDATE_FIXED_BINDING_COUNT);

	let accumulator = context.preImage.data;
	for (const action of orderedActions) {
		context.paths.add(action.target.path);
		const pathParam = bindPath(action.target.path, context);
		if (action.action === "set") {
			const valueSql = renderUpdateValue(action.value, context);
			accumulator = `jsonb_set(${accumulator}, ${pathParam}, ${valueSql})`;
		} else {
			accumulator = `jsonb_remove(${accumulator}, ${pathParam})`;
		}
	}
	const rawDocumentSql = accumulator;

	const applicableTerms: string[] = [context.preImage.isJson];
	const valueTypeTerms: string[] = [];

	for (const action of orderedActions) {
		if (action.action === "set") {
			applicableTerms.push(targetGuardSql(action.target, context));
			const presentSql = renderPresent(action.value, context);
			if (presentSql !== "1") {
				applicableTerms.push(`(${presentSql})`);
			}
			const typeTermSql = valueTypeGuardSql(action.value, context);
			if (typeTermSql !== "1") {
				valueTypeTerms.push(typeTermSql);
			}
		}
	}

	// The TTL value reads the pre-image, as every other `set` value does. Its own test is a term of
	// applicableSql and a fragment of its own, for the same reason as the type test below.
	let rawTtlSql: string | undefined;
	let rawTtlValidSql = "1";
	if (ttlAction?.action === "remove") {
		rawTtlSql = "NULL";
	} else if (ttlAction?.action === "set") {
		const valueSql = renderValue(ttlAction.value, "logical", context);
		rawTtlSql = valueSql;
		const presentSql = renderPresent(ttlAction.value, context);
		if (presentSql !== "1") {
			applicableTerms.push(`(${presentSql})`);
		}
		const typeTermSql = valueTypeGuardSql(ttlAction.value, context);
		if (typeTermSql !== "1") {
			valueTypeTerms.push(typeTermSql);
		}
		rawTtlValidSql = ttlValidSql(ttlAction.value, valueSql, presentSql, context);
		if (rawTtlValidSql !== "1") {
			applicableTerms.push(`(${rawTtlValidSql})`);
		}
	}

	// The type test is a term of applicableSql AND a fragment of its own, because the two answers are
	// not the same rejection: a value that is bytes for this item names a cause the caller can fix,
	// while everything else applicableSql tests is "the update does not apply". The probe reads the
	// fragment separately to tell them apart.
	const rawValueTypeSql = valueTypeTerms.length === 0 ? "1" : joinBalanced(valueTypeTerms, " AND ");
	if (valueTypeTerms.length > 0) {
		applicableTerms.push(`(${rawValueTypeSql})`);
	}

	applicableTerms.push(`(json_type(${rawDocumentSql}) IN ('array', 'object'))`);

	const rawApplicableSql = `(CASE WHEN ${joinBalanced(applicableTerms, " AND ")} THEN 1 ELSE 0 END)`;

	const [documentSql, applicableSql, valueTypeSql, ttlValidSqlText, ttlSql] = compactPlanParameters(
		[rawDocumentSql, rawApplicableSql, rawValueTypeSql, rawTtlValidSql, rawTtlSql ?? "NULL"],
		context,
	);

	const completeBindingCount = UPDATE_FIXED_BINDING_COUNT + context.bindings.length;
	// The SQL limit belongs to each statement that runs this plan, and a statement holds a fragment
	// more than one time. The probe and the write are the two longest. The write is longest when it
	// holds the TTL value of the plan, or else when it keeps the stored TTL. The lock row statement
	// holds `documentSql` one time only.
	const widestWrite = composeUpdateWriteStatement(
		{ documentSql },
		{
			txOrderTsParam: `?${completeBindingCount + 1}`,
			ttlSql: rawTtlSql === undefined ? UPDATE_STORED_TTL_SQL : ttlSql,
			itemIdParam: `?${completeBindingCount + 2}`,
			limitParam: `?${completeBindingCount + 3}`,
		},
	);
	const probeSql = composeUpdateProbeStatement({ documentSql, applicableSql, valueTypeSql, ttlValidSql: ttlValidSqlText });
	if (!utf8WithinLimit(probeSql, STATEMENT_LIMITS.compiledSqlBytes) || !utf8WithinLimit(widestWrite, STATEMENT_LIMITS.compiledSqlBytes)) {
		throw new ExpressionError("sql_limit", "compiled SQL exceeds the SQL limit");
	}
	// The budget belongs to the WIDEST statement that runs this plan, not to the plan alone. Workers
	// SQLite caps one query at completeStatementBindings parameters, and every such statement binds the
	// keys before the plan and its own tail after it. Charging both here rejects an over-budget update
	// with a limit error, before a statement of the partition fails on it.
	if (completeBindingCount + UPDATE_MAX_TRAILING_BINDING_COUNT > STATEMENT_LIMITS.completeStatementBindings) {
		throw new ExpressionError("sql_limit", "complete statement exceeds the binding limit");
	}

	return {
		version: UPDATE_PLAN_VERSION,
		kind: "update",
		documentSql,
		applicableSql,
		valueTypeSql,
		...(rawTtlSql === undefined ? {} : { ttlSql }),
		ttlValidSql: ttlValidSqlText,
		probeSql,
		bindings: context.bindings,
		bindingCount: context.bindings.length,
		completeBindingCount,
		requiredColumns: analysis.requiredColumns,
		dataDependencies: {
			completeData: context.completeData,
			paths: [...context.paths],
		},
	};
}

export function compileProjectionExpression(projection: readonly ProjectionExpression[]): CompiledProjectionPlan {
	return compileProjectedRead(projection, validateProjectionExpression(projection));
}

/** The plan of a graph step get. It runs as the plan of a projected point read. */
export function compileStepColumns(columns: readonly StepColumn[]): CompiledProjectionPlan {
	return compileProjectedRead(columns, validateStepColumns(columns));
}

function compileProjectedRead(
	projection: readonly (ProjectionExpression | StepColumn)[],
	analysis: ProjectionExpressionAnalysis,
): CompiledProjectionPlan {
	const context = createContext("projection", STORED_PRE_IMAGE, "pool");
	const fragments = compactPlanParameters(
		[...projection.map((entry) => renderColumnValue(entry, context)), ...projection.map((entry) => renderColumnType(entry, context))],
		context,
	);
	const valueSql = fragments.slice(0, projection.length);
	const typeSql = fragments.slice(projection.length);
	assertPoolWithinLimit(context);
	if (!utf8WithinLimit(composeProjectionStatement({ valueSql, typeSql }), STATEMENT_LIMITS.compiledSqlBytes)) {
		throw new ExpressionError("sql_limit", "compiled SQL exceeds the SQL limit");
	}
	// The pool ?1 is bound always, with the text "[]" when the plan has no descriptor. Workers
	// SQLite requires the bound value count to equal the statement's parameter count, and the
	// statement's ?2, ?3, and ?4 keep ?1 in that count.
	const completeBindingCount = POOL_PARAM + PROJECTION_FIXED_BINDING_COUNT;
	return {
		version: PROJECTION_PLAN_VERSION,
		kind: "projection",
		bindingLayout: "pool",
		names: analysis.names,
		valueSql,
		typeSql,
		bindings: context.bindings,
		bindingCount: context.bindings.length,
		completeBindingCount,
		requiredColumns: analysis.requiredColumns,
		dataDependencies: { completeData: context.completeData, paths: [...context.paths] },
	};
}

/** The plan of the elements of one array of one item: the value columns and the type columns of each element. */
export function compileStepArray({ path, columns, unless }: StepArray): CompiledElementsPlan {
	validateReadJsonPath(path);
	validateStepColumns(columns, { element: true });
	const context = createContext("projection", STORED_PRE_IMAGE, "pool");
	const terms = [context.preImage.isJson, `json_type(i.data, ${bindPath(path, context)}) = 'array'`];
	if (unless !== undefined) {
		validateConditionExpression(unless, "filter");
		terms.push(`NOT ${renderColumnCondition(unless, context)}`);
	}
	const [arraySql, ...fragments] = compactPlanParameters(
		[
			`CASE WHEN ${terms.join(" AND ")} THEN i.data END, ${bindPath(path, context)}`,
			...columns.map((column) => renderColumnValue(column, context)),
			...columns.map((column) => renderColumnType(column, context)),
		],
		context,
	);
	const plan: CompiledElementsPlan = {
		bindingLayout: "pool",
		arraySql,
		valueSql: fragments.slice(0, columns.length),
		typeSql: fragments.slice(columns.length),
		bindings: context.bindings,
	};
	assertPoolWithinLimit(context);
	if (!utf8WithinLimit(composeElementsStatement(plan), STATEMENT_LIMITS.compiledSqlBytes)) {
		throw new ExpressionError("sql_limit", "compiled SQL exceeds the SQL limit");
	}
	return plan;
}

export function compileQueryExpression(
	input: {
		filter?: ConditionExpression;
		projection?: readonly ProjectionExpression[];
		/** The columns of a graph step query, in place of `projection`. */
		columns?: readonly StepColumn[];
	},
	opts: { gsiSortKey?: boolean } = {},
): CompiledQueryPlan {
	const { filter, columns } = input;
	const projection: readonly (ProjectionExpression | StepColumn)[] | undefined = columns ?? input.projection;
	if (filter === undefined && projection === undefined) {
		throw new ExpressionError("invalid_ast", "a query plan needs a filter or a projection");
	}
	const filterAnalysis = filter === undefined ? undefined : validateConditionExpression(filter, "filter");
	const projectionAnalysis =
		projection === undefined ? undefined : columns === undefined ? validateProjectionExpression(projection) : validateStepColumns(columns);
	// The filter and the projection share one compile context. A path or a literal that both halves
	// use binds one time only.
	const context = createContext("filter", STORED_PRE_IMAGE, "pool");
	context.gsiSortKey = opts.gsiSortKey ?? false;
	const rawFilterSql = filter === undefined ? null : compileCondition(filter, context);
	context.expressionContext = "projection";
	const rawValueSql = projection?.map((entry) => renderColumnValue(entry, context)) ?? [];
	const rawTypeSql = projection?.map((entry) => renderColumnType(entry, context)) ?? [];
	const fragments = compactPlanParameters([...(rawFilterSql === null ? [] : [rawFilterSql]), ...rawValueSql, ...rawTypeSql], context);
	const filterSql = rawFilterSql === null ? null : fragments[0];
	const projectionOffset = rawFilterSql === null ? 0 : 1;
	const valueSql = fragments.slice(projectionOffset, projectionOffset + rawValueSql.length);
	const typeSql = fragments.slice(projectionOffset + rawValueSql.length);
	assertPoolWithinLimit(context);
	const projectionFragments = projection === undefined ? null : { names: projectionAnalysis!.names, valueSql, typeSql };
	const widest = composeQueryStatement(
		{ filterSql, projection: projectionFragments },
		{ select: "projection", direction: "desc", scanConditions: QUERY_WIDEST_SCAN_CONDITIONS },
	);
	if (!utf8WithinLimit(widest, STATEMENT_LIMITS.compiledSqlBytes)) {
		throw new ExpressionError("sql_limit", "compiled SQL exceeds the SQL limit");
	}
	return {
		version: QUERY_PLAN_VERSION,
		kind: "query",
		bindingLayout: "pool",
		filterSql,
		projection: projectionFragments,
		bindings: context.bindings,
		bindingCount: context.bindings.length,
		// Every pool plan owns ?1 and binds it always, with the text "[]" when the plan has no
		// descriptor. Workers SQLite requires the bound value count to equal the statement's
		// parameter count. The scan parameters are numbered explicitly from ?2.
		completeBindingCount: POOL_PARAM + QUERY_MAX_TRAILING_BINDING_COUNT,
		requiredColumns: EXPRESSION_REQUIRED_COLUMNS.filter(
			(column) =>
				filterAnalysis?.requiredColumns.includes(column) === true || projectionAnalysis?.requiredColumns.includes(column) === true,
		),
		dataDependencies: { completeData: context.completeData, paths: [...context.paths] },
	};
}

/** The compile context of one plan. `paramOffset` is the count of the fixed statement bindings before a "direct" plan. */
function createContext(
	expressionContext: ExpressionContext,
	preImage: PreImage,
	bindingLayout: ExpressionBindingLayout,
	paramOffset = 0,
): CompileContext {
	return {
		bindings: [],
		bindingIndexes: {},
		bindingLayout,
		poolParam: bindingLayout === "pool" ? POOL_PARAM : 0,
		paramOffset,
		completeData: false,
		paths: new Set(),
		expressionContext,
		preImage,
		renderers: undefined,
		gsiSortKey: false,
	};
}

/** The value fragment of one entry of a projection, or of one column of a graph step read. */
function renderColumnValue(column: ProjectionExpression | StepColumn, context: CompileContext): string {
	if ("when" in column) {
		return renderColumnCondition(column.when, context);
	}
	if ("storedData" in column) {
		context.completeData = true;
		return `CASE WHEN i.data_kind = ${JSON_KIND} THEN json(i.data) ELSE i.data END`;
	}
	const value = renderProjectionValue(column.expr, context);
	return "unless" in column && column.unless !== undefined
		? `CASE WHEN ${renderColumnCondition(column.unless, context)} THEN NULL ELSE ${value} END`
		: value;
}

/** The type fragment of the column that `renderColumnValue` renders. */
function renderColumnType(column: ProjectionExpression | StepColumn, context: CompileContext): string {
	if ("when" in column) {
		return "'boolean'";
	}
	if ("storedData" in column) {
		// A cell of the type `object` holds JSON text, so the type tells a json item from a text item, also
		// when the JSON document is a scalar.
		return `CASE i.data_kind WHEN ${JSON_KIND} THEN 'object' WHEN ${TEXT_KIND} THEN 'text' ELSE 'bytes' END`;
	}
	const type = renderProjectionType(column.expr, context);
	return "unless" in column && column.unless !== undefined
		? `CASE WHEN ${renderColumnCondition(column.unless, context)} THEN 'missing' ELSE ${type} END`
		: type;
}

/** A condition of a column. It has the rules of a filter, and it is 1 or 0 and never NULL. */
function renderColumnCondition(condition: ConditionExpression, context: CompileContext): string {
	context.expressionContext = "filter";
	const sql = compileCondition(condition, context);
	context.expressionContext = "projection";
	return sql;
}

/**
 * The value fragment of one projection entry. A whole `data` reference is special: the stored JSONB
 * blob is not the public form, so an array or an object leaves as JSON text and a root scalar leaves
 * as the SQL scalar, which keeps its type column true. Everything else renders as a logical value.
 */
function renderProjectionValue(value: ExpressionValue, context: CompileContext): string {
	if ("ref" in value && value.ref === "data" && value.path === undefined) {
		context.completeData = true;
		const { data, isJson } = context.preImage;
		return `CASE WHEN ${isJson} AND json_type(${data}) IN ('array', 'object') THEN json(${data}) WHEN ${isJson} THEN json_extract(${data}, '$') ELSE ${data} END`;
	}
	return renderValue(value, "logical", context);
}

/**
 * The type fragment of one projection entry: the native type name when the value is present, else
 * 'missing'. A value that is always present folds the CASE away. The type of a reference is already
 * 'missing' when the reference is absent, so it needs no presence test.
 */
function renderProjectionType(value: ExpressionValue, context: CompileContext): string {
	if ("ref" in value) {
		return renderType(value, context);
	}
	const present = renderPresent(value, context);
	const type = renderType(value, context);
	if (present === "1") {
		return type;
	}
	return `CASE WHEN (${present}) THEN ${type} ELSE 'missing' END`;
}

function assertPoolWithinLimit(context: CompileContext): void {
	const poolText = materializeExpressionBindings(context.bindings, "pool")[0] as string;
	if (!utf8WithinLimit(poolText, EXPRESSION_LIMITS.canonicalPayloadBytes)) {
		throw new ExpressionError("sql_limit", "pooled bindings exceed the payload limit");
	}
}

type DataUpdateAction = UpdateAction & { target: DataUpdateTarget };
type DataUpdateTarget = Extract<UpdateTarget, { ref: "data" }>;

function isDataAction(action: UpdateAction): action is DataUpdateAction {
	return action.target.ref === "data";
}

/**
 * The per-item test that a `set` value of `ttlAt` is a whole number greater than zero, the rule of
 * `validateTtlAt` for the literal field. A missing value passes, because the present test of the
 * value rejects it as `update_not_applicable`.
 *
 * The test compares the value with its integer cast and does not test `typeof(...) = 'integer'`:
 * Workers SQLite binds every JS number as a real, so a literal 1700000000 is a real. The TTL
 * columns have INTEGER affinity, so they store a whole real as an integer. The type test keeps out
 * a JSON boolean, which json_extract reads as the integer 1 or 0.
 *
 * `v = MAX(CAST(v AS INTEGER), 1)` is `v > 0 AND v = CAST(v AS INTEGER)` with one copy of the value
 * SQL less. A whole v is equal to its cast, so the test passes only when the cast is 1 or more. A v
 * that is not whole is not equal to its cast, and it is not 1, so the test fails.
 */
function ttlValidSql(value: ExpressionValue, valueSql: string, presentSql: string, context: CompileContext): string {
	const typeSql = renderType(value, context);
	const typeTerm = constTypeName(typeSql) === "number" ? "" : `${typeSql} = 'number' AND `;
	const validSql = `${typeTerm}${valueSql} = MAX(CAST(${valueSql} AS INTEGER), 1)`;
	return presentSql === "1" ? `(${validSql})` : `(CASE WHEN ${presentSql} THEN (${validSql}) ELSE 1 END)`;
}

function orderUpdateActions(actions: readonly DataUpdateAction[]): readonly DataUpdateAction[] {
	type PlainIndexRemoval = {
		index: number;
		actionIndex: number;
		action: DataUpdateAction;
	};
	const groups = new Map<string, PlainIndexRemoval[]>();

	for (let i = 0; i < actions.length; i++) {
		const action = actions[i];
		if (action.action !== "remove") {
			continue;
		}
		const segments = validateWriteJsonPath(action.target.path, { allowAppend: false });
		const last = segments[segments.length - 1];
		if (last.kind === "index") {
			const parent = parentJsonPath(action.target.path);
			let group = groups.get(parent);
			if (!group) {
				group = [];
				groups.set(parent, group);
			}
			group.push({ index: last.index, actionIndex: i, action });
		}
	}

	let needsReorder = false;
	for (const group of groups.values()) {
		if (group.length > 1) {
			for (let i = 0; i < group.length - 1; i++) {
				if (group[i].index < group[i + 1].index) {
					needsReorder = true;
					break;
				}
			}
		}
		if (needsReorder) {
			break;
		}
	}

	if (!needsReorder) {
		return actions;
	}

	const result = [...actions];
	for (const group of groups.values()) {
		if (group.length <= 1) {
			continue;
		}
		const sorted = [...group].sort((a, b) => b.index - a.index);
		for (let i = 0; i < group.length; i++) {
			result[group[i].actionIndex] = sorted[i].action;
		}
	}

	return result;
}

function targetGuardSql(target: DataUpdateTarget, context: CompileContext): string {
	const segments = validateWriteJsonPath(target.path, { allowAppend: true });
	const last = segments[segments.length - 1];
	if (last.kind === "member") {
		const parentPath = parentJsonPath(target.path);
		const parentParam = bindPath(parentPath, context);
		return `(json_type(${context.preImage.data}, ${parentParam}) = 'object')`;
	}
	if (last.kind === "append") {
		const parentPath = parentJsonPath(target.path);
		const parentParam = bindPath(parentPath, context);
		return `(json_type(${context.preImage.data}, ${parentParam}) = 'array')`;
	}
	const targetParam = bindPath(target.path, context);
	return `(json_type(${context.preImage.data}, ${targetParam}) IS NOT NULL)`;
}

function renderUpdateValue(value: ExpressionValue, context: CompileContext): string {
	return renderValue(value, "json", context);
}

/**
 * The per-item test that one `set` value is a type a JSON document can hold.
 *
 * JSON has no byte type. `validateUpdateExpression` refuses a value that can ONLY be bytes, but two
 * kinds of value are bytes for some items and not for others, and neither is decidable at compile
 * time: a key reference is text for a text key and bytes for a binary one, and a SQLite function is
 * typed by what it returns at run time. Without this test such a value writes a raw blob into the
 * document, which SQLite reads back as JSONB — a byte that happens to be valid JSONB becomes a
 * silently wrong member, and one that is not corrupts the document past the point where a read can
 * decode it.
 *
 * Returns "1" when the type is a compile-time constant, which is the common case and costs nothing.
 * A constant `bytes` throws: only a byte literal renders one, and `renderUpdateValue` has already
 * refused it, so this is the guard behind that guard.
 */
function valueTypeGuardSql(value: ExpressionValue, context: CompileContext): string {
	const typeSql = renderType(value, context);
	const constType = constTypeName(typeSql);
	if (constType !== undefined) {
		if (constType === "bytes") {
			throw new ExpressionError("invalid_type", "an update value must not be bytes");
		}
		return "1";
	}
	return `(${typeSql} <> 'bytes')`;
}

/**
 * Removes the bindings that the SQL does not use. Constant folding can discard a rendered fragment
 * after its binding was registered, and Workers SQLite requires the bound value count to equal the
 * parameter count of the statement. The bindings that stay keep their order and get dense numbers.
 *
 * A fragment refers to binding `i` as `?N` under the "direct" layout, where N is `paramOffset + i + 1`,
 * and as `json_extract(?P, '$[i]')` under the "pool" layout. The pool array must be dense because the
 * runtime builds it from the bindings that stay, so element i of the bound array is binding i.
 */
function compactParameters(sql: string, context: CompileContext): string {
	return compactPlanParameters([sql], context)[0];
}

function compactPlanParameters(sqlList: string[], context: CompileContext): string[] {
	const pool = context.bindingLayout === "pool";
	// The text before the digits of each reference, and the number of the first binding.
	const marker = pool ? `?${context.poolParam}, '$[` : "?";
	const first = pool ? 0 : context.paramOffset + 1;
	const bindingCount = context.bindings.length;
	// Step 1: find the bindings that the SQL uses. `used[i]` is 1 when a fragment refers to binding i.
	const used = new Uint8Array(bindingCount);
	let usedCount = 0;
	for (const sql of sqlList) {
		for (let at = sql.indexOf(marker); at !== -1; ) {
			// Read the number that follows the marker.
			const digitsStart = at + marker.length;
			let end = digitsStart;
			let number = 0;
			// The position of a character in DIGITS is its value, and -1 means that the number ended.
			for (let digit = DIGITS.indexOf(sql[end]); digit !== -1; digit = DIGITS.indexOf(sql[++end])) {
				number = number * 10 + digit;
			}
			// Count each binding one time. A marker with no digits after it is not a reference.
			const index = number - first;
			if (end > digitsStart && index >= 0 && index < bindingCount && used[index] === 0) {
				used[index] = 1;
				usedCount++;
			}
			at = sql.indexOf(marker, end);
		}
	}
	// Step 2: when the SQL uses each binding, which is the usual result, nothing changes.
	if (usedCount === bindingCount) {
		return sqlList;
	}
	// Step 3: keep the used bindings in their order. `remap` gives the new index of each one.
	const remap = new Map<number, number>();
	const survivors: ExpressionBindingDescriptor[] = [];
	for (let index = 0; index < bindingCount; index++) {
		if (used[index] === 1) {
			remap.set(index, survivors.length);
			survivors.push(context.bindings[index]);
		}
	}
	context.bindings = survivors;
	// Step 4: write the new index into each reference of each fragment.
	if (pool) {
		const elementPattern = new RegExp(String.raw`\?${context.poolParam}, '\$\[(\d+)\]'`, "g");
		return sqlList.map((sql) =>
			sql.replace(elementPattern, (_, digits: string) => `?${context.poolParam}, '$[${remap.get(Number(digits))}]'`),
		);
	}
	return sqlList.map((sql) =>
		sql.replace(DIRECT_PARAMETER_PATTERN, (_, digits: string) => `?${first + remap.get(Number(digits) - first)!}`),
	);
}

function compileCondition(condition: ConditionExpression, context: CompileContext): string {
	switch (condition.op) {
		case "true":
			return "(1)";
		case "false":
			return "(0)";
		case "eq":
		case "ne":
		case "lt":
		case "lte":
		case "gt":
		case "gte":
			return compileComparison(condition.op, condition.args[0], condition.args[1], context);
		case "between":
			return `(${compileComparison("gte", condition.args[0], condition.args[1], context)} AND ${compileComparison("lte", condition.args[0], condition.args[2], context)})`;
		case "in":
			return compileIn(condition.args, context);
		case "and":
		case "or": {
			// An empty `and` has no condition that fails, and an empty `or` has no condition that passes.
			if (condition.args.length === 0) {
				return condition.op === "and" ? "(1)" : "(0)";
			}
			// A chain can have hundreds of terms, so it is joined as balanced groups.
			const terms = condition.args.map((arg) => compileCondition(arg, context));
			return `(${joinBalanced(terms, condition.op === "and" ? " AND " : " OR ")})`;
		}
		case "not":
			return `(NOT ${compileCondition(condition.args[0], context)})`;
		case "exists":
			return `(${renderPresent(condition.args[0], context)})`;
		case "not_exists":
			return `(NOT ${renderPresent(condition.args[0], context)})`;
		case "begins_with":
			return compileBeginsWith(condition.args[0], condition.args[1], context);
		case "contains":
			return compileContains(condition.args[0], condition.args[1], context);
	}
}

/** Appends one AND term; drops constant-true terms and reports a constant-false term. */
function addTerm(terms: string[], term: string): boolean {
	if (term === "0") {
		return false;
	}
	if (term !== "1") {
		terms.push(term);
	}
	return true;
}

/** Returns the native type name when the rendered type SQL is a compile-time constant like `'text'`. */
function constTypeName(typeSql: string): string | undefined {
	return typeSql.startsWith("'") ? typeSql.slice(1, -1) : undefined;
}

function typeListSql(types: readonly string[]): string {
	return types.map((type) => `'${type}'`).join(", ");
}

/**
 * Appends the type guards for one comparison: both sides must have the same native type and that
 * type must be one of `allowed`. Guards that are decidable at compile time are folded away.
 * Returns false when the guards can never pass.
 */
function pushTypeGuards(terms: string[], leftType: string, rightType: string, allowed: readonly string[]): boolean {
	const leftConst = constTypeName(leftType);
	const rightConst = constTypeName(rightType);
	if (leftConst !== undefined && rightConst !== undefined) {
		if (leftConst !== rightConst) {
			return false;
		}
	} else {
		terms.push(`${leftType} = ${rightType}`);
	}
	const knownType = leftConst ?? rightConst;
	if (knownType !== undefined) {
		return allowed.includes(knownType);
	}
	terms.push(`${leftType} IN (${typeListSql(allowed)})`);
	return true;
}

/** For each literal type, the test on the `json_type` of a data path that has the type. */
const JSON_TYPE_TEST: { readonly [type: string]: string | undefined } = {
	null: "= 'null'",
	boolean: "IN ('true', 'false')",
	number: "IN ('integer', 'real')",
	text: "= 'text'",
};

/**
 * The one guard that a data path is present and has the native type `type`, or nothing when `value`
 * is not a data path or the type has no test. The caller then uses the general guards.
 *
 * `json_type` returns NULL for an absent path, and a `CASE WHEN` reads NULL as false. Thus the guard
 * is 1 or 0 and never NULL, and a `NOT` around the comparison stays correct.
 */
function dataPathTypeGuard(value: ExpressionValue, type: string | undefined, context: CompileContext): string | undefined {
	const test = type === undefined ? undefined : JSON_TYPE_TEST[type];
	if (test === undefined || !("ref" in value) || value.ref !== "data" || value.path === undefined) {
		return undefined;
	}
	recordDataReference(value, context);
	const { data, isJson } = context.preImage;
	return `CASE WHEN ${isJson} AND json_type(${data}, ${bindPath(value.path, context)}) ${test} THEN 1 ELSE 0 END`;
}

/**
 * Appends the presence guards and the type guards of a comparison of two values. A data path against
 * a literal gets one guard, because the type of the literal is known here. Returns false when the
 * guards can never pass.
 */
function pushComparisonGuards(
	terms: string[],
	left: ExpressionValue,
	right: ExpressionValue,
	allowed: readonly string[],
	context: CompileContext,
): boolean {
	const leftLiteral = literalNativeType(left);
	const rightLiteral = literalNativeType(right);
	const guard = dataPathTypeGuard(left, rightLiteral, context) ?? dataPathTypeGuard(right, leftLiteral, context);
	if (guard !== undefined) {
		terms.push(guard);
		return allowed.includes((rightLiteral ?? leftLiteral)!);
	}
	if (!addTerm(terms, renderPresent(left, context)) || !addTerm(terms, renderPresent(right, context))) {
		return false;
	}
	return pushTypeGuards(terms, renderType(left, context), renderType(right, context), allowed);
}

function compileComparison(
	op: "eq" | "ne" | "lt" | "lte" | "gt" | "gte",
	left: ExpressionValue,
	right: ExpressionValue,
	context: CompileContext,
): string {
	const [leftMode, rightMode] = comparisonModes(left, right);
	const terms: string[] = [];
	const allowedTypes = op === "eq" || op === "ne" ? EQUALITY_TYPE_NAMES : ORDERED_TYPE_NAMES;
	if (!pushComparisonGuards(terms, left, right, allowedTypes, context)) {
		return "(0)";
	}
	const leftValue = renderValue(left, leftMode, context);
	const rightValue = renderValue(right, rightMode, context);
	const comparison =
		op === "eq"
			? `(${leftValue} IS ${rightValue})`
			: op === "ne"
				? `(NOT (${leftValue} IS ${rightValue}))`
				: `${leftValue} ${comparisonOperator(op)} ${rightValue}`;
	terms.push(comparison);
	return `(${terms.join(" AND ")})`;
}

function comparisonOperator(op: "lt" | "lte" | "gt" | "gte"): string {
	switch (op) {
		case "lt":
			return "<";
		case "lte":
			return "<=";
		case "gt":
			return ">";
		case "gte":
			return ">=";
	}
}

function compileIn(args: readonly ExpressionValue[], context: CompileContext): string {
	const target = args[0];
	const choices = args.slice(1);
	// An `in` with no choices has no value to match.
	if (choices.length === 0) {
		return "(0)";
	}
	const firstType = literalNativeType(choices[0]);
	if (firstType !== undefined && firstType !== "null" && choices.every((choice) => literalNativeType(choice) === firstType)) {
		const mode: ValueMode = isDirectKeyReference(target) && (firstType === "text" || firstType === "bytes") ? "key" : "logical";
		const terms: string[] = [];
		const guard = dataPathTypeGuard(target, firstType, context);
		if (guard !== undefined) {
			terms.push(guard);
		} else {
			if (!addTerm(terms, renderPresent(target, context))) {
				return "(0)";
			}
			const type = renderType(target, context);
			const typeConst = constTypeName(type);
			if (typeConst !== undefined) {
				if (typeConst !== firstType) {
					return "(0)";
				}
			} else {
				terms.push(`${type} = '${firstType}'`);
			}
		}
		const choiceSql = choices.map((choice) => renderValue(choice, mode, context)).join(", ");
		terms.push(`${renderValue(target, mode, context)} IN (${choiceSql})`);
		return `(${terms.join(" AND ")})`;
	}
	const comparisons = choices.map((choice) => compileComparison("eq", target, choice, context));
	return `(${joinBalanced(comparisons, " OR ")})`;
}

function compileBeginsWith(value: ExpressionValue, prefix: ExpressionValue, context: CompileContext): string {
	const [valueMode, prefixMode] = comparisonModes(value, prefix);
	const terms: string[] = [];
	if (!pushComparisonGuards(terms, value, prefix, PREFIX_TYPE_NAMES, context)) {
		return "(0)";
	}
	const valueSql = renderValue(value, valueMode, context);
	const prefixSql = renderValue(prefix, prefixMode, context);
	terms.push(`substr(${valueSql}, 1, length(${prefixSql})) IS ${prefixSql}`);
	return `(${terms.join(" AND ")})`;
}

/**
 * Containment always compares logical values, never canonical key bytes: the `0xFF` binary-key tag
 * must not become part of the searched content, or a subsequence search on a key would only match at
 * the start. The logical key type guard still keeps text keys and binary keys apart.
 */
function compileContains(container: ExpressionValue, search: ExpressionValue, context: CompileContext): string {
	const containerPresent = renderPresent(container, context);
	const searchPresent = renderPresent(search, context);
	const containerType = renderType(container, context);
	const searchType = renderType(search, context);

	let scalar = "0";
	const scalarTerms: string[] = [];
	if (
		addTerm(scalarTerms, containerPresent) &&
		addTerm(scalarTerms, searchPresent) &&
		pushTypeGuards(scalarTerms, containerType, searchType, PREFIX_TYPE_NAMES)
	) {
		scalarTerms.push(`instr(${renderValue(container, "logical", context)}, ${renderValue(search, "logical", context)}) > 0`);
		scalar = `(${scalarTerms.join(" AND ")})`;
	}

	let array = "0";
	const arrayGuards: string[] = [];
	let arrayPossible = addTerm(arrayGuards, containerPresent) && addTerm(arrayGuards, searchPresent);
	const containerConst = constTypeName(containerType);
	if (arrayPossible && containerConst !== undefined) {
		arrayPossible = containerConst === "array";
	} else if (arrayPossible) {
		arrayGuards.push(`${containerType} = 'array'`);
	}
	const searchConst = constTypeName(searchType);
	if (arrayPossible && searchConst !== undefined) {
		arrayPossible = ARRAY_SEARCH_TYPE_NAMES.includes(searchConst);
	} else if (arrayPossible) {
		arrayGuards.push(`${searchType} IN (${typeListSql(ARRAY_SEARCH_TYPE_NAMES)})`);
	}
	if (arrayPossible) {
		const exists = `EXISTS (SELECT 1 FROM json_each(${renderValue(container, "logical", context)}) AS je WHERE ${JSON_EACH_TYPE_SQL} = ${searchType} AND je.value IS ${renderValue(search, "logical", context)})`;
		array = arrayGuards.length > 0 ? `(CASE WHEN ${arrayGuards.join(" AND ")} THEN ${exists} ELSE 0 END)` : `(${exists})`;
	}

	if (scalar === "0" && array === "0") {
		return "(0)";
	}
	if (array === "0") {
		return scalar;
	}
	if (scalar === "0") {
		return array;
	}
	return `(${scalar} OR ${array})`;
}

/** The one renderer set of a compile. An expression with no function node makes none. */
function renderersOf(context: CompileContext): OperationRenderers {
	return (context.renderers ??= {
		renderValue: (val, mode) => renderValue(val, mode, context),
		renderType: (val) => renderType(val, context),
		renderPresent: (val) => renderPresent(val, context),
		renderSize: (val) => renderSize(val, context),
	});
}

function renderPresent(value: ExpressionValue, context: CompileContext): string {
	if ("val" in value) {
		return "1";
	}
	if ("b64" in value) {
		return "1";
	}
	if ("ref" in value) {
		return referencePresent(value, context);
	}
	const operation = getOperationDefinition(value.fn);
	if (operation && matchesContext(operation.contexts ?? EXPRESSION_CONTEXT_ALL, context.expressionContext)) {
		if (operation.renderPresent) {
			return operation.renderPresent(value.args, renderersOf(context));
		}
		return "1";
	}
	throw new ExpressionError("invalid_function", "unknown expression function");
}

function renderType(value: ExpressionValue, context: CompileContext): string {
	if ("val" in value) {
		return `'${literalType(value.val as JsonPrimitive)}'`;
	}
	if ("b64" in value) {
		return "'bytes'";
	}
	if ("ref" in value) {
		return referenceType(value, context);
	}
	const operation = getOperationDefinition(value.fn);
	if (operation && matchesContext(operation.contexts ?? EXPRESSION_CONTEXT_ALL, context.expressionContext)) {
		if (operation.renderType) {
			return operation.renderType(value.args, renderersOf(context));
		}
		const call = `${operation.name.slice("sqlite.".length)}(${value.args.map((arg) => renderValue(arg, "sqlite", context)).join(", ")})`;
		return `CASE typeof(${call}) WHEN 'null' THEN 'null' WHEN 'integer' THEN 'number' WHEN 'real' THEN 'number' WHEN 'text' THEN 'text' WHEN 'blob' THEN 'bytes' ELSE 'missing' END`;
	}
	throw new ExpressionError("invalid_function", "unknown expression function");
}

function renderValue(value: ExpressionValue, mode: ValueMode, context: CompileContext): string {
	if (mode === "json") {
		if ("val" in value) {
			if (value.val === true) {
				return "jsonb('true')";
			}
			if (value.val === false) {
				return "jsonb('false')";
			}
			if (value.val === null) {
				return "NULL";
			}
			return bindLiteral(value.val as JsonPrimitive, "logical", context);
		}
		// A byte literal has no JSON form. validateUpdateExpression refuses it before compilation, so
		// this answers only a caller that compiles a value the validator never saw.
		if ("b64" in value) {
			throw new ExpressionError("invalid_type", "an update value must not be bytes");
		}
		if ("ref" in value) {
			return referenceValue(value, "json", context);
		}
		const operation = getOperationDefinition(value.fn);
		if (operation && matchesContext(operation.contexts ?? EXPRESSION_CONTEXT_ALL, context.expressionContext)) {
			// An operation that returns one of its arguments must render that argument in "json" mode
			// as well, which is what renderJsonValue is for. Everything else computes a new value that
			// is already in its final form.
			return (operation.renderJsonValue ?? operation.renderValue)(value.args, renderersOf(context));
		}
		throw new ExpressionError("invalid_function", "unknown expression function");
	}
	if ("val" in value) {
		return bindLiteral(value.val as JsonPrimitive, mode, context);
	}
	if ("b64" in value) {
		return bindByteLiteral(value, mode, context);
	}
	if ("ref" in value) {
		return referenceValue(value, mode, context);
	}
	const operation = getOperationDefinition(value.fn);
	if (operation && matchesContext(operation.contexts ?? EXPRESSION_CONTEXT_ALL, context.expressionContext)) {
		return operation.renderValue(value.args, renderersOf(context));
	}
	throw new ExpressionError("invalid_function", "unknown expression function");
}

function renderSize(value: ExpressionValue, context: CompileContext): string {
	const type = renderType(value, context);
	const valueSql = renderValue(value, "logical", context);
	const typeConst = constTypeName(type);
	if (typeConst === "text" || typeConst === "bytes") {
		return `octet_length(${valueSql})`;
	}
	if (typeConst === "array" || typeConst === "object") {
		return `(SELECT count(*) FROM json_each(${valueSql}))`;
	}
	if (typeConst !== undefined) {
		return "NULL";
	}
	return `CASE WHEN ${type} IN ('text', 'bytes') THEN octet_length(${valueSql}) WHEN ${type} IN ('array', 'object') THEN (SELECT count(*) FROM json_each(${valueSql})) END`;
}

function referencePresent(reference: ExpressionReference, context: CompileContext): string {
	switch (reference.ref) {
		case "data":
			if (reference.path !== undefined) {
				recordDataReference(reference, context);
				return `CASE WHEN ${context.preImage.isJson} THEN json_type(${context.preImage.data}, ${bindPath(reference.path, context)}) IS NOT NULL ELSE 0 END`;
			}
			context.completeData = true;
			return `(${context.preImage.dataPresent})`;
		case "hashKey":
		case "version":
			return "(i.hk IS NOT NULL)";
		case "sortKey":
			return context.gsiSortKey ? GSI_SORT_KEY_PRESENT : `(i.hk IS NOT NULL AND length(i.sk) > 0)`;
		case "ttlAt":
			return `(i.hk IS NOT NULL AND i.ttl_epoch_utc_seconds IS NOT NULL)`;
		case "element":
			return reference.path === undefined
				? "1"
				: `CASE WHEN ${ELEMENT_HAS_PATHS} THEN json_type(e.value, ${bindPath(reference.path, context)}) IS NOT NULL ELSE 0 END`;
	}
}

function referenceType(reference: ExpressionReference, context: CompileContext): string {
	switch (reference.ref) {
		case "hashKey":
			return keyType("i.hk", "i.hk IS NOT NULL");
		case "sortKey":
			return context.gsiSortKey
				? keyType(GSI_SORT_KEY_VALUE, GSI_SORT_KEY_PRESENT)
				: keyType("i.sk", "i.hk IS NOT NULL AND length(i.sk) > 0");
		case "version":
			return `CASE WHEN i.hk IS NOT NULL THEN 'number' ELSE 'missing' END`;
		case "ttlAt":
			return `CASE WHEN i.hk IS NOT NULL AND i.ttl_epoch_utc_seconds IS NOT NULL THEN 'number' ELSE 'missing' END`;
		case "data":
			if (reference.path !== undefined) {
				recordDataReference(reference, context);
				const path = bindPath(reference.path, context);
				return `CASE WHEN ${context.preImage.isJson} THEN ${jsonTypeSql(`json_type(${context.preImage.data}, ${path})`)} ELSE 'missing' END`;
			}
			context.completeData = true;
			return `CASE WHEN ${context.preImage.isJson} THEN ${jsonTypeSql(`json_type(${context.preImage.data})`)} WHEN i.data_kind = ${BYTES_KIND} THEN 'bytes' WHEN i.data_kind = ${TEXT_KIND} THEN 'text' ELSE 'missing' END`;
		case "element":
			return reference.path === undefined
				? jsonTypeSql("e.type")
				: `CASE WHEN ${ELEMENT_HAS_PATHS} THEN ${jsonTypeSql(`json_type(e.value, ${bindPath(reference.path, context)})`)} ELSE 'missing' END`;
	}
}

function referenceValue(reference: ExpressionReference, mode: ValueMode, context: CompileContext): string {
	switch (reference.ref) {
		case "hashKey":
			return mode === "key" ? "i.hk" : logicalKeyValue("i.hk");
		case "sortKey": {
			const column = context.gsiSortKey ? GSI_SORT_KEY_VALUE : "i.sk";
			return mode === "key" ? column : logicalKeyValue(column);
		}
		case "version":
			return "i.v";
		case "ttlAt":
			return "i.ttl_epoch_utc_seconds";
		case "element":
			return reference.path === undefined
				? "e.value"
				: `CASE WHEN ${ELEMENT_HAS_PATHS} THEN json_extract(e.value, ${bindPath(reference.path, context)}) END`;
		case "data": {
			const data = context.preImage.data;
			if (reference.path !== undefined) {
				recordDataReference(reference, context);
				const path = bindPath(reference.path, context);
				if (mode === "json") {
					return `CASE json_type(${data}, ${path}) WHEN 'true' THEN jsonb('true') WHEN 'false' THEN jsonb('false') ELSE json_extract(${data}, ${path}) END`;
				}
				return `CASE WHEN ${context.preImage.isJson} THEN json_extract(${data}, ${path}) END`;
			}
			context.completeData = true;
			// The stored JSONB is already the document form, so both modes read it verbatim: a SQLite
			// function reads it as JSON, and jsonb_set stores it as a nested value.
			if (mode === "sqlite" || mode === "json") {
				return data;
			}
			return `CASE WHEN ${context.preImage.isJson} AND json_type(${data}) IN ('array', 'object') THEN ${data} WHEN ${context.preImage.isJson} THEN json_extract(${data}, '$') ELSE ${data} END`;
		}
	}
}

// The physical GSI sort key is `0xFF <entry prefix> [raw copy] <L> <flag> <D>` (see
// `shared/gsi/sort-key.ts`). `<D>` is the last byte, `<flag>` the byte before it, and `<L>` the `<D>`
// digits before `<flag>`: the byte length of the encoded GSI sort key. With the ':' flag, the GSI sort key
// holds no 0x00 byte, so it is the `<L>` bytes after the tag. With the '!' flag, it is the raw copy of
// `<L>` bytes before `<L>`. A GSI with no sort key gives the empty key, whose entry prefix starts with the
// separator 0x00 0x00. These expressions read each flag other than '!' as ':'. A new layout uses a new
// flag value, so it must also change these expressions.
const GSI_D = "CAST(substr(i.sk, -1, 1) AS INTEGER)";
const GSI_L = `CAST(substr(i.sk, -2 - ${GSI_D}, ${GSI_D}) AS INTEGER)`;
const GSI_SORT_KEY_VALUE = `(CASE WHEN substr(i.sk, -2, 1) = x'21' THEN substr(i.sk, -2 - ${GSI_D} - ${GSI_L}, ${GSI_L}) ELSE substr(i.sk, 2, ${GSI_L}) END)`;
const GSI_SORT_KEY_PRESENT = `(i.hk IS NOT NULL AND substr(i.sk, 2, 2) != x'0000')`;

function keyType(column: string, present: string): string {
	return `CASE WHEN ${present} THEN CASE WHEN substr(${column}, 1, 1) = x'ff' THEN 'bytes' ELSE 'text' END ELSE 'missing' END`;
}

// An absent sort key is stored as the empty key. It is a missing value, so its logical value is NULL
// and a function argument sees it as NULL. The hash key is never empty, so the branch is inert for it.
function logicalKeyValue(column: string): string {
	return `CASE WHEN length(${column}) = 0 THEN NULL WHEN substr(${column}, 1, 1) = x'ff' THEN substr(${column}, 2) ELSE CAST(${column} AS TEXT) END`;
}

function jsonTypeSql(jsonType: string): string {
	return `CASE ${jsonType} WHEN 'null' THEN 'null' WHEN 'true' THEN 'boolean' WHEN 'false' THEN 'boolean' WHEN 'integer' THEN 'number' WHEN 'real' THEN 'number' WHEN 'text' THEN 'text' WHEN 'array' THEN 'array' WHEN 'object' THEN 'object' ELSE 'missing' END`;
}

function comparisonModes(left: ExpressionValue, right: ExpressionValue): readonly [ValueMode, ValueMode] {
	if ((isDirectKeyReference(left) && isKeyLiteral(right)) || (isDirectKeyReference(right) && isKeyLiteral(left))) {
		return ["key", "key"];
	}
	if (isDirectKeyReference(left) && isDirectKeyReference(right)) {
		return ["key", "key"];
	}
	return ["logical", "logical"];
}

function isDirectKeyReference(value: ExpressionValue): boolean {
	return "ref" in value && (value.ref === "hashKey" || value.ref === "sortKey");
}

function isKeyLiteral(value: ExpressionValue): boolean {
	return ("val" in value && typeof value.val === "string") || "b64" in value;
}

function literalNativeType(value: ExpressionValue): "null" | "boolean" | "number" | "text" | "bytes" | undefined {
	if ("b64" in value) {
		return "bytes";
	}
	if (!("val" in value)) {
		return;
	}
	return literalType(value.val as JsonPrimitive);
}

function literalType(value: JsonPrimitive): "null" | "boolean" | "number" | "text" {
	if (value === null) {
		return "null";
	}
	if (typeof value === "boolean") {
		return "boolean";
	}
	if (typeof value === "number") {
		return "number";
	}
	return "text";
}

function bindLiteral(value: JsonPrimitive, mode: ValueMode, context: CompileContext): string {
	const bound = typeof value === "number" && Object.is(value, -0) ? 0 : value;
	const sql = bindDescriptor(mode === "key" && typeof bound === "string" ? "keyText" : "val", bound, context);
	// Workers SQLite binds every JavaScript number as a REAL. Without the cast, an update stores the
	// literal 1 as the JSON number 1.0, and a SQLite function reads it as a real. The pool layout reads
	// its literals from JSON text, where SQLite reads an integer below 2^63 as an INTEGER; the cast
	// gives the direct layout the same result.
	const isInteger = typeof bound === "number" && Number.isInteger(bound) && Math.abs(bound) < 2 ** 63;
	return context.bindingLayout === "direct" && isInteger ? `CAST(${sql} AS INTEGER)` : sql;
}

function bindByteLiteral(value: { b64: string }, mode: ValueMode, context: CompileContext): string {
	const { canonical } = decodeByteLiteral(value);
	return bindDescriptor(mode === "key" ? "keyB64" : "b64", canonical, context);
}

function bindPath(path: string, context: CompileContext): string {
	return bindDescriptor("path", path, context);
}

/**
 * Registers one binding and returns its SQL reference, so a fragment rendered many times reuses one
 * binding. Under the "direct" layout that is the numbered parameter `?N`, counting from after the
 * fixed statement bindings. Under the "pool" layout it is a `json_extract` of element `i` of the
 * pool parameter, wrapped in `unhex` for the descriptors that carry hex-encoded bytes.
 *
 * `value` must be the value type of `kind`. Two bindings are the same when they have the same kind
 * and the same value, and a `Map` keeps `1` and `"1"` apart.
 */
function bindDescriptor(kind: ExpressionBindingDescriptor["kind"], value: JsonPrimitive, context: CompileContext): string {
	const indexes = (context.bindingIndexes[kind] ??= new Map<JsonPrimitive, number>());
	let index = indexes.get(value);
	if (index === undefined) {
		index = context.bindings.length;
		context.bindings.push({ kind, value } as ExpressionBindingDescriptor);
		indexes.set(value, index);
	}
	if (context.bindingLayout === "pool") {
		const element = `json_extract(?${context.poolParam}, '$[${index}]')`;
		switch (kind) {
			case "val":
			case "path":
				return element;
			case "keyText":
			case "keyB64":
			case "b64":
				return `unhex(${element})`;
		}
	}
	return `?${context.paramOffset + index + 1}`;
}

function recordDataReference(reference: Extract<ExpressionReference, { ref: "data" }>, context: CompileContext): void {
	if (reference.path === undefined) {
		context.completeData = true;
	} else {
		context.paths.add(reference.path);
	}
}
