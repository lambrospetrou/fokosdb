import {
	compileConditionExpression,
	compileProjectionExpression,
	compileQueryExpression,
	compileStepArray,
	compileStepColumns,
	compileUpdateExpression,
} from "./compiler.js";
import {
	refuseCompiledPlan,
	type CompiledConditionPlan,
	type CompiledElementsPlan,
	type CompiledProjectionPlan,
	type CompiledQueryPlan,
	type CompiledUpdatePlan,
} from "./plan.js";
import type {
	ConditionExpression,
	ProjectionExpression,
	QueryExpressions,
	StepArray,
	StepColumn,
	UpdateExpression,
} from "../../protocol/fokosdb/expressions.js";

// Each function compiles the expression tree of a request, and refuses a request that carries a
// compiled plan.

export function conditionPlanOf(condition: ConditionExpression): CompiledConditionPlan {
	refuseCompiledPlan(condition);
	return compileConditionExpression(condition);
}

const projectionPlans = new WeakMap<readonly ProjectionExpression[], CompiledProjectionPlan>();

/**
 * One batch read runs one projection for many items: the projection of the request, or the projection
 * of an item. Thus the plan is kept for the tree object, as `updatePlanOf` keeps the plan of an update,
 * and one request compiles each tree one time.
 */
export function projectionPlanOf(projection: readonly ProjectionExpression[]): CompiledProjectionPlan {
	let plan = projectionPlans.get(projection);
	if (plan === undefined) {
		refuseCompiledPlan(projection);
		plan = compileProjectionExpression(projection);
		projectionPlans.set(projection, plan);
	}
	return plan;
}

// One graph step runs one operation for many reads, so the plans of its columns are kept as the plan of
// a projection is. One partition class serves the base table and the GSIs, but one request object goes
// to one partition only, so a kept query plan has one `gsiSortKey`.
const stepGetPlans = new WeakMap<readonly StepColumn[], CompiledProjectionPlan>();
const stepArrayPlans = new WeakMap<StepArray, CompiledElementsPlan>();
const stepQueryPlans = new WeakMap<StepQueryExpressions, CompiledQueryPlan>();

export function stepGetPlanOf(columns: readonly StepColumn[]): CompiledProjectionPlan {
	let plan = stepGetPlans.get(columns);
	if (plan === undefined) {
		plan = compileStepColumns(columns);
		stepGetPlans.set(columns, plan);
	}
	return plan;
}

export function stepArrayPlanOf(array: StepArray): CompiledElementsPlan {
	let plan = stepArrayPlans.get(array);
	if (plan === undefined) {
		plan = compileStepArray(array);
		stepArrayPlans.set(array, plan);
	}
	return plan;
}

/** The filter and the columns of a graph step query. */
export type StepQueryExpressions = { filter?: ConditionExpression; columns: readonly StepColumn[] };

export function stepQueryPlanOf(query: StepQueryExpressions, gsiSortKey: boolean): CompiledQueryPlan {
	let plan = stepQueryPlans.get(query);
	if (plan === undefined) {
		plan = compileQueryExpression(query, { gsiSortKey });
		stepQueryPlans.set(query, plan);
	}
	return plan;
}

/** `gsiSortKey` is true on a GSI table, where `{ ref: "sortKey" }` reads the GSI sort key of the physical key. */
export function queryPlanOf(query: QueryExpressions, gsiSortKey = false): CompiledQueryPlan {
	refuseCompiledPlan(query);
	return compileQueryExpression(query, { gsiSortKey });
}

const updatePlans = new WeakMap<UpdateExpression, CompiledUpdatePlan>();

/**
 * One request runs the plan of an update in more than one statement: the probe, then a write or a
 * lock row. Thus the plan is kept for the tree object, and each statement of the request gets the
 * same plan and the same bound values. The map holds the tree weakly, so the plan lives only as long
 * as the request.
 */
export function updatePlanOf(update: UpdateExpression): CompiledUpdatePlan {
	let plan = updatePlans.get(update);
	if (plan === undefined) {
		refuseCompiledPlan(update);
		plan = compileUpdateExpression(update);
		updatePlans.set(update, plan);
	}
	return plan;
}
