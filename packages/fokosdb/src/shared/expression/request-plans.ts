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
	type CompiledProjectionPlan,
	type CompiledQueryPlan,
	type CompiledUpdatePlan,
} from "./plan.js";
import type { ConditionExpression, ProjectionExpression, QueryExpressions, UpdateExpression } from "../../protocol/fokosdb/expressions.js";
import type { GraphStepOp } from "../../protocol/fokosdb/graph.js";

// Each function compiles the expression tree of a request, and refuses a request that carries a
// compiled plan.

export function conditionPlanOf(condition: ConditionExpression): CompiledConditionPlan {
	refuseCompiledPlan(condition);
	return compileConditionExpression(condition);
}

/**
 * `compile`, which runs one time for each tree object. One request runs the plan of a tree for many items, or
 * in more than one statement, and each statement gets the same plan and the same bound values. The map holds
 * the tree weakly, so a plan lives only as long as its request.
 */
function onePlanForEachTree<Tree extends object, Args extends unknown[], Plan>(
	compile: (tree: Tree, ...args: Args) => Plan,
): (tree: Tree, ...args: Args) => Plan {
	const plans = new WeakMap<Tree, Plan>();
	return (tree, ...args) => {
		let plan = plans.get(tree);
		if (plan === undefined) {
			plan = compile(tree, ...args);
			plans.set(tree, plan);
		}
		return plan;
	};
}

export const projectionPlanOf = onePlanForEachTree((projection: readonly ProjectionExpression[]): CompiledProjectionPlan => {
	refuseCompiledPlan(projection);
	return compileProjectionExpression(projection);
});

export const updatePlanOf = onePlanForEachTree((update: UpdateExpression): CompiledUpdatePlan => {
	refuseCompiledPlan(update);
	return compileUpdateExpression(update);
});

export const stepGetPlanOf = onePlanForEachTree(compileStepColumns);
export const stepArrayPlanOf = onePlanForEachTree(compileStepArray);
/** One request goes to one partition, and one partition serves the base table or one GSI. So a tree has one `gsiSortKey`. */
export const stepQueryPlanOf = onePlanForEachTree(
	({ query, columns }: GraphStepOp, gsiSortKey: boolean): CompiledQueryPlan =>
		compileQueryExpression({ filter: query?.filter, columns }, { gsiSortKey }),
);

/** `gsiSortKey` is true on a GSI table, where `{ ref: "sortKey" }` reads the GSI sort key of the physical key. */
export function queryPlanOf(query: QueryExpressions, gsiSortKey = false): CompiledQueryPlan {
	refuseCompiledPlan(query);
	return compileQueryExpression(query, { gsiSortKey });
}
