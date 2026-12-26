/**
 * The plan of a graph: the checks before any I/O, the dependencies, and the columns that a partition
 * computes for each read. The columns of an operation hold the values of its result, and each value that
 * another operation takes from its item. This module does no I/O.
 */
import type { ConditionExpression, ProjectionExpression, StepArray, StepColumn } from "../../protocol/fokosdb/expressions.js";
import type { GraphSortKeyCondition, GraphStepNode, GraphStepReadPlan, GraphValue } from "../../protocol/fokosdb/graph.js";
import type { HashKey, SortKey } from "../../protocol/fokosdb/items.js";
import type { KeyBytes } from "../../protocol/sharding/keys.js";
import type { FokosDBLimits } from "../../protocol/fokosdb/policy.js";
import { FokosError, FokosValidationError, VALIDATION_CODES } from "../errors.js";
import { NO_KEY } from "../../sharding/storage-position.js";
import { withExpressionErrors } from "../errors-operations.js";
import { validateConditionExpression, validateProjectionExpression, validateStepColumns } from "../expression/semantic.js";
import { validateQueryLimit } from "../item-api.js";
import { validateGsiIndexName } from "../partition-context.js";
import { encodeHashKey, encodeSortBound, encodeSortKey, validateItemKeys, validateTransactGetItemCount } from "../transaction-limits.js";
import type { GraphOp, GraphTransactGetOp } from "./types.js";

/** The checks and the encoding of a key or of a sort-key operand. */
export const GRAPH_KEY_ENCODERS = {
	hashKey: (key: HashKey, limits: FokosDBLimits): KeyBytes => {
		validateItemKeys(key);
		return encodeHashKey(key, limits);
	},
	sortKey: (key: SortKey, limits: FokosDBLimits): KeyBytes => {
		// The hash key has its own check.
		validateItemKeys("-", key);
		return encodeSortKey(key, limits);
	},
	bound: encodeSortBound,
	/** An empty prefix is not a key. It reads every sort key. */
	prefix: (key: SortKey, limits: FokosDBLimits): KeyBytes => (key.length === 0 ? NO_KEY : encodeSortBound(key, limits)),
};

/** The columns of the items in the result. Undefined when the result has no items. */
export type GraphOutput =
	| { kind: "projected"; names: readonly string[]; columns: number[] }
	| { kind: "complete"; data: number; version: number; ttlAt: number }
	| undefined;

/** One kind of read: a `get`, a `query`, or the `do` of a `forEach`. */
export type GraphReadPlan = GraphStepReadPlan & {
	output: GraphOutput;
	/** Of a get: the graph fails when the item does not exist. */
	mustExist?: boolean;
};

type GraphNodeFields = {
	included: boolean;
	failOnMissing: boolean;
	/** The length of the longest chain of its dependencies. */
	level: number;
};
export type GraphReadNode = GraphStepNode & GraphNodeFields & { read: GraphReadPlan };
export type GraphTransactGetNode = Pick<GraphStepNode, "name" | "deps" | "skipIf"> &
	GraphNodeFields & {
		kind: "transactGet";
		items: { hashKey: GraphValue; sortKey?: GraphValue; projection?: readonly ProjectionExpression[] }[];
	};
export type GraphNode = GraphReadNode | GraphTransactGetNode;

/** Gives `e` the name of the operation, and the position of the element in a `forEach`. An error that has a name keeps it. */
export function nameGraphOp(e: unknown, op: string, index?: number): FokosError {
	const err = FokosError.wrap(e);
	err.attributes.graphGet ??= { op, ...(index === undefined ? {} : { index }) };
	return err;
}

const invalid = (message: string) => new FokosValidationError(VALIDATION_CODES.read_graph_invalid, { message });

/** Checks the graph, and gives its operations in an order where each one comes after its dependencies. */
export function planGraph(ops: Readonly<Record<string, GraphOp>>, limits: FokosDBLimits): GraphNode[] {
	if (typeof ops !== "object" || ops === null) {
		throw invalid("ops must be an object of operations");
	}
	const planner = new GraphPlanner(ops, limits);
	const nodes = new Map<string, GraphNode>();
	const named = <T>(name: string, fn: () => T): T => {
		try {
			return fn();
		} catch (e) {
			throw nameGraphOp(e, name);
		}
	};
	for (const [name, op] of Object.entries(ops)) {
		named(name, () => nodes.set(name, planner.node(name, op)));
	}
	for (const name of nodes.keys()) {
		named(name, () => planner.finish(name));
	}
	const ordered = new Set<GraphNode>();
	const visiting = new Set<string>();
	const visit = (node: GraphNode) => {
		if (ordered.has(node)) {
			return;
		}
		if (visiting.has(node.name)) {
			throw nameGraphOp(invalid("the operations of a graph must not depend on each other in a cycle"), node.name);
		}
		visiting.add(node.name);
		for (const name of node.deps) {
			const dep = nodes.get(name)!;
			visit(dep);
			node.level = Math.max(node.level, dep.level + 1);
		}
		ordered.add(node);
	};
	for (const node of nodes.values()) {
		visit(node);
	}
	return [...ordered];
}

/** A list of columns with no column twice. */
class ColumnList {
	readonly list: StepColumn[] = [];
	readonly #element: boolean;
	readonly #indexOf = new Map<string, number>();

	/** With `element`, a column can read the current element. */
	constructor(element: boolean) {
		this.#element = element;
	}

	/** Adds a column and returns its index. The checks run first, so the tree has a bounded depth. */
	add(column: StepColumn): number {
		validateColumns([column], this.#element);
		const text = JSON.stringify(column);
		let index = this.#indexOf.get(text);
		if (index === undefined) {
			index = this.list.push(column) - 1;
			this.#indexOf.set(text, index);
		}
		return index;
	}

	/** The limits apply to all the columns of a read together. A partition call has at least one column. */
	finish(): void {
		if (this.list.length === 0) {
			this.add({ expr: { ref: "version" } });
		}
		validateColumns(this.list, this.#element);
	}
}

function validateColumns(columns: readonly StepColumn[], element: boolean): void {
	withExpressionErrors(() => validateStepColumns(columns, { element }));
}

/** The columns that the reads of one operation compute. */
type ReadColumns = { item: ColumnList; arrays: StepArray[]; elements: ColumnList[] };

/** Where a value of an operation can come from. */
type ValueSource =
	/** `{ from }` values. `skipIf` stops the values of its own `from`. */
	| { kind: "from"; deps: Set<string>; skipIf: GraphOp["skipIf"] }
	/** `{ expr }` values of a `forEach`. */
	| { kind: "element"; add: (column: StepColumn) => number; skipElementIf: ConditionExpression | undefined };

const COMMON_FIELDS = ["op", "skipIf", "includeInResult", "onMissing"];
const OP_FIELDS: Record<GraphOp["op"], readonly string[]> = {
	get: ["op", "hashKey", "sortKey", "projection", "onNotFound"],
	query: ["op", "hashKey", "sortKeyCondition", "scanIndexForward", "index", "filter", "projection", "limit"],
	transactGet: ["items"],
	forEach: ["from", "path", "skipElementIf", "do"],
};

/** TypeScript accepts an unknown field in a graph, because it infers the type of `ops` from the argument. */
function assertKnownFields(node: unknown, fields: readonly string[]): void {
	if (typeof node !== "object" || node === null) {
		throw invalid("a part of the operation must be an object");
	}
	const unknown = Object.entries(node).find(([field, value]) => value !== undefined && !fields.includes(field));
	if (unknown !== undefined) {
		throw invalid(`the field ${JSON.stringify(unknown[0])} is not known, or this operation does not have it`);
	}
}

class GraphPlanner {
	readonly #ops: ReadonlyMap<string, GraphOp>;
	readonly #limits: FokosDBLimits;
	readonly #columns = new Map<string, ReadColumns>();

	constructor(ops: Readonly<Record<string, GraphOp>>, limits: FokosDBLimits) {
		this.#ops = new Map(Object.entries(ops));
		this.#limits = limits;
	}

	/** Plans one operation. It adds the values that the operation takes from another one to the columns of that one. */
	node(name: string, op: GraphOp): GraphNode {
		if (typeof op !== "object" || op === null) {
			throw invalid("an operation must be an object");
		}
		if (Object.hasOwn(OP_FIELDS, op.op)) {
			assertKnownFields(op, [...COMMON_FIELDS, ...OP_FIELDS[op.op]]);
		}
		const deps = new Set<string>();
		const { skipIf } = op;
		if (skipIf !== undefined) {
			assertKnownFields(skipIf, ["from", "condition"]);
		}
		const common = {
			name,
			included: op.includeInResult !== false,
			failOnMissing: op.onMissing === "fail",
			level: 0,
			...(skipIf === undefined
				? {}
				: { skipIf: { from: skipIf.from, column: this.#itemOf(skipIf.from, deps).item.add({ when: skipIf.condition }) } }),
		};
		const source: ValueSource = { kind: "from", deps, skipIf };
		switch (op.op) {
			case "get":
			case "query": {
				const read = this.#read(name, op, source, common.included);
				return { ...common, kind: "read", read, deps: [...deps] };
			}
			case "transactGet": {
				if (!Array.isArray(op.items)) {
					throw invalid("a transactGet needs a list of items");
				}
				validateTransactGetItemCount(op.items.length);
				const items = op.items.map((item: GraphTransactGetOp["items"][number]) => {
					assertKnownFields(item, ["hashKey", "sortKey", "projection"]);
					const { hashKey, sortKey, projection } = item;
					if (projection !== undefined) {
						projectionNames(projection);
					}
					return {
						hashKey: this.#value("hashKey", hashKey, source),
						...(sortKey === undefined ? {} : { sortKey: this.#value("sortKey", sortKey, source) }),
						// An operation with no items in the result needs only the presence of each item.
						...(common.included ? (projection === undefined ? {} : { projection }) : { projection: PRESENCE_PROJECTION }),
					};
				});
				return { ...common, kind: "transactGet", items, deps: [...deps] };
			}
			case "forEach": {
				if (op.do?.op !== "get" && op.do?.op !== "query") {
					throw invalid("the do of a forEach must be a get or a query");
				}
				assertKnownFields(op.do, OP_FIELDS[op.do.op]);
				const elements = this.#elements(op, deps);
				const read = this.#read(name, op.do, elements.source, common.included);
				return { ...common, kind: "forEach", from: op.from, ...elements.fields, read, deps: [...deps] };
			}
			default:
				throw invalid(`the operation kind ${JSON.stringify((op as { op?: unknown }).op)} is not known`);
		}
	}

	/** Runs after every operation has its columns. */
	finish(name: string): void {
		const columns = this.#columns.get(name);
		if (columns === undefined) {
			return;
		}
		columns.item.finish();
		for (const list of columns.elements) {
			list.finish();
		}
	}

	#read(
		name: string,
		op: Extract<GraphOp, { op: "get" | "query" }> | Extract<GraphOp, { op: "forEach" }>["do"],
		source: ValueSource,
		included: boolean,
	): GraphReadPlan {
		const { item, arrays } = this.#columnsOf(name);
		const { projection } = op;
		const names = projection === undefined ? undefined : projectionNames(projection);
		const output: GraphOutput = !included
			? undefined
			: names !== undefined
				? { kind: "projected", names, columns: projection!.map(({ expr }) => item.add({ expr })) }
				: {
						kind: "complete",
						data: item.add({ storedData: true }),
						version: item.add({ expr: { ref: "version" } }),
						ttlAt: item.add({ expr: { ref: "ttlAt" } }),
					};
		const hashKey = this.#value("hashKey", op.hashKey, source);
		if (op.op === "get") {
			return {
				op: "get",
				step: { columns: item.list, arrays },
				output,
				hashKey,
				...(op.sortKey === undefined ? {} : { sortKey: this.#value("sortKey", op.sortKey, source) }),
				mustExist: op.onNotFound === "fail",
			};
		}
		const { index, filter, limit, sortKeyCondition } = op;
		if (index !== undefined) {
			validateGsiIndexName(index);
		}
		validateQueryLimit(limit);
		if (filter !== undefined) {
			withExpressionErrors(() => validateConditionExpression(filter, "filter"));
		}
		return {
			op: "query",
			step: {
				columns: item.list,
				query: {
					direction: (op.scanIndexForward ?? true) ? "asc" : "desc",
					...(filter === undefined ? {} : { filter }),
					...(limit === undefined ? {} : { limit }),
					...(output?.kind === "complete" ? { withSortKey: true } : {}),
				},
			},
			output,
			hashKey,
			...(index === undefined ? {} : { index }),
			...(sortKeyCondition === undefined
				? {}
				: {
						sortKeyCondition: mapSortKeyCondition<unknown, GraphValue>(sortKeyCondition, (value, role) => this.#value(role, value, source)),
					}),
		};
	}

	/** The elements of a `forEach`: the array of an item, or the items of a query or of a `forEach` of `get`. */
	#elements(op: Extract<GraphOp, { op: "forEach" }>, deps: Set<string>) {
		const { from, path, skipElementIf, skipIf } = op;
		const unless = skipIf?.from === from ? { unless: skipIf.condition } : {};
		let add: (column: StepColumn) => number;
		let array: { index: number; typeColumn: number } | undefined;
		if (path !== undefined) {
			const { item, arrays, elements } = this.#itemOf(from, deps);
			// `attribute_type` tells an absent path and a value that is not an array from an empty array.
			const typeColumn = item.add({ expr: { fn: "attribute_type", args: [{ ref: "data", path }] }, ...unless });
			const list = new ColumnList(true);
			elements.push(list);
			array = { index: arrays.push({ path, columns: list.list, ...unless }) - 1, typeColumn };
			add = (column) => list.add(column);
		} else {
			const source = this.#ops.get(from);
			if (source?.op !== "query" && !(source?.op === "forEach" && source.do?.op === "get")) {
				throw invalid(
					source?.op === "get" ? "a forEach from a get needs a path" : `the from ${JSON.stringify(from)} of a forEach has no elements`,
				);
			}
			deps.add(from);
			const { item } = this.#columnsOf(from);
			// Each item of `from` is one element, so a path of the element is a path of the data of the item.
			add = (column) => {
				validateColumns([column], true);
				return item.add(mapColumn(column, elementAsData));
			};
		}
		const skipElement = skipElementIf === undefined ? undefined : add({ when: skipElementIf });
		return {
			source: { kind: "element", add, skipElementIf } satisfies ValueSource,
			fields: { ...(array === undefined ? {} : { array }), ...(skipElement === undefined ? {} : { skipElement }) },
		};
	}

	#value(role: keyof typeof GRAPH_KEY_ENCODERS, value: unknown, source: ValueSource): GraphValue {
		if (typeof value === "string" || value instanceof Uint8Array) {
			GRAPH_KEY_ENCODERS[role](value, this.#limits);
			return { literal: value };
		}
		const { from, key, path, expr } = (value ?? {}) as { from?: unknown; key?: unknown; path?: unknown; expr?: never };
		if (source.kind === "element") {
			if (from !== undefined || expr === undefined) {
				throw invalid("a value of a forEach must be a string, bytes, or an expr");
			}
			const { skipElementIf } = source;
			return { column: source.add({ expr, ...(skipElementIf === undefined ? {} : { unless: skipElementIf }) }), absent: "null_key" };
		}
		if (typeof from !== "string" || [key, path, expr].filter((v) => v !== undefined).length !== 1) {
			throw invalid("a value must be a string, bytes, or a from with a key, a path, or an expr");
		}
		if (key !== undefined && key !== "hashKey" && key !== "sortKey") {
			throw invalid("the key of a value must be hashKey or sortKey");
		}
		const { item } = this.#itemOf(from, source.deps);
		const column = item.add({
			expr: key !== undefined ? { ref: key } : path !== undefined ? { ref: "data", path: path as string } : expr!,
			...(source.skipIf?.from === from ? { unless: source.skipIf.condition } : {}),
		});
		return { from, column, absent: path === undefined ? "null_key" : "missing_path" };
	}

	/** The columns of the one item of the `get` `from`. */
	#itemOf(from: string, deps: Set<string>): ReadColumns {
		if (this.#ops.get(from)?.op !== "get") {
			throw invalid(`the from ${JSON.stringify(from)} must name a get of the graph`);
		}
		deps.add(from);
		return this.#columnsOf(from);
	}

	#columnsOf(name: string): ReadColumns {
		let columns = this.#columns.get(name);
		if (columns === undefined) {
			columns = { item: new ColumnList(false), arrays: [], elements: [] };
			this.#columns.set(name, columns);
		}
		return columns;
	}
}

const PRESENCE_PROJECTION: readonly ProjectionExpression[] = Object.freeze([{ expr: { ref: "version" } }]);

function projectionNames(projection: readonly ProjectionExpression[]): readonly string[] {
	return withExpressionErrors(() => validateProjectionExpression(projection)).names;
}

/** Applies `fn` to each value of a read, always in the same order. */
export function mapKeys<V, R extends { hashKey: V; sortKey?: V; sortKeyCondition?: GraphSortKeyCondition<V> }>(
	read: R,
	fn: (value: V, role: keyof typeof GRAPH_KEY_ENCODERS) => V,
): R {
	const { hashKey, sortKey, sortKeyCondition } = read;
	return {
		...read,
		hashKey: fn(hashKey, "hashKey"),
		...(sortKey === undefined ? {} : { sortKey: fn(sortKey, "sortKey") }),
		...(sortKeyCondition === undefined
			? {}
			: { sortKeyCondition: mapSortKeyCondition(sortKeyCondition, (value, role) => fn(value as V, role)) }),
	};
}

/** Applies `fn` to each sort-key operand. */
export function mapSortKeyCondition<A, B>(
	condition: GraphSortKeyCondition<A>,
	fn: (value: SortKey | A, role: "bound" | "prefix") => B,
): GraphSortKeyCondition<B> {
	switch (condition.op) {
		case "eq":
		case "lt":
		case "lte":
		case "gt":
		case "gte":
			return { op: condition.op, value: fn(condition.value, "bound") };
		case "between":
			return { op: "between", lower: fn(condition.lower, "bound"), upper: fn(condition.upper, "bound") };
		case "begins_with":
			return { op: "begins_with", prefix: fn(condition.prefix, "prefix") };
		case "range": {
			const { lower, upper } = condition;
			return {
				op: "range",
				...(lower === undefined ? {} : { lower: { value: fn(lower.value, "bound"), inclusive: lower.inclusive } }),
				...(upper === undefined ? {} : { upper: { value: fn(upper.value, "bound"), inclusive: upper.inclusive } }),
			};
		}
		default:
			throw invalid("the op of the sortKeyCondition is not known");
	}
}

/** Applies `fn` to the expression trees of a column. */
function mapColumn(column: StepColumn, fn: <T extends object>(tree: T) => T): StepColumn {
	if ("when" in column) {
		return { when: fn(column.when) };
	}
	if ("storedData" in column) {
		return column;
	}
	return { expr: fn(column.expr), ...(column.unless === undefined ? {} : { unless: fn(column.unless) }) };
}

/** The tree with each reference to the element as a reference to the data of the item. A literal value stays as it is. */
function elementAsData<T extends object>(tree: T): T {
	if ((tree as { ref?: unknown }).ref === "element") {
		return { ...tree, ref: "data" };
	}
	const { args } = tree as { args?: readonly object[] };
	return args === undefined ? tree : { ...tree, args: args.map(elementAsData) };
}
