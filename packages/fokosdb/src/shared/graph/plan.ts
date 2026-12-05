/**
 * The graph module of `graphGetItems`. It validates the operations, finds their dependencies and
 * their levels, and decides the values that each operation asks of the reads of its parents. It
 * also binds the values that the partitions computed into keys. It is pure: no I/O and no expression
 * evaluation. The partitions evaluate every source and every condition in SQLite. The module only
 * joins literal text and computed cells.
 */
import { FokosValidationError, VALIDATION_CODES } from "../errors.js";
import { withExpressionErrors } from "../errors-operations.js";
import type { ProjectedWireCell } from "../expression/projection.js";
import { validateConditionExpression, validateProjectionExpression } from "../expression/semantic.js";
import type { ConditionExpression, ExpressionValue } from "../expression/types.js";
import type { HashKey, SortKey } from "../types.js";
import type { GraphCompute } from "./wire.js";
import type { GraphCondition, GraphEach, GraphGetItemsOptions, GraphOp, GraphSortKeyCondition, GraphValueSource } from "./types.js";

/** Where a dependent finds one computed cell: the compute `request` of the reads of `parent`, cell `index`. */
export type GraphSourceRef = { parent: string; request: number; index: number };

/** A key or a sort-key operand: a literal, or literal text and computed cells. */
export type GraphValueTemplate =
	| { kind: "literal"; value: HashKey | SortKey }
	/** `plain`: one source with no text around it. Its cell must be text or bytes. */
	| { kind: "derived"; parts: ReadonlyArray<string | GraphSourceRef>; plain: boolean };

/** A sort-key condition with its operands as templates. */
export type GraphConditionTemplate =
	| { op: "eq" | "lt" | "lte" | "gt" | "gte"; value: GraphValueTemplate }
	| { op: "between"; lower: GraphValueTemplate; upper: GraphValueTemplate }
	| { op: "begins_with"; prefix: GraphValueTemplate }
	| {
			op: "range";
			lower?: { value: GraphValueTemplate; inclusive: boolean };
			upper?: { value: GraphValueTemplate; inclusive: boolean };
	  };

export type PlannedOp = {
	name: string;
	op: GraphOp;
	/** The operations that this operation depends on, without repeats. */
	deps: string[];
	/** The operations that depend on this operation. */
	dependents: string[];
	/** 0 for an operation with no dependency. */
	level: number;
	each?: GraphEach;
	/**
	 * The computes that the dependents ask of each read of this operation, in order. A read carries all
	 * of them. A `GraphSourceRef` names one by its position here.
	 */
	computes: GraphCompute[];
	/** Where the skip condition of this operation (or of each element) is. */
	skip?: { parent: string; request: number };
	/** The compute of `each.from` that has one row for each element. */
	elements?: { parent: string; request: number };
	hashKey?: GraphValueTemplate;
	sortKey?: GraphValueTemplate;
	sortKeyCondition?: GraphConditionTemplate;
	transactItems?: Array<{ hashKey: GraphValueTemplate; sortKey?: GraphValueTemplate }>;
	includeInResult: boolean;
};

export type GraphPlan = {
	/** The operations in an order where each operation comes after the operations it depends on. */
	order: PlannedOp[];
	byName: Map<string, PlannedOp>;
};

function invalid(op: string, message: string, attributes: Record<string, unknown> = {}): FokosValidationError {
	return new FokosValidationError(VALIDATION_CODES.graph_invalid, {
		message: `operation "${op}": ${message}`,
		attributes: { graphGet: { op }, ...attributes },
	});
}

function isRecord(value: unknown): value is Record<string, unknown> {
	return typeof value === "object" && value !== null && !Array.isArray(value) && !(value instanceof Uint8Array);
}

/** True for a literal key: text or bytes. */
function isLiteralKey(value: unknown): value is HashKey {
	return typeof value === "string" || value instanceof Uint8Array;
}

/** The references of an expression value, by name. */
function collectValueRefs(value: ExpressionValue, out: Set<string>): void {
	if ("ref" in value) {
		out.add(value.ref);
	} else if ("fn" in value) {
		for (const arg of value.args) {
			collectValueRefs(arg, out);
		}
	}
}

function collectConditionRefs(condition: ConditionExpression, out: Set<string>): void {
	if (!("args" in condition)) {
		return;
	}
	for (const arg of condition.args as readonly unknown[]) {
		if (isRecord(arg) && "op" in arg) {
			collectConditionRefs(arg as ConditionExpression, out);
		} else if (isRecord(arg)) {
			collectValueRefs(arg as ExpressionValue, out);
		}
	}
}

const ITEM_ONLY_REFS = ["hashKey", "sortKey", "version", "ttlAt"];

/** The expression of a source, as the partition evaluates it. */
function sourceExpression(source: GraphValueSource): ExpressionValue {
	if ("key" in source) {
		return { ref: source.key };
	}
	if ("path" in source) {
		return { ref: "data", path: source.path };
	}
	return source.expr;
}

function isSource(value: unknown): value is GraphValueSource {
	return isRecord(value) && ("key" in value || "path" in value || "expr" in value);
}

/**
 * Validates the options and builds the plan. Every check runs before any I/O. Each error is
 * `graph_invalid`, and names the operation in `attributes.graphGet`.
 */
export function planGraph(opts: GraphGetItemsOptions): GraphPlan {
	if (!isRecord(opts) || !isRecord(opts.ops)) {
		throw new FokosValidationError(VALIDATION_CODES.graph_invalid, { message: "ops must be an object of named operations" });
	}
	const names = Object.keys(opts.ops);
	const byName = new Map<string, PlannedOp>();
	for (const name of names) {
		const op = opts.ops[name] as GraphOp | undefined;
		if (!isRecord(op) || (op.op !== "get" && op.op !== "query" && op.op !== "transactGet")) {
			throw invalid(name, 'op must be "get", "query", or "transactGet"');
		}
		if (op.includeInResult !== undefined && typeof op.includeInResult !== "boolean") {
			throw invalid(name, "includeInResult must be a boolean");
		}
		if (op.onMissing !== undefined && op.onMissing !== "skip" && op.onMissing !== "fail") {
			throw invalid(name, 'onMissing must be "skip" or "fail"');
		}
		byName.set(name, {
			name,
			op,
			deps: [],
			dependents: [],
			level: 0,
			computes: [],
			includeInResult: op.includeInResult !== false,
		});
	}
	const opOf = (from: unknown, name: string, what: string): PlannedOp => {
		if (typeof from !== "string" || !byName.has(from)) {
			throw invalid(name, `${what} names no operation of the graph`, { from });
		}
		if (from === name) {
			throw invalid(name, `${what} names the operation itself`);
		}
		return byName.get(from)!;
	};

	// The shape of each `each` first: the rules for the sources of an operation read the kind of its parents.
	for (const planned of byName.values()) {
		const { op, name } = planned;
		if (!("each" in op) || op.each === undefined) {
			continue;
		}
		if ((op.op as string) === "transactGet") {
			throw invalid(name, "a transactGet has no each");
		}
		const each = op.each as unknown;
		if (!isRecord(each)) {
			throw invalid(name, "each must be an object");
		}
		const parent = opOf(each.from, name, "each.from");
		if (each.path !== undefined && typeof each.path !== "string") {
			throw invalid(name, "each.path must be a string");
		}
		planned.each = { from: parent.name, ...(each.path === undefined ? {} : { path: each.path as string }) };
	}
	const isSingleItem = (p: PlannedOp) => p.op.op === "get" && p.each === undefined;
	for (const planned of byName.values()) {
		const { each, name } = planned;
		if (each === undefined) {
			continue;
		}
		const parent = byName.get(each.from)!;
		if (each.path !== undefined && !isSingleItem(parent)) {
			throw invalid(name, "each with a path needs a get without each as each.from");
		}
		if (
			each.path === undefined &&
			!((parent.op.op === "query" && parent.each === undefined) || (parent.op.op === "get" && parent.each !== undefined))
		) {
			throw invalid(name, "each without a path needs a query without each, or a get with each, as each.from");
		}
	}

	for (const planned of byName.values()) {
		planOperation(planned, byName, opOf, isSingleItem);
	}

	// The order and the levels. A cycle leaves operations with an unresolved dependency.
	const order: PlannedOp[] = [];
	const remaining = new Map([...byName.values()].map((p) => [p.name, p.deps.length]));
	const ready = [...byName.values()].filter((p) => p.deps.length === 0);
	while (ready.length > 0) {
		const next = ready.shift()!;
		order.push(next);
		for (const dependentName of next.dependents) {
			const dependent = byName.get(dependentName)!;
			dependent.level = Math.max(dependent.level, next.level + 1);
			const left = remaining.get(dependentName)! - 1;
			remaining.set(dependentName, left);
			if (left === 0) {
				ready.push(dependent);
			}
		}
	}
	if (order.length !== byName.size) {
		const cycle = [...remaining].filter(([, left]) => left > 0).map(([n]) => n);
		throw new FokosValidationError(VALIDATION_CODES.graph_invalid, {
			message: "the graph has a cycle",
			attributes: { ops: cycle },
		});
	}
	return { order, byName };
}

function planOperation(
	planned: PlannedOp,
	byName: Map<string, PlannedOp>,
	opOf: (from: unknown, name: string, what: string) => PlannedOp,
	isSingleItem: (p: PlannedOp) => boolean,
): void {
	const { op, name, each } = planned;
	const addDep = (parent: string) => {
		if (!planned.deps.includes(parent)) {
			planned.deps.push(parent);
			byName.get(parent)!.dependents.push(name);
		}
	};
	if (each) {
		addDep(each.from);
	}

	// The compute that this operation asks of `parent` with `scope`. One for each pair.
	const requestIndexes = new Map<string, number>();
	const requestOf = (parent: string, scope: "item" | "elements"): number => {
		const computes = byName.get(parent)!.computes;
		const key = `${parent}\u0000${scope}`;
		let index = requestIndexes.get(key);
		if (index === undefined) {
			index = computes.length;
			computes.push(scope === "elements" ? { scope, path: each!.path!, sources: [] } : { scope, sources: [] });
			requestIndexes.set(key, index);
		}
		return index;
	};
	/**
	 * Where a source or a condition with this `from` is computed. Without `from`, it is the current
	 * element: of the array (`elements`), or of the items of `each.from` (`item`).
	 */
	const placeOf = (from: string | undefined, what: string, refs: Set<string>): { parent: string; scope: "item" | "elements" } => {
		if (from === undefined) {
			if (each === undefined) {
				throw invalid(name, `${what} needs from outside an each operation`);
			}
			if (each.path !== undefined && ITEM_ONLY_REFS.some((ref) => refs.has(ref))) {
				throw invalid(name, `${what} reads a key or item metadata, but the elements of the array are not items`);
			}
			return { parent: each.from, scope: each.path === undefined ? "item" : "elements" };
		}
		const parent = opOf(from, name, `${what}.from`);
		if (each !== undefined) {
			if (parent.name !== each.from) {
				throw invalid(name, `${what} of an each operation can use only the current element or each.from`, { from });
			}
			if (each.path === undefined) {
				throw invalid(name, `${what} can use from: each.from only with each.path`, { from });
			}
		}
		if (!isSingleItem(parent)) {
			throw invalid(name, `${what}.from must name a get without each`, { from });
		}
		return { parent: parent.name, scope: "item" };
	};

	const sourceRef = (source: GraphValueSource, what: string): GraphSourceRef => {
		const expr = sourceExpression(source);
		withExpressionErrors(() => validateProjectionExpression([{ expr, as: "v" }]));
		const refs = new Set<string>();
		collectValueRefs(expr, refs);
		const { parent, scope } = placeOf(source.from, what, refs);
		addDep(parent);
		const request = requestOf(parent, scope);
		const compute = byName.get(parent)!.computes[request];
		(compute.sources as ExpressionValue[]).push(expr);
		return { parent, request, index: compute.sources.length - 1 };
	};

	const template = (value: unknown, what: string): GraphValueTemplate => {
		if (isLiteralKey(value)) {
			return { kind: "literal", value };
		}
		if (!isRecord(value)) {
			throw invalid(name, `${what} must be text, bytes, or a derived value`);
		}
		if ("concat" in value) {
			const parts = value.concat;
			if (!Array.isArray(parts) || parts.length === 0) {
				throw invalid(name, `${what}.concat must be a list that is not empty`);
			}
			const froms = new Set<string | undefined>();
			const out: Array<string | GraphSourceRef> = [];
			for (const part of parts as unknown[]) {
				if (typeof part === "string") {
					out.push(part);
				} else if (isSource(part)) {
					froms.add(part.from);
					out.push(sourceRef(part, what));
				} else {
					throw invalid(name, `${what}.concat holds text and sources only`);
				}
			}
			if (froms.size > 1) {
				throw invalid(name, `the sources of one concat must have one from`, { from: [...froms] });
			}
			return { kind: "derived", parts: out, plain: false };
		}
		if (!isSource(value)) {
			throw invalid(name, `${what} must be text, bytes, or a derived value`);
		}
		const { prefix, suffix } = value as { prefix?: unknown; suffix?: unknown };
		if ((prefix !== undefined && typeof prefix !== "string") || (suffix !== undefined && typeof suffix !== "string")) {
			throw invalid(name, `${what}.prefix and ${what}.suffix must be text`);
		}
		const parts: Array<string | GraphSourceRef> = [];
		if (prefix) {
			parts.push(prefix);
		}
		parts.push(sourceRef(value as GraphValueSource, what));
		if (suffix) {
			parts.push(suffix);
		}
		return { kind: "derived", parts, plain: prefix === undefined && suffix === undefined };
	};

	const skipIf = op.skipIf as GraphCondition | undefined;
	if (skipIf !== undefined) {
		if (!isRecord(skipIf) || !isRecord(skipIf.condition)) {
			throw invalid(name, "skipIf must be { from?, condition }");
		}
		withExpressionErrors(() => validateConditionExpression(skipIf.condition));
		const refs = new Set<string>();
		collectConditionRefs(skipIf.condition, refs);
		const { parent, scope } = placeOf(skipIf.from, "skipIf", refs);
		addDep(parent);
		const request = requestOf(parent, scope);
		byName.get(parent)!.computes[request].condition = skipIf.condition;
		planned.skip = { parent, request };
	}

	if (each !== undefined) {
		// Without a path, each item of `each.from` is an element, so the compute has one row for each item.
		planned.elements = { parent: each.from, request: requestOf(each.from, each.path === undefined ? "item" : "elements") };
	}

	if (op.op === "transactGet") {
		if (!Array.isArray(op.items) || op.items.length === 0) {
			throw invalid(name, "items must be a list that is not empty");
		}
		planned.transactItems = op.items.map((item, i) => ({
			hashKey: template(item.hashKey, `items[${i}].hashKey`),
			...(item.sortKey === undefined ? {} : { sortKey: template(item.sortKey, `items[${i}].sortKey`) }),
		}));
		for (const item of op.items) {
			if (item.projection !== undefined) {
				withExpressionErrors(() => validateProjectionExpression(item.projection));
			}
		}
		return;
	}
	if (op.index !== undefined && (typeof op.index !== "string" || op.index.length === 0)) {
		throw invalid(name, "index must be the name of a GSI");
	}
	if (op.projection !== undefined) {
		withExpressionErrors(() => validateProjectionExpression(op.projection));
	}
	planned.hashKey = template(op.hashKey, "hashKey");
	if (op.op === "get") {
		if (op.index !== undefined) {
			throw invalid(
				name,
				"a get reads only the base table: the key of a GSI item holds the keys of its base item, so a GSI is read with a query",
			);
		}
		if (op.onNotFound !== undefined && op.onNotFound !== "skip" && op.onNotFound !== "fail") {
			throw invalid(name, 'onNotFound must be "skip" or "fail"');
		}
		if (op.sortKey !== undefined) {
			planned.sortKey = template(op.sortKey, "sortKey");
		}
		return;
	}
	if (op.limit !== undefined && (!Number.isSafeInteger(op.limit) || op.limit <= 0)) {
		throw invalid(name, "limit must be a positive integer", { limit: op.limit });
	}
	if (op.scanIndexForward !== undefined && typeof op.scanIndexForward !== "boolean") {
		throw invalid(name, "scanIndexForward must be a boolean");
	}
	if (op.filter !== undefined) {
		withExpressionErrors(() => validateConditionExpression(op.filter, "filter"));
	}
	if (op.sortKeyCondition !== undefined) {
		planned.sortKeyCondition = conditionTemplate(op.sortKeyCondition, (value, what) => template(value, `sortKeyCondition.${what}`), name);
	}
}

function conditionTemplate(
	condition: GraphSortKeyCondition,
	template: (value: unknown, what: string) => GraphValueTemplate,
	name: string,
): GraphConditionTemplate {
	if (!isRecord(condition)) {
		throw invalid(name, "sortKeyCondition must be an object");
	}
	switch (condition.op) {
		case "eq":
		case "lt":
		case "lte":
		case "gt":
		case "gte":
			return { op: condition.op, value: template(condition.value, "value") };
		case "between":
			return { op: "between", lower: template(condition.lower, "lower"), upper: template(condition.upper, "upper") };
		case "begins_with":
			return { op: "begins_with", prefix: template(condition.prefix, "prefix") };
		case "range":
			return {
				op: "range",
				...(condition.lower === undefined
					? {}
					: { lower: { value: template(condition.lower.value, "lower"), inclusive: condition.lower.inclusive === true } }),
				...(condition.upper === undefined
					? {}
					: { upper: { value: template(condition.upper.value, "upper"), inclusive: condition.upper.inclusive === true } }),
			};
		default:
			throw invalid(name, "sortKeyCondition.op is not valid");
	}
}

// ─── binding ─────────────────────────────────────────────────────────────────

/**
 * The result of a bound value. `missing`: a source is absent. `null`: a source is null. `invalid`: a
 * source has a type that cannot be a key.
 */
export type BoundValue = { ok: HashKey } | { missing: true } | { null: true } | { invalid: string };

/**
 * Binds a template. `cellOf` gives the computed cell of a source. A plain source must be text or bytes.
 * Text around a source makes the value text: a source must then be text or a finite number, and a
 * number becomes its decimal text. No other evaluation happens here.
 */
export function bindValue(template: GraphValueTemplate, cellOf: (ref: GraphSourceRef) => ProjectedWireCell): BoundValue {
	if (template.kind === "literal") {
		return { ok: template.value };
	}
	let text = "";
	for (const part of template.parts) {
		if (typeof part === "string") {
			text += part;
			continue;
		}
		const cell = cellOf(part);
		if (cell === undefined) {
			return { missing: true };
		}
		if (cell === null) {
			return { null: true };
		}
		if (template.plain) {
			if (typeof cell === "string" || cell instanceof Uint8Array) {
				return { ok: cell };
			}
			return { invalid: typeOfCell(cell) };
		}
		if (typeof cell === "string") {
			text += cell;
		} else if (typeof cell === "number" && Number.isFinite(cell)) {
			text += String(cell);
		} else {
			return { invalid: typeOfCell(cell) };
		}
	}
	return { ok: text };
}

function typeOfCell(cell: ProjectedWireCell): string {
	if (cell instanceof Uint8Array) {
		return "bytes";
	}
	if (typeof cell === "object" && cell !== null) {
		return "json";
	}
	return typeof cell;
}

/** The templates of a sort-key condition, bound. The first value that does not bind wins. */
export function bindSortKeyCondition(
	condition: GraphConditionTemplate,
	bind: (template: GraphValueTemplate) => BoundValue,
): { ok: GraphSortKeyCondition & { op: string } } | Exclude<BoundValue, { ok: HashKey }> {
	const values: Array<[string, GraphValueTemplate]> = [];
	switch (condition.op) {
		case "between":
			values.push(["lower", condition.lower], ["upper", condition.upper]);
			break;
		case "begins_with":
			values.push(["prefix", condition.prefix]);
			break;
		case "range":
			if (condition.lower) {
				values.push(["lower", condition.lower.value]);
			}
			if (condition.upper) {
				values.push(["upper", condition.upper.value]);
			}
			break;
		default:
			values.push(["value", condition.value]);
	}
	const bound: Record<string, HashKey> = {};
	for (const [field, template] of values) {
		const value = bind(template);
		if (!("ok" in value)) {
			return value;
		}
		bound[field] = value.ok;
	}
	switch (condition.op) {
		case "between":
			return { ok: { op: "between", lower: bound.lower, upper: bound.upper } };
		case "begins_with":
			return { ok: { op: "begins_with", prefix: bound.prefix } };
		case "range":
			return {
				ok: {
					op: "range",
					...(condition.lower ? { lower: { value: bound.lower, inclusive: condition.lower.inclusive } } : {}),
					...(condition.upper ? { upper: { value: bound.upper, inclusive: condition.upper.inclusive } } : {}),
				},
			};
		default:
			return { ok: { op: condition.op, value: bound.value } };
	}
}
