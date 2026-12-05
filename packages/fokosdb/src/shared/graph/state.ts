/**
 * The state of the reads of one graph of `graphGetItems`: the instances of each operation that ran,
 * with their answers, the instances that did not run and why, and the reads that are ready. The
 * Worker runs the whole graph with it. A partition runs the part of the graph below the reads of its
 * step with it. It is synchronous, and does no I/O: it binds the cells that the partitions computed.
 */
import { FokosError, FokosValidationError, VALIDATION_CODES } from "../errors.js";
import type { ProjectedWireCell } from "../expression/projection.js";
import { gsiSkInterval } from "../gsi/query.js";
import { DEFAULT_EVALUATED_ITEMS_PER_PAGE, MAX_EVALUATED_ITEMS_PER_PAGE } from "../query/page-budget.js";
import type { SkInterval } from "../query/sk-interval.js";
import { normalizeSkInterval } from "../query/sort-key-interval.js";
import { encodeHashKey, encodeSortBound, encodeSortKey, validateItemKeys, type FokosDBLimits } from "../transaction-limits.js";
import type { TransactGetItemKey } from "../transaction-api-types.js";
import type { HashKey, SortKey } from "../types.js";
import invariant from "../invariant.js";
import { bindSortKeyCondition, bindValue, type BoundValue, type GraphPlan, type GraphSourceRef, type PlannedOp } from "./plan.js";
import type { GraphNotRun, GraphRejected, GraphSkipReason } from "./types.js";
import type { GraphComputed, GraphComputedRow, GraphKnownOp, GraphStepAnswer, GraphStepGet, GraphStepQuery } from "./wire.js";

/** The answer of one read that ran. */
export type GraphReadAnswer = Exclude<GraphStepAnswer, { kind: "deferred" }>;

/** The public keys of a read. */
export type GraphReadKeys = { hashKey: HashKey; sortKey?: SortKey };

/** One instance of an operation: the operation itself, or one element of an `each` operation. */
export type GraphInstance =
	/** The read is in flight. */
	| { state: "pending"; keys: GraphReadKeys; chain: number }
	/** Another part of the system decides the instance. Only a partition has such instances. */
	| { state: "elsewhere" }
	| { state: "answered"; answer: GraphReadAnswer; keys: GraphReadKeys; chain: number }
	| { state: "not_run"; result: GraphNotRun };

/** A read body without its position in a step. */
export type GraphReadBody = Omit<GraphStepGet, "opIndex" | "op" | "element"> | Omit<GraphStepQuery, "opIndex" | "op" | "element">;

/** A read that can run now. */
export type GraphReadyRead = {
	op: string;
	/** The position of the element, or null for an operation without `each`. */
	element: number | null;
	read: GraphReadBody;
	keys: GraphReadKeys;
	/** The GSI of a query, or undefined for the base table. */
	index: string | undefined;
	/** The length of the longest chain of steps before this read. */
	chain: number;
};

/** A `transactGet` that can run now. */
export type GraphReadyTransact = { op: string; items: TransactGetItemKey[]; chain: number };

type OpRun = {
	planned: PlannedOp;
	/** The whole operation did not run. */
	notRun?: GraphNotRun;
	/** One entry for each instance, or null until the instances are known. */
	instances: Array<GraphInstance | undefined> | null;
	/** A `transactGet`: "pending" while it runs, then its result. */
	transact?: "pending" | { result: unknown; chain: number };
	/** Outside the part of the graph of this state: it never becomes ready here. */
	outside?: true;
};

/** The binding of one instance: a read, or the reason it does not run. */
type Decision = { read: GraphReadyRead } | { notRun: GraphNotRun } | { empty: GraphReadAnswer; keys: GraphReadKeys } | null;

function skipped(reason: GraphSkipReason): GraphNotRun {
	return { outcome: "skipped", reason };
}

const DEPENDENCY_UNPROCESSED: GraphNotRun = { outcome: "unprocessed", code: "dependency_unprocessed" };
const DEPENDENCY_REJECTED: GraphNotRun = { outcome: "rejected", code: "dependency_rejected" };

/** The outcome of a dependent of an instance that did not run. */
function dependencyOf(result: GraphNotRun): GraphNotRun {
	if (result.outcome === "rejected") {
		return DEPENDENCY_REJECTED;
	}
	return result.outcome === "unprocessed" ? DEPENDENCY_UNPROCESSED : skipped("from_skipped");
}

/** The precedence of the outcome of a parent for its dependent: `rejected`, then `unprocessed`, then `skipped`. */
function rank(result: GraphNotRun): number {
	return result.outcome === "rejected" ? 2 : result.outcome === "unprocessed" ? 1 : 0;
}

/** The `rejected` outcome of an error that fails the same way again. */
export function rejectedOf(error: unknown): GraphRejected {
	const err = FokosError.wrap(error);
	return {
		outcome: "rejected",
		code: err.code as GraphRejected["code"],
		error_id: err.error_id,
		...(Object.keys(err.attributes).length === 0 ? {} : { attributes: { ...err.attributes } }),
	};
}

/**
 * The state of an operation that a call completed, for \`given\` of a later call. \`fingerprint\` is the
 * operation as JSON, so the state cannot feed another operation.
 */
export type GraphGivenState = {
	kind: "fokos.graphGiven.v1";
	fingerprint: string;
	notRun?: GraphNotRun;
	instances?: ReadonlyArray<Extract<GraphInstance, { state: "answered" | "not_run" }>>;
	transact?: { result: unknown };
};

/** The JSON of an operation, which a \`given\` state must match. */
export function opFingerprint(op: unknown): string {
	return JSON.stringify(op);
}

/** The error of one instance of an operation. */
export function graphError(
	code: "graph_missing_path" | "graph_each_not_array" | "graph_invalid_key" | "graph_item_not_found",
	op: string,
	index: number | null,
	message: string,
	attributes: Record<string, unknown> = {},
	cause?: unknown,
): FokosValidationError {
	return new FokosValidationError(VALIDATION_CODES[code], {
		message: `operation "${op}"${index === null ? "" : `, element ${index}`}: ${message}`,
		...(cause === undefined ? {} : { cause }),
		attributes: { graphGet: { op, ...(index === null ? {} : { index }) }, ...attributes },
	});
}

function rowsOf(computed: GraphComputed): readonly GraphComputedRow[] {
	invariant("rows" in computed, "fokos/graph: a compute of items has no rows");
	return computed.rows;
}

export class GraphState {
	readonly plan: GraphPlan;
	readonly #limits: FokosDBLimits;
	readonly #ops = new Map<string, OpRun>();
	readonly #collect: boolean;

	/**
	 * `scope` limits the operations that can become ready to these. The other operations are known
	 * (`seedKnown`), or another part of the system runs them. With `collect`, an error of the graph in
	 * one instance makes the instance \`rejected\`, and does not throw.
	 */
	constructor(plan: GraphPlan, limits: FokosDBLimits, scope?: ReadonlySet<string>, collect = false) {
		this.plan = plan;
		this.#limits = limits;
		this.#collect = collect;
		for (const planned of plan.order) {
			this.#ops.set(planned.name, { planned, instances: null, ...(scope === undefined || scope.has(planned.name) ? {} : { outside: true as const }) });
		}
	}

	/** Gives a single-item operation the state that the Worker knows. */
	seedKnown(name: string, known: GraphKnownOp): void {
		const run = this.#run(name);
		run.instances = [known.state === "not_run" ? known : { state: "answered", answer: { op: name, element: null, opIndex: -1, partitionIndex: -1, bytes: 0, kind: "get", found: known.found, computed: [...known.computed] }, keys: { hashKey: "" }, chain: 0 }];
	}

	/** Gives an operation of a step its instances: `pending` for the reads of the step, else `elsewhere`. */
	seedStep(name: string, count: number, elements: ReadonlyArray<number | null>, chain: number): void {
		const run = this.#run(name);
		run.instances ??= Array.from({ length: count }, (): GraphInstance => ({ state: "elsewhere" }));
		for (const element of elements) {
			// The keys of a read of a step are not used in a partition.
			run.instances[element ?? 0] = { state: "pending", keys: { hashKey: "" }, chain };
		}
	}

	/** Gives an operation the state that an earlier call completed. Its instances have chain 0. */
	seedGiven(name: string, given: GraphGivenState): void {
		const run = this.#run(name);
		if (given.notRun !== undefined) {
			run.notRun = given.notRun;
		} else if (given.transact !== undefined) {
			run.transact = { result: given.transact.result, chain: 0 };
		} else {
			run.instances = given.instances!.map((i) => (i.state === "answered" ? { ...i, chain: 0 } : i));
		}
	}

	/**
	 * The state of an operation for \`given\`, or undefined when the operation, or one of its elements,
	 * is not complete: \`unprocessed\` or \`rejected\`.
	 */
	givenState(name: string, fingerprint: string): GraphGivenState | undefined {
		const run = this.#run(name);
		const base = { kind: "fokos.graphGiven.v1" as const, fingerprint };
		if (run.notRun !== undefined) {
			return run.notRun.outcome === "skipped" ? { ...base, notRun: run.notRun } : undefined;
		}
		if (run.planned.op.op === "transactGet") {
			return run.transact === undefined || run.transact === "pending" ? undefined : { ...base, transact: { result: run.transact.result } };
		}
		const instances: Array<Extract<GraphInstance, { state: "answered" | "not_run" }>> = [];
		for (const instance of run.instances ?? []) {
			if (instance?.state === "answered" || (instance?.state === "not_run" && instance.result.outcome === "skipped")) {
				instances.push(instance);
			} else {
				return undefined;
			}
		}
		return run.instances === null ? undefined : { ...base, instances };
	}

	#run(name: string): OpRun {
		const run = this.#ops.get(name);
		invariant(run !== undefined, `fokos/graph: no operation "${name}"`);
		return run;
	}

	/** The operation `name`: its instances, or the result of the whole operation. */
	op(name: string): Readonly<OpRun> {
		return this.#run(name);
	}

	/** True when every operation has an outcome. */
	done(): boolean {
		for (const run of this.#ops.values()) {
			if (run.notRun !== undefined) {
				continue;
			}
			if (run.planned.op.op === "transactGet") {
				if (run.transact === undefined || run.transact === "pending") {
					return false;
				}
				continue;
			}
			if (run.instances === null || run.instances.some((i) => i === undefined || i.state === "pending" || i.state === "elsewhere")) {
				return false;
			}
		}
		return true;
	}

	/** True when the operation has an outcome. */
	#complete(run: OpRun): boolean {
		if (run.notRun !== undefined) {
			return true;
		}
		if (run.planned.op.op === "transactGet") {
			return run.transact !== undefined && run.transact !== "pending";
		}
		return run.instances !== null && run.instances.every((i) => i !== undefined && (i.state === "answered" || i.state === "not_run"));
	}

	/**
	 * Decides each instance that it can, and returns the reads that can run now. Each read that it
	 * returns is `pending`. An error of one instance, for example a key that is not valid, throws.
	 */
	ready(): { reads: GraphReadyRead[]; transacts: GraphReadyTransact[] } {
		const reads: GraphReadyRead[] = [];
		const transacts: GraphReadyTransact[] = [];
		let progressed = true;
		while (progressed) {
			progressed = false;
			for (const run of this.#ops.values()) {
				if (run.outside || this.#complete(run)) {
					continue;
				}
				if (run.planned.op.op === "transactGet") {
					if (run.transact === undefined && this.#depsComplete(run)) {
						const t = this.#collecting(() => this.#prepareTransact(run));
						if ("notRun" in t) {
							run.notRun = t.notRun;
						} else {
							run.transact = "pending";
							transacts.push(t.ok);
						}
						progressed = true;
					}
					continue;
				}
				if (run.instances === null) {
					const expanded = this.#collecting(() => this.#expand(run));
					if (typeof expanded !== "boolean") {
						run.notRun = expanded.notRun;
						progressed = true;
						continue;
					}
					if (!expanded) {
						continue;
					}
					progressed = true;
					if (run.notRun !== undefined) {
						continue;
					}
				}
				run.instances!.forEach((instance, i) => {
					if (instance !== undefined) {
						return;
					}
					const decision = this.#collecting(() => this.#decide(run, i));
					if (decision === null) {
						return;
					}
					progressed = true;
					if ("notRun" in decision) {
						run.instances![i] = { state: "not_run", result: decision.notRun };
					} else if ("empty" in decision) {
						run.instances![i] = { state: "answered", answer: decision.empty, keys: decision.keys, chain: 0 };
					} else {
						run.instances![i] = { state: "pending", keys: decision.read.keys, chain: decision.read.chain };
						reads.push(decision.read);
					}
				});
			}
		}
		return { reads, transacts };
	}

	/** Runs \`fn\`. With \`collect\`, an error of the graph gives a \`rejected\` outcome instead of a throw. */
	#collecting<T>(fn: () => T): T | { notRun: GraphNotRun } {
		try {
			return fn();
		} catch (e) {
			if (this.#collect && FokosValidationError.is(e)) {
				return { notRun: rejectedOf(e) };
			}
			throw e;
		}
	}

	#depsComplete(run: OpRun): boolean {
		return run.planned.deps.every((dep) => this.#complete(this.#run(dep)));
	}

	/**
	 * The `notRun` of a dependent of an operation that did not run, or null. `rejected` comes first, then
	 * `unprocessed`, then the first skip.
	 */
	#fromParents(planned: PlannedOp): GraphNotRun | null {
		let first: GraphNotRun | null = null;
		const take = (result: GraphNotRun) => {
			if (first === null || rank(result) > rank(first)) {
				first = result;
			}
		};
		for (const dep of planned.deps) {
			const run = this.#run(dep);
			if (run.notRun !== undefined) {
				take(dependencyOf(run.notRun));
				continue;
			}
			const parent = run.planned;
			if (parent.each !== undefined) {
				continue;
			}
			const instance = run.instances![0]!;
			if (instance.state === "not_run") {
				take(dependencyOf(instance.result));
			} else if (parent.op.op === "get" && instance.state === "answered" && !(instance.answer as { found?: boolean }).found) {
				take(skipped("from_not_found"));
			}
		}
		return first;
	}

	/**
	 * Decides the instances of an operation. Returns false when it cannot yet. A `get` with `each` as
	 * `each.from` gives its instances as soon as its own instances are known.
	 */
	#expand(run: OpRun): boolean {
		const { planned } = run;
		const each = planned.each;
		const parentRun = each === undefined ? undefined : this.#run(each.from);
		const elementWise = each !== undefined && each.path === undefined && parentRun!.planned.each !== undefined;
		if (elementWise) {
			if (parentRun!.notRun !== undefined) {
				run.notRun = dependencyOf(parentRun!.notRun);
				return true;
			}
			if (parentRun!.instances === null) {
				return false;
			}
			run.instances = Array.from({ length: parentRun!.instances.length });
			return true;
		}
		if (!this.#depsComplete(run)) {
			return false;
		}
		const fromParents = this.#fromParents(planned);
		if (fromParents !== null) {
			run.notRun = fromParents;
			return true;
		}
		// A skip condition with `from` is over one item: it decides for the whole operation.
		if (planned.skip !== undefined && planned.op.skipIf?.from !== undefined) {
			if (rowsOf(this.#itemComputed(planned.skip.parent)[planned.skip.request])[0].skip) {
				run.notRun = skipped("skip_if");
				return true;
			}
		}
		if (each === undefined) {
			run.instances = [undefined];
			return true;
		}
		const { request } = planned.elements!;
		if (each.path !== undefined) {
			const computed = this.#itemComputed(each.from)[request];
			if ("missingPath" in computed) {
				if (planned.op.onMissing === "fail") {
					throw graphError("graph_missing_path", planned.name, null, "each.path is absent in the item of each.from", { path: each.path });
				}
				run.notRun = skipped("missing_path");
				return true;
			}
			if ("notArray" in computed) {
				throw graphError("graph_each_not_array", planned.name, null, "the value at each.path is not an array", { path: each.path });
			}
			run.instances = Array.from({ length: computed.rows.length });
			return true;
		}
		// The items of a query.
		run.instances = Array.from({ length: rowsOf(this.#itemComputed(each.from)[request]).length });
		return true;
	}

	/** The computes of the single instance of `parent`: one item, or one query. The caller checked that it ran. */
	#itemComputed(parent: string): readonly GraphComputed[] {
		const instance = this.#run(parent).instances![0]!;
		invariant(instance.state === "answered", "fokos/graph: a value comes from an item that did not run");
		return instance.answer.computed ?? [];
	}

	#itemCell(ref: GraphSourceRef): ProjectedWireCell {
		return rowsOf(this.#itemComputed(ref.parent)[ref.request])[0].cells[ref.index];
	}

	/** The chain of an instance that an instance of `parent` feeds, or 0. */
	#chainOf(parent: string, element: number): number {
		const instance = this.#run(parent).instances?.[element];
		return instance?.state === "answered" ? instance.chain : 0;
	}

	/** Decides instance `i`: a read, a `notRun`, an empty answer, or null when it cannot yet. */
	#decide(run: OpRun, i: number): Decision {
		const { planned } = run;
		const index = planned.each === undefined ? null : i;
		let row: GraphComputedRow | undefined;
		let chain = 0;
		for (const dep of planned.deps) {
			const parent = this.#run(dep);
			if (parent.planned.each === undefined && parent.instances !== null) {
				chain = Math.max(chain, this.#chainOf(dep, 0));
			}
		}
		const each = planned.each;
		if (each !== undefined) {
			const { parent, request } = planned.elements!;
			const parentRun = this.#run(parent);
			if (each.path === undefined && parentRun.planned.each !== undefined) {
				const instance = parentRun.instances![i];
				if (instance === undefined || instance.state === "pending" || instance.state === "elsewhere") {
					return null;
				}
				if (instance.state === "not_run") {
					return { notRun: dependencyOf(instance.result) };
				}
				if (!(instance.answer as { found?: boolean }).found) {
					return { notRun: skipped("from_not_found") };
				}
				row = rowsOf(instance.answer.computed![request])[0];
				chain = Math.max(chain, instance.chain);
			} else {
				// The array of one item, or the items of one query: one row for each element.
				row = rowsOf(this.#itemComputed(parent)[request])[i];
			}
			if (planned.skip !== undefined && planned.op.skipIf?.from === undefined && row.skip) {
				return { notRun: skipped("skip_if") };
			}
		}
		const elementRow = row;
		const elements = planned.elements;
		const cell = (ref: GraphSourceRef): ProjectedWireCell =>
			elementRow !== undefined && ref.parent === elements!.parent && ref.request === elements!.request ? elementRow.cells[ref.index] : this.#itemCell(ref);
		return this.#bindRead(planned, index, cell, chain + 1);
	}

	/**
	 * Binds a value of instance `index`. A source that is absent skips an operation with
	 * `missing_path`, or fails it with `onMissing: "fail"`. It skips an element with `null_key`, because
	 * an element without a value has no key. A source that cannot be a key fails the graph.
	 */
	#bind(planned: PlannedOp, index: number | null, value: BoundValue, what: string): { ok: HashKey } | { notRun: GraphNotRun } {
		if ("ok" in value) {
			return value;
		}
		if ("missing" in value) {
			if (index !== null) {
				return { notRun: skipped("null_key") };
			}
			if (planned.op.onMissing === "fail") {
				throw graphError("graph_missing_path", planned.name, index, `a source of ${what} is absent`);
			}
			return { notRun: skipped("missing_path") };
		}
		if ("null" in value) {
			return { notRun: skipped("null_key") };
		}
		throw graphError(
			"graph_invalid_key",
			planned.name,
			index,
			`${what} must be text or bytes, and a source with text around it must be text or a number`,
			{ type: value.invalid },
		);
	}

	/** Encodes a key, and raises a key that is not valid with `graph_invalid_key`. */
	#encode<T>(planned: PlannedOp, index: number | null, fn: () => T): T {
		try {
			return fn();
		} catch (e) {
			const cause = FokosError.wrap(e);
			throw graphError("graph_invalid_key", planned.name, index, cause.message, { keyCode: cause.code }, cause);
		}
	}

	#bindRead(planned: PlannedOp, index: number | null, cell: (ref: GraphSourceRef) => ProjectedWireCell, chain: number): Decision {
		const hashKey = this.#bind(planned, index, bindValue(planned.hashKey!, cell), "hashKey");
		if ("notRun" in hashKey) {
			return hashKey;
		}
		const { op } = planned;
		const omit = planned.includeInResult ? {} : { omitItem: true as const };
		const computes = planned.computes.length === 0 ? {} : { computes: planned.computes };
		const base = { op: planned.name, element: index, chain };
		if (op.op === "get") {
			let sortKey: SortKey | undefined;
			if (planned.sortKey !== undefined) {
				const bound = this.#bind(planned, index, bindValue(planned.sortKey, cell), "sortKey");
				if ("notRun" in bound) {
					return bound;
				}
				sortKey = bound.ok;
			}
			const keys = this.#encode(planned, index, () => {
				validateItemKeys(hashKey.ok, sortKey);
				return { hashKey: encodeHashKey(hashKey.ok, this.#limits), sortKey: encodeSortKey(sortKey, this.#limits) };
			});
			return {
				read: {
					...base,
					read: { kind: "get", ...keys, ...(op.projection === undefined ? {} : { projection: op.projection }), ...omit, ...computes },
					keys: { hashKey: hashKey.ok, ...(sortKey === undefined ? {} : { sortKey }) },
					index: undefined,
				},
			};
		}
		invariant(op.op === "query", "fokos/graph: a transactGet is not a step read");
		let condition: Parameters<typeof normalizeSkInterval>[0];
		if (planned.sortKeyCondition !== undefined) {
			const bound = bindSortKeyCondition(planned.sortKeyCondition, (template) => bindValue(template, cell));
			if (!("ok" in bound)) {
				const notRun = this.#bind(planned, index, bound, "sortKeyCondition");
				invariant("notRun" in notRun, "fokos/graph: a value that did not bind is not a key");
				return notRun;
			}
			condition = bound.ok as Parameters<typeof normalizeSkInterval>[0];
		}
		const { hk, interval } = this.#encode(planned, index, () => {
			validateItemKeys(hashKey.ok);
			const encode = (k: string | Uint8Array) => encodeSortBound(k, this.#limits);
			return {
				hk: encodeHashKey(hashKey.ok, this.#limits),
				interval: (op.index === undefined ? normalizeSkInterval : gsiSkInterval)(condition, encode),
			};
		});
		const keys = { hashKey: hashKey.ok };
		if (interval === null) {
			// A sort-key condition that matches no key: the query is complete with no item.
			return {
				empty: {
					op: planned.name,
					element: index,
					opIndex: -1,
					partitionIndex: -1,
					bytes: 0,
					kind: "query",
					items: [],
					count: 0,
					scannedCount: 0,
					computed: planned.computes.map(() => ({ rows: [] })),
				},
				keys,
			};
		}
		const limit = Math.min(op.limit ?? DEFAULT_EVALUATED_ITEMS_PER_PAGE, MAX_EVALUATED_ITEMS_PER_PAGE);
		return {
			read: {
				...base,
				read: {
					kind: "query",
					hashKey: hk,
					interval: interval as SkInterval,
					direction: op.scanIndexForward === false ? "desc" : "asc",
					limit,
					...(op.filter === undefined ? {} : { filter: op.filter }),
					...(op.projection === undefined ? {} : { projection: op.projection }),
					...omit,
					...computes,
				},
				keys,
				index: op.index,
			},
		};
	}

	/** Binds the items of a `transactGet`. Any item that does not bind decides for the whole operation. */
	#prepareTransact(run: OpRun): { ok: GraphReadyTransact } | { notRun: GraphNotRun } {
		const { planned } = run;
		const fromParents = this.#fromParents(planned);
		if (fromParents !== null) {
			return { notRun: fromParents };
		}
		const { op } = planned;
		invariant(op.op === "transactGet", "fokos/graph: not a transactGet");
		if (planned.skip !== undefined && rowsOf(this.#itemComputed(planned.skip.parent)[planned.skip.request])[0].skip) {
			return { notRun: skipped("skip_if") };
		}
		const cell = (ref: GraphSourceRef) => this.#itemCell(ref);
		const items: TransactGetItemKey[] = [];
		let chain = 0;
		for (const dep of planned.deps) {
			chain = Math.max(chain, this.#chainOf(dep, 0));
		}
		for (const [i, item] of planned.transactItems!.entries()) {
			const hashKey = this.#bind(planned, null, bindValue(item.hashKey, cell), `items[${i}].hashKey`);
			if ("notRun" in hashKey) {
				return hashKey;
			}
			let sortKey: SortKey | undefined;
			if (item.sortKey !== undefined) {
				const bound = this.#bind(planned, null, bindValue(item.sortKey, cell), `items[${i}].sortKey`);
				if ("notRun" in bound) {
					return bound;
				}
				sortKey = bound.ok;
			}
			const projection = op.items[i].projection;
			items.push({ hashKey: hashKey.ok, ...(sortKey === undefined ? {} : { sortKey }), ...(projection === undefined ? {} : { projection }) });
		}
		return { ok: { op: planned.name, items, chain: chain + 1 } };
	}

	/**
	 * Records the answer of instance `element` of `op`. An instance that is not `pending` is a read
	 * that a partition ran in the same handler call as the read before it: the state decides it first,
	 * as `ready` does, and it must be the same read. With `onNotFound: "fail"`, an absent item throws.
	 */
	answer(op: string, element: number | null, answer: GraphReadAnswer, chain: number): GraphReadKeys {
		const run = this.#run(op);
		const i = element ?? 0;
		let keys: GraphReadKeys;
		const current = run.instances?.[i];
		if (current?.state === "pending") {
			keys = current.keys;
		} else {
			invariant(current === undefined || current.state === "elsewhere", `fokos/graph: element ${i} of operation "${op}" has an answer already`);
			if (run.instances === null) {
				invariant(this.#expand(run) && run.notRun === undefined, `fokos/graph: operation "${op}" is not ready`);
			}
			const decision = this.#decide(run, i);
			invariant(decision !== null && "read" in decision, `fokos/graph: element ${i} of operation "${op}" is not a read`);
			keys = decision.read.keys;
		}
		run.instances![i] = { state: "answered", answer, keys, chain };
		if (answer.kind === "get" && !answer.found && run.planned.op.op === "get" && run.planned.op.onNotFound === "fail") {
			const error = graphError("graph_item_not_found", op, element, "the item is absent");
			if (!this.#collect) {
				throw error;
			}
			run.instances![i] = { state: "not_run", result: rejectedOf(error) };
		}
		return keys;
	}

	/** Records that instance `element` of `op` did not run. */
	notRun(op: string, element: number | null, result: GraphNotRun): void {
		this.#run(op).instances![element ?? 0] = { state: "not_run", result };
	}

	/** Records that another part of the system decides instance `element` of `op`. */
	elsewhere(op: string, element: number | null): void {
		this.#run(op).instances![element ?? 0] = { state: "elsewhere" };
	}

	/** Records that a `transactGet` did not run. */
	transactFailed(op: string, result: GraphNotRun): void {
		this.#run(op).notRun = result;
	}

	/** Records the result of a `transactGet`. */
	transactDone(op: string, result: unknown, chain: number): void {
		this.#run(op).transact = { result, chain };
	}
}
