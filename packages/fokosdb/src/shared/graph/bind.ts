/**
 * The run state of a graph: the reads of an operation from the rows of its dependencies, and the result
 * of each read from the answer of a partition. This module does no I/O.
 */
import type { ProjectedWireRow } from "../../protocol/fokosdb/expressions.js";
import type { GraphReadData, GraphReadKeys, GraphStepNode, GraphStepReadPlan, GraphValue } from "../../protocol/fokosdb/graph.js";
import type { HashKey, SortKey } from "../../protocol/fokosdb/items.js";
import type { FokosDBLimits } from "../../protocol/fokosdb/policy.js";
import type { KeyBytes, RoutingHash } from "../../protocol/sharding/keys.js";
import type { FokosSpan } from "../../sharding/runtime-types.js";
import { KeyCodec } from "../../sharding/key-codec.js";
import { itemSpan, NO_KEY } from "../../sharding/storage-position.js";
import { FokosUnprocessableError, FokosValidationError, UNPROCESSABLE_CODES, VALIDATION_CODES } from "../errors.js";
import { projectedItemFromWireRow } from "../expression/projection.js";
import { gsiSkInterval } from "../gsi/query.js";
import invariant from "../invariant.js";
import { decodeItemData, gsiKeys } from "../item-api.js";
import { isEmptySkInterval, normalizeSkInterval, sortKeyStorageInterval } from "../query/sort-key-interval.js";
import type { TransactGetItemKey } from "../transaction-api-types.js";
import type { GsiReadItem, ReadResultItem } from "../types.js";
import {
	GRAPH_KEY_ENCODERS,
	mapKeys,
	mapSortKeyCondition,
	type GraphNode,
	type GraphReadNode,
	type GraphReadPlan,
	type GraphTransactGetNode,
} from "./plan.js";
import type { GraphGetOk, GraphNotRun, GraphQueryOk, GraphSkipped, GraphTransactGetOk } from "./types.js";

/** One read that ran. `rows` has the row of each item that it found, for the operations that depend on it. */
export type GraphReadOk = {
	outcome: "ok";
	count: number;
	rows: readonly ProjectedWireRow[];
	arrays?: readonly ProjectedWireRow[][];
	result: GraphGetOk | GraphQueryOk<never, ReadResultItem | GsiReadItem> | GraphTransactGetOk;
};
export type GraphReadState = GraphReadOk | GraphNotRun;

/** An operation that ran its reads, one for each element of a `forEach`. Or one that did not run. */
export type GraphOpState = { reads: GraphReadState[] } | GraphNotRun;

/** The part of a `GraphOpState` that the operations after it need. */
export type GraphOpRows =
	| { reads: ReadonlyArray<Pick<GraphReadOk, "outcome" | "rows" | "arrays"> | Pick<GraphNotRun, "outcome">> }
	| Pick<GraphNotRun, "outcome">;

/** Gives the outcome of a read or of an operation that failed with `e`, or throws. `index` is the position of the element. */
export type GraphFail = (e: unknown, index?: number) => GraphNotRun;

/** What an operation does when its dependencies are known: the keys of each read to send, or the state of a read that needs no call. */
export type GraphReadBinding = GraphNotRun | { kind: "reads"; reads: Array<GraphReadKeys | GraphReadState> };
export type GraphBinding = GraphReadBinding | { kind: "transactGet"; items: TransactGetItemKey[] };

/** The node of a client, or of a step. Only a client fails the graph for a `path` that is absent. */
type BindNode<N> = N & { failOnMissing?: boolean };

/** The operation whose items are the elements of `node`: a `forEach` with no array. */
export function listOf(node: GraphNode | GraphStepNode): string | undefined {
	return node.kind === "forEach" && node.array === undefined ? node.from : undefined;
}

/** The read that found each element of a `forEach` over `listOf`, with the position of the item in the read. In the order of `bindGraphNode`. */
export function* elementOrigins<R extends { outcome: string; rows?: readonly unknown[] }>(
	reads: Iterable<R>,
): Generator<{ read: R; row: number }> {
	for (const read of reads) {
		for (let row = 0; row < (read.rows?.length ?? 0); row++) {
			yield { read, row };
		}
	}
}

const DEPENDENCY_FAILED = {
	unprocessed: { outcome: "unprocessed", code: "dependency_unprocessed" },
	rejected: { outcome: "rejected", code: "dependency_rejected" },
} satisfies Record<string, GraphNotRun>;

const skipped = (reason: GraphSkipped["reason"]): GraphSkipped => ({ outcome: "skipped", reason });

/**
 * Binds the values of `node` from the states of its dependencies. When some of them failed, the values of
 * the other ones can still skip the node or reject it. Each error goes to `fail`.
 */
export function bindGraphNode(
	node: BindNode<GraphStepNode>,
	states: ReadonlyMap<string, GraphOpRows>,
	limits: FokosDBLimits,
	fail: GraphFail,
): GraphReadBinding;
export function bindGraphNode(
	node: GraphNode,
	states: ReadonlyMap<string, GraphOpRows>,
	limits: FokosDBLimits,
	fail: GraphFail,
): GraphBinding;
export function bindGraphNode(
	node: BindNode<GraphStepNode | GraphTransactGetNode>,
	states: ReadonlyMap<string, GraphOpRows>,
	limits: FokosDBLimits,
	fail: GraphFail,
): GraphBinding {
	const rows = new Map<string, readonly ProjectedWireRow[]>();
	const arrays = new Map<string, readonly ProjectedWireRow[][]>();
	let skip: GraphSkipped | undefined;
	let failed: keyof typeof DEPENDENCY_FAILED | undefined;
	for (const dep of node.deps) {
		const state = states.get(dep)!;
		const found: ProjectedWireRow[] = [];
		let ok = true;
		for (const read of "reads" in state ? state.reads : [state]) {
			if (read.outcome === "ok") {
				// A list of items can be longer than the most arguments of a call.
				for (const row of read.rows) {
					found.push(row);
				}
				if (read.arrays !== undefined) {
					arrays.set(dep, read.arrays);
				}
			} else if (read.outcome !== "skipped") {
				ok = false;
				failed = failed === "rejected" ? failed : read.outcome;
			}
		}
		if ("outcome" in state && state.outcome === "skipped") {
			skip ??= skipped("from_skipped");
		} else if (ok) {
			rows.set(dep, found);
			// Only the elements of a `forEach` can come from a list of items, and an empty list has no element.
			if (found.length === 0 && listOf(node) !== dep) {
				skip ??= skipped("from_not_found");
			}
		}
	}
	if (skip !== undefined) {
		return skip;
	}
	const attempt = <T>(bind: () => T, index?: number): T | GraphNotRun => {
		try {
			return bind();
		} catch (e) {
			return fail(e, index);
		}
	};
	const bound = attempt(() => bindKnownValues(node, rows, limits));
	if ("outcome" in bound) {
		return bound;
	}
	if (failed !== undefined) {
		return DEPENDENCY_FAILED[failed];
	}
	switch (bound.kind) {
		case "read":
			return { kind: "reads", reads: [keysOf(bound.read)] };
		case "transactGet":
			return {
				kind: "transactGet",
				items: bound.items.map(({ hashKey, sortKey, projection }) => ({
					hashKey: KeyCodec.decode(literalOf(hashKey)),
					...(sortKey === undefined ? {} : { sortKey: KeyCodec.decode(literalOf(sortKey)) }),
					...(projection === undefined ? {} : { projection }),
				})),
			};
		case "forEach": {
			const elements = attempt(() => elementsOf(bound, rows, arrays));
			if ("outcome" in elements) {
				return elements;
			}
			const reads = elements.map((element, index) =>
				bound.skipElement !== undefined && element[bound.skipElement] === true
					? skipped("skip_if")
					: attempt(() => {
							const read = bindValues(
								(bind) => mapKeys(bound.read, bind),
								() => element,
								limits,
							);
							return "outcome" in read ? read : keysOf(read);
						}, index),
			);
			return { kind: "reads", reads };
		}
	}
}

/**
 * `node` with each value that it takes from an item of `rows` as a literal, and with no `skipIf` over such an
 * item. Or the outcome, when one of these values skips the node.
 */
function bindKnownValues<N extends BindNode<GraphStepNode | GraphTransactGetNode>>(
	node: N,
	rows: ReadonlyMap<string | undefined, readonly ProjectedWireRow[]>,
	limits: FokosDBLimits,
): N | GraphSkipped {
	const { skipIf, ...fields } = node;
	const skipRow = skipIf === undefined ? undefined : rows.get(skipIf.from)?.[0];
	if (skipRow !== undefined && skipRow[skipIf!.column] === true) {
		return skipped("skip_if");
	}
	const bound = bindValues(
		(bind) => (node.kind === "transactGet" ? { items: node.items.map((item) => mapKeys(item, bind)) } : { read: mapKeys(node.read, bind) }),
		(from) => rows.get(from)?.[0],
		limits,
		node.failOnMissing,
	);
	return "outcome" in bound ? bound : ({ ...fields, ...(skipIf === undefined || skipRow !== undefined ? {} : { skipIf }), ...bound } as N);
}

/**
 * Runs `map` with a function that gives the literal of each value whose row is known. The first value with no
 * key gives the outcome.
 */
function bindValues<T extends object>(
	map: (bind: (value: GraphValue, role: keyof typeof GRAPH_KEY_ENCODERS) => GraphValue) => T,
	rowOf: (from: string | undefined) => ProjectedWireRow | undefined,
	limits: FokosDBLimits,
	failOnMissing = false,
): T | GraphSkipped {
	let skip: GraphSkipped | undefined;
	const bound = map((value, role) => {
		if ("literal" in value || skip !== undefined) {
			return value;
		}
		const row = rowOf(value.from);
		if (row === undefined) {
			return value;
		}
		const cell = row[value.column];
		if (typeof cell === "string" || cell instanceof Uint8Array) {
			return { literal: GRAPH_KEY_ENCODERS[role](cell, limits) };
		}
		if (cell === undefined || cell === null) {
			skip = cell === undefined && value.absent === "missing_path" ? missingPath(failOnMissing) : skipped("null_key");
			return value;
		}
		throw new FokosUnprocessableError(UNPROCESSABLE_CODES.read_graph_key_type_invalid, {
			message: "a key from an item must be text or bytes",
			attributes: {
				key: role === "hashKey" || role === "sortKey" ? role : "sortKeyCondition",
				type: typeof cell === "object" ? "json" : typeof cell,
			},
		});
	});
	return skip ?? bound;
}

function missingPath(fail: boolean): GraphSkipped {
	if (fail) {
		throw new FokosUnprocessableError(UNPROCESSABLE_CODES.read_graph_missing_path, { message: "a path of the item is absent" });
	}
	return skipped("missing_path");
}

/** The elements of a `forEach`: the rows of its array, or the rows of the items of `from`. */
function elementsOf(
	{ from, array, failOnMissing }: BindNode<Extract<GraphStepNode, { kind: "forEach" }>>,
	rows: ReadonlyMap<string | undefined, readonly ProjectedWireRow[]>,
	arrays: ReadonlyMap<string, readonly ProjectedWireRow[][]>,
): readonly ProjectedWireRow[] | GraphSkipped {
	const items = rows.get(from)!;
	if (array === undefined) {
		return items;
	}
	const type = items[0][array.typeColumn];
	if (type === "missing") {
		return missingPath(failOnMissing === true);
	}
	if (type !== "array") {
		throw new FokosUnprocessableError(UNPROCESSABLE_CODES.for_each_not_array, {
			message: "the value at the path of a forEach is not an array",
			attributes: { type },
		});
	}
	return arrays.get(from)![array.index];
}

function literalOf(value: GraphValue): KeyBytes {
	invariant("literal" in value, "fokos/graphGetItems: each value of a read is known before its call");
	return value.literal;
}

/** The keys of a read whose values are literals. Or its state, when no sort key can be inside its interval. */
function keysOf(read: GraphStepReadPlan): GraphReadKeys | GraphReadState {
	const hashKey = literalOf(read.hashKey);
	if (read.op === "get") {
		return { hashKey, sortKey: read.sortKey === undefined ? NO_KEY : literalOf(read.sortKey) };
	}
	const condition = read.sortKeyCondition === undefined ? undefined : mapSortKeyCondition(read.sortKeyCondition, literalOf);
	const interval = (read.index === undefined ? normalizeSkInterval : gsiSkInterval)(condition, (key) => key as KeyBytes);
	if (interval === null || isEmptySkInterval(interval)) {
		return { outcome: "ok", count: 0, rows: [], result: { outcome: "ok", count: 0, items: [], scannedCount: 0 } };
	}
	return { hashKey, interval };
}

/**
 * The form of `node` that a step carries. `inStep` has the names of the operations of the step. Each value
 * from another operation is a literal, so a partition needs no item that it does not read. The node has no
 * form when no dependency is in the step, or when the other ones do not give all its values: the caller
 * then binds the node after its dependencies, and gives the outcome or the error.
 */
export function stepNodeOf(
	node: GraphReadNode,
	inStep: ReadonlySet<string>,
	states: ReadonlyMap<string, GraphOpRows>,
	limits: FokosDBLimits,
): GraphStepNode | undefined {
	const deps = node.deps.filter((dep) => inStep.has(dep));
	if (deps.length === 0) {
		return undefined;
	}
	const rows = new Map<string, readonly ProjectedWireRow[]>();
	for (const dep of node.deps.filter((dep) => !inStep.has(dep))) {
		const state = states.get(dep);
		const read = state !== undefined && "reads" in state ? state.reads[0] : undefined;
		// The elements of a `forEach` are not a literal.
		if (read?.outcome !== "ok" || read.rows.length === 0 || (node.kind === "forEach" && node.from === dep)) {
			return undefined;
		}
		rows.set(dep, read.rows);
	}
	try {
		const bound = bindKnownValues(node, rows, limits);
		if ("outcome" in bound) {
			return undefined;
		}
		const { included: _included, failOnMissing: _failOnMissing, read, ...fields } = bound;
		const { output: _output, mustExist: _mustExist, ...plan } = read;
		return { ...fields, deps, read: plan };
	} catch {
		return undefined;
	}
}

/** The span of one read: the item of a get, and the interval of a query. */
export function graphReadSpan(keys: GraphReadKeys, routingHashOf: (hashKey: KeyBytes) => RoutingHash): FokosSpan {
	return "interval" in keys
		? { kind: "interval", interval: sortKeyStorageInterval(routingHashOf(keys.hashKey), keys.hashKey, keys.interval) }
		: itemSpan(keys);
}

/**
 * The state of the read of `keys` from the answer of the partition. `partitionIndex` is the index of the
 * partition of a get in the `meta` of the call.
 */
export function readStateOf(
	read: GraphReadPlan,
	keys: GraphReadKeys,
	answer: GraphReadData,
	partitionIndex: (index: number) => number,
): GraphReadState {
	switch (answer.kind) {
		case "failed": {
			const { outcome, code, error_id } = answer;
			return { outcome, code, ...(error_id === undefined ? {} : { error_id }) };
		}
		case "too_large": {
			const { limit } = answer;
			const text = "limitItems" in limit ? `${limit.limitItems} items` : `${limit.limitBytes / (1024 * 1024)} MiB`;
			throw new FokosValidationError(VALIDATION_CODES.response_too_large, {
				message: `the read is above the limit of ${text}, use a smaller key range, a limit, a projection, or queryItems`,
				attributes: limit,
			});
		}
		case "get": {
			const { row, arrays } = answer;
			if (row === undefined) {
				if (read.mustExist === true) {
					throw new FokosUnprocessableError(UNPROCESSABLE_CODES.read_graph_item_not_found, { message: "the item does not exist" });
				}
				return {
					outcome: "ok",
					count: 0,
					rows: [],
					result: { outcome: "ok", count: 0, partitionIndex: partitionIndex(answer.partitionIndex) },
				};
			}
			const item = itemOf(read, row, () => ({
				hashKey: KeyCodec.decode(keys.hashKey),
				sortKey: "sortKey" in keys ? decodeSortKey(keys.sortKey) : undefined,
			}));
			return {
				outcome: "ok",
				count: 1,
				rows: [row],
				...(arrays === undefined ? {} : { arrays }),
				result: { outcome: "ok", count: 1, partitionIndex: partitionIndex(answer.partitionIndex), ...(item === undefined ? {} : { item }) },
			};
		}
		case "query": {
			const gsi = read.op === "query" && read.index !== undefined;
			const hashKey = KeyCodec.decode(keys.hashKey);
			const rows = rowsOf(answer);
			const items: ReadResultItem[] = [];
			let scannedCount = 0;
			for (const piece of answer.pieces) {
				scannedCount += piece.scannedCount;
				for (const { sk, row } of piece.items) {
					const item = itemOf(read, row, () => {
						invariant(sk, "fokos/graphGetItems: a complete item of a query has its sort key");
						return { hashKey, ...(gsi ? gsiKeys(sk) : { sortKey: decodeSortKey(sk) }) };
					});
					if (item !== undefined) {
						items.push(item);
					}
				}
			}
			return { outcome: "ok", count: rows.length, rows, result: { outcome: "ok", count: rows.length, items, scannedCount } };
		}
	}
}

const decodeSortKey = (sortKey: KeyBytes): SortKey | undefined => (sortKey.byteLength === 0 ? undefined : KeyCodec.decode(sortKey));

/** The row of each item that a read found. */
export function rowsOf(answer: GraphReadData): ProjectedWireRow[] {
	switch (answer.kind) {
		case "get":
			return answer.row === undefined ? [] : [answer.row];
		case "query":
			return answer.pieces.flatMap(({ items }) => items.map(({ row }) => row));
		case "failed":
		case "too_large":
			return [];
	}
}

/** The item of the result from its row. Undefined for an operation with no items in the result. */
function itemOf(
	{ output }: GraphReadPlan,
	row: ProjectedWireRow,
	keys: () => { hashKey: HashKey; sortKey?: SortKey },
): ReadResultItem | undefined {
	if (output === undefined) {
		return undefined;
	}
	if (output.kind === "projected") {
		return {
			kind: "projected",
			data: projectedItemFromWireRow(
				output.names,
				output.columns.map((column) => row[column]),
			),
		};
	}
	const data = row[output.data];
	const ttlAt = row[output.ttlAt];
	return {
		...keys(),
		...(typeof data === "string"
			? decodeItemData("text", data)
			: data instanceof Uint8Array
				? decodeItemData("bytes", data)
				: decodeItemData("json", (data as { json: string }).json)),
		...(typeof ttlAt === "number" ? { ttlAt } : {}),
		version: row[output.version] as number,
	} as ReadResultItem;
}

/** The public result of an operation. */
export function graphResultOf(node: GraphNode, state: GraphOpState): object {
	if ("outcome" in state) {
		return state;
	}
	const { reads } = state;
	if (node.kind !== "forEach") {
		const [read] = reads;
		return read.outcome !== "ok" ? read : node.included ? read.result : { outcome: "ok", count: read.count };
	}
	const count = countOf(reads);
	return node.included
		? { outcome: "ok", count, elements: reads.map((read) => (read.outcome === "ok" ? read.result : read)) }
		: { outcome: "ok", count };
}

/** The items that the reads found. */
export function countOf(reads: readonly GraphReadState[]): number {
	return reads.reduce((sum, read) => sum + (read.outcome === "ok" ? read.count : 0), 0);
}
