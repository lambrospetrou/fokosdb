/**
 * The run state of a graph: the reads of an operation from the rows of its dependencies, and the result
 * of each read from the answer of a partition. This module does no I/O.
 */
import type { ProjectedWireCell, ProjectedWireRow } from "../../protocol/fokosdb/expressions.js";
import type {
	GraphCell,
	GraphReadData,
	GraphReadKeys,
	GraphStepNode,
	GraphStepReadPlan,
	GraphValue,
} from "../../protocol/fokosdb/graph.js";
import type { HashKey, SortKey } from "../../protocol/fokosdb/items.js";
import type { FokosDBLimits } from "../../protocol/fokosdb/policy.js";
import type { KeyBytes, RoutingHash } from "../../protocol/sharding/keys.js";
import type { FokosSpan } from "../../sharding/runtime-types.js";
import { KeyCodec } from "../../sharding/key-codec.js";
import { itemSpan } from "../../sharding/storage-position.js";
import { FokosUnprocessableError, FokosValidationError, UNPROCESSABLE_CODES, VALIDATION_CODES } from "../errors.js";
import { projectedItemFromWireRow } from "../expression/projection.js";
import { gsiSkInterval } from "../gsi/query.js";
import invariant from "../invariant.js";
import { decodeItemData, gsiKeys } from "../item-api.js";
import { isEmptySkInterval, normalizeSkInterval, sortKeyStorageInterval } from "../query/sort-key-interval.js";
import type { TransactGetItemKey } from "../transaction-api-types.js";
import type { GsiReadItem, ReadResultItem, SortKeyCondition } from "../types.js";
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

/** One read before its call: the keys of its result, and the encoded keys. */
export type GraphReadRequest = { hashKey: HashKey; sortKey?: SortKey; keys: GraphReadKeys };

/** What an operation does when its dependencies are known. A read with an `outcome` needs no call. */
export type GraphReadBinding = GraphNotRun | { kind: "reads"; reads: Array<GraphReadRequest | GraphReadState> };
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
	if (failed !== undefined) {
		try {
			const known = bindKnownValues(node, rows, limits);
			return "outcome" in known ? known : DEPENDENCY_FAILED[failed];
		} catch (e) {
			return fail(e);
		}
	}
	const rowOf = (from: string): ProjectedWireRow => rows.get(from)![0];
	if (node.skipIf !== undefined && rowOf(node.skipIf.from)[node.skipIf.column] === true) {
		return skipped("skip_if");
	}
	const cellOf = (value: GraphCell): ProjectedWireCell => rowOf(value.from!)[value.column];
	let elements: readonly ProjectedWireRow[];
	try {
		switch (node.kind) {
			case "read": {
				const read = bindRead(node.read, new KeyBinder(cellOf, node.failOnMissing === true), limits);
				// The operation itself is skipped, and not only one of its reads.
				return "outcome" in read && read.outcome !== "ok" ? read : { kind: "reads", reads: [read] };
			}
			case "transactGet": {
				const keys = new KeyBinder(cellOf, node.failOnMissing === true);
				const items = node.items.map(({ hashKey, sortKey, projection }) => ({
					hashKey: keys.bind(hashKey, "hashKey"),
					...(sortKey === undefined ? {} : { sortKey: keys.bind(sortKey, "sortKey") }),
					...(projection === undefined ? {} : { projection }),
				}));
				return keys.skip ?? { kind: "transactGet", items };
			}
			case "forEach": {
				elements = rows.get(node.from)!;
				if (node.array !== undefined) {
					const { index, typeColumn } = node.array;
					const type = rowOf(node.from)[typeColumn];
					if (type === "missing") {
						return missingPath(node.failOnMissing === true);
					}
					if (type !== "array") {
						throw new FokosUnprocessableError(UNPROCESSABLE_CODES.for_each_not_array, {
							message: "the value at the path of a forEach is not an array",
							attributes: { type },
						});
					}
					elements = arrays.get(node.from)![index];
				}
			}
		}
	} catch (e) {
		return fail(e);
	}
	const reads = elements.map((element, index) => {
		if (node.skipElement !== undefined && element[node.skipElement] === true) {
			return skipped("skip_if");
		}
		try {
			return bindRead(node.read, new KeyBinder((value) => element[value.column], false), limits);
		} catch (e) {
			return fail(e, index);
		}
	});
	return { kind: "reads", reads };
}

/**
 * `node` with each value that it takes from an item of `rows` as a literal, and with no `skipIf` over such an
 * item. Or the outcome, when one of these values skips the node.
 */
function bindKnownValues<N extends BindNode<GraphStepNode | GraphTransactGetNode>>(
	node: N,
	rows: ReadonlyMap<string, readonly ProjectedWireRow[]>,
	limits: FokosDBLimits,
): N | GraphSkipped {
	const { skipIf, ...fields } = node;
	const skipRow = skipIf === undefined ? undefined : rows.get(skipIf.from)?.[0];
	if (skipRow !== undefined && skipRow[skipIf!.column] === true) {
		return skipped("skip_if");
	}
	const keys = new KeyBinder(({ from, column }) => rows.get(from!)![0][column], node.failOnMissing === true);
	const valueOf = (value: GraphValue, role: keyof typeof GRAPH_KEY_ENCODERS): GraphValue => {
		if ("literal" in value || value.from === undefined || !rows.has(value.from)) {
			return value;
		}
		const literal = keys.bind(value, role);
		if (keys.skip === undefined) {
			GRAPH_KEY_ENCODERS[role](literal, limits);
		}
		return { literal };
	};
	const bound =
		node.kind === "transactGet" ? { items: node.items.map((item) => mapKeys(item, valueOf)) } : { read: mapKeys(node.read, valueOf) };
	return keys.skip ?? ({ ...fields, ...(skipIf === undefined || skipRow !== undefined ? {} : { skipIf }), ...bound } as N);
}

function missingPath(fail: boolean): GraphSkipped {
	if (fail) {
		throw new FokosUnprocessableError(UNPROCESSABLE_CODES.read_graph_missing_path, { message: "a path of the item is absent" });
	}
	return skipped("missing_path");
}

/** Gives the key of each value of one read. The first value with no key sets `skip`, and the read then does not run. */
class KeyBinder {
	skip: GraphSkipped | undefined;
	readonly #cellOf: (value: GraphCell) => ProjectedWireCell;
	readonly #failOnMissing: boolean;

	constructor(cellOf: (value: GraphCell) => ProjectedWireCell, failOnMissing: boolean) {
		this.#cellOf = cellOf;
		this.#failOnMissing = failOnMissing;
	}

	bind(value: GraphValue, role: keyof typeof GRAPH_KEY_ENCODERS): HashKey {
		if ("literal" in value) {
			return value.literal;
		}
		if (this.skip !== undefined) {
			return "";
		}
		const cell = this.#cellOf(value);
		if (typeof cell === "string" || cell instanceof Uint8Array) {
			return cell;
		}
		if (cell === undefined && value.absent === "missing_path") {
			this.skip = missingPath(this.#failOnMissing);
			return "";
		}
		if (cell === undefined || cell === null) {
			this.skip = skipped("null_key");
			return "";
		}
		throw new FokosUnprocessableError(UNPROCESSABLE_CODES.read_graph_key_type_invalid, {
			message: "a key from an item must be text or bytes",
			attributes: {
				key: role === "hashKey" || role === "sortKey" ? role : "sortKeyCondition",
				type: typeof cell === "object" ? "json" : typeof cell,
			},
		});
	}
}

function bindRead(read: GraphStepReadPlan, keys: KeyBinder, limits: FokosDBLimits): GraphReadRequest | GraphReadState {
	const hashKey = keys.bind(read.hashKey, "hashKey");
	if (read.op === "get") {
		const sortKey = read.sortKey === undefined ? undefined : keys.bind(read.sortKey, "sortKey");
		if (keys.skip !== undefined) {
			return keys.skip;
		}
		return {
			hashKey,
			...(sortKey === undefined ? {} : { sortKey }),
			keys: {
				hashKey: GRAPH_KEY_ENCODERS.hashKey(hashKey, limits),
				sortKey: sortKey === undefined ? KeyCodec.encodeOptional(undefined) : GRAPH_KEY_ENCODERS.sortKey(sortKey, limits),
			},
		};
	}
	const condition =
		read.sortKeyCondition === undefined
			? undefined
			: (mapSortKeyCondition(read.sortKeyCondition, (value, role) => keys.bind(value as GraphValue, role)) as SortKeyCondition);
	if (keys.skip !== undefined) {
		return keys.skip;
	}
	const hk = GRAPH_KEY_ENCODERS.hashKey(hashKey, limits);
	const interval = (read.index === undefined ? normalizeSkInterval : gsiSkInterval)(condition, (k) => GRAPH_KEY_ENCODERS.bound(k, limits));
	if (interval === null || isEmptySkInterval(interval)) {
		return { outcome: "ok", count: 0, rows: [], result: { outcome: "ok", count: 0, items: [], scannedCount: 0 } };
	}
	return { hashKey, keys: { hashKey: hk, interval } };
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
 * The state of one read from the answer of the partition. `partitionIndex` is the index of the partition
 * of a get in the `meta` of the call.
 */
export function readStateOf(
	read: GraphReadPlan,
	request: Pick<GraphReadRequest, "hashKey" | "sortKey">,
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
			const item = itemOf(read, row, () => ({ hashKey: request.hashKey, sortKey: request.sortKey }));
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
			const rows = rowsOf(answer);
			const items: ReadResultItem[] = [];
			let scannedCount = 0;
			for (const piece of answer.pieces) {
				scannedCount += piece.scannedCount;
				for (const { sk, row } of piece.items) {
					const item = itemOf(read, row, () => {
						invariant(sk, "fokos/graphGetItems: a complete item of a query has its sort key");
						return {
							hashKey: request.hashKey,
							...(gsi ? gsiKeys(sk) : { sortKey: sk.byteLength === 0 ? undefined : KeyCodec.decode(sk) }),
						};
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
