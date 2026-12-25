/**
 * The run state of a graph: the reads of an operation from the rows of its dependencies, and the result
 * of each read from the answer of a partition. This module does no I/O.
 */
import type { ProjectedWireCell, ProjectedWireRow } from "../../protocol/fokosdb/expressions.js";
import type { GraphReadAnswer } from "../../protocol/fokosdb/graph.js";
import type { HashKey, SkInterval, SortKey } from "../../protocol/fokosdb/items.js";
import type { FokosDBLimits } from "../../protocol/fokosdb/policy.js";
import type { KeyBytes } from "../../protocol/sharding/keys.js";
import { KeyCodec } from "../../sharding/key-codec.js";
import { FokosUnprocessableError, UNPROCESSABLE_CODES } from "../errors.js";
import { projectedItemFromWireRow } from "../expression/projection.js";
import { gsiSkInterval } from "../gsi/query.js";
import invariant from "../invariant.js";
import { decodeItemData, gsiKeys } from "../item-api.js";
import { isEmptySkInterval, normalizeSkInterval } from "../query/sort-key-interval.js";
import type { TransactGetItemKey } from "../transaction-api-types.js";
import type { GsiReadItem, ReadResultItem, SortKeyCondition } from "../types.js";
import {
	GRAPH_KEY_ENCODERS,
	mapSortKeyCondition,
	nameGraphOp,
	type GraphCell,
	type GraphNode,
	type GraphReadPlan,
	type GraphValue,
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

/** One read with its keys, before its call. */
export type GraphReadRequest = { hashKey: HashKey; sortKey?: SortKey; hk: KeyBytes } & ({ sk: KeyBytes } | { interval: SkInterval });

/** What an operation does when its dependencies are known. A read with an `outcome` needs no call. */
export type GraphBinding =
	| GraphNotRun
	| { kind: "reads"; reads: Array<GraphReadRequest | GraphReadState> }
	| { kind: "transactGet"; items: TransactGetItemKey[] };

const DEPENDENCY_UNPROCESSED: GraphNotRun = { outcome: "unprocessed", code: "dependency_unprocessed" };

const skipped = (reason: GraphSkipped["reason"]): GraphSkipped => ({ outcome: "skipped", reason });

/** Binds the values of `node` from the states of its dependencies. An error names the operation and the element. */
export function bindGraphNode(node: GraphNode, states: ReadonlyMap<string, GraphOpState>, limits: FokosDBLimits): GraphBinding {
	const rows = new Map<string, readonly ProjectedWireRow[]>();
	const arrays = new Map<string, readonly ProjectedWireRow[][]>();
	let skip: GraphSkipped | undefined;
	for (const dep of node.deps) {
		const state = states.get(dep)!;
		if ("outcome" in state) {
			if (state.outcome === "unprocessed") {
				return DEPENDENCY_UNPROCESSED;
			}
			skip ??= skipped("from_skipped");
			continue;
		}
		const found: ProjectedWireRow[] = [];
		for (const read of state.reads) {
			if (read.outcome === "unprocessed") {
				return DEPENDENCY_UNPROCESSED;
			}
			if (read.outcome === "ok") {
				// A list of items can be longer than the most arguments of a call.
				for (const row of read.rows) {
					found.push(row);
				}
				if (read.arrays !== undefined) {
					arrays.set(dep, read.arrays);
				}
			}
		}
		rows.set(dep, found);
		// Only the elements of a `forEach` can come from a list of items, and an empty list has no element.
		const list = node.kind === "forEach" && node.from === dep && node.array === undefined;
		if (found.length === 0 && !list) {
			skip ??= skipped("from_not_found");
		}
	}
	if (skip !== undefined) {
		return skip;
	}
	const rowOf = (from: string): ProjectedWireRow => rows.get(from)![0];
	if (node.skipIf !== undefined && rowOf(node.skipIf.from)[node.skipIf.column] === true) {
		return skipped("skip_if");
	}
	const cellOf = (value: GraphCell): ProjectedWireCell => rowOf(value.from!)[value.column];
	try {
		switch (node.kind) {
			case "read": {
				const read = bindRead(node.read, new KeyBinder(cellOf, node.failOnMissing), limits);
				// The operation itself is skipped, and not only one of its reads.
				return "outcome" in read && read.outcome !== "ok" ? read : { kind: "reads", reads: [read] };
			}
			case "transactGet": {
				const keys = new KeyBinder(cellOf, node.failOnMissing);
				const items = node.items.map(({ hashKey, sortKey, projection }) => ({
					hashKey: keys.bind(hashKey, "hashKey"),
					...(sortKey === undefined ? {} : { sortKey: keys.bind(sortKey, "sortKey") }),
					...(projection === undefined ? {} : { projection }),
				}));
				return keys.skip ?? { kind: "transactGet", items };
			}
			case "forEach": {
				let elements = rows.get(node.from)!;
				if (node.array !== undefined) {
					const { index, typeColumn } = node.array;
					const type = rowOf(node.from)[typeColumn];
					if (type === "missing") {
						return missingPath(node.failOnMissing);
					}
					if (type !== "array") {
						throw new FokosUnprocessableError(UNPROCESSABLE_CODES.for_each_not_array, {
							message: "the value at the path of a forEach is not an array",
							attributes: { type },
						});
					}
					elements = arrays.get(node.from)![index];
				}
				const reads = elements.map((element, index) => {
					if (node.skipElement !== undefined && element[node.skipElement] === true) {
						return skipped("skip_if");
					}
					try {
						return bindRead(node.read, new KeyBinder((value) => element[value.column], false), limits);
					} catch (e) {
						throw nameGraphOp(e, node.name, index);
					}
				});
				return { kind: "reads", reads };
			}
		}
	} catch (e) {
		throw nameGraphOp(e, node.name);
	}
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

	bind(value: GraphValue, role: string): HashKey {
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
			attributes: { key: role, type: typeof cell === "object" ? "json" : typeof cell },
		});
	}
}

function bindRead(read: GraphReadPlan, keys: KeyBinder, limits: FokosDBLimits): GraphReadRequest | GraphReadState {
	const hashKey = keys.bind(read.hashKey, "hashKey");
	if (read.op === "get") {
		const sortKey = read.sortKey === undefined ? undefined : keys.bind(read.sortKey, "sortKey");
		if (keys.skip !== undefined) {
			return keys.skip;
		}
		return {
			hashKey,
			...(sortKey === undefined ? {} : { sortKey }),
			hk: GRAPH_KEY_ENCODERS.hashKey(hashKey, limits),
			sk: sortKey === undefined ? KeyCodec.encodeOptional(undefined) : GRAPH_KEY_ENCODERS.sortKey(sortKey, limits),
		};
	}
	const condition =
		read.sortKeyCondition === undefined
			? undefined
			: (mapSortKeyCondition(read.sortKeyCondition, (value) => keys.bind(value as GraphValue, "sortKeyCondition")) as SortKeyCondition);
	if (keys.skip !== undefined) {
		return keys.skip;
	}
	const hk = GRAPH_KEY_ENCODERS.hashKey(hashKey, limits);
	const interval = (read.index === undefined ? normalizeSkInterval : gsiSkInterval)(condition, (k) => GRAPH_KEY_ENCODERS.bound(k, limits));
	if (interval === null || isEmptySkInterval(interval)) {
		return { outcome: "ok", count: 0, rows: [], result: { outcome: "ok", count: 0, items: [], scannedCount: 0 } };
	}
	return { hashKey, hk, interval };
}

/**
 * The state of one read from the answer of the partition. `partitionIndex` is the index of the partition
 * of a get in the `meta` of the call.
 */
export function readStateOf(
	read: GraphReadPlan,
	request: Pick<GraphReadRequest, "hashKey" | "sortKey">,
	answer: GraphReadAnswer,
	partitionIndex: (index: number) => number,
): GraphReadState {
	switch (answer.kind) {
		case "unprocessed":
			return { outcome: "unprocessed", code: answer.code };
		case "get": {
			const { row, arrays } = answer;
			if (row === undefined) {
				if (read.op === "get" && read.mustExist) {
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
			const rows: ProjectedWireRow[] = [];
			const items: ReadResultItem[] = [];
			let scannedCount = 0;
			for (const piece of answer.pieces) {
				scannedCount += piece.scannedCount;
				for (const { sk, row } of piece.items) {
					rows.push(row);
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
