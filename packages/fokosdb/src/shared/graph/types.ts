/**
 * The shapes a caller of `graphGetItems` writes and receives. A graph is a map of named read operations.
 * A key or a sort-key operand of an operation can come from the item of another operation. Nothing here
 * describes the wire: `protocol/fokosdb/graph.ts` has the step of a partition.
 */
import type { ConditionExpression, ExpressionValue, ProjectionExpression } from "../../protocol/fokosdb/expressions.js";
import type { HashKey, SortKey } from "../../protocol/fokosdb/items.js";
import type { FokosMeta } from "../../protocol/fokosdb/meta.js";
import type { TransactGetItemResult } from "../transaction-api-types.js";
import type { GsiReadItem, ProjectedReadItem, ReadResultItem } from "../types.js";

// ─── The operations ───────────────────────────────────────────────────────────

/** A value from the item of the operation `from`, which must be a `get`. The partition that reads the item computes it. */
export type FromValue =
	| { from: string; key: "hashKey" | "sortKey" }
	| { from: string; path: string }
	| { from: string; expr: ExpressionValue };

/**
 * A value inside `forEach.do`: an expression over the current element (`{ ref: "element", path? }`) and
 * the item of `forEach.from` (`data`, `hashKey`, `sortKey`, `version`, `ttlAt`).
 */
export type ElementValue = { expr: ExpressionValue };

/** `SortKeyCondition`, with each sort-key operand also as a value of kind `V`. */
export type GraphSortKeyCondition<V> =
	| { op: "eq" | "lt" | "lte" | "gt" | "gte"; value: SortKey | V }
	| { op: "between"; lower: SortKey | V; upper: SortKey | V }
	| { op: "begins_with"; prefix: SortKey | V }
	| { op: "range"; lower?: { value: SortKey | V; inclusive: boolean }; upper?: { value: SortKey | V; inclusive: boolean } };

export type GraphGetOp<V> = {
	op: "get";
	hashKey: HashKey | V;
	sortKey?: SortKey | V;
	projection?: readonly ProjectionExpression[];
	/** "fail" fails the graph with `read_graph_item_not_found` when the item does not exist. The default is "skip": its dependents are skipped. */
	onNotFound?: "skip" | "fail";
};

export type GraphQueryOp<V> = {
	op: "query";
	hashKey: HashKey | V;
	/** With `index`, it applies to the GSI sort key. */
	sortKeyCondition?: GraphSortKeyCondition<V>;
	scanIndexForward?: boolean;
	/** The name of a GSI. Without it, the query reads the base table. */
	index?: string;
	filter?: ConditionExpression;
	projection?: readonly ProjectionExpression[];
	/**
	 * The most items of the result: the items that match `filter`. It does not count the items that the
	 * query scans, so a `filter` that few items match can scan the whole range. A query has no cursor.
	 */
	limit?: number;
};

/** The read of `transactGetItems`: one snapshot over its items, and no isolation with the other operations. */
export type GraphTransactGetOp = {
	op: "transactGet";
	items: readonly { hashKey: HashKey | FromValue; sortKey?: SortKey | FromValue; projection?: readonly ProjectionExpression[] }[];
};

/** Runs `do` one time for each element. The results are in the order of the elements. */
export type GraphForEachOp = {
	op: "forEach";
	/** A `get`, with `path`. Or a `query` or a `forEach` of `get`, without `path`: the elements are then the items that it found. */
	from: string;
	/** The array in the item of `from`. */
	path?: string;
	/** A condition over the element and the item of `from`. An element that it matches is skipped. */
	skipElementIf?: ConditionExpression;
	do: GraphGetOp<ElementValue> | GraphQueryOp<ElementValue>;
};

/** The properties of every operation. */
export type GraphOpCommon = {
	/** Skips the operation when `condition` is true for the item of `from`, which must be a `get`. */
	skipIf?: { from: string; condition: ConditionExpression };
	/** False: the result has only the `count` of the operation. The default is true. */
	includeInResult?: boolean;
	/** "fail" fails the graph with `read_graph_missing_path` when a `path` is absent. The default is "skip". */
	onMissing?: "skip" | "fail";
};

export type GraphOp = (GraphGetOp<FromValue> | GraphQueryOp<FromValue> | GraphTransactGetOp | GraphForEachOp) & GraphOpCommon;

export type GraphGetItemsOptions<Ops extends Record<string, GraphOp> = Record<string, GraphOp>> = { ops: Ops };

// ─── The results ──────────────────────────────────────────────────────────────

/** An operation that ran. `count` is the number of items that it found. */
export type GraphOk = { outcome: "ok"; count: number };

/** `item` is absent when the item does not exist. `partitionIndex` is the index of its partition in `meta.partitions`. */
export type GraphGetOk<T = never> = GraphOk & { partitionIndex: number; item?: ReadResultItem<T> };
/** `scannedCount` is the number of items that the query read before its `filter`. */
export type GraphQueryOk<T = never, Item = ReadResultItem<T>> = GraphOk & { items: Item[]; scannedCount: number };
/** `items[i]` answers `items[i]` of the operation. */
export type GraphTransactGetOk<T = never> = GraphOk & { items: TransactGetItemResult<T>[] };
/** `elements[i]` is the result of element `i`, also when it was skipped. `count` is the sum of their counts. */
export type GraphForEachOk<R> = GraphOk & { elements: R[] };
/** An operation with `includeInResult: false`. */
export type GraphOmittedOk = GraphOk & { item?: never; items?: never; elements?: never };

type GraphNotRunFields = { item?: never; items?: never; elements?: never };

/**
 * The graph decided not to run the operation. It is not a failure.
 *
 * - `skip_if`: its `skipIf`, or the `skipElementIf` of the element, was true.
 * - `from_not_found`: the item of an operation that it reads from does not exist.
 * - `from_skipped`: an operation that it reads from was skipped.
 * - `missing_path`: a `path` is absent in the item.
 * - `null_key`: a key or a sort-key operand has no value.
 */
export type GraphSkipped = GraphNotRunFields & {
	outcome: "skipped";
	reason: "skip_if" | "from_not_found" | "from_skipped" | "missing_path" | "null_key";
};

/**
 * The operation gave no result. `response_too_large`: its items did not fit in the answer of one
 * partition call. `dependency_unprocessed`: an operation that it reads from is `unprocessed`.
 */
export type GraphUnprocessed = GraphNotRunFields & {
	outcome: "unprocessed";
	code: string;
	error_id?: string;
};

export type GraphNotRun = GraphSkipped | GraphUnprocessed;

export type GraphGetResult<T = never> = GraphGetOk<T> | GraphNotRun;
export type GraphQueryResult<T = never, Item = ReadResultItem<T>> = GraphQueryOk<T, Item> | GraphNotRun;

type GraphOkOf<Op> = Op extends { op: "get" }
	? GraphGetOk
	: Op extends { op: "query"; index: string }
		? GraphQueryOk<never, GsiReadItem | ProjectedReadItem>
		: Op extends { op: "query" }
			? GraphQueryOk
			: Op extends { op: "transactGet" }
				? GraphTransactGetOk
				: Op extends { op: "forEach"; do: infer Do }
					? GraphForEachOk<GraphOkOf<Do> | GraphNotRun>
					: never;

/**
 * The result of one operation. An operation whose type does not show the value of `includeInResult` gets
 * the union of both results.
 */
export type GraphResultOf<Op> =
	| (Op extends { includeInResult: false }
			? GraphOmittedOk
			: Op extends { includeInResult?: true }
				? GraphOkOf<Op>
				: Op extends { includeInResult?: boolean }
					? GraphOkOf<Op> | GraphOmittedOk
					: GraphOkOf<Op>)
	| GraphNotRun;

export type GraphGetItemsResult<Ops extends Record<string, GraphOp> = Record<string, GraphOp>> = {
	results: { [K in keyof Ops]: GraphResultOf<Ops[K]> };
	stats: {
		/** The rounds of reads. The reads of one round run in parallel, and each round waits for the round before it. */
		waves: number;
		/** The partition calls that the client sent for `get`, `query`, and `forEach`. A retry is one more call. */
		stepRpcs: number;
		/** The items that all the operations found. */
		itemsRead: number;
		/** The estimated bytes that the partitions returned for `get`, `query`, and `forEach`. */
		bytesRead: number;
	};
	meta: FokosMeta;
};

export interface ItemGraphReader {
	graphGetItems<Ops extends Record<string, GraphOp>>(opts: GraphGetItemsOptions<Ops>): Promise<GraphGetItemsResult<Ops>>;
}
