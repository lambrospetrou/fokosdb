/**
 * The shapes a caller of `graphGetItems` writes and receives. A graph is a map of named read operations.
 * A key or a sort-key operand of an operation can come from the item of another operation. Nothing here
 * describes the wire: `protocol/fokosdb/graph.ts` has the step of a partition.
 */
import type { ConditionExpression, ExpressionValue, ProjectionExpression } from "../../protocol/fokosdb/expressions.js";
import type { GraphSortKeyCondition } from "../../protocol/fokosdb/graph.js";
import type { HashKey, SortKey } from "../../protocol/fokosdb/items.js";
import type { FokosMeta } from "../../protocol/fokosdb/meta.js";
import type { ItemBatcher } from "../batch-api-types.js";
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

export type GraphGetOp<V> = {
	op: "get";
	hashKey: HashKey | V;
	sortKey?: SortKey | V;
	projection?: readonly ProjectionExpression[];
	/** "fail" fails the operation with `read_graph_item_not_found` when the item does not exist. The default is "skip": its dependents are skipped. */
	onNotFound?: "skip" | "fail";
};

export type GraphQueryOp<V> = {
	op: "query";
	hashKey: HashKey | V;
	/** With `index`, it applies to the GSI sort key. */
	sortKeyCondition?: GraphSortKeyCondition<SortKey | V>;
	scanIndexForward?: boolean;
	/** The name of a GSI. Without it, the query reads the base table. */
	index?: string;
	filter?: ConditionExpression;
	projection?: readonly ProjectionExpression[];
	/**
	 * The most items of the result: the items that match `filter`. It does not count the items that the
	 * query scans, so a `filter` that few items match can scan the whole range. A query has no cursor. A query is
	 * `rejected` with `response_too_large` when one partition scans more than 100,000 items or 100 MiB of it,
	 * or when the answer of one partition is above 24 MiB. The parts of a query with no `limit` count together.
	 *
	 * When the hash key has more than one range partition, a query with a `limit` reads them one after the other,
	 * in its order, and stops when it has its items. A query with no `limit` reads them in parallel.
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
	/**
	 * False: the result has only the `count` of the operation. A `forEach` with an element that failed then has
	 * the outcome of that element, and `rejected` comes before `unprocessed`. The default is true.
	 */
	includeInResult?: boolean;
	/** "fail" fails the operation with `read_graph_missing_path` when a `path` is absent. The default is "skip". */
	onMissing?: "skip" | "fail";
};

export type GraphOp = (GraphGetOp<FromValue> | GraphQueryOp<FromValue> | GraphTransactGetOp | GraphForEachOp) & GraphOpCommon;

export type GraphGetItemsOptions<Ops extends Record<string, GraphOp> = Record<string, GraphOp>> = {
	ops: Ops;
	/**
	 * What a failed read does. "throw", the default: the method throws the error of the first read that fails.
	 * "collect": it fails only the operations that depend on it, and each operation has its own outcome. The
	 * method then throws only for a graph that is not valid.
	 */
	onFailure?: "throw" | "collect";
};

// ─── The results ──────────────────────────────────────────────────────────────

/** An operation that ran. `count` is the number of items that it found. */
export type GraphOk = { outcome: "ok"; count: number };

/** `item` is absent when the item does not exist. `partitionIndex` is the index of its partition in `meta.partitions`. */
export type GraphGetOk<T = never> = GraphOk & { partitionIndex: number; item?: ReadResultItem<T> };
/** `scannedCount` is the number of items that the query read before its `filter`. */
export type GraphQueryOk<T = never, Item = ReadResultItem<T>> = GraphOk & { items: Item[]; scannedCount: number };
/** `items[i]` answers `items[i]` of the operation. */
export type GraphTransactGetOk<T = never> = GraphOk & { items: TransactGetItemResult<T>[] };
/**
 * `elements[i]` is the result of element `i`, also when it was skipped or failed. `count` is the sum of their
 * counts.
 */
export type GraphForEachOk<R> = GraphOk & { elements: R[] };
/** An operation with `includeInResult: false`. All its reads ran, so `count` is complete. */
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
 * With `onFailure: "collect"`: the operation gave no result, and a later call can give it.
 * `dependency_unprocessed`: an operation that it reads from is `unprocessed`.
 */
export type GraphUnprocessed = GraphNotRunFields & {
	outcome: "unprocessed";
	code: string;
	error_id?: string;
};

/**
 * With `onFailure: "collect"`: the same request fails the same way again. `dependency_rejected`: an
 * operation that it reads from is `rejected`. Only this code has no `error_id`.
 */
export type GraphRejected = GraphNotRunFields & {
	outcome: "rejected";
	code: string;
	error_id?: string;
} & GraphFailureLimit;

/** The limit that the operation is above, when the code is of a limit, for example `response_too_large`. */
export type GraphFailureLimit = { limitBytes?: number; limitItems?: number };

export type GraphNotRun = GraphSkipped | GraphUnprocessed | GraphRejected;

/** One operation that failed, or one element of a `forEach` at `index`. */
export type GraphFailure = { op: string; index?: number; outcome: "unprocessed" | "rejected"; code: string } & GraphFailureLimit;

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
	/** True when `failures` is empty. */
	complete: boolean;
	failures: GraphFailure[];
	/**
	 * The graph that reads what is `unprocessed`. Absent when nothing is. A value from an
	 * operation that is not in it is a literal. A `forEach` and its `from` are always in it together, also
	 * when one of them is `ok`.
	 */
	retry?: GraphGetItemsOptions;
	stats: {
		/** The longest chain of partition calls that waited for each other. A `transactGet` is one call of a chain. */
		waves: number;
		/** The partition calls that the client sent for `get`, `query`, and `forEach`. A retry is one more call. */
		stepRpcs: number;
		/** The items that all the operations found. */
		itemsRead: number;
		/** The reads that a partition ran in the call of a read that they depend on, with no call of their own. */
		localReads: number;
		/** The estimated bytes that the partitions returned for `get`, `query`, and `forEach`. */
		bytesRead: number;
	};
	meta: FokosMeta;
};

export interface ItemGraphReader extends Pick<ItemBatcher, "platform" | "retry"> {
	graphGetItems<Ops extends Record<string, GraphOp>>(opts: GraphGetItemsOptions<Ops>): Promise<GraphGetItemsResult<Ops>>;
}
