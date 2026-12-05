/**
 * The public shapes of `graphGetItems`: a read-only graph of named `get`, `query`, and `transactGet`
 * operations. An operation takes its keys from the items of other operations. A `get` or a `query`
 * with `each` runs one time for each element of an array, or for each item of an earlier result.
 * Nothing here describes the wire: `graph/wire.ts` holds the partition RPC types.
 */
import type { BatchUnprocessedCode } from "../batch-api-types.js";
import type { FokosErrorCode } from "../errors-operations.js";
import type { ConditionExpression, ExpressionValue, ProjectionExpression } from "../expression/types.js";
import type { TransactGetItemResult } from "../transaction-api-types.js";
import type { FokosMeta, HashKey, ReadResultItem, SortKey } from "../types.js";

/**
 * The source of a derived value. `from` names the operation whose item gives the value. Without
 * `from`, the source is the current element of an `each` operation. The partition that reads the
 * source computes it in SQLite.
 */
export type GraphValueSource =
	| { from?: string; key: "hashKey" | "sortKey" }
	| { from?: string; path: string }
	| { from?: string; expr: ExpressionValue };

/**
 * A value that the graph computes from the item of another operation. `prefix` and `suffix` are
 * literal text around the source. A `concat` joins literal text and sources of one `from`.
 */
export type GraphDerivedValue =
	| (GraphValueSource & { prefix?: string; suffix?: string })
	| { concat: readonly (string | GraphValueSource)[] };

/** `SortKeyCondition`, with each sort-key operand also as a derived value. */
export type GraphSortKeyCondition =
	| { op: "eq" | "lt" | "lte" | "gt" | "gte"; value: SortKey | GraphDerivedValue }
	| { op: "between"; lower: SortKey | GraphDerivedValue; upper: SortKey | GraphDerivedValue }
	| { op: "begins_with"; prefix: SortKey | GraphDerivedValue }
	| {
			op: "range";
			lower?: { value: SortKey | GraphDerivedValue; inclusive: boolean };
			upper?: { value: SortKey | GraphDerivedValue; inclusive: boolean };
	  };

/**
 * The elements of an `each` operation. With `path`, the array at `path` in the item of `from`.
 * Without `path`, the items of the result of `from`.
 */
export type GraphEach = { from: string; path?: string };

/** A condition over the item of `from`. Without `from`, over the current element of an `each` operation. */
export type GraphCondition = { from?: string; condition: ConditionExpression };

export type GraphGetOp = {
	op: "get";
	each?: GraphEach;
	hashKey: HashKey | GraphDerivedValue;
	sortKey?: SortKey | GraphDerivedValue;
	/** A get reads only the base table. A GSI is read with a query. */
	index?: never;
	projection?: readonly ProjectionExpression[];
	/** The default is "skip": the dependents are skipped with `from_not_found`. "fail" fails the graph. */
	onNotFound?: "skip" | "fail";
};

export type GraphQueryOp = {
	op: "query";
	each?: GraphEach;
	hashKey: HashKey | GraphDerivedValue;
	sortKeyCondition?: GraphSortKeyCondition;
	scanIndexForward?: boolean;
	/** A GSI. Without it, the base table. */
	index?: string;
	filter?: ConditionExpression;
	projection?: readonly ProjectionExpression[];
	/**
	 * The most items that the query evaluates, for each element in an `each` operation. Defaults to
	 * `DEFAULT_EVALUATED_ITEMS_PER_PAGE`, and is clamped to `MAX_EVALUATED_ITEMS_PER_PAGE`.
	 */
	limit?: number;
};

export type GraphTransactGetOp = {
	op: "transactGet";
	items: readonly {
		hashKey: HashKey | GraphDerivedValue;
		sortKey?: SortKey | GraphDerivedValue;
		projection?: readonly ProjectionExpression[];
	}[];
};

/** The properties of every operation. */
export type GraphOpCommon = {
	skipIf?: GraphCondition;
	/** The default is true. With false, the graph reads the items and computes values from them, but the result holds only `count`. */
	includeInResult?: boolean;
	/** A `path` that is absent. The default is "skip". "fail" fails the graph with `graph_missing_path`. */
	onMissing?: "skip" | "fail";
};

export type GraphOp = (GraphGetOp | GraphQueryOp | GraphTransactGetOp) & GraphOpCommon;

/**
 * The result of an operation that an earlier call of the same graph completed, from `retry.given`.
 * It is opaque: it holds the values that the dependents of the operation need, and only the graph
 * makes it.
 */
export type GraphGiven = { readonly graphGiven: "opaque" };

export type GraphGetItemsOptions = {
	ops: Record<string, GraphOp>;
	/**
	 * "throw" (the default): the first failure of a read fails the whole graph. "collect": a failure
	 * fails only its own branch, and the method does not throw after I/O starts.
	 */
	onFailure?: "throw" | "collect";
	/**
	 * The results of operations that an earlier call completed. The graph does not read them again.
	 * Each value comes from `retry.given` of an earlier result of the same operation.
	 */
	given?: Record<string, GraphGiven>;
};

// ─── results ─────────────────────────────────────────────────────────────────

/** Every operation that ran. `count` is the number of items that the operation found. */
export type GraphOk = { outcome: "ok"; count: number };

type GraphNoItems = { item?: never; items?: never; elements?: never };

/** A `get`. `count` is 0 or 1. An absent `item` means "not found". */
export type GraphGetOk<T = never> = GraphOk & { partitionIndex: number; item?: ReadResultItem<T>; items?: never; elements?: never };
/** A `query`. `count` and `scannedCount` have the meaning of `QueryItemsPage`. A query in a graph has no cursor. */
export type GraphQueryOk<T = never> = GraphOk & { items: ReadResultItem<T>[]; scannedCount: number; item?: never; elements?: never };
/** A `transactGet`. `items[i]` answers `items[i]` of the operation. */
export type GraphTransactGetOk<T = never> = GraphOk & { items: TransactGetItemResult<T>[]; item?: never; elements?: never };
/** An `each` operation. `elements[i]` is the result of element `i`. `count` is the sum of their counts. */
export type GraphEachOk<R> = GraphOk & { elements: R[]; item?: never; items?: never };
/** An operation with `includeInResult: false`. It ran, and only its count comes back. */
export type GraphOmittedOk = GraphOk & GraphNoItems;

export type GraphSkipReason = "skip_if" | "from_not_found" | "from_skipped" | "missing_path" | "null_key";

/** The graph decided not to run the operation. It is not a failure. */
export type GraphSkipped = GraphNoItems & { outcome: "skipped"; reason: GraphSkipReason };

/**
 * The operation did not run, or a transient error stopped it. A retry can succeed.
 * `dependency_unprocessed`: an operation that it depends on is `unprocessed`.
 */
export type GraphUnprocessed = GraphNoItems & {
	outcome: "unprocessed";
	code: BatchUnprocessedCode | "dependency_unprocessed";
	error_id?: string;
};

/**
 * The same request fails the same way again: for example a projection that is not valid, a derived
 * key that is not valid, or `graph_item_not_found`. Only `onFailure: "collect"` gives it.
 * `dependency_rejected`: an operation that it depends on is `rejected`.
 */
export type GraphRejected = GraphNoItems & {
	outcome: "rejected";
	code: FokosErrorCode | "dependency_rejected";
	error_id?: string;
	attributes?: Record<string, unknown>;
};

export type GraphNotRun = GraphSkipped | GraphUnprocessed | GraphRejected;

/** One operation, or one element of an `each` operation, that is `unprocessed` or `rejected`. */
export type GraphFailure = { op: string; index?: number; outcome: "unprocessed" | "rejected"; code: string };

export type GraphGetResult<T = never> = GraphGetOk<T> | GraphNotRun;
export type GraphQueryResult<T = never> = GraphQueryOk<T> | GraphNotRun;

/** The result of any operation, when its type is not known. */
export type GraphResult =
	| GraphGetOk
	| GraphQueryOk
	| GraphTransactGetOk
	| GraphEachOk<GraphGetResult | GraphQueryResult>
	| GraphOmittedOk
	| GraphNotRun;

type OkOf<Op> = Op extends { op: "transactGet" }
	? GraphTransactGetOk
	: Op extends { each: GraphEach }
		? GraphEachOk<Op extends { op: "query" } ? GraphQueryResult : GraphGetResult>
		: Op extends { op: "query" }
			? GraphQueryOk
			: Op extends { op: "get" }
				? GraphGetOk
				: GraphResult;

/**
 * The result of one operation. When the type of `Op` shows `includeInResult: false`, the result is
 * `GraphOmittedOk`. When the type does not show it, the result is the union of both.
 */
export type GraphResultOf<Op> =
	| (Op extends { includeInResult: false }
			? GraphOmittedOk
			: Op extends { includeInResult: boolean }
				? OkOf<Op> | GraphOmittedOk
				: OkOf<Op>)
	| GraphNotRun;

export type GraphGetItemsStats = {
	/** The longest chain of RPCs from the Worker, each one after the answer of the one before it. */
	waves: number;
	/** The number of step RPCs that the Worker sent. */
	stepRpcs: number;
	/** The number of items that the graph found. An operation in \`given\` does not count. */
	itemsRead: number;
	/** The estimated bytes of the items and the derived values that the partitions returned. An operation in \`given\` does not count. */
	bytesRead: number;
	/** The reads that a partition ran to continue the graph, with no return to the Worker. */
	localReads: number;
};

export type GraphGetItemsResult<Ops extends Record<string, GraphOp> = Record<string, GraphOp>> = {
	results: { [K in keyof Ops]: GraphResultOf<Ops[K]> };
	/** True when no operation, and no element of an `each` operation, is `unprocessed` or `rejected`. */
	complete: boolean;
	/** Each operation, and each element of an `each` operation, that is `unprocessed` or `rejected`. */
	failures: GraphFailure[];
	/**
	 * Present when the graph is not complete: the same options, with `given` set to each operation that
	 * completed. A retry reads only what is missing.
	 */
	retry?: GraphGetItemsOptions & { ops: Ops };
	stats: GraphGetItemsStats;
	meta: FokosMeta;
};

/** The graph half of the FokosDB contract. */
export interface ItemGraphReader {
	graphGetItems<Ops extends Record<string, GraphOp>>(opts: GraphGetItemsOptions & { ops: Ops }): Promise<GraphGetItemsResult<Ops>>;
}
