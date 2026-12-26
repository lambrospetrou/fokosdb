/**
 * The step of a `graphGetItems` call. A step carries a list of reads, and the columns that the
 * partition computes for each item that a read gives. The client makes the columns from the graph. A
 * step can also carry the operations that depend on its reads, so that the partition runs those of their
 * reads that it owns.
 */
import type { KeyBytes } from "../sharding/keys.js";
import type { ConditionExpression, ProjectedWireRow, StepArray, StepColumn } from "./expressions.js";
import type { HashKey, SkInterval, SortKey } from "./items.js";
import type { WirePartitionMeta } from "./meta.js";

/** What the partition computes for the reads of one operation. */
export type GraphStepOp = {
	columns: readonly StepColumn[];
	/** Of a get: the arrays of the item, each with the columns of its elements. */
	arrays?: readonly StepArray[];
	/** Present when the reads of the operation are queries. */
	query?: {
		direction: "asc" | "desc";
		filter?: ConditionExpression;
		/** The most items of the answer: the items that match `filter`. */
		limit?: number;
		/** Each item of the answer carries its stored sort key. */
		withSortKey?: boolean;
	};
};

/**
 * The encoded keys of one read. A get has a `sortKey`, and a query has an `interval`. `part` is true when a
 * router cut the interval, so the read gives a part of the query.
 */
export type GraphReadKeys = { hashKey: KeyBytes } & ({ sortKey: KeyBytes } | { interval: SkInterval; part?: boolean });

/** One read of a step. `op` is the index of its operation in `ops`. */
export type GraphStepRead = { readIndex: number; op: number } & GraphReadKeys;

/** `SortKeyCondition`, with each sort-key operand also as a value of kind `V`. */
export type GraphSortKeyCondition<V> =
	| { op: "eq" | "lt" | "lte" | "gt" | "gte"; value: SortKey | V }
	| { op: "between"; lower: SortKey | V; upper: SortKey | V }
	| { op: "begins_with"; prefix: SortKey | V }
	| { op: "range"; lower?: { value: SortKey | V; inclusive: boolean }; upper?: { value: SortKey | V; inclusive: boolean } };

/**
 * A value of an operation: a literal, or the cell `column` of a row. The row is the item of `from`, or
 * the current element when `from` is absent. `absent` is the skip reason of an absent cell.
 */
export type GraphValue = { literal: HashKey } | GraphCell;
export type GraphCell = { from?: string; column: number; absent: "missing_path" | "null_key" };

/** One kind of read, with its keys as values. `step` is what a partition computes for it. */
export type GraphStepReadPlan = { step: GraphStepOp; hashKey: GraphValue } & (
	| { op: "get"; sortKey?: GraphValue }
	| { op: "query"; sortKeyCondition?: GraphSortKeyCondition<GraphValue>; index?: string }
);

/** An operation that depends on other operations. */
export type GraphStepNode = {
	name: string;
	/** The names of the operations that it takes a value or its elements from, with no name twice. */
	deps: readonly string[];
	/** The column of the item of `from` that holds the result of the `skipIf` condition. */
	skipIf?: { from: string; column: number };
	read: GraphStepReadPlan;
} & ({ kind: "read" } | { kind: "forEach"; from: string; array?: { index: number; typeColumn: number }; skipElement?: number });

export type GraphStepRequest = {
	/** The operations of `reads`. `graph` refers to an operation by its `name`. */
	ops: ReadonlyArray<GraphStepOp & { name: string }>;
	reads: readonly GraphStepRead[];
	/** True: a read that fails gives a `failed` answer, and the other reads run. Else the first failure fails the step. */
	collect?: boolean;
	/**
	 * The operations that a partition can continue with after its reads, all of its own shard group. Each one
	 * comes after its dependencies, and each dependency is in `ops` or in this list.
	 */
	graph?: readonly GraphStepNode[];
};

/** One item of a query. `scanned` is the number of items that its piece read up to it. A query with a filter and a limit has it. */
export type GraphQueryItem = { sk?: KeyBytes; row: ProjectedWireRow; scanned?: number };

/** The items of a query inside one part of its interval, in the order of the query. `start` is the lower bound of the part. */
export type GraphQueryPiece = { start: KeyBytes; items: GraphQueryItem[]; scannedCount: number };

/** What one read gave. `bytes` is the estimate of its size. */
export type GraphReadData = { bytes: number } & (
	| {
			kind: "get";
			partitionIndex: number;
			/** Absent when the item does not exist. */
			row?: ProjectedWireRow;
			/** `arrays[i]` has one row for each element of `arrays[i]` of the operation. */
			arrays?: ProjectedWireRow[][];
	  }
	/** The pieces are disjoint and in the order of the query. */
	| { kind: "query"; pieces: GraphQueryPiece[] }
	| ({ kind: "failed"; outcome: "unprocessed" | "rejected"; code: string; error_id?: string } & GraphFailedPart)
	/** The read alone is above a limit of one call. */
	| ({ kind: "too_large"; limit: GraphReadLimit } & GraphFailedPart)
);

/**
 * The part of a query that gave no items. `start` is its lower bound, and it is present for each query.
 * `before` has the pieces before that part, for a query with a limit. A router that has more parts of the
 * query can find that the parts before `start` hold the limit. Then the failure has no effect.
 */
export type GraphFailedPart = { start?: KeyBytes; before?: GraphQueryPiece[] };

/** The limit that stopped a read: the bytes of the answer or of the stored items, or the number of the items. */
export type GraphReadLimit = { limitBytes: number } | { limitItems: number };

export type GraphReadAnswer = { readIndex: number } & GraphReadData;

/**
 * The answer of a read of `GraphStepRequest.graph`. `element` is the position of the element of a `forEach`,
 * else 0. For a `forEach` over the items of an operation, `parent` is the read that found the item, by its
 * `readIndex` or by its position in `local`, and `element` is the position of the item in that read. The
 * partition does not know the position in the whole list, because other partitions can have a part of it.
 */
export type GraphLocalAnswer = { node: string; element: number; parent?: { read: number } | { local: number } } & GraphReadData;

/**
 * `reads` has one answer for each read of the request that is not in `left`, in the order of `readIndex`.
 * `left` has the `readIndex` of each read that did not fit after the other reads. The caller sends it again.
 * The read with the lowest `readIndex` is never in it, so each call makes progress. `local` has the reads
 * that a partition continued with, each one after the reads that it depends on. A read of the graph that
 * is not in `local` did not run. `local` is empty when `left` is not: a read that runs again can give another
 * key to the reads after it.
 */
export type GraphStepResponse = { reads: GraphReadAnswer[]; left: number[]; local: GraphLocalAnswer[]; partitions: WirePartitionMeta[] };
