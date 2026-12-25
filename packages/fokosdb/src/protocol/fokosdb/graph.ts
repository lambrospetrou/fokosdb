/**
 * The step of a `graphGetItems` call. A step carries a list of reads, and the columns that the
 * partition computes for each item that a read gives. The client makes the columns from the graph, so a
 * partition knows no rule of the graph.
 */
import type { KeyBytes } from "../sharding/keys.js";
import type { ConditionExpression, ProjectedWireRow, StepArray, StepColumn } from "./expressions.js";
import type { SkInterval } from "./items.js";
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

/** One read of a step. `op` is the index of its operation in `ops`. A get has a `sortKey`, and a query has an `interval`. */
export type GraphStepRead = { readIndex: number; op: number; hashKey: KeyBytes } & ({ sortKey: KeyBytes } | { interval: SkInterval });

export type GraphStepRequest = { ops: readonly GraphStepOp[]; reads: readonly GraphStepRead[] };

/** One item of a query. `scanned` is the number of items that its piece read up to it. A query with a filter and a limit has it. */
export type GraphQueryItem = { sk?: KeyBytes; row: ProjectedWireRow; scanned?: number };

/** The items of a query inside one part of its interval, in the order of the query. `start` is the lower bound of the part. */
export type GraphQueryPiece = { start: KeyBytes; items: GraphQueryItem[]; scannedCount: number };

/** The answer of one read. `bytes` is the estimate of its size. */
export type GraphReadAnswer = { readIndex: number; bytes: number } & (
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
	/** `start` is present for a query: the lower bound of one of its parts. It gives the place of the answer in the query. */
	| { kind: "unprocessed"; code: string; start?: KeyBytes }
);

/** One answer for each read of the request, in the order of `readIndex`. */
export type GraphStepResponse = { reads: GraphReadAnswer[]; partitions: WirePartitionMeta[] };
