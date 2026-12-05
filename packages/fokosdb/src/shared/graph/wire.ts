/**
 * The wire types of `apiGraphGetStep`: the reads of one step, the values that a read computes for the
 * operations that depend on it, and the answer. Keys are canonical KeyBytes. Each read carries its
 * `opIndex`, its position in the step, and every answer names its reads by `opIndex`, as the batch
 * RPCs do.
 */
import type { KeyBytes } from "../../sharding/key-codec.js";
import type { FokosErrorWire } from "../errors.js";
import type { ProjectedWireRow } from "../expression/projection.js";
import type { ConditionExpression, ExpressionValue, ProjectionExpression } from "../expression/types.js";
import type { GetItemRpcItem } from "../../server/do-partition.js";
import type { StoredItem } from "../partition/partition-store.js";
import type { SkInterval } from "../query/sk-interval.js";
import type { WirePartitionMeta } from "../types.js";
import type { FokosDBLimits } from "../transaction-limits.js";
import type { GraphNotRun, GraphOp } from "./types.js";

/**
 * The values that one dependent operation needs from a read. The partition evaluates `condition` and
 * each source in SQLite, one time for each item of the read (`scope: "item"`), or one time for each
 * element of the array at `path` in the item of a get (`scope: "elements"`).
 */
export type GraphCompute = {
	scope: "item" | "elements";
	/** The array, with `scope: "elements"`. */
	path?: string;
	/** A skip condition. Absent: no element is skipped. */
	condition?: ConditionExpression;
	sources: readonly ExpressionValue[];
};

/** One computed row: the skip condition, and one cell for each source. */
export type GraphComputedRow = { skip: boolean; cells: ProjectedWireRow };

/**
 * The answer of one compute. `rows` has one row for each item of the read, in order, or one row for
 * each element. `missingPath` and `notArray` describe the array of a compute with `scope: "elements"`.
 */
export type GraphComputed = { rows: GraphComputedRow[] } | { missingPath: true } | { notArray: true };

/**
 * Each read names its instance: the operation, and the element of an `each` operation. A partition
 * that continues the graph answers its own reads with the same names.
 */
type GraphStepInstance = { op: string; element: number | null };

export type GraphStepGet = GraphStepInstance & {
	opIndex: number;
	kind: "get";
	hashKey: KeyBytes;
	sortKey: KeyBytes;
	projection?: readonly ProjectionExpression[];
	/** True when the item does not go into the answer: only its existence and its computes. */
	omitItem?: true;
	computes?: readonly GraphCompute[];
};

export type GraphStepQuery = GraphStepInstance & {
	opIndex: number;
	kind: "query";
	hashKey: KeyBytes;
	interval: SkInterval;
	direction: "asc" | "desc";
	limit: number;
	filter?: ConditionExpression;
	projection?: readonly ProjectionExpression[];
	omitItem?: true;
	computes?: readonly GraphCompute[];
};

export type GraphStepRead = GraphStepGet | GraphStepQuery;

/**
 * The select and the plan of the scan of a query. A query that does not go into the result counts its
 * items, so it has no projection.
 */
export function stepQueryScan(read: GraphStepQuery): {
	select: "projection" | "count";
	plan: { filter?: ConditionExpression; projection?: readonly ProjectionExpression[] } | null;
} {
	const select = read.omitItem ? "count" : "projection";
	const projection = select === "count" ? undefined : read.projection;
	return {
		select,
		plan:
			read.filter === undefined && projection === undefined
				? null
				: { ...(read.filter === undefined ? {} : { filter: read.filter }), ...(projection === undefined ? {} : { projection }) },
	};
}

/** The state of a single-item operation that a partition needs to continue the graph. */
export type GraphKnownOp =
	| { state: "answered"; found: boolean; computed: readonly GraphComputed[] }
	| { state: "not_run"; result: GraphNotRun };

/**
 * What a partition needs to continue the graph below the reads of its step. `counts` gives the number
 * of instances of each operation of the step. `known` gives the state of each operation outside the
 * step that an operation below the step depends on.
 */
export type GraphContinuation = {
	ops: Record<string, GraphOp>;
	limits: FokosDBLimits;
	counts: Record<string, number>;
	known: Record<string, GraphKnownOp>;
};

export type GraphStepRequest = {
	items: GraphStepRead[];
	/** The most bytes of the answer. Every part gets the same value. */
	maxResponseBytes: number;
	/** Absent: the partition runs only the reads of the step. */
	continuation?: GraphContinuation;
};

/**
 * The answer for one read. `bytes` is the estimate of its size, which the merge adds up. A read that
 * the partition ran to continue the graph has `opIndex` -1. The answers of one partition come in the
 * order of the reads: the reads of the step, and then each read after the reads that it depends on.
 */
export type GraphStepAnswer = GraphStepInstance & { opIndex: number; partitionIndex: number; bytes: number; computed?: GraphComputed[] } & (
	| { kind: "get"; found: boolean; item?: GetItemRpcItem }
	| { kind: "query"; items: Array<StoredItem | ProjectedWireRow>; count: number; scannedCount: number }
	/**
	 * The partition does not own the whole interval of the query, for example a hash key with a range
	 * tree of its own. The Worker runs the query with `apiQueryItems`.
	 */
	| { kind: "deferred" }
);

/** One error that stopped one or more reads. `error` is present for an error, and absent for `response_too_large`. */
export type GraphStepFailure = {
	opIndexes: number[];
	code: string;
	partitionIndex?: number;
	error?: FokosErrorWire;
};

export type GraphStepResponse = {
	answers: GraphStepAnswer[];
	failed: GraphStepFailure[];
	partitions: WirePartitionMeta[];
};
