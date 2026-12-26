/**
 * The operation `apiGraphGetStep`: the sub-request of one owner, the reads of one partition, and the
 * join of the parts. All the reads of one call share one `StepBudget`. A read that does not fit after the
 * other reads is in `left`, and the caller sends it again. A read that does not fit alone is `too_large`.
 * With `collect`, a read that fails does not stop the other reads.
 *
 * After its reads, a partition continues with the operations of `GraphStepRequest.graph`: it runs each of
 * their reads that the scope of its call holds. The caller sends every other read.
 */
import type { KeyBytes, RoutingHash } from "../protocol/sharding/keys.js";
import type {
	GraphLocalAnswer,
	GraphQueryItem,
	GraphQueryPiece,
	GraphReadAnswer,
	GraphReadData,
	GraphReadKeys,
	GraphReadLimit,
	GraphStepNode,
	GraphStepOp,
	GraphStepRead,
	GraphStepRequest,
	GraphStepResponse,
} from "../protocol/fokosdb/graph.js";
import type { SqlMetrics } from "../protocol/fokosdb/items.js";
import type { ProjectedWireRow } from "../protocol/fokosdb/expressions.js";
import type { FokosDBLimits } from "../protocol/fokosdb/policy.js";
import type { FokosLocalCall, FokosPart, FokosSpan } from "../sharding/runtime-types.js";
import { KeyCodec } from "../sharding/key-codec.js";
import { compareStorageKeys, NO_KEY, sortKeysOf } from "../sharding/storage-position.js";
import { FokosError } from "../shared/errors.js";
import { bindGraphNode, elementOrigins, graphReadSpan, listOf, rowsOf } from "../shared/graph/bind.js";
import type { GraphNotRun } from "../shared/graph/types.js";
import invariant from "../shared/invariant.js";
import { classifyBatchFailure } from "../shared/batch-failure.js";
import { withOffset } from "../shared/batch-merge.js";
import { estimateProjectedRowBytes } from "../shared/partition/item-wire-bytes.js";
import type { PartitionStore } from "../shared/partition/partition-store.js";
import { MAX_EVALUATED_BYTES_PER_PAGE, MAX_EVALUATED_ITEMS_PER_PAGE } from "../shared/query/page-budget.js";
import { clipToChildRange } from "../shared/query/sk-interval.js";
import { sortKeyStorageInterval } from "../shared/query/sort-key-interval.js";
import { MAX_PAYLOAD_BYTES_PER_BATCH } from "../shared/transaction-limits.js";
import { ownsInterval } from "./owned-interval.js";

/** The LIMIT of a scan that stops only at the end of its interval, or when its consumer stops it. */
const NO_SCAN_LIMIT = Number.MAX_SAFE_INTEGER;

/** One span for each read, in the order of the reads: the item of a get, and the interval of a query. */
export function graphStepSpans(req: GraphStepRequest, routingHashOf: (hashKey: KeyBytes) => RoutingHash): FokosSpan[] {
	return req.reads.map((read) => graphReadSpan(read, routingHashOf));
}

/** The step of one owner. The interval of a query is clipped to its span. */
export function splitGraphStep(req: GraphStepRequest, spans: readonly FokosSpan[], footprintIndexes: readonly number[]): GraphStepRequest {
	const reads = footprintIndexes.map((footprintIndex, i): GraphStepRead => {
		const read = req.reads[footprintIndex];
		const span = spans[i];
		if (!("interval" in read) || span.kind !== "interval") {
			return read;
		}
		const { start, end } = span.interval;
		const sortKeys = sortKeysOf(read.hashKey, span.interval);
		invariant(sortKeys, "fokos/partition.apiGraphGetStep: a part of a query holds sort keys of its hash key");
		const whole = sortKeyStorageInterval(start.routingHash as RoutingHash, read.hashKey, read.interval);
		const uncut = compareStorageKeys(whole.start, start) === 0 && end !== null && compareStorageKeys(whole.end!, end) === 0;
		return {
			...read,
			interval: clipToChildRange(read.interval, sortKeys.start, sortKeys.end),
			...(uncut ? {} : { part: true }),
		};
	});
	return { ...req, reads };
}

/** Joins the parts of a step. A query across range partitions is one part of its answer on each of them. */
export function mergeGraphStep(parts: ReadonlyArray<FokosPart<GraphStepRequest, GraphStepResponse>>): GraphStepResponse {
	if (parts.length === 1) {
		return parts[0].result;
	}
	const answers: GraphReadAnswer[] = [];
	const notRun: number[] = [];
	const local: GraphLocalAnswer[] = [];
	const partitions: GraphStepResponse["partitions"] = [];
	for (const { result } of parts) {
		const offset = partitions.length;
		const localOffset = local.length;
		for (const answer of result.reads) {
			answers.push(answer.kind === "get" ? withOffset(answer, offset) : answer);
		}
		notRun.push(...result.left);
		for (const answer of result.local) {
			const moved = answer.kind === "get" ? withOffset(answer, offset) : answer;
			const { parent } = moved;
			local.push(parent !== undefined && "local" in parent ? { ...moved, parent: { local: parent.local + localOffset } } : moved);
		}
		partitions.push(...result.partitions);
	}
	const { reads, left } = joinReads(
		answers,
		notRun,
		parts.map((part) => part.request),
	);
	return { reads, left, local: left.length > 0 ? [] : fitting(local, reads), partitions };
}

/**
 * What one handler call can still use. An item counts when a get or a query reads it, also when no answer
 * has it. A number below 0 means that the last read does not fit.
 */
type StepBudget = { answerBytes: number; scannedItems: number; scannedBytes: number };

/** The limit that the last read is above. */
function limitAbove({ answerBytes, scannedItems, scannedBytes }: StepBudget): GraphReadLimit | undefined {
	if (scannedItems < 0) {
		return { limitItems: MAX_EVALUATED_ITEMS_PER_PAGE };
	}
	if (scannedBytes < 0) {
		return { limitBytes: MAX_EVALUATED_BYTES_PER_PAGE };
	}
	return answerBytes < 0 ? { limitBytes: MAX_PAYLOAD_BYTES_PER_BATCH } : undefined;
}

/**
 * An estimate of the bytes of one answer with the fields that its `bytes` does not count. A graph can have
 * very many small answers, and without these fields they can make the response too large for an RPC.
 */
function answerBytes(answer: GraphReadData): number {
	const pieces = answer.kind === "query" ? answer.pieces : answer.kind === "get" ? [] : (answer.before ?? []);
	const starts = pieces.reduce((sum, { start }) => sum + start.byteLength, 0);
	return answer.bytes + starts + 160;
}

const localBytes = (node: string, answer: GraphReadData) => answerBytes(answer) + node.length;

/**
 * The first answers of `local` that fit after `reads`. An answer can need the answers before it, so the
 * first one that does not fit drops all the answers after it.
 */
function fitting(local: GraphLocalAnswer[], reads: readonly GraphReadAnswer[]): GraphLocalAnswer[] {
	let remaining = MAX_PAYLOAD_BYTES_PER_BATCH - reads.reduce((sum, answer) => sum + answerBytes(answer), 0);
	const end = local.findIndex((answer) => (remaining -= localBytes(answer.node, answer)) < 0);
	return end === -1 ? local : local.slice(0, end);
}

/** What a step uses of its partition. */
export type GraphStepHost = {
	store: PartitionStore;
	routingHashOf: (hashKey: KeyBytes) => RoutingHash;
	limits: () => FokosDBLimits;
	call: Pick<FokosLocalCall, "owns" | "ownedSliceEnd">;
};

/** Runs the reads of a step on the rows of this partition, and then continues with its graph. */
export function runGraphStep(req: GraphStepRequest, host: GraphStepHost): SqlMetrics & Omit<GraphStepResponse, "partitions"> {
	const metrics: SqlMetrics = { rowsRead: 0, rowsWritten: 0 };
	const budget: StepBudget = {
		answerBytes: MAX_PAYLOAD_BYTES_PER_BATCH,
		scannedItems: MAX_EVALUATED_ITEMS_PER_PAGE,
		scannedBytes: MAX_EVALUATED_BYTES_PER_PAGE,
	};
	const answers: GraphReadAnswer[] = [];
	const notRun: number[] = [];
	let limit: GraphReadLimit | undefined;
	// The runtime can change the order of the reads. In this order, the read with the lowest `readIndex` is the
	// first one in each partition, so it always gets an answer.
	const ordered = req.reads.toSorted((a, b) => a.readIndex - b.readIndex);
	for (const read of ordered) {
		const { readIndex } = read;
		if (limit === undefined) {
			const answer = { readIndex, ...runStepRead(req, read, budget, host, metrics) };
			budget.answerBytes -= answerBytes(answer);
			limit = limitAbove(budget);
			if (limit === undefined) {
				answers.push(answer);
				continue;
			}
		}
		// The first read had the whole budget. A query can have more than one part here, each one a read.
		if (readIndex === ordered[0].readIndex) {
			answers.push({ kind: "too_large", readIndex, bytes: 0, limit, ...("interval" in read ? { start: startOf(read) } : {}) });
		} else {
			notRun.push(readIndex);
		}
	}
	const { reads, left } = joinReads(answers, notRun, [req]);
	const local = req.graph === undefined || left.length > 0 ? [] : continueGraph(req, req.graph, reads, budget, host, metrics);
	return { reads, left, local, ...metrics };
}

/** Runs one read of `req.reads`. With `collect`, an error is its answer. */
function runStepRead(
	req: GraphStepRequest,
	read: GraphStepRead,
	budget: StepBudget,
	host: GraphStepHost,
	metrics: SqlMetrics,
): GraphReadData {
	try {
		return runRead(req.ops[read.op], read, budget, host, metrics);
	} catch (e) {
		if (req.collect === true) {
			const start = "interval" in read ? { start: startOf(read) } : {};
			return { kind: "failed", bytes: 0, ...classifyBatchFailure(e, { write: false, local: true }), ...start };
		}
		// The caller knows the operation of the read.
		const err = FokosError.wrap(e);
		err.attributes.readIndex = read.readIndex;
		throw err;
	}
}

/** A read that ran here, with the items that it found and the place of its answer. */
type RanRead = {
	outcome: "ok" | "unprocessed" | "rejected";
	rows: readonly ProjectedWireRow[];
	arrays?: readonly ProjectedWireRow[][];
	at: GraphLocalAnswer["parent"];
};

/**
 * Runs each read of `graph` whose values are known here and whose keys the scope of the call holds. It
 * stops at the first answer that does not fit. The handler is synchronous, so no owner changes between the
 * check and the read.
 *
 * It also stops at the first error. The caller binds and sends each read that has no answer here, so it
 * gets the same error, and it knows the position of the element.
 */
function continueGraph(
	{ ops, reads }: GraphStepRequest,
	graph: readonly GraphStepNode[],
	answers: readonly GraphReadAnswer[],
	budget: StepBudget,
	host: GraphStepHost,
	metrics: SqlMetrics,
): GraphLocalAnswer[] {
	const { routingHashOf, call } = host;
	// An operation has the reads that ran here, which can be a part of its reads. Only a `forEach` over a list
	// of items can depend on an operation with more than one read, and it runs for the items that are here.
	const states = new Map<string, { reads: RanRead[] } | GraphNotRun>();
	const addRead = (name: string, read: RanRead) => {
		const state = states.get(name);
		if (state === undefined) {
			states.set(name, { reads: [read] });
		} else if ("reads" in state) {
			state.reads.push(read);
		}
	};
	// A part of a query does not have all its items, so the graph does not continue from it.
	const names = new Map(reads.filter((read) => !("part" in read)).map(({ readIndex, op }) => [readIndex, ops[op].name]));
	for (const answer of answers) {
		const name = names.get(answer.readIndex);
		if (name !== undefined) {
			addRead(name, ranRead(answer, { read: answer.readIndex }));
		}
	}

	const local: GraphLocalAnswer[] = [];
	try {
		for (const node of graph) {
			if (!node.deps.every((dep) => states.has(dep))) {
				continue;
			}
			const binding = bindGraphNode(node, states, host.limits(), rethrow);
			if ("outcome" in binding) {
				states.set(node.name, binding);
				continue;
			}
			const list = listOf(node);
			const origins = list === undefined ? undefined : [...elementOrigins((states.get(list) as { reads: RanRead[] }).reads)];
			for (const [index, read] of binding.reads.entries()) {
				if ("outcome" in read) {
					continue;
				}
				const { keys } = read;
				const owned =
					"interval" in keys
						? ownsInterval(call, keys.hashKey, sortKeyStorageInterval(routingHashOf(keys.hashKey), keys.hashKey, keys.interval))
						: call.owns(keys);
				if (!owned) {
					continue;
				}
				const answer = runRead(node.read.step, keys, budget, host, metrics);
				budget.answerBytes -= localBytes(node.name, answer);
				if (limitAbove(budget) !== undefined) {
					return local;
				}
				const origin = origins?.[index];
				addRead(node.name, ranRead(answer, { local: local.length }));
				local.push({
					node: node.name,
					...(origin === undefined ? { element: index } : { element: origin.row, parent: origin.read.at }),
					...answer,
				});
			}
		}
	} catch {
		// The answers before the error stay valid.
	}
	return local;
}

const rethrow = (e: unknown): never => {
	throw e;
};

function ranRead(answer: GraphReadData, at: GraphLocalAnswer["parent"]): RanRead {
	return {
		outcome: answer.kind === "failed" ? answer.outcome : answer.kind === "too_large" ? "rejected" : "ok",
		rows: rowsOf(answer),
		...(answer.kind === "get" ? { arrays: answer.arrays } : {}),
		at,
	};
}

/** Runs one read of `op`, and counts its items in `budget`. It stops when it does not fit. The caller counts the answer. */
function runRead(op: GraphStepOp, keys: GraphReadKeys, budget: StepBudget, host: GraphStepHost, metrics: SqlMetrics): GraphReadData {
	const routingHash = host.routingHashOf(keys.hashKey);
	return "interval" in keys
		? runQuery(host.store, routingHash, keys, op, budget, metrics)
		: runGet(host.store, routingHash, keys, op, budget, metrics);
}

/** The item of a get, and the elements of its arrays. */
function runGet(
	store: PartitionStore,
	routingHash: RoutingHash,
	{ hashKey, sortKey }: Extract<GraphReadKeys, { sortKey: KeyBytes }>,
	op: GraphStepOp,
	budget: StepBudget,
	metrics: SqlMetrics,
): GraphReadData {
	const { row, ...counts } = store.getItemColumns(op.columns, routingHash, hashKey, sortKey);
	addMetrics(metrics, counts);
	budget.scannedItems--;
	budget.scannedBytes -= row?.itemBytes ?? 0;
	let bytes = estimateProjectedRowBytes(row?.projected ?? []);
	if (row === undefined || op.arrays === undefined) {
		return { kind: "get", bytes, partitionIndex: 0, ...(row === undefined ? {} : { row: row.projected }) };
	}
	const arrays = op.arrays.map((array) => {
		const rows: ProjectedWireRow[] = [];
		if (bytes <= budget.answerBytes) {
			const counts = store.scanItemArray(array, routingHash, hashKey, sortKey, (element) => {
				bytes += estimateProjectedRowBytes(element);
				rows.push(element);
				return bytes <= budget.answerBytes;
			});
			addMetrics(metrics, counts);
		}
		return rows;
	});
	return { kind: "get", bytes, partitionIndex: 0, row: row.projected, arrays };
}

/** The lower bound of a query. It gives the place of its answer among the parts of the query. */
const startOf = ({ interval: { lower } }: Extract<GraphReadKeys, { interval: unknown }>): KeyBytes => lower?.value ?? NO_KEY;

/** The items of one interval, up to the limit of the query. */
function runQuery(
	store: PartitionStore,
	routingHash: RoutingHash,
	read: Extract<GraphReadKeys, { interval: unknown }>,
	op: GraphStepOp,
	budget: StepBudget,
	metrics: SqlMetrics,
): GraphReadData {
	const { query } = op;
	invariant(query, "fokos/partition.apiGraphGetStep: the operation of an interval read is a query");
	const { lower, upper } = read.interval;
	const start = startOf(read);
	const limit = query.limit ?? NO_SCAN_LIMIT;
	const piece: GraphQueryPiece = { start, items: [], scannedCount: 0 };
	let bytes = 0;
	const counts = store.scanQueryColumns(
		op,
		{
			routingHash,
			hk: read.hashKey,
			lower: start,
			lowerInclusive: lower?.inclusive ?? true,
			upper: upper?.value ?? null,
			upperInclusive: upper?.inclusive ?? false,
			cursor: null,
			direction: query.direction,
			// The limit counts the items after the filter, so a filtered scan stops in the consumer.
			limit: query.filter === undefined ? limit : NO_SCAN_LIMIT,
		},
		(_hk, sk, storedBytes, matched, decodePayload) => {
			piece.scannedCount++;
			budget.scannedItems--;
			budget.scannedBytes -= storedBytes;
			if (matched) {
				const row = decodePayload() as ProjectedWireRow;
				const item: GraphQueryItem = query.withSortKey === true ? { sk, row } : { row };
				if (query.filter !== undefined && query.limit !== undefined) {
					item.scanned = piece.scannedCount;
				}
				bytes += itemBytes(item);
				piece.items.push(item);
			}
			return bytes <= budget.answerBytes && budget.scannedItems >= 0 && budget.scannedBytes >= 0 && piece.items.length < limit;
		},
	);
	addMetrics(metrics, counts);
	return { kind: "query", bytes, pieces: [piece] };
}

/**
 * One answer for each `readIndex`, in its order, inside the byte limit. A query can have more than one
 * answer: one for each part of its interval. `notRun` has the reads with a part that did not run. `requests`
 * are the requests of the answers.
 */
function joinReads(
	answers: readonly GraphReadAnswer[],
	notRun: readonly number[],
	requests: readonly GraphStepRequest[],
): Pick<GraphStepResponse, "reads" | "left"> {
	const left = new Set(notRun);
	const byRead = new Map<number, GraphReadAnswer[]>();
	for (const answer of answers) {
		const parts = byRead.get(answer.readIndex);
		if (parts === undefined) {
			byRead.set(answer.readIndex, [answer]);
		} else {
			parts.push(answer);
		}
	}
	const ops = new Map<number, GraphStepOp>();
	if (byRead.size < answers.length) {
		for (const request of requests) {
			for (const { readIndex, op } of request.reads) {
				ops.set(readIndex, request.ops[op]);
			}
		}
	}
	let remaining = MAX_PAYLOAD_BYTES_PER_BATCH;
	const reads: GraphReadAnswer[] = [];
	for (const [readIndex, parts] of [...byRead].sort(([a], [b]) => a - b)) {
		if (left.has(readIndex)) {
			continue;
		}
		const answer = parts.length === 1 ? parts[0] : joinQuery(parts, ops.get(readIndex)?.query);
		if (answerBytes(answer) > remaining) {
			left.add(readIndex);
		} else {
			remaining -= answerBytes(answer);
			reads.push(answer);
		}
	}
	return { reads, left: [...left] };
}

/**
 * Joins the answers of one query, in the order of the query, and cuts the items at its limit. Each part
 * read up to the full limit, so the cut also removes the items that one scan of the interval does not
 * read from `scannedCount`. The first part that failed, or that makes the join too large, ends the join. It
 * has no effect after the cut. A query never gives a part of its items, so before the cut its answer is the
 * failure of that part.
 */
function joinQuery(parts: readonly GraphReadAnswer[], query: GraphStepOp["query"]): GraphReadAnswer {
	invariant(query, "fokos/partition.apiGraphGetStep: only a query has more than one answer");
	const order = query.direction === "asc" ? 1 : -1;
	const sorted = parts
		.flatMap((answer): Array<GraphQueryPiece | (GraphReadAnswer & { kind: "failed" | "too_large"; start: KeyBytes })> => {
			if (answer.kind === "query") {
				return answer.pieces;
			}
			invariant(answer.kind !== "get" && answer.start, "fokos/partition.apiGraphGetStep: a part of a query has a start");
			return [...(answer.before ?? []), { ...answer, start: answer.start }];
		})
		.sort((x, y) => order * KeyCodec.compare(x.start, y.start));
	const { readIndex } = parts[0];
	let remaining = query.limit ?? Infinity;
	const joined = { kind: "query" as const, readIndex, bytes: 0, pieces: [] as GraphQueryPiece[] };
	// Without a limit, no router can drop the failure.
	const before = () => (query.limit === undefined ? { bytes: 0 } : { bytes: joined.bytes, before: joined.pieces });
	for (const part of sorted) {
		if (remaining === 0) {
			break;
		}
		if ("kind" in part) {
			return { ...part, ...before() };
		}
		const { start } = part;
		const items = part.items.length <= remaining ? part.items : part.items.slice(0, remaining);
		const scannedCount = items.length < remaining ? part.scannedCount : (items.at(-1)?.scanned ?? items.length);
		const bytes = items.reduce((sum, item) => sum + itemBytes(item), 0);
		if (answerBytes(joined) + start.byteLength + bytes > MAX_PAYLOAD_BYTES_PER_BATCH) {
			return { kind: "too_large", readIndex, limit: { limitBytes: MAX_PAYLOAD_BYTES_PER_BATCH }, start, ...before() };
		}
		remaining -= items.length;
		joined.bytes += bytes;
		joined.pieces.push({ start, items, scannedCount });
	}
	return joined;
}

function itemBytes({ sk, row }: GraphQueryItem): number {
	return estimateProjectedRowBytes(row) + (sk?.byteLength ?? 0);
}

function addMetrics(total: SqlMetrics, counts: SqlMetrics): void {
	total.rowsRead += counts.rowsRead;
	total.rowsWritten += counts.rowsWritten;
}
