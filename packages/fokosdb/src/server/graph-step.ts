/**
 * The operation `apiGraphGetStep`: the sub-request of one owner, the reads of one partition, and the
 * join of the parts. Each answer stays inside `MAX_PAYLOAD_BYTES_PER_BATCH`. A read that does not fit is
 * `unprocessed`, and it does not stop a smaller read after it. With `collect`, a read that fails also does
 * not stop the other reads.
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
	const local: GraphLocalAnswer[] = [];
	const partitions: GraphStepResponse["partitions"] = [];
	for (const { result } of parts) {
		const offset = partitions.length;
		const localOffset = local.length;
		for (const answer of result.reads) {
			answers.push(answer.kind === "get" ? withOffset(answer, offset) : answer);
		}
		for (const answer of result.local) {
			const moved = answer.kind === "get" ? withOffset(answer, offset) : answer;
			const { parent } = moved;
			local.push(parent !== undefined && "local" in parent ? { ...moved, parent: { local: parent.local + localOffset } } : moved);
		}
		partitions.push(...result.partitions);
	}
	const reads = joinAnswers(
		answers,
		parts.map((part) => part.request),
	);
	return { reads, local: fitting(local, reads), partitions };
}

/** An estimate of the bytes of one answer with the fields that its `bytes` does not count. */
function answerBytes(answer: GraphReadData): number {
	const starts = answer.kind === "query" ? answer.pieces.reduce((sum, { start }) => sum + start.byteLength, 0) : 0;
	return answer.bytes + starts + 160;
}

/**
 * The bytes that the answers of the graph can use after `reads`. They count also the fields of each answer:
 * a graph can have very many small answers, and without it they can make the response too large for an RPC.
 */
function localBudget(reads: readonly GraphReadAnswer[]): number {
	return MAX_PAYLOAD_BYTES_PER_BATCH - reads.reduce((sum, answer) => sum + answerBytes(answer), 0);
}

const localBytes = (node: string, answer: GraphReadData) => answerBytes(answer) + node.length;

/**
 * The first answers of `local` that fit after `reads`. An answer can need the answers before it, so the
 * first one that does not fit drops all the answers after it.
 */
function fitting(local: GraphLocalAnswer[], reads: readonly GraphReadAnswer[]): GraphLocalAnswer[] {
	let remaining = localBudget(reads);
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
	const answers: GraphReadAnswer[] = [];
	let remaining = MAX_PAYLOAD_BYTES_PER_BATCH;
	for (const read of req.reads) {
		const { readIndex } = read;
		try {
			const answer = { readIndex, ...runRead(req.ops[read.op], read, remaining, host, metrics) };
			if (answer.bytes > remaining) {
				answers.push(tooLarge(answer));
			} else {
				remaining -= answer.bytes;
				answers.push(answer);
			}
		} catch (e) {
			if (req.collect === true) {
				const start = "interval" in read ? { start: startOf(read) } : {};
				answers.push({ kind: "failed", readIndex, bytes: 0, ...classifyBatchFailure(e, { write: false, local: true }), ...start });
				continue;
			}
			// The caller knows the operation of the read.
			const err = FokosError.wrap(e);
			err.attributes.readIndex = readIndex;
			throw err;
		}
	}
	const reads = joinAnswers(answers, [req]);
	const local = req.graph === undefined ? [] : continueGraph(req, req.graph, reads, host, metrics);
	return { reads, local, ...metrics };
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
	host: GraphStepHost,
	metrics: SqlMetrics,
): GraphLocalAnswer[] {
	const { routingHashOf, call } = host;
	let remaining = localBudget(answers);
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
				const answer = runRead(node.read.step, keys, remaining, host, metrics);
				remaining -= localBytes(node.name, answer);
				if (remaining < 0) {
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
		outcome: answer.kind === "failed" ? answer.outcome : "ok",
		rows: rowsOf(answer),
		...(answer.kind === "get" ? { arrays: answer.arrays } : {}),
		at,
	};
}

/** Runs one read of `op`. It stops when its bytes are above `maxBytes`. */
function runRead(op: GraphStepOp, keys: GraphReadKeys, maxBytes: number, host: GraphStepHost, metrics: SqlMetrics): GraphReadData {
	const routingHash = host.routingHashOf(keys.hashKey);
	return "interval" in keys
		? runQuery(host.store, routingHash, keys, op, maxBytes, metrics)
		: runGet(host.store, routingHash, keys, op, maxBytes, metrics);
}

/** The item of a get, and the elements of its arrays. It stops when its bytes are above `maxBytes`. */
function runGet(
	store: PartitionStore,
	routingHash: RoutingHash,
	{ hashKey, sortKey }: Extract<GraphReadKeys, { sortKey: KeyBytes }>,
	op: GraphStepOp,
	maxBytes: number,
	metrics: SqlMetrics,
): GraphReadData {
	const { row, ...counts } = store.getItemColumns(op.columns, routingHash, hashKey, sortKey);
	addMetrics(metrics, counts);
	let bytes = estimateProjectedRowBytes(row?.projected ?? []);
	if (row === undefined || op.arrays === undefined) {
		return { kind: "get", bytes, partitionIndex: 0, ...(row === undefined ? {} : { row: row.projected }) };
	}
	const arrays = op.arrays.map((array) => {
		const rows: ProjectedWireRow[] = [];
		if (bytes <= maxBytes) {
			const counts = store.scanItemArray(array, routingHash, hashKey, sortKey, (element) => {
				bytes += estimateProjectedRowBytes(element);
				rows.push(element);
				return bytes <= maxBytes;
			});
			addMetrics(metrics, counts);
		}
		return rows;
	});
	return { kind: "get", bytes, partitionIndex: 0, row: row.projected, arrays };
}

/** The lower bound of a query. It gives the place of its answer among the parts of the query. */
const startOf = ({ interval: { lower } }: Extract<GraphReadKeys, { interval: unknown }>): KeyBytes => lower?.value ?? NO_KEY;

/** The items of one interval, up to the limit of the query. It stops when its bytes are above `maxBytes`. */
function runQuery(
	store: PartitionStore,
	routingHash: RoutingHash,
	read: Extract<GraphReadKeys, { interval: unknown }>,
	op: GraphStepOp,
	maxBytes: number,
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
		(_hk, sk, _itemBytes, matched, decodePayload) => {
			piece.scannedCount++;
			if (matched) {
				const row = decodePayload() as ProjectedWireRow;
				const item: GraphQueryItem = query.withSortKey === true ? { sk, row } : { row };
				if (query.filter !== undefined && query.limit !== undefined) {
					item.scanned = piece.scannedCount;
				}
				bytes += itemBytes(item);
				piece.items.push(item);
			}
			return bytes <= maxBytes && piece.items.length < limit;
		},
	);
	addMetrics(metrics, counts);
	return { kind: "query", bytes, pieces: [piece] };
}

/**
 * One answer for each `readIndex`, in its order, inside the byte limit. A query can have more than one
 * answer: one for each part of its interval. `requests` are the requests of the answers.
 */
function joinAnswers(answers: readonly GraphReadAnswer[], requests: readonly GraphStepRequest[]): GraphReadAnswer[] {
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
	return [...byRead]
		.sort(([a], [b]) => a - b)
		.map(([readIndex, parts]) => {
			const answer = parts.length === 1 ? parts[0] : joinQuery(parts, ops.get(readIndex)?.query);
			if (answer.bytes > remaining) {
				return tooLarge(answer);
			}
			remaining -= answer.bytes;
			return answer;
		});
}

/**
 * Joins the answers of one query, in the order of the query, and cuts the items at its limit. Each part
 * read up to the full limit, so the cut also removes the items that one scan of the interval does not
 * read from `scannedCount`. A part that failed after the cut has no effect. A query never gives a part of
 * its items, so before the cut it makes the whole query fail. That answer starts at the first part: another
 * router can have a part between these parts, and must not cut the query after it.
 */
function joinQuery(parts: readonly GraphReadAnswer[], query: GraphStepOp["query"]): GraphReadAnswer {
	invariant(query, "fokos/partition.apiGraphGetStep: only a query has more than one answer");
	const order = query.direction === "asc" ? 1 : -1;
	const sorted = parts
		.flatMap((answer): Array<GraphQueryPiece | (GraphReadAnswer & { kind: "failed"; start: KeyBytes })> => {
			if (answer.kind === "query") {
				return answer.pieces;
			}
			invariant(answer.kind === "failed" && answer.start, "fokos/partition.apiGraphGetStep: a part of a query has a start");
			return [{ ...answer, start: answer.start }];
		})
		.sort((x, y) => order * KeyCodec.compare(x.start, y.start));
	let remaining = query.limit ?? Infinity;
	let bytes = 0;
	const pieces: GraphQueryPiece[] = [];
	for (const part of sorted) {
		if (remaining === 0) {
			break;
		}
		if ("kind" in part) {
			return { ...part, start: sorted[0].start };
		}
		const items = part.items.length <= remaining ? part.items : part.items.slice(0, remaining);
		const scannedCount = items.length < remaining ? part.scannedCount : (items.at(-1)?.scanned ?? items.length);
		remaining -= items.length;
		bytes += items.reduce((sum, item) => sum + itemBytes(item), 0);
		pieces.push({ start: part.start, items, scannedCount });
	}
	return { kind: "query", readIndex: parts[0].readIndex, bytes, pieces };
}

function itemBytes({ sk, row }: GraphQueryItem): number {
	return estimateProjectedRowBytes(row) + (sk?.byteLength ?? 0);
}

/** The answer in place of `answer`, which does not fit. */
function tooLarge(answer: GraphReadAnswer): GraphReadAnswer {
	const { readIndex } = answer;
	return {
		kind: "failed",
		outcome: "unprocessed",
		readIndex,
		bytes: 0,
		code: "response_too_large",
		...(answer.kind === "query" ? { start: answer.pieces[0].start } : {}),
	};
}

function addMetrics(total: SqlMetrics, counts: SqlMetrics): void {
	total.rowsRead += counts.rowsRead;
	total.rowsWritten += counts.rowsWritten;
}
