/**
 * The operation `apiGraphGetStep`: the sub-request of one owner, the reads of one partition, and the
 * join of the parts. Each answer stays inside `MAX_PAYLOAD_BYTES_PER_BATCH`. A read that does not fit is
 * `unprocessed`, and it does not stop a smaller read after it.
 */
import type { KeyBytes, RoutingHash } from "../protocol/sharding/keys.js";
import type {
	GraphQueryItem,
	GraphQueryPiece,
	GraphStepOp,
	GraphReadAnswer,
	GraphStepRead,
	GraphStepRequest,
	GraphStepResponse,
} from "../protocol/fokosdb/graph.js";
import type { SkInterval, SqlMetrics } from "../protocol/fokosdb/items.js";
import type { ProjectedWireRow } from "../protocol/fokosdb/expressions.js";
import type { FokosPart, FokosSpan } from "../sharding/runtime-types.js";
import { KeyCodec } from "../sharding/key-codec.js";
import { itemSpan, sortKeysOf } from "../sharding/storage-position.js";
import { FokosError } from "../shared/errors.js";
import invariant from "../shared/invariant.js";
import { withOffset } from "../shared/batch-merge.js";
import type { StepQueryExpressions } from "../shared/expression/request-plans.js";
import { estimateProjectedRowBytes } from "../shared/partition/item-wire-bytes.js";
import type { PartitionStore } from "../shared/partition/partition-store.js";
import { clipToChildRange } from "../shared/query/sk-interval.js";
import { sortKeyStorageInterval } from "../shared/query/sort-key-interval.js";
import { MAX_PAYLOAD_BYTES_PER_BATCH } from "../shared/transaction-limits.js";

const NO_SORT_KEY = KeyCodec.encodeOptional(undefined);

/** The LIMIT of a scan that stops only at the end of its interval, or when its consumer stops it. */
const NO_SCAN_LIMIT = Number.MAX_SAFE_INTEGER;

/** One span for each read, in the order of the reads: the item of a get, and the interval of a query. */
export function graphStepSpans(req: GraphStepRequest, routingHashOf: (hashKey: KeyBytes) => RoutingHash): FokosSpan[] {
	return req.reads.map((read) =>
		"interval" in read
			? { kind: "interval", interval: sortKeyStorageInterval(routingHashOf(read.hashKey), read.hashKey, read.interval) }
			: itemSpan(read),
	);
}

/** The step of one owner. The interval of a query is clipped to its span. */
export function splitGraphStep(req: GraphStepRequest, spans: readonly FokosSpan[], footprintIndexes: readonly number[]): GraphStepRequest {
	return {
		...req,
		reads: footprintIndexes.map((footprintIndex, i) => {
			const read = req.reads[footprintIndex];
			const span = spans[i];
			if (!("interval" in read) || span.kind !== "interval") {
				return read;
			}
			const sortKeys = sortKeysOf(read.hashKey, span.interval);
			invariant(sortKeys, "fokos/partition.apiGraphGetStep: a part of a query holds sort keys of its hash key");
			return { ...read, interval: clipToChildRange(read.interval, sortKeys.start, sortKeys.end) };
		}),
	};
}

/** Joins the parts of a step. A query across range partitions is one part of its answer on each of them. */
export function mergeGraphStep(parts: ReadonlyArray<FokosPart<GraphStepRequest, GraphStepResponse>>): GraphStepResponse {
	if (parts.length === 1) {
		return parts[0].result;
	}
	const answers: GraphReadAnswer[] = [];
	const partitions: GraphStepResponse["partitions"] = [];
	for (const { result } of parts) {
		const offset = partitions.length;
		for (const answer of result.reads) {
			answers.push(answer.kind === "get" ? withOffset(answer, offset) : answer);
		}
		partitions.push(...result.partitions);
	}
	return {
		reads: joinAnswers(
			answers,
			parts.map((part) => part.request),
		),
		partitions,
	};
}

/** Runs the reads of a step on the rows of this partition. An error carries the `readIndex` of its read in its attributes. */
export function runGraphStep(
	req: GraphStepRequest,
	store: PartitionStore,
	routingHashOf: (hashKey: KeyBytes) => RoutingHash,
): SqlMetrics & { reads: GraphReadAnswer[] } {
	const metrics: SqlMetrics = { rowsRead: 0, rowsWritten: 0 };
	const answers: GraphReadAnswer[] = [];
	// The plan of a query is kept for this object, so all the queries of one operation share it.
	const queries: Array<StepQueryExpressions | undefined> = [];
	let remaining = MAX_PAYLOAD_BYTES_PER_BATCH;
	for (const read of req.reads) {
		const { readIndex } = read;
		try {
			const op = req.ops[read.op];
			const answer =
				"interval" in read
					? runQuery(
							store,
							routingHashOf(read.hashKey),
							read,
							op.query,
							(queries[read.op] ??= { filter: op.query?.filter, columns: op.columns }),
							remaining,
							metrics,
						)
					: runGet(store, routingHashOf(read.hashKey), read, op, remaining, metrics);
			if (answer.bytes > remaining) {
				answers.push(tooLarge(answer));
			} else {
				remaining -= answer.bytes;
				answers.push(answer);
			}
		} catch (e) {
			const err = FokosError.wrap(e);
			err.attributes.readIndex = readIndex;
			throw err;
		}
	}
	return { reads: joinAnswers(answers, [req]), ...metrics };
}

/** The item of a get, and the elements of its arrays. It stops when its bytes are above `maxBytes`. */
function runGet(
	store: PartitionStore,
	routingHash: RoutingHash,
	read: Extract<GraphStepRead, { sortKey: KeyBytes }>,
	op: GraphStepOp,
	maxBytes: number,
	metrics: SqlMetrics,
): GraphReadAnswer {
	const { readIndex, hashKey, sortKey } = read;
	const { row, ...counts } = store.getItemColumns(op.columns, routingHash, hashKey, sortKey);
	addMetrics(metrics, counts);
	let bytes = estimateProjectedRowBytes(row?.projected ?? []);
	if (row === undefined || op.arrays === undefined) {
		return { kind: "get", readIndex, bytes, partitionIndex: 0, ...(row === undefined ? {} : { row: row.projected }) };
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
	return { kind: "get", readIndex, bytes, partitionIndex: 0, row: row.projected, arrays };
}

/** The items of one interval, up to the limit of the query. It stops when its bytes are above `maxBytes`. */
function runQuery(
	store: PartitionStore,
	routingHash: RoutingHash,
	read: Extract<GraphStepRead, { interval: SkInterval }>,
	query: GraphStepOp["query"],
	plan: StepQueryExpressions,
	maxBytes: number,
	metrics: SqlMetrics,
): GraphReadAnswer {
	invariant(query, "fokos/partition.apiGraphGetStep: the operation of an interval read is a query");
	const { lower, upper } = read.interval;
	const start = lower?.value ?? NO_SORT_KEY;
	const limit = query.limit ?? NO_SCAN_LIMIT;
	const piece: GraphQueryPiece = { start, items: [], scannedCount: 0 };
	let bytes = 0;
	const counts = store.scanQueryColumns(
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
			plan,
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
	return { kind: "query", readIndex: read.readIndex, bytes, pieces: [piece] };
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
 * read from `scannedCount`. A part that is `unprocessed` after the cut has no effect. A query never gives
 * a part of its items, so before the cut it makes the whole query `unprocessed`. That answer starts at the
 * first part: another router can have a part between these parts, and must not cut the query after it.
 */
function joinQuery(parts: readonly GraphReadAnswer[], query: GraphStepOp["query"]): GraphReadAnswer {
	invariant(query, "fokos/partition.apiGraphGetStep: only a query has more than one answer");
	const order = query.direction === "asc" ? 1 : -1;
	const sorted = parts
		.flatMap((answer): Array<GraphQueryPiece | (GraphReadAnswer & { kind: "unprocessed"; start: KeyBytes })> => {
			if (answer.kind === "query") {
				return answer.pieces;
			}
			invariant(answer.kind === "unprocessed" && answer.start, "fokos/partition.apiGraphGetStep: a part of a query has a start");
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
		kind: "unprocessed",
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
