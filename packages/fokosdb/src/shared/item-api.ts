/**
 * The conversion steps of the item operations that the client and the local API of a custom operation
 * share: the checks and the encoding of the options, and the decoding of the answers. Each operation
 * has a request function and an answer function, and the caller makes the partition call between them:
 *
 * ```ts
 * const request = putItemRequest(opts, limits);    // checks the options, encodes keys and data
 * const res = await call("apiPutItem", request);   // client: an RPC. Local API: the local handler.
 * ```
 *
 * The client adds the routing, the retries, and the meta. The local API calls the local handler of the
 * partition that runs the custom operation, with no RPC.
 */
import {
	type AnsweredPartitionMeta,
	type DecodedItemData,
	type DeleteItemOptions,
	type DeleteItemsByQueryOptions,
	type EncodedItemData,
	type GetItemOptions,
	type ItemKey,
	type ProjectedReadItem,
	type PutItemOptions,
	type QueryItemsOptions,
	type QueryItemsResult,
	type ReadItem,
	type SortKeyCondition,
	type UpdateItemOptions,
} from "./types.js";
import type { JsonComposite, JsonValue } from "../protocol/fokosdb/json.js";
import type { FokosMeta, WirePartitionMeta } from "../protocol/fokosdb/meta.js";
import type {
	BatchFailure,
	BatchGetItemsRpcRequest,
	BatchGetItemsRpcResponse,
	BatchUnprocessedCode,
	BatchWriteItemsRpcResponse,
	BatchWriteRpcItem,
	DataKind,
	DeleteItemRpcRequest,
	GetItemRpcItem,
	GetItemRpcRequest,
	GetItemRpcResponse,
	HashKey,
	PutItemRpcRequest,
	QueryItemsRpcRequest,
	QueryItemsRpcResponse,
	QuerySelect,
	QueryWireItem,
	ScanCursor,
	SkInterval,
	SortKey,
	UpdateItemRpcRequest,
	WriteImageItem,
} from "../protocol/fokosdb/items.js";
import type {
	BatchGetItemKey,
	BatchGetItemResult,
	BatchGetItemsResult,
	BatchWriteItemResult,
	BatchWriteItemsOptions,
	BatchWriteItemsResult,
} from "./batch-api-types.js";
import { classifyBatchFailure, type BatchFailureOutcome } from "./batch-failure.js";
import { fitBatchResponse } from "./batch-response.js";
import type { RejectionReason } from "./transaction-api-types.js";
import type { RejectionReasonEncoded } from "../protocol/fokosdb/transactions.js";
import {
	applyBatchImageCap,
	encodeHashKey,
	encodeSortBound,
	encodeSortKey,
	hasTwoTtlSources,
	MAX_PAYLOAD_BYTES_PER_BATCH,
	ttlSourcesError,
	validateBatchGetItems,
	validateBatchWriteItems,
	validateBatchWritePayload,
	validateItemDataSize,
	validateItemKeys,
	validateReturnValues,
	validateReturnValuesOnConditionCheckFailure,
	validateTtlAt,
	validateUpdateReturnValues,
	wireBytes,
} from "./transaction-limits.js";
import type { FokosDBLimits } from "../protocol/fokosdb/policy.js";
import { CORE_INTERNAL_CODES, FokosError, FokosInternalError, FokosValidationError, INTERNAL_CODES, VALIDATION_CODES } from "./errors.js";
import { CONDITION_CHECK_CODES, FokosConditionCheckError, withExpressionErrors } from "./errors-operations.js";
import invariant from "./invariant.js";
import { SHARDING_UNAVAILABLE_CODES } from "../sharding/errors.js";
import { KeyCodec } from "../sharding/key-codec.js";
import type { KeyBytes } from "../protocol/sharding/keys.js";
import { routedError } from "../sharding/envelope.js";
import type { FokosPublicRouting } from "../sharding/runtime-types.js";
import { answerMeta, PartitionMetaJoin, routeNodeMeta } from "./partition-meta.js";
import { CURSOR_VERSION, computeCursorFingerprint, decodeCursor, encodeCursor, type CursorKind } from "./query/cursor.js";
import {
	DEFAULT_EVALUATED_ITEMS_PER_PAGE,
	DEFAULT_RESPONSE_BYTES_PER_PAGE,
	MAX_EVALUATED_BYTES_PER_PAGE,
	MAX_EVALUATED_ITEMS_PER_PAGE,
	MAX_PARTITION_VISITS_PER_PAGE,
	MAX_RESPONSE_BYTES_PER_PAGE,
	QueryPageBudget,
} from "./query/page-budget.js";
import { normalizeSkInterval } from "./query/sort-key-interval.js";
import { gsiSkInterval } from "./gsi/query.js";
import { decodeGsiSortKey } from "./gsi/sort-key.js";
import { validateConditionExpression, validateProjectionExpression, validateUpdateExpression } from "./expression/semantic.js";
import type { ConditionExpression, ProjectedWireRow, ProjectionExpression } from "../protocol/fokosdb/expressions.js";
import { projectedItemFromWireRow } from "./expression/projection.js";

/**
 * One answer of a batch call: the answer of a partition, or the failure of the call. `footprintIndexes`
 * holds the positions of the items of the call in the request.
 */
export type BatchAnswerPart<R> = { footprintIndexes: readonly number[] } & (
	| { status: "fulfilled"; value: { value: R; routing: FokosPublicRouting } }
	| { status: "rejected"; reason: unknown }
);

// The single JS↔wire encode boundary for item data: a Uint8Array is opaque bytes,
// a string is opaque text, and an object/array is JSON — stringified exactly once here
// so the DO only ever receives `string | Uint8Array` plus a kind discriminant.
export function encodeItemData(data: string | Uint8Array | JsonComposite): EncodedItemData {
	if (data instanceof Uint8Array) {
		return { kind: "bytes", data };
	}
	if (typeof data === "string") {
		return { kind: "text", data };
	}
	// `JsonComposite` is arrays and objects only.
	// Accepting a primitive silently would make the declared type a lie, and taking it back later would be
	// breaking — whereas relaxing this check later is not.
	if (data === null || typeof data !== "object") {
		throw new FokosValidationError(VALIDATION_CODES.item_data_wrong_type, {
			message: "data must be an object, array, string or Uint8Array",
			attributes: { type: data === null ? "null" : typeof data },
		});
	}
	let text: string;
	try {
		text = JSON.stringify(data);
	} catch (err) {
		// A circular reference or a BigInt. Only JSON.stringify knows which, so the cause keeps its error.
		throw new FokosValidationError(VALIDATION_CODES.item_data_not_json_serializable, {
			message: "data is not JSON-serializable",
			cause: err,
		});
	}
	// The guard above rules out every value that JSON.stringify drops, with one exception: a `toJSON`
	// that itself returns undefined (or a function, or a symbol) makes the WHOLE document undefined.
	if (text === undefined) {
		throw new FokosValidationError(VALIDATION_CODES.item_data_not_json_serializable, {
			message: "data is not JSON-serializable (its toJSON() returned undefined)",
		});
	}
	return { kind: "json", data: text };
}

// The matching decode boundary: json rows arrive from the DO as JSON text, parsed once back to a
// JsonValue; bytes/text pass through untouched. A parse failure means the stored JSONB → json() text
// is malformed (a store/encoding bug, not user input), so surface it loudly rather than returning junk.
export function decodeItemData(kind: DataKind, data: string | Uint8Array | JsonValue): DecodedItemData {
	// The store writes `data_kind` beside the value, so the pair is always the one that was written.
	if (kind !== "json") {
		return { kind, data } as DecodedItemData;
	}
	try {
		return { kind, data: JSON.parse(data as string) as JsonValue };
	} catch (err) {
		console.error({
			message: "fokos: failed to parse json item data returned by the store",
			error: String(err),
			errorProps: err,
		});
		throw new FokosInternalError(INTERNAL_CODES.item_data_parse_failed, {
			message: "failed to parse json item data returned by the store",
			cause: err,
		});
	}
}

export function decodeRejectionReason(reason: RejectionReasonEncoded): RejectionReason {
	if (reason.code === "condition_failed" && reason.item) {
		return {
			...reason,
			item: {
				...reason.item,
				...decodeItemData(reason.item.kind, reason.item.data),
			},
		};
	}
	return reason as RejectionReason;
}

/**
 * Runs `fn`, which reads the answer of a partition. An error from it gets the meta of the answers, as
 * an error that a partition raised does.
 */
export function withAnswerMeta<T>(meta: FokosMeta, fn: () => T): T {
	try {
		return fn();
	} catch (e) {
		throw Object.assign(FokosError.wrap(e), { meta });
	}
}

/**
 * The `item` field of a write result: the old item or the new item, with the caller's own keys, because
 * the DO returns no keys. json data arrives as JSON text, and the client parses it once here.
 */
export function writeImageItem(keys: ItemKey, image: WriteImageItem | undefined): { item?: ReadItem } {
	if (image === undefined) {
		return {};
	}
	const { ttlAt, version } = image;
	return {
		item: {
			hashKey: keys.hashKey,
			sortKey: keys.sortKey,
			...decodeItemData(image.kind, image.data),
			...(ttlAt === undefined ? {} : { ttlAt }),
			version,
		},
	};
}

/** The error `putItem`, `deleteItem`, and `updateItem` raise when the partition rejects the condition. */
export function conditionCheckError(
	keys: { hashKey: HashKey; sortKey?: SortKey },
	res: { reason: RejectionReasonEncoded },
	meta: FokosMeta<AnsweredPartitionMeta>,
): FokosConditionCheckError {
	const reason = withAnswerMeta(meta, () => decodeRejectionReason(res.reason));
	invariant(reason.code === "condition_failed", "an item RPC rejects only a failed condition");
	return new FokosConditionCheckError(CONDITION_CHECK_CODES.condition_failed, {
		message: "condition failed",
		attributes: { hashKey: keys.hashKey, sortKey: keys.sortKey },
		reason,
		meta,
	});
}

/** The fields of the result of an item that one failure stopped. */
type BatchFailureFields = { code: BatchUnprocessedCode; error_id?: string; partitionIndex?: number };

/**
 * Joins the answers of the calls of a batch, in call order, into one `meta`. `groups[i]` holds the
 * items of call `i`. A call can go to any partition of the table, and that partition forwards the
 * items that it does not own. Each answer adds its entries to the joined list, and `answer` gets the
 * function that moves a `partitionIndex` of that answer to the joined list. `failure` gets each item
 * that a failure stopped: a failure in an answer, or a call that failed, which stops each item of that
 * call. A failed call adds the entry of the partition that raised its error, when the error carries
 * routing.
 */
export function joinBatchAnswers<R extends { failed: BatchFailure[]; partitions: WirePartitionMeta[] }>(
	parts: ReadonlyArray<BatchAnswerPart<R>>,
	write: boolean,
	on: {
		answer(value: R, at: (partitionIndex: number) => number): void;
		/** `entry` is the failure of an answer. It is absent for a call that failed. */
		failure(opIndex: number, failure: { outcome: BatchFailureOutcome; fields: BatchFailureFields }, entry?: BatchFailure): void;
	},
): FokosMeta {
	const join = new PartitionMetaJoin();
	let forwardCount = 0;
	parts.forEach((r) => {
		if (r.status === "fulfilled") {
			const { value, routing } = r.value;
			const answer = answerMeta(value.partitions, routing);
			forwardCount += answer.forwardCount;
			const indexes = answer.partitions.map((entry) => join.add(entry));
			const at = (partitionIndex: number) => indexes[partitionIndex];
			on.answer(value, at);
			for (const entry of value.failed) {
				const { outcome, code, error_id, partitionIndex, opIndexes } = entry;
				const fields: BatchFailureFields = {
					code: publicBatchCode(code),
					...(error_id === undefined ? {} : { error_id }),
					...(partitionIndex === undefined ? {} : { partitionIndex: at(partitionIndex) }),
				};
				for (const opIndex of opIndexes) {
					on.failure(opIndex, { outcome, fields }, entry);
				}
			}
			return;
		}
		const { outcome, code, error_id } = classifyBatchFailure(r.reason, { write, local: false });
		const routed = routedError(r.reason);
		let partitionIndex: number | undefined;
		if (routed) {
			forwardCount += routed.routing.forwardCount;
			const raiser = routed.routing.servedBy[0];
			partitionIndex = raiser ? join.add(routeNodeMeta(raiser)) : undefined;
		}
		const fields: BatchFailureFields = {
			code: publicBatchCode(code),
			error_id,
			...(partitionIndex === undefined ? {} : { partitionIndex }),
		};
		for (const opIndex of r.footprintIndexes) {
			on.failure(opIndex, { outcome, fields });
		}
	});
	return { forwardCount, partitions: join.partitions };
}

/** The public code of a batch result, mapped as `mapInternalErrorToPublic` maps the code of an error. */
function publicBatchCode(code: BatchUnprocessedCode): BatchUnprocessedCode {
	return code === SHARDING_UNAVAILABLE_CODES.repartition_not_cut_over.code ? SHARDING_UNAVAILABLE_CODES.partition_migrating.code : code;
}

/** The `error_id` of a defect in a batch answer, which is logged here. The method still answers each item. */
export function defectErrorId(message: string, attributes: Record<string, unknown> = {}): string {
	const err = new FokosInternalError(CORE_INTERNAL_CODES.invariant_failed, { message, attributes });
	console.error({ message: `fokos/batch: ${message}`, error_id: err.error_id, ...attributes });
	return err.error_id;
}

/**
 * The public result of one found item of a batch read. An error while it decodes the item makes the
 * item `unprocessed`, because the method never throws after I/O starts.
 */
export function decodeFoundItem(
	item: GetItemRpcItem,
	names: readonly string[] | undefined,
	keys: { hashKey: HashKey; sortKey?: SortKey },
	partitionIndex: number,
): BatchGetItemResult {
	try {
		if ("projected" in item) {
			invariant(names, "fokos/batchGetItems: projected result without a projection");
			return { outcome: "ok", partitionIndex, item: { kind: "projected", data: projectedItemFromWireRow(names, item.projected) } };
		}
		return { outcome: "ok", partitionIndex, item: { ...keys, ...item, ...decodeItemData(item.kind, item.data) } };
	} catch (e) {
		const err = FokosError.wrap(e);
		return { outcome: "unprocessed", code: err.code, error_id: err.error_id, partitionIndex };
	}
}

/** The GSI keys and the base keys of a GSI entry, from its physical sort key. */
function gsiKeys(physicalSk: KeyBytes): { sortKey?: SortKey; baseHashKey: HashKey; baseSortKey?: SortKey } {
	const { gsiSK, baseHK, baseSK } = decodeGsiSortKey(KeyCodec.decode(physicalSk) as Uint8Array);
	return {
		...(gsiSK.length === 0 ? {} : { sortKey: KeyCodec.decode(gsiSK) }),
		baseHashKey: KeyCodec.decode(baseHK),
		...(baseSK.length === 0 ? {} : { baseSortKey: KeyCodec.decode(baseSK) }),
	};
}

/**
 * The checks of the page options that `queryItems` and `scanItems` share, the plan that the partition
 * compiles, and the budget of the page.
 */
export function parseOptionsAndPrepareBudget(
	opts: Pick<QueryItemsOptions, "limit" | "maxResponseBytes" | "select" | "filter" | "projection">,
) {
	if (opts.limit !== undefined && (!Number.isSafeInteger(opts.limit) || opts.limit <= 0)) {
		throw new FokosValidationError(VALIDATION_CODES.query_limit_invalid, {
			message: "limit must be a positive integer when provided",
			attributes: { limit: opts.limit },
		});
	}
	if (opts.maxResponseBytes !== undefined && (!Number.isSafeInteger(opts.maxResponseBytes) || opts.maxResponseBytes <= 0)) {
		throw new FokosValidationError(VALIDATION_CODES.query_max_response_bytes_invalid, {
			message: "maxResponseBytes must be a positive integer when provided",
			attributes: { maxResponseBytes: opts.maxResponseBytes },
		});
	}
	const select: QuerySelect = opts.select ?? "projection";
	if (select !== "projection" && select !== "count") {
		throw new FokosValidationError(VALIDATION_CODES.query_select_invalid, {
			message: 'select must be "projection" or "count" when provided',
			attributes: { select: opts.select },
		});
	}
	// Count mode returns no item, so a projection has no meaning there.
	if (select === "count" && opts.projection !== undefined) {
		throw new FokosValidationError(VALIDATION_CODES.query_projection_with_count, {
			message: 'a projection is not valid with select "count"',
		});
	}
	// The partition gets the expression trees and compiles them. The client validates them, which
	// gives the names of the projection.
	const { filter, projection } = opts;
	const expressions = filter === undefined && projection === undefined ? null : { filter, projection };
	const projectionNames = withExpressionErrors(() => {
		if (filter !== undefined) {
			validateConditionExpression(filter, "filter");
		}
		return projection === undefined ? null : validateProjectionExpression(projection).names;
	});

	const budget = new QueryPageBudget({
		remainingEvaluatedItems: Math.min(opts.limit ?? DEFAULT_EVALUATED_ITEMS_PER_PAGE, MAX_EVALUATED_ITEMS_PER_PAGE),
		remainingEvaluatedBytes: MAX_EVALUATED_BYTES_PER_PAGE,
		remainingResponseBytes: Math.min(opts.maxResponseBytes ?? DEFAULT_RESPONSE_BYTES_PER_PAGE, MAX_RESPONSE_BYTES_PER_PAGE),
		remainingPartitionVisits: MAX_PARTITION_VISITS_PER_PAGE,
		allowOversizedFirstItem: true,
	});
	return { select, expressions, projectionNames, budget };
}

/** Appends the items of one partition answer to the public page: projected items, or decoded items. */
export function appendPageItems(
	items: Array<QueryItemsResult["items"][number] | ProjectedReadItem>,
	rpcItems: ReadonlyArray<QueryWireItem | ProjectedWireRow>,
	projectionNames: readonly string[] | null,
	gsi: boolean,
): void {
	if (projectionNames) {
		for (const item of rpcItems) {
			items.push({ kind: "projected", data: projectedItemFromWireRow(projectionNames, item as ProjectedWireRow) });
		}
		return;
	}
	for (const item of rpcItems) {
		const stored = item as QueryWireItem;
		items.push({
			hashKey: KeyCodec.decode(stored.hk),
			...(gsi ? gsiKeys(stored.sk) : { sortKey: stored.sk.byteLength === 0 ? undefined : KeyCodec.decode(stored.sk) }),
			// json data arrives as JSON text and is parsed once here to the public JsonValue.
			...decodeItemData(stored.kind, stored.data),
			...(stored.ttl_epoch_utc_seconds === null ? {} : { ttlAt: stored.ttl_epoch_utc_seconds }),
			version: stored.v,
		});
	}
}

/**
 * Validates a condition, so that a condition that is not valid fails before any I/O. Only the partition
 * compiles the expression tree and checks the limits of the compiled SQL.
 */
export function validateCondition(condition: ConditionExpression | undefined): void {
	if (condition !== undefined) {
		withExpressionErrors(() => validateConditionExpression(condition));
	}
}

/** The names of the output of a projection, after its checks. Undefined without a projection. */
function projectionNamesOf(projection: readonly ProjectionExpression[] | undefined): readonly string[] | undefined {
	return projection === undefined ? undefined : withExpressionErrors(() => validateProjectionExpression(projection)).names;
}

/** The request of `putItem`, after the checks of its options. */
export function putItemRequest(opts: PutItemOptions, limits: FokosDBLimits): PutItemRpcRequest {
	validateTtlAt(opts.ttlAt, "putItem");
	validateItemKeys(opts.hashKey, opts.sortKey);
	validateReturnValuesOnConditionCheckFailure(opts.returnValuesOnConditionCheckFailure);
	validateReturnValues(opts.returnValues);
	const hashKey = encodeHashKey(opts.hashKey, limits);
	const sortKey = encodeSortKey(opts.sortKey, limits);
	// The data is encoded once at this boundary: the partition gets `string | Uint8Array` and a kind.
	const encoded = encodeItemData(opts.data);
	validateCondition(opts.condition);
	// Measured on the ENCODED form, so a json payload is capped by the text actually stored and
	// the same item is accepted or rejected identically here and in transactWriteItems.
	validateItemDataSize(encoded.data, "putItem");
	return {
		hashKey,
		sortKey,
		data: encoded.data,
		kind: encoded.kind,
		ttlAt: opts.ttlAt,
		condition: opts.condition,
		returnValuesOnConditionCheckFailure: opts.returnValuesOnConditionCheckFailure,
		returnValues: opts.returnValues,
	};
}

/** The request of `deleteItem`, after the checks of its options. */
export function deleteItemRequest(opts: DeleteItemOptions, limits: FokosDBLimits): DeleteItemRpcRequest {
	validateItemKeys(opts.hashKey, opts.sortKey);
	validateReturnValuesOnConditionCheckFailure(opts.returnValuesOnConditionCheckFailure);
	validateReturnValues(opts.returnValues);
	const hashKey = encodeHashKey(opts.hashKey, limits);
	const sortKey = encodeSortKey(opts.sortKey, limits);
	validateCondition(opts.condition);
	return {
		hashKey,
		sortKey,
		condition: opts.condition,
		returnValuesOnConditionCheckFailure: opts.returnValuesOnConditionCheckFailure,
		returnValues: opts.returnValues,
	};
}

/** The request of `updateItem`, after the checks of its options. */
export function updateItemRequest(opts: UpdateItemOptions, limits: FokosDBLimits): UpdateItemRpcRequest {
	validateItemKeys(opts.hashKey, opts.sortKey);
	const hashKey = encodeHashKey(opts.hashKey, limits);
	const sortKey = encodeSortKey(opts.sortKey, limits);
	validateTtlAt(opts.ttlAt, "updateItem");
	validateCondition(opts.condition);
	withExpressionErrors(() => validateUpdateExpression(opts.update));
	if (hasTwoTtlSources(opts)) {
		throw ttlSourcesError("updateItem", { hashKey: opts.hashKey, sortKey: opts.sortKey });
	}
	validateReturnValuesOnConditionCheckFailure(opts.returnValuesOnConditionCheckFailure);
	validateUpdateReturnValues(opts.returnValues);
	return {
		hashKey,
		sortKey,
		update: opts.update,
		ttlAt: opts.ttlAt,
		condition: opts.condition,
		returnValuesOnConditionCheckFailure: opts.returnValuesOnConditionCheckFailure,
		returnValues: opts.returnValues,
	};
}

/** The request of `getItem`, after the checks of its options, and the output names of its projection. */
export function getItemRequest(
	opts: GetItemOptions,
	limits: FokosDBLimits,
): { request: GetItemRpcRequest; names: readonly string[] | undefined } {
	validateItemKeys(opts.hashKey, opts.sortKey);
	const hashKey = encodeHashKey(opts.hashKey, limits);
	const sortKey = encodeSortKey(opts.sortKey, limits);
	const { projection } = opts;
	const names = projectionNamesOf(projection);
	return { request: { hashKey, sortKey, ...(projection === undefined ? {} : { projection }) }, names };
}

/**
 * The item of a `getItem` answer, without `meta`. The partition returns no keys, so a complete item
 * takes the keys of the caller. json data arrives as JSON text, and this parses it one time.
 */
export function getItemAnswer(
	keys: { hashKey: HashKey; sortKey?: SortKey },
	res: GetItemRpcResponse,
	names: readonly string[] | undefined,
): { item?: ReadItem | ProjectedReadItem } {
	if (!res.found) {
		return {};
	}
	if ("projected" in res.item) {
		invariant(names, "fokos/getItem: projected response without a projection");
		return { item: { kind: "projected", data: projectedItemFromWireRow(names, res.item.projected) } };
	}
	return { item: { hashKey: keys.hashKey, sortKey: keys.sortKey, ...res.item, ...decodeItemData(res.item.kind, res.item.data) } };
}

/**
 * The items of a `batchGetItems` request after their checks, the output names of each item, and the
 * response limit.
 */
export type BatchGetItemsPlan = {
	items: BatchGetItemsRpcRequest["items"];
	/**
	 * `names[i]` holds the output names of the projection of item `i`: its own, or the projection of the
	 * request.
	 */
	names: Array<readonly string[] | undefined>;
	maxResponseBytes: number;
};

/** The plan of `batchGetItems`, after the checks of its options. */
export function batchGetItemsRequest(
	opts: { items: readonly BatchGetItemKey[]; projection?: readonly ProjectionExpression[]; maxResponseBytes?: number },
	limits: FokosDBLimits,
): BatchGetItemsPlan {
	const keys = validateBatchGetItems(opts.items, limits);
	const requestNames = projectionNamesOf(opts.projection);
	const names = opts.items.map((item) => (item.projection === undefined ? requestNames : projectionNamesOf(item.projection)));
	if (opts.maxResponseBytes !== undefined && (!Number.isSafeInteger(opts.maxResponseBytes) || opts.maxResponseBytes <= 0)) {
		throw new FokosValidationError(VALIDATION_CODES.batch_max_response_bytes_invalid, {
			message: "maxResponseBytes must be a positive integer when provided",
			attributes: { maxResponseBytes: opts.maxResponseBytes },
		});
	}
	const items: BatchGetItemsRpcRequest["items"] = opts.items.map((item, opIndex) => ({
		opIndex,
		...keys[opIndex],
		...(item.projection === undefined ? {} : { projection: item.projection }),
	}));
	// `fitBatchResponse` clamps the value on each node.
	return { items, names, maxResponseBytes: opts.maxResponseBytes ?? MAX_PAYLOAD_BYTES_PER_BATCH };
}

/** The result of `batchGetItems` from the answers of its calls, in request order. */
export function batchGetItemsResult(
	opts: { items: readonly BatchGetItemKey[] },
	plan: BatchGetItemsPlan,
	parts: ReadonlyArray<BatchAnswerPart<BatchGetItemsRpcResponse>>,
): BatchGetItemsResult {
	const keysOf = (i: number) => ({ hashKey: opts.items[i].hashKey, sortKey: opts.items[i].sortKey });
	const results: Array<BatchGetItemResult | undefined> = Array.from({ length: plan.items.length });
	const found: BatchGetItemsRpcResponse["found"] = [];
	const meta = joinBatchAnswers(parts, false, {
		answer: (value, at) => {
			for (const entry of value.found) {
				found.push({ ...entry, partitionIndex: at(entry.partitionIndex) });
			}
			for (const { opIndex, partitionIndex } of value.notFound) {
				results[opIndex] = { outcome: "ok", partitionIndex: at(partitionIndex) };
			}
		},
		failure: (opIndex, f) => {
			results[opIndex] =
				f.outcome === "rejected"
					? {
							outcome: "rejected",
							...f.fields,
							error_id: f.fields.error_id ?? defectErrorId("a rejected read has no error_id", { opIndex }),
						}
					: { outcome: "unprocessed", ...f.fields };
		},
	});
	// Each answer fits in the limit, but the answers of several calls together can go above it.
	const { kept, dropped } = fitBatchResponse(found, plan.maxResponseBytes);
	for (const { opIndex, item, partitionIndex } of kept) {
		results[opIndex] = decodeFoundItem(item, plan.names[opIndex], keysOf(opIndex), partitionIndex);
	}
	for (const { opIndex, partitionIndex } of dropped) {
		results[opIndex] = { outcome: "unprocessed", code: "response_too_large", partitionIndex };
	}
	const out = results.map(
		(result, opIndex): BatchGetItemResult =>
			result ?? {
				outcome: "unprocessed",
				code: CORE_INTERNAL_CODES.invariant_failed.code,
				error_id: defectErrorId("a batch read answer has no outcome for an item", { opIndex }),
			},
	);
	return { items: out, unprocessedKeys: opts.items.filter((_, i) => out[i].outcome === "unprocessed"), meta };
}

/**
 * The operations of a `batchWriteItems` request, after their checks. The fields of each operation are
 * checked before its data is encoded, so a put with no data fails with `batch_operation_fields_invalid`.
 */
export function batchWriteItemsRequest(opts: BatchWriteItemsOptions, limits: FokosDBLimits): BatchWriteRpcItem[] {
	const { keys, bytes: keyAndConditionBytes } = validateBatchWriteItems(opts.items, limits);
	let payloadBytes = keyAndConditionBytes;
	const items: BatchWriteRpcItem[] = opts.items.map((item, opIndex) => {
		validateCondition(item.condition);
		const condition = {
			...(item.condition === undefined ? {} : { condition: item.condition }),
			...(item.returnValuesOnConditionCheckFailure === undefined
				? {}
				: { returnValuesOnConditionCheckFailure: item.returnValuesOnConditionCheckFailure }),
		};
		if (item.operation === "delete") {
			return { opIndex, ...keys[opIndex], operation: "delete", ...condition };
		}
		const encoded = encodeItemData(item.data);
		validateItemDataSize(encoded.data, "batchWriteItems");
		payloadBytes += wireBytes(encoded.data);
		const ttlAt = item.ttlAt === undefined ? {} : { ttlAt: item.ttlAt };
		return { opIndex, ...keys[opIndex], operation: "put", ...encoded, ...ttlAt, ...condition };
	});
	validateBatchWritePayload(payloadBytes);
	return items;
}

/** The result of `batchWriteItems` from the answers of its calls, in request order. */
export function batchWriteItemsResult(
	opts: BatchWriteItemsOptions,
	parts: ReadonlyArray<BatchAnswerPart<BatchWriteItemsRpcResponse>>,
): BatchWriteItemsResult {
	// Each root caps the images of its own answer, so the answers together can still be above the cap.
	applyBatchImageCap(parts.flatMap((r) => (r.status === "fulfilled" ? r.value.value.failed : [])));
	const results: Array<BatchWriteItemResult | undefined> = Array.from({ length: opts.items.length });
	const conditionFailures: Array<{ opIndex: number; reason: RejectionReasonEncoded; itemOmitted?: "response_too_large" }> = [];
	const meta = joinBatchAnswers(parts, true, {
		answer: (value, at) => {
			for (const { opIndex, version, partitionIndex } of value.appliedPuts) {
				results[opIndex] = { outcome: "ok", operation: "put", version, partitionIndex: at(partitionIndex) };
			}
			for (const { opIndex, deleted, partitionIndex } of value.appliedDeletes) {
				results[opIndex] = { outcome: "ok", operation: "delete", deleted, partitionIndex: at(partitionIndex) };
			}
		},
		failure: (opIndex, f, entry) => {
			const error_id = f.fields.error_id ?? defectErrorId("a failed write has no error_id", { opIndex });
			results[opIndex] = { outcome: f.outcome, ...f.fields, error_id };
			if (entry?.reason) {
				conditionFailures.push({ opIndex, reason: entry.reason, itemOmitted: entry.itemOmitted });
			}
		},
	});
	for (const { opIndex, reason: encoded, itemOmitted } of conditionFailures) {
		const result = results[opIndex];
		const reason = withAnswerMeta(meta, () => decodeRejectionReason(encoded));
		if (result?.outcome === "rejected" && reason.code === "condition_failed") {
			result.reason = reason;
			if (itemOmitted) {
				result.itemOmitted = itemOmitted;
			}
		}
	}
	const out = results.map(
		(result, opIndex): BatchWriteItemResult =>
			result ?? {
				outcome: "unknown",
				code: CORE_INTERNAL_CODES.invariant_failed.code,
				error_id: defectErrorId("a batch write answer has no outcome for an item", { opIndex }),
			},
	);
	const unprocessedItems = opts.items.filter((_, i) => out[i].outcome === "unprocessed" || out[i].outcome === "unknown");
	return { results: out, unprocessedItems, meta };
}

function requireQueries(queries: QueryItemsOptions["queries"]): void {
	if (queries.length === 0) {
		throw new FokosValidationError(VALIDATION_CODES.query_queries_empty, { message: "queries must not be empty" });
	}
}

/** One query of a page, with its keys encoded. `interval` is null when no key can match. */
type PageQuery = { hashKey: KeyBytes; interval: SkInterval | null; direction: "asc" | "desc" };

/**
 * The queries of a page and the position where the page starts. `kind` is the method, and `toInterval`
 * translates the sort-key condition of a query. `cursorAt` makes the cursor of the next page: a position
 * inside the query `queryIdx`, or its start when `inner` is null.
 */
function pageQueries(
	opts: Pick<QueryItemsOptions, "queries" | "cursor">,
	limits: FokosDBLimits,
	kind: CursorKind,
	toInterval: (condition: SortKeyCondition | undefined) => SkInterval | null,
) {
	const queries = opts.queries.map((q): PageQuery => {
		// A query hash key is a whole item key and gets the full rules, so a key that cannot be
		// written cannot be queried either. Sort-key BOUNDS get only the content rules: they are not
		// item keys, and `begins_with: ""` is a legitimate "everything" query.
		validateItemKeys(q.hashKey);
		return {
			hashKey: encodeHashKey(q.hashKey, limits),
			interval: toInterval(q.sortKeyCondition),
			direction: (q.scanIndexForward ?? true) ? "asc" : "desc",
		};
	});
	const fingerprint = computeCursorFingerprint(queries, kind);

	let start: { queryIdx: number; inner: ScanCursor | null } = { queryIdx: 0, inner: null };
	if (opts.cursor !== undefined) {
		const { queryIdx, direction, fingerprint: cursorFingerprint, inner } = decodeCursor(opts.cursor);
		if (queryIdx >= queries.length) {
			throw new FokosValidationError(VALIDATION_CODES.cursor_query_index_out_of_range, {
				message: "cursor queryIdx out of range",
				attributes: { queryIdx, queries: queries.length },
			});
		}
		if (direction !== queries[queryIdx].direction) {
			throw new FokosValidationError(VALIDATION_CODES.cursor_direction_mismatch, {
				message: "cursor direction mismatch — scanIndexForward differs from the page that issued this cursor",
			});
		}
		if (cursorFingerprint !== fingerprint) {
			throw new FokosValidationError(VALIDATION_CODES.cursor_fingerprint_mismatch, {
				message: "cursor fingerprint mismatch — send the cursor to the same method with the same queries",
			});
		}
		start = { queryIdx, inner: inner && { hk: inner.hashKey, sk: inner.sortKey, inclusive: inner.inclusive } };
	}

	const cursorAt = (queryIdx: number, inner: ScanCursor | null): string =>
		encodeCursor({
			version: CURSOR_VERSION,
			direction: queries[queryIdx].direction,
			fingerprint,
			queryIdx,
			inner: inner && { hashKey: inner.hk, sortKey: inner.sk, inclusive: inner.inclusive ?? false },
		});
	return { queries, start, cursorAt };
}

/**
 * One partition call of a `queryItems` page: the hash key and the sort-key interval of the query, and
 * the request.
 */
export type QueryItemsStep = { hashKey: KeyBytes; interval: SkInterval; request: QueryItemsRpcRequest };

/** A `queryItems` page without `meta`. */
export type QueryItemsPage = {
	items: Array<QueryItemsResult["items"][number] | ProjectedReadItem>;
	count: number;
	scannedCount: number;
	cursor: string | undefined;
	rowsReturned: number;
};

/**
 * The steps of one `queryItems` page. It yields one partition call for each query of the page, and the
 * caller sends the answer of that call back with `next`. It checks the options at the first `next`,
 * before any call. The page stops at the first query that answers with a cursor, or when the budget of
 * the page is used up. `gsi` is true for the query of a GSI table.
 *
 * The generator makes no call itself, so an async caller and a sync caller share it:
 *
 * ```ts
 * const steps = queryItemsSteps(opts, limits, false);
 * let step = steps.next();
 * while (!step.done) {
 *   const res = await callPartition(step.value.request); // or a synchronous local call
 *   step = steps.next(res);
 * }
 * const page = step.value; // { items, count, scannedCount, cursor, rowsReturned }
 * ```
 */
export function* queryItemsSteps(
	opts: QueryItemsOptions,
	limits: FokosDBLimits,
	gsi: boolean,
): Generator<QueryItemsStep, QueryItemsPage, QueryItemsRpcResponse> {
	requireQueries(opts.queries);
	const { select, expressions, projectionNames, budget } = parseOptionsAndPrepareBudget(opts);
	const { queries, start, cursorAt } = pageQueries(opts, limits, "query", (condition) =>
		(gsi ? gsiSkInterval : normalizeSkInterval)(condition, (k) => encodeSortBound(k, limits)),
	);

	const items: QueryItemsPage["items"] = [];
	let count = 0;
	let scannedCount = 0;
	let rowsReturned = 0;
	let cursor: string | undefined;

	for (let qi = start.queryIdx; qi < queries.length; qi++) {
		const query = queries[qi];
		if (query.interval === null) {
			continue;
		}

		const rpcResult = yield {
			hashKey: query.hashKey,
			interval: query.interval,
			request: {
				hashKey: query.hashKey,
				interval: query.interval,
				direction: query.direction,
				remainingEvaluatedItems: budget.remainingEvaluatedItems,
				remainingEvaluatedBytes: budget.remainingEvaluatedBytes,
				remainingResponseBytes: budget.remainingResponseBytes,
				remainingPartitionVisits: budget.remainingPartitionVisits,
				allowOversizedFirstItem: budget.allowOversizedFirstItem,
				cursor: qi === start.queryIdx ? start.inner : null,
				select,
				plan: expressions,
			},
		};

		count += rpcResult.count;
		scannedCount += rpcResult.scannedCount;
		rowsReturned += rpcResult.rowsReturned;
		if (select === "projection") {
			appendPageItems(items, rpcResult.items, projectionNames, gsi);
		}
		budget.consume(rpcResult);

		if (rpcResult.nextCursor !== null) {
			cursor = cursorAt(qi, rpcResult.nextCursor);
			break;
		}

		if (budget.exhausted) {
			if (budget.visitsExhausted) {
				console.warn("fokos/queryItems: remainingPartitionVisits budget exhausted across sub-queries, paginating early");
			}
			const nextQueryIdx = queries.findIndex((q, j) => j > qi && q.interval !== null);
			if (nextQueryIdx !== -1) {
				cursor = cursorAt(nextQueryIdx, null);
			}
			break;
		}
	}
	return { items, count, scannedCount, cursor, rowsReturned };
}

/** The fields that a request of `deleteItemsByQuery` can have. */
const DELETE_FIELDS: Record<keyof DeleteItemsByQueryOptions, true> = { queries: true, filter: true, limit: true, cursor: true };
const DELETE_QUERY_FIELDS: Record<keyof QueryItemsOptions["queries"][number], true> = {
	hashKey: true,
	sortKeyCondition: true,
	scanIndexForward: true,
};
const DELETE_CONDITION_FIELDS: { [C in SortKeyCondition as C["op"]]: Record<keyof C, true> } = {
	eq: { op: true, value: true },
	lt: { op: true, value: true },
	lte: { op: true, value: true },
	gt: { op: true, value: true },
	gte: { op: true, value: true },
	between: { op: true, lower: true, upper: true },
	begins_with: { op: true, prefix: true },
	range: { op: true, lower: true, upper: true },
};
const DELETE_BOUND_FIELDS = { value: true, inclusive: true } as const;

function refuseDeleteField(where: string, field: string): never {
	throw new FokosValidationError(VALIDATION_CODES.delete_by_query_fields_invalid, {
		message: "a field of deleteItemsByQuery is unknown, or its value has a wrong type",
		attributes: { in: where, field },
	});
}

function refuseUnknownFields(where: string, value: object, known: Record<string, true>): void {
	for (const field of Object.keys(value)) {
		if (!Object.hasOwn(known, field)) {
			refuseDeleteField(where, field);
		}
	}
}

/** Refuses a condition that is not one of the `SortKeyCondition` forms. The encoding of a bound checks its value. */
function checkDeleteCondition(condition: SortKeyCondition): void {
	if (condition === null || !Object.hasOwn(DELETE_CONDITION_FIELDS, condition.op)) {
		refuseDeleteField("sortKeyCondition", "op");
	}
	refuseUnknownFields("sortKeyCondition", condition, DELETE_CONDITION_FIELDS[condition.op]);
	if (condition.op !== "range") {
		return;
	}
	for (const side of ["lower", "upper"] as const) {
		const bound = condition[side];
		// `normalizeSkInterval` takes each falsy bound as no bound.
		if (bound !== undefined) {
			if (typeof bound?.inclusive !== "boolean") {
				refuseDeleteField("sortKeyCondition", side);
			}
			refuseUnknownFields(side, bound, DELETE_BOUND_FIELDS);
		}
	}
}

/**
 * The checks of a `deleteItemsByQuery` page, its queries, and its budget. Beyond the checks of
 * `queryItems`, it refuses an unknown field, for example `condition` in place of `filter`, and a field of a
 * query with a wrong type, for example a `null` bound, which is no bound in `queryItems`. Each of these
 * mistakes could delete more than the caller wants.
 */
export function deleteItemsByQueryPage(opts: DeleteItemsByQueryOptions, limits: FokosDBLimits) {
	refuseUnknownFields("options", opts, DELETE_FIELDS);
	requireQueries(opts.queries);
	for (const query of opts.queries) {
		refuseUnknownFields("queries", query, DELETE_QUERY_FIELDS);
		if (query.scanIndexForward !== undefined && typeof query.scanIndexForward !== "boolean") {
			refuseDeleteField("queries", "scanIndexForward");
		}
		if (query.sortKeyCondition !== undefined) {
			checkDeleteCondition(query.sortKeyCondition);
		}
	}
	const { filter } = opts;
	const { budget } = parseOptionsAndPrepareBudget({ limit: opts.limit === undefined ? MAX_EVALUATED_ITEMS_PER_PAGE : opts.limit, filter });
	const encodeBound = (k: SortKey | undefined): KeyBytes => {
		if (typeof k !== "string" && !(k instanceof Uint8Array)) {
			refuseDeleteField("sortKeyCondition", "bound");
		}
		return encodeSortBound(k, limits);
	};
	const page = pageQueries(opts, limits, "delete", (condition) => normalizeSkInterval(condition, encodeBound));
	return { ...page, filter: filter ?? null, budget };
}
