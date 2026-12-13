/**
 * The single home for item validation: key rules, key size caps, data size caps, and the
 * transaction count/payload caps. Every public path goes through these — putItem, getItem,
 * deleteItem, updateItem, queryItems, transactWriteItems, transactGetItems — so a rule cannot apply through one
 * API and not another. Used by both the FokosDB client (db.ts) and the FokosDBTransactionCoordinatorDO,
 * which keeps client-side and coordinator-side validation in lockstep.
 *
 * Encoding lives here too: a key's size cap is measured on the ENCODED bytes, so capping and
 * encoding are one step and cannot drift apart.
 */

import type {
	ParticipantOperationResultEncoded,
	RejectionReasonEncoded,
	TransactionItemKey,
	TransactionOperationType,
	TransactionTimestamp,
} from "./transaction-wire-types.js";
import { refuseCompiledPlan } from "./expression/plan.js";
import type { ConditionExpression, UpdateExpression } from "./expression/types.js";
import { validateConditionExpression, validateUpdateExpression } from "./expression/semantic.js";
import type { DataKind, ReturnValuesOnConditionCheckFailure } from "./types.js";
import type { TransactWriteExecutionMode } from "./transaction-api-types.js";
import { KeyCodec, KeyPairMap, type KeyBytes } from "../sharding/key-codec.js";
import { FokosValidationError, VALIDATION_CODES } from "./errors.js";
import { withExpressionErrors } from "./errors-operations.js";
import { SHARDING_VALIDATION_CODES } from "../sharding/errors.js";
import invariant from "./invariant.js";
import { WORKERS_RPC_MAX_BYTES } from "../sharding/rpc-limits.js";

// DynamoDB-style encoded-byte ceilings. Measured on KeyBytes (after UTF-8 encoding / 0xFF tagging).
// DynamoDB uses 2KB for hashKey and 1KB for sortKey. These defaults are stricter, and a table can raise
// them with `FokosDBPolicy.limits`.
export const MAX_HASH_KEY_BYTES = 1024;
export const MAX_SORT_KEY_BYTES = 512;

/**
 * The key size limits of a table, measured on the encoded key bytes. Only the client checks them, so
 * every client of a table must use the same values.
 */
export type FokosDBLimits = Readonly<{
	/** The largest hash key. Never decrease it after items with larger hash keys exist. */
	maxHashKeyBytes: number;
	/** The largest sort key. Never decrease it after items with larger sort keys exist. */
	maxSortKeyBytes: number;
}>;

/** The limits that a table overrides. Only the overrides travel in the policy of the table. */
export type FokosDBLimitOverrides = Partial<FokosDBLimits>;

export const DEFAULT_LIMITS: FokosDBLimits = Object.freeze({ maxHashKeyBytes: MAX_HASH_KEY_BYTES, maxSortKeyBytes: MAX_SORT_KEY_BYTES });

/**
 * A key above this size makes each range partition name, each route context, and each route evidence
 * node much larger. `resolveLimits` logs a warning for a limit above it.
 */
const LARGE_KEY_WARNING_BYTES = 2 * 1024;

/**
 * Per-item ceiling. Applies to EVERY write path — `putItem` and each operation in a
 * transaction — so one item cannot be larger through one API than the other. Without it a single
 * transactional put could carry the whole 16 MiB transaction budget while `putItem` had no ceiling at
 * all.
 *
 * Two checks hold it, and they measure different things. `itemDataBytes` counts a client's data as a
 * lower bound, before the request leaves. The store measures the STORED row — the encoded data plus
 * both keys plus the fixed per-row overhead — and that one is the truth, because an update writes
 * bytes that no client ever sent. A write between the two ceilings therefore passes validation and is
 * rejected by the partition, which is the intended order: the client check is a cheap early answer,
 * not the definition.
 *
 * The bucket threshold `m` of a hash leaf comes from the largest estimate of one item
 * (`maxItemEstimate` in `partition/item-size.ts`). 1 MiB gives an estimate of about 3.5 MiB, so `m` is
 * 16 for the default cap of 500 MiB, and a hash key with fewer than 16 items writes no bucket row.
 */
export const MAX_ITEM_BYTES = 1024 * 1024; // 1 MiB

/** The most items of one `transactWriteItems`, `transactGetItems`, `batchWriteItems`, or `batchGetItems` call. */
export const MAX_ITEMS_PER_REQUEST = 1_000;

/*
 * The payload limits count `wireBytes`: two bytes for each character of a text, because structured
 * clone can write a text with two bytes for each character. So a limit holds on the wire for every
 * text, and stays below `WORKERS_RPC_MAX_BYTES` with a margin.
 */

/**
 * The most bytes of a transaction: for `transactWriteItems`, the data, the condition and update trees
 * as JSON, and both encoded keys of each operation; for `transactGetItems`, the items of the response.
 */
export const MAX_PAYLOAD_BYTES_PER_TX = 16 * 1024 * 1024; // 16 MiB
export const MAX_CONDITION_CHECK_IMAGE_BYTES_PER_TX = 10 * 1024 * 1024; // 10 MiB
export const MAX_CLIENT_REQUEST_TOKEN_BYTES = 64;

/**
 * The most bytes of a batch, 75% of `WORKERS_RPC_MAX_BYTES` (24 MiB): for `batchWriteItems`, the data,
 * the condition trees as JSON, and both encoded keys of each operation; for `batchGetItems`, the items
 * of the response, as `estimateItemBytes` and `estimateProjectedRowBytes` count them.
 *
 * All operations of a batch write can go to one partition in one RPC, so `batch_request_too_large`
 * stays as the last check. Each partition answer and the result of `batchGetItems` hold to the limit.
 * One answer can go above it by one item, the item of `opIndex` 0, and still stays below the RPC limit.
 */
export const MAX_PAYLOAD_BYTES_PER_BATCH = (WORKERS_RPC_MAX_BYTES * 3) / 4;

/**
 * The full limits of a table: the defaults of this package version, with the overrides applied. It
 * ignores a key that it does not know, because a policy from a newer version can hold one. It throws
 * on a value that is not valid, and logs a warning for a limit above 2 KiB.
 */
export function resolveLimits(overrides: FokosDBLimitOverrides | undefined): FokosDBLimits {
	if (overrides === undefined) {
		return DEFAULT_LIMITS;
	}
	const { maxHashKeyBytes, maxSortKeyBytes } = overrides;
	// The token of a transaction is a hash key of its coordinator.
	checkLimit("maxHashKeyBytes", maxHashKeyBytes, MAX_CLIENT_REQUEST_TOKEN_BYTES);
	checkLimit("maxSortKeyBytes", maxSortKeyBytes, 1);
	const resolved =
		maxHashKeyBytes === undefined && maxSortKeyBytes === undefined
			? DEFAULT_LIMITS
			: Object.freeze({
					maxHashKeyBytes: maxHashKeyBytes ?? DEFAULT_LIMITS.maxHashKeyBytes,
					maxSortKeyBytes: maxSortKeyBytes ?? DEFAULT_LIMITS.maxSortKeyBytes,
				});
	if (resolved.maxHashKeyBytes > LARGE_KEY_WARNING_BYTES || resolved.maxSortKeyBytes > LARGE_KEY_WARNING_BYTES) {
		console.warn({
			message: `fokos/limits: a key size limit above ${LARGE_KEY_WARNING_BYTES} bytes makes range partition names, route contexts and route evidence larger.`,
			limits: resolved,
		});
	}
	return resolved;
}

/** Throws when an override is present and is not an integer of at least `min`. */
function checkLimit(key: keyof FokosDBLimits, value: number | undefined, min: number): void {
	if (value !== undefined && (!Number.isSafeInteger(value) || value < min)) {
		throw new FokosValidationError(SHARDING_VALIDATION_CODES.partition_context_options_invalid, {
			message: `limits.${key} must be an integer of at least ${min}`,
			attributes: { option: `limits.${key}`, value },
		});
	}
}

export const IDEMPOTENCY_WINDOW_MS = 10 * 60 * 1000;

/**
 * The default time after which a transaction that no request drives is stale. A partition then asks
 * the coordinator of each of its locks to finish the transaction, and a coordinator drives each of its
 * own non-terminal transactions. Both hosts use this default.
 */
export const DEFAULT_STALE_TRANSACTION_MS = 5_000;

/**
 * The longest wait between two recovery attempts of one transaction. An attempt that does not finish
 * the transaction, because a participant or the coordinator does not answer, leaves it in place.
 */
export const STALE_RECOVERY_MAX_DELAY_MS = 30_000;

/**
 * The time of the next recovery attempt of a transaction that an attempt at `now` did not finish. The
 * wait is half the age of the transaction, at least `staleMs` and at most STALE_RECOVERY_MAX_DELAY_MS.
 * A transaction of 10 seconds waits 5 seconds, one of 40 seconds waits 20 seconds, and one of 10
 * minutes waits 30 seconds. A partition and a coordinator both use this rule.
 */
export function nextRecoveryAt(now: number, createdAt: number, staleMs: number): number {
	return now + Math.ceil(Math.max(staleMs, Math.min((now - createdAt) / 2, STALE_RECOVERY_MAX_DELAY_MS)));
}

/**
 * The default time that a coordinator retries its participants while a request waits for the answer.
 * A stale time below this lets the stale recovery drive a transaction that a request still drives.
 */
export const DEFAULT_FANOUT_REQUEST_BUDGET_MS = 5_000;

/**
 * A partition or a coordinator accepts writes up to this factor above its split size, so the
 * requests that make it split can complete. Above that it refuses new writes until the split is done.
 */
export const ADMISSION_MARGIN = 1.1;

/**
 * Transaction order timestamps are integers in microsecond-shaped units: one millisecond is this many units.
 * We will use this sub-ms space for coordinator tie-breaking and other fine-grained ordering needs.
 **/
export const TX_ORDER_TS_UNITS_PER_MS = 1_000;

/**
 * The only producer of a transaction order timestamp. The low three decimal digits are zero; they are reserved
 * for coordinator tie-breaking. `Date.now() * 1_000` stays a safe integer until the year 2255, so the
 * assertion guards a broken clock, not normal operation.
 */
export function txOrderTimestampNow(nowMs: number): TransactionTimestamp {
	const ts = nowMs * TX_ORDER_TS_UNITS_PER_MS;
	invariant(Number.isSafeInteger(ts), "transaction order timestamp is not a safe integer");
	return ts;
}

const textEncoder = new TextEncoder();

export function validateClientRequestToken(token: string): void {
	if (token.trim().length === 0) {
		throw new FokosValidationError(VALIDATION_CODES.client_request_token_invalid, {
			message: "clientRequestToken must be a non-empty string when provided",
		});
	}
	// The token is the hash key of the coordinator route, so it takes the content rules of a key here.
	if (token.includes("\0") || !token.isWellFormed()) {
		throw new FokosValidationError(VALIDATION_CODES.client_request_token_invalid, {
			message: "clientRequestToken must not contain the NUL (\\0) character or a lone surrogate",
		});
	}
	const bytes = textEncoder.encode(token).byteLength;
	if (bytes > MAX_CLIENT_REQUEST_TOKEN_BYTES) {
		throw new FokosValidationError(VALIDATION_CODES.client_request_token_invalid, {
			message: `clientRequestToken exceeds ${MAX_CLIENT_REQUEST_TOKEN_BYTES} bytes when UTF-8 encoded`,
			attributes: { limitBytes: MAX_CLIENT_REQUEST_TOKEN_BYTES, bytes },
		});
	}
}

/**
 * Lower bound on the stored size of one item's data: exact for binary, UTF-16 code units for text.
 *
 * A string's UTF-8 size is at least its `length` (every code unit is one or more bytes) and at most
 * `length * 3`, so this NEVER over-counts and the limits built on it never reject a string that
 * would have fit. The cost is the other direction: text above U+07FF is 3 UTF-8 bytes per code unit,
 * so a 1 MiB check can admit 3 MiB of CJK.
 *
 * Being a lower bound is what makes it safe to keep. The store measures the truth with `octet_length`
 * over the value it writes, and it counts both keys as DynamoDB does (`itemBytesExpr` in
 * `partition/item-bytes.ts`). Every transactional write path measures that exact
 * size in its check pass before it writes anything, so this function only has to avoid rejecting an
 * item the store would have accepted. It never has to agree with the store.
 */
export function itemDataBytes(data: Uint8Array | string): number {
	return typeof data === "string" ? data.length : data.byteLength;
}

/**
 * The most bytes that structured clone writes for one value: two bytes for each character of a text,
 * and the byte length of binary data. The payload limits count it.
 */
export function wireBytes(value: string | ArrayBuffer | Uint8Array | null | undefined): number {
	if (value == null) {
		return 0;
	}
	return typeof value === "string" ? 2 * value.length : value.byteLength;
}

/** Throws when `ttlAt` is present and is not an integer greater than zero. `where` names the calling API. */
export function validateTtlAt(ttlAt: number | undefined, where: string): void {
	if (ttlAt === undefined) {
		return;
	}
	if (!Number.isInteger(ttlAt) || ttlAt <= 0) {
		throw new FokosValidationError(VALIDATION_CODES.ttl_at_invalid, {
			message: "ttlAt must be an integer greater than zero",
			attributes: { api: where, ttlAt },
		});
	}
}

/** Throws when a single item's data exceeds MAX_ITEM_BYTES. `where` names the calling API. */
export function validateItemDataSize(data: Uint8Array | string, where: string): void {
	const bytes = itemDataBytes(data);
	if (bytes > MAX_ITEM_BYTES) {
		throw new FokosValidationError(VALIDATION_CODES.item_data_too_large, {
			message: `item data exceeds ${MAX_ITEM_BYTES / 1024 / 1024} MiB`,
			attributes: { api: where, limitBytes: MAX_ITEM_BYTES, bytes },
		});
	}
}

/**
 * The minimal shape validation needs. Both TCWriteOperation (client/TC wire type) and the
 * client-facing operations input satisfy this structurally.
 */
export type TransactWriteOperationLike = {
	hashKey: string | Uint8Array;
	sortKey?: string | Uint8Array;
	operation: TransactionOperationType;
	// Already-encoded data (json stringified upstream), so payload accounting is a plain byte/char count.
	data?: Uint8Array | string;
	condition?: ConditionExpression;
	update?: UpdateExpression;
	returnValuesOnConditionCheckFailure?: ReturnValuesOnConditionCheckFailure;
};

function isEmptyKey(k: string | Uint8Array): boolean {
	return typeof k === "string" ? k.length === 0 : k.byteLength === 0;
}

/**
 * The content rules for one key, independent of whether it may be empty. Rejects:
 * - lone-surrogate strings (invalid UTF-16),
 * - the NUL character in STRING keys. Binary (Uint8Array) keys may contain any byte, including 0x00.
 *
 * Separate from `validateItemKeys` because a query's sort-key BOUND is not an item key: `begins_with`
 * accepts an empty prefix (it means "everything"), so the emptiness rule must not apply to it — but
 * the content rules must, or a key rejected on write would be accepted as a query bound.
 */
export function validateKeyContent(name: "hashKey" | "sortKey", k: string | Uint8Array): void {
	if (typeof k !== "string") {
		return;
	}
	if (k.includes("\0")) {
		throw new FokosValidationError(VALIDATION_CODES.key_contains_nul, {
			message: `${name} must not contain the NUL (\\0) character`,
			attributes: { key: name },
		});
	}
	if (!k.isWellFormed()) {
		throw new FokosValidationError(SHARDING_VALIDATION_CODES.key_not_well_formed_utf16, {
			message: `${name} string contains a lone surrogate (not well-formed UTF-16)`,
			attributes: { key: name },
		});
	}
}

/**
 * The single key-validation boundary, run on public keys before encoding. Adds to the content rules:
 * empty hashKey / empty sortKey are rejected (key attributes cannot be empty); an absent sortKey is
 * allowed.
 */
export function validateItemKeys(hashKey: string | Uint8Array, sortKey?: string | Uint8Array): void {
	if (isEmptyKey(hashKey)) {
		throw new FokosValidationError(VALIDATION_CODES.hash_key_empty, { message: "hashKey must not be empty" });
	}
	if (sortKey !== undefined && isEmptyKey(sortKey)) {
		throw new FokosValidationError(VALIDATION_CODES.sort_key_empty, {
			message: "sortKey must not be empty (omit it for a hash-key only item)",
		});
	}
	validateKeyContent("hashKey", hashKey);
	if (sortKey !== undefined) {
		validateKeyContent("sortKey", sortKey);
	}
}

/** Encodes a hash key to canonical bytes, enforcing the size cap on the encoded form. */
export function encodeHashKey(k: string | Uint8Array, limits: FokosDBLimits): KeyBytes {
	const bytes = KeyCodec.encode(k);
	if (bytes.byteLength > limits.maxHashKeyBytes) {
		throw new FokosValidationError(VALIDATION_CODES.hash_key_too_large, {
			message: `hashKey exceeds ${limits.maxHashKeyBytes} bytes when encoded`,
			attributes: { limitBytes: limits.maxHashKeyBytes, bytes: bytes.byteLength },
		});
	}
	return bytes;
}

/** Encodes a sort key to canonical bytes (absent ⇒ the empty sentinel), enforcing the size cap. */
export function encodeSortKey(k: string | Uint8Array | undefined, limits: FokosDBLimits): KeyBytes {
	if (k === undefined) {
		return KeyCodec.encodeOptional(undefined);
	}
	const bytes = KeyCodec.encode(k);
	if (bytes.byteLength > limits.maxSortKeyBytes) {
		throw new FokosValidationError(VALIDATION_CODES.sort_key_too_large, {
			message: `sortKey exceeds ${limits.maxSortKeyBytes} bytes when encoded`,
			attributes: { limitBytes: limits.maxSortKeyBytes, bytes: bytes.byteLength },
		});
	}
	return bytes;
}

/**
 * Encodes one sort-key BOUND of a query. Bounds get the content rules but not the emptiness rule,
 * and passing this to `normalizeSkInterval` checks every bound exactly once wherever that function
 * uses it (`between` and `range` each carry two).
 */
export function encodeSortBound(k: string | Uint8Array, limits: FokosDBLimits): KeyBytes {
	validateKeyContent("sortKey", k);
	return encodeSortKey(k, limits);
}

/**
 * The execution mode of a `transactWriteItems` request. An absent value is "standard". The client
 * checks it before any other check of the request, so no node below the client sees a mode that is
 * not valid.
 */
export function validateExecutionMode(value: unknown): TransactWriteExecutionMode {
	if (value === undefined || value === "standard" || value === "ordered_per_item") {
		return value ?? "standard";
	}
	throw new FokosValidationError(VALIDATION_CODES.transact_execution_mode_invalid, {
		message: "executionMode must be 'standard' or 'ordered_per_item'",
		attributes: { value },
	});
}

/**
 * Validates a transact-write operation set: valid keys, item count, duplicate keys, total payload
 * bytes, and the per-operation rules of `TransactWriteItem` — "put" carries data, "delete" and
 * "check" carry none, "check" carries at least one condition. Throws on the first violation.
 *
 * "standard" mode refuses two operations on the same item. "ordered_per_item" mode accepts them, and
 * both modes run the version-reference check (`validateVersionReferences`). The limits count
 * operations, not unique items.
 *
 * Key policy checks run on the RAW public keys (NUL, lone surrogates). Each key is then encoded
 * EXACTLY ONCE, and the canonical bytes are returned in input order for the caller to reuse — so
 * `transactWriteItems` must build its operations from the returned bytes, never re-encode.
 */
export function validateTransactWriteOperations(
	ops: readonly TransactWriteOperationLike[],
	limits: FokosDBLimits,
	executionMode: TransactWriteExecutionMode = "standard",
): Array<{ hashKey: KeyBytes; sortKey: KeyBytes }> {
	if (ops.length === 0) {
		throw new FokosValidationError(VALIDATION_CODES.transact_items_empty, { message: "transactWriteItems requires at least 1 item" });
	}
	if (ops.length > MAX_ITEMS_PER_REQUEST) {
		throw new FokosValidationError(VALIDATION_CODES.transact_items_too_many, {
			message: `transactWriteItems supports at most ${MAX_ITEMS_PER_REQUEST} items`,
			attributes: { limit: MAX_ITEMS_PER_REQUEST, count: ops.length },
		});
	}
	const seen = new KeyPairMap<true>();
	const encodedKeys: Array<{ hashKey: KeyBytes; sortKey: KeyBytes }> = [];
	let totalBytes = 0;
	for (const [opIndex, op] of ops.entries()) {
		validateItemKeys(op.hashKey, op.sortKey);
		const hashKey = encodeHashKey(op.hashKey, limits);
		const sortKey = encodeSortKey(op.sortKey, limits);
		const invalidFields = (message: string) =>
			new FokosValidationError(VALIDATION_CODES.transact_operation_fields_invalid, {
				message,
				attributes: { opIndex, operation: op.operation, hashKey: op.hashKey, sortKey: op.sortKey },
			});
		if (op.operation === "put") {
			if (op.data == null) {
				throw invalidFields(`transactWriteItems "put" operation requires data`);
			}
		} else if (op.data != null) {
			throw invalidFields(`transactWriteItems "${op.operation}" operation must not carry data`);
		}
		if (op.operation === "check" && !op.condition) {
			throw invalidFields(`transactWriteItems "check" operation requires a condition`);
		}
		if (op.operation === "update" && !op.update) {
			throw invalidFields(`transactWriteItems "update" operation requires an update plan`);
		}
		if (op.operation !== "update" && op.update) {
			throw invalidFields(`transactWriteItems "${op.operation}" operation must not carry an update plan`);
		}
		if (hasTwoTtlSources(op)) {
			throw ttlSourcesError("transactWriteItems", {
				opIndex,
				operation: op.operation,
				hashKey: op.hashKey,
				sortKey: op.sortKey,
			});
		}
		validateReturnValuesOnConditionCheckFailure(op.returnValuesOnConditionCheckFailure);
		// KeyPairMap is the ONE identity primitive for a (hashKey, sortKey) pair: two keys are the same
		// item only when their canonical bytes are equal.
		//
		// Do NOT substitute a template string built from the public keys: `${Uint8Array}` renders as a
		// comma-joined decimal list, so the string sortKey "9,9" and the binary sortKey [9,9] produce the
		// same text, and two distinct items (KeyCodec 0xFF-tags binary keys) would be rejected as a
		// duplicate. Identity must be taken over the canonical bytes.
		if (executionMode === "standard" && seen.has(hashKey, sortKey)) {
			throw new FokosValidationError(VALIDATION_CODES.transact_duplicate_key, {
				message: "transactWriteItems duplicate key",
				attributes: { opIndex, hashKey: op.hashKey, sortKey: op.sortKey },
			});
		}
		seen.set(hashKey, sortKey, true);
		if (op.data !== undefined) {
			validateItemDataSize(op.data, "transactWriteItems");
			totalBytes += wireBytes(op.data);
		}
		if (op.condition) {
			totalBytes += wireBytes(JSON.stringify(op.condition));
		}
		if (op.update) {
			totalBytes += wireBytes(JSON.stringify(op.update));
		}
		totalBytes += hashKey.byteLength + sortKey.byteLength;
		encodedKeys.push({ hashKey, sortKey });
	}
	if (totalBytes > MAX_PAYLOAD_BYTES_PER_TX) {
		throw new FokosValidationError(VALIDATION_CODES.transact_payload_too_large, {
			message: `transactWriteItems total payload exceeds ${MAX_PAYLOAD_BYTES_PER_TX / (1024 * 1024)} MiB`,
			attributes: { limitBytes: MAX_PAYLOAD_BYTES_PER_TX, bytes: totalBytes },
		});
	}
	validateVersionReferences(ops.map((op, opIndex) => ({ ...op, ...encodedKeys[opIndex], opIndex })));
	return encodedKeys;
}

/**
 * Tells if an update sets the TTL in two places: the `ttlAt` field and an action on `ttlAt`. The
 * client and the partition both check it, so the partition refuses such an update also from a caller
 * that skips the client checks. Throw `ttlSourcesError` when it is true.
 */
export function hasTwoTtlSources(op: { ttlAt?: number; update?: UpdateExpression }): boolean {
	if (op.ttlAt === undefined || !Array.isArray(op.update)) {
		return false;
	}
	const update: readonly unknown[] = op.update;
	return update.some(
		(action) =>
			typeof action === "object" &&
			action !== null &&
			typeof (action as { target?: unknown }).target === "object" &&
			(action as { target: { ref?: unknown } | null }).target?.ref === "ttlAt",
	);
}

/** The error of an update for which `hasTwoTtlSources` is true. */
export function ttlSourcesError(api: "updateItem" | "transactWriteItems", attributes: Record<string, unknown>): FokosValidationError {
	return new FokosValidationError(VALIDATION_CODES.update_ttl_sources_invalid, {
		message: `${api} must not carry ttlAt and an action on ttlAt in one update`,
		attributes,
	});
}

/**
 * True when the condition or the update of an operation reads the `v` of its item. Validation gives
 * the columns that an expression reads, and it is a small part of a compile.
 */
function readsVersion(op: { condition?: ConditionExpression; update?: UpdateExpression }): boolean {
	const { condition, update } = op;
	return withExpressionErrors(() => {
		if (condition !== undefined) {
			refuseCompiledPlan(condition);
			if (validateConditionExpression(condition).requiredColumns.includes("v")) {
				return true;
			}
		}
		if (update !== undefined) {
			refuseCompiledPlan(update);
			return validateUpdateExpression(update).requiredColumns.includes("v");
		}
		return false;
	});
}

/**
 * Refuses an operation whose condition or update reads `v` when an earlier operation of the same item
 * is a put, an update, or a delete. `ops` must be in `opIndex` order.
 *
 * On the two-phase path, a delete of another item between prepare and commit can raise
 * `max_deleted_v`. A row that the transaction creates then gets a higher `v` at commit than at prepare.
 * A plan that reads `v` after a write or a delete of its item can read such a `v`, so its decision or
 * the data it stores would not match the committed row. An earlier check does not change `v`, so it
 * does not count. The check groups the operations by item with `KeyPairMap`.
 *
 * The check is conservative: an existing row with no delete in its sequence keeps the same `v` at
 * prepare and commit. The client cannot know whether the row exists. Thus every put, update, and
 * delete of the item counts as an earlier write, even when the row exists and its version would
 * stay the same on both paths.
 */
export function validateVersionReferences(
	ops: readonly (Pick<TransactWriteOperationLike, "operation" | "condition" | "update"> & TransactionItemKey & { opIndex: number })[],
): void {
	const earlierWrite = new KeyPairMap<number>();
	for (const op of ops) {
		const writeIndex = earlierWrite.get(op.hashKey, op.sortKey);
		if (writeIndex !== undefined && readsVersion(op)) {
			throw new FokosValidationError(VALIDATION_CODES.transact_version_after_write, {
				message: "a condition or an update value that reads the version must come before every put, update, and delete of the same item",
				attributes: { opIndex: op.opIndex, earlierOpIndex: writeIndex, ...decodeItemKeys(op.hashKey, op.sortKey) },
			});
		}
		if (writeIndex === undefined && op.operation !== "check") {
			earlierWrite.set(op.hashKey, op.sortKey, op.opIndex);
		}
	}
}

/**
 * The read-side counterpart of the count checks above. `transactGetItems` fans out to every partition
 * holding a requested key and does it TWICE (the two-phase read), so an unbounded item list is an
 * unbounded fan-out — the same reason the write path is capped.
 *
 * Keys are validated per item by the caller as it encodes them; this runs first so an oversized
 * request fails before any of that work.
 */
export function validateTransactGetItemCount(itemCount: number): void {
	if (itemCount === 0) {
		throw new FokosValidationError(VALIDATION_CODES.transact_items_empty, { message: "transactGetItems requires at least 1 item" });
	}
	if (itemCount > MAX_ITEMS_PER_REQUEST) {
		throw new FokosValidationError(VALIDATION_CODES.transact_items_too_many, {
			message: `transactGetItems supports at most ${MAX_ITEMS_PER_REQUEST} items`,
			attributes: { limit: MAX_ITEMS_PER_REQUEST, count: itemCount },
		});
	}
}

/**
 * Throws when the found items of a `transactGetItems` response are above `MAX_PAYLOAD_BYTES_PER_TX`, as
 * `estimateReadItemBytes` counts them. A read is atomic, so it cannot return a part of its items.
 */
export function validateTransactResponseBytes(bytes: number): void {
	if (bytes > MAX_PAYLOAD_BYTES_PER_TX) {
		throw new FokosValidationError(VALIDATION_CODES.transact_response_too_large, {
			message: `transactGetItems response exceeds ${MAX_PAYLOAD_BYTES_PER_TX / (1024 * 1024)} MiB, read fewer items or use a projection`,
			attributes: { limitBytes: MAX_PAYLOAD_BYTES_PER_TX },
		});
	}
}

/**
 * Rejects a `transactGetItems` request in which two items name the same key. The two-phase driver
 * pairs phase 1 with phase 2 by key, so two items naming one key would collapse to a single entry
 * and, with two different projections, one of them would receive the other's record. Runs on the
 * ENCODED keys, after the caller encodes them. Identity is `KeyPairMap` over the canonical bytes,
 * never a template string over the public keys (the write-side check above gives the reason).
 */
export function validateTransactGetItemKeys(keys: readonly TransactionItemKey[]): void {
	const seen = new KeyPairMap<true>();
	for (const [itemIndex, item] of keys.entries()) {
		if (seen.has(item.hashKey, item.sortKey)) {
			throw new FokosValidationError(VALIDATION_CODES.transact_duplicate_key, {
				message: "transactGetItems duplicate key",
				attributes: { itemIndex, ...decodeItemKeys(item.hashKey, item.sortKey) },
			});
		}
		seen.set(item.hashKey, item.sortKey, true);
	}
}

/** The fields of one `batchWriteItems` operation that validation reads. A caller without TypeScript can send any of them. */
export type BatchWriteItemLike = {
	operation: unknown;
	hashKey: string | Uint8Array;
	sortKey?: string | Uint8Array;
	data?: unknown;
	ttlAt?: number;
	condition?: unknown;
	update?: unknown;
	returnValuesOnConditionCheckFailure?: unknown;
};

/**
 * Validates the keys of a `batchGetItems` request: the item count, the key rules, and no two keys of
 * one item. Encodes each key one time and returns the bytes in request order. The caller validates
 * the projections.
 */
export function validateBatchGetItems(
	items: readonly { hashKey: string | Uint8Array; sortKey?: string | Uint8Array }[],
	limits: FokosDBLimits,
): TransactionItemKey[] {
	validateBatchItemCount("batchGetItems", items.length);
	const seen = new KeyPairMap<true>();
	return items.map((item, opIndex) => encodeBatchKey("batchGetItems", item, opIndex, limits, seen));
}

/**
 * Validates a `batchWriteItems` request: the item count, the fields of each operation, the key rules,
 * `ttlAt`, `returnValuesOnConditionCheckFailure`, and no two operations on one item. A put carries
 * data. A delete carries no data and no `ttlAt`. No operation carries an update. The caller validates
 * each condition tree.
 * Encodes each key one time and returns the bytes in request order, with `bytes`: the encoded keys
 * and the condition trees as JSON. The caller encodes the data of each put, checks its size, and
 * gives the total with the data to `validateBatchWritePayload`.
 */
export function validateBatchWriteItems(
	items: readonly BatchWriteItemLike[],
	limits: FokosDBLimits,
): { keys: TransactionItemKey[]; bytes: number } {
	validateBatchItemCount("batchWriteItems", items.length);
	const seen = new KeyPairMap<true>();
	let bytes = 0;
	const keys = items.map((item, opIndex) => {
		const invalidFields = (message: string) =>
			new FokosValidationError(VALIDATION_CODES.batch_operation_fields_invalid, {
				message,
				attributes: { opIndex, operation: item.operation },
			});
		if (item.operation !== "put" && item.operation !== "delete") {
			throw invalidFields(`batchWriteItems operation must be "put" or "delete"`);
		}
		if (item.operation === "put" && item.data == null) {
			throw invalidFields(`batchWriteItems "put" operation requires data`);
		}
		if (item.operation === "delete" && (item.data != null || item.ttlAt !== undefined)) {
			throw invalidFields(`batchWriteItems "delete" operation must not carry data or ttlAt`);
		}
		if (item.update !== undefined) {
			throw invalidFields("batchWriteItems operation must not carry an update");
		}
		validateTtlAt(item.ttlAt, "batchWriteItems");
		validateReturnValuesOnConditionCheckFailure(item.returnValuesOnConditionCheckFailure as string | undefined);
		if (item.condition !== undefined) {
			bytes += wireBytes(JSON.stringify(item.condition));
		}
		const key = encodeBatchKey("batchWriteItems", item, opIndex, limits, seen);
		bytes += key.hashKey.byteLength + key.sortKey.byteLength;
		return key;
	});
	return { keys, bytes };
}

/** Throws when the payload of a `batchWriteItems` request is above `MAX_PAYLOAD_BYTES_PER_BATCH`. */
export function validateBatchWritePayload(bytes: number): void {
	if (bytes > MAX_PAYLOAD_BYTES_PER_BATCH) {
		throw new FokosValidationError(VALIDATION_CODES.batch_payload_too_large, {
			message: `batchWriteItems total payload exceeds ${MAX_PAYLOAD_BYTES_PER_BATCH / (1024 * 1024)} MiB`,
			attributes: { limitBytes: MAX_PAYLOAD_BYTES_PER_BATCH, bytes },
		});
	}
}

function validateBatchItemCount(api: string, count: number): void {
	if (count > MAX_ITEMS_PER_REQUEST) {
		throw new FokosValidationError(VALIDATION_CODES.batch_items_too_many, {
			message: `${api} supports at most ${MAX_ITEMS_PER_REQUEST} items`,
			attributes: { limit: MAX_ITEMS_PER_REQUEST, count },
		});
	}
}

/** Validates and encodes one key of a batch. Identity is `KeyPairMap` over the canonical bytes, as in `validateTransactWriteOperations`. */
function encodeBatchKey(
	api: string,
	item: { hashKey: string | Uint8Array; sortKey?: string | Uint8Array },
	opIndex: number,
	limits: FokosDBLimits,
	seen: KeyPairMap<true>,
): TransactionItemKey {
	validateItemKeys(item.hashKey, item.sortKey);
	const hashKey = encodeHashKey(item.hashKey, limits);
	const sortKey = encodeSortKey(item.sortKey, limits);
	if (seen.has(hashKey, sortKey)) {
		throw new FokosValidationError(VALIDATION_CODES.batch_duplicate_key, {
			message: `${api} duplicate key`,
			attributes: { opIndex, ...decodeItemKeys(hashKey, sortKey) },
		});
	}
	seen.set(hashKey, sortKey, true);
	return { hashKey, sortKey };
}

export function validateReturnValuesOnConditionCheckFailure(value?: string): void {
	if (value !== undefined && value !== "none" && value !== "all_old") {
		throw new FokosValidationError(VALIDATION_CODES.return_values_option_invalid, {
			message: "returnValuesOnConditionCheckFailure must be 'none' or 'all_old'",
			attributes: { value },
		});
	}
}

export function validateReturnValues(value?: string): void {
	if (value !== undefined && value !== "none" && value !== "all_old") {
		throw new FokosValidationError(VALIDATION_CODES.return_values_option_invalid, {
			message: "returnValues must be 'none' or 'all_old'",
			attributes: { value },
		});
	}
}

/** The check of the `returnValues` of `updateItem`. */
export function validateUpdateReturnValues(value?: string): void {
	if (value !== undefined && value !== "none" && value !== "all_old" && value !== "all_new") {
		throw new FokosValidationError(VALIDATION_CODES.return_values_option_invalid, {
			message: "returnValues must be 'none', 'all_old', or 'all_new'",
			attributes: { value },
		});
	}
}

/**
 * The public form of an item's keys, for a result the caller reads. The empty sort-key sentinel maps
 * back to an absent sortKey, and an absent sortKey is left off the object entirely rather than
 * carried as an explicit `undefined`, so a result compares equal whichever path produced it.
 */
export function decodeItemKeys(hashKey: KeyBytes, sortKey: KeyBytes): { hashKey: string | Uint8Array; sortKey?: string | Uint8Array } {
	return {
		hashKey: KeyCodec.decode(hashKey),
		...(sortKey.length > 0 ? { sortKey: KeyCodec.decode(sortKey) } : {}),
	};
}

/**
 * The `condition_failed` reason, with the old item image when the caller asked for one and the row
 * exists. Every path that evaluates a condition — the item RPCs, a prepare, and a single-shot
 * transaction — builds the reason here, so the image carries the same keys as the reason that holds
 * it and no path can drift.
 *
 * `imageRow` is `PartitionStore.getItemImage().row`; its `imageBytes` is cap bookkeeping and belongs
 * on the result, not on the image, so this takes the image fields one by one.
 */
export function conditionFailedReason(
	keys: { hashKey: string | Uint8Array; sortKey?: string | Uint8Array },
	imageRow?: { data: string | Uint8Array; kind: DataKind; version: number; ttlAt?: number },
): RejectionReasonEncoded {
	if (!imageRow) {
		return { code: "condition_failed", ...keys };
	}
	return {
		code: "condition_failed",
		...keys,
		item: {
			...keys,
			data: imageRow.data,
			kind: imageRow.kind,
			version: imageRow.version,
			...(imageRow.ttlAt !== undefined ? { ttlAt: imageRow.ttlAt } : {}),
		},
	};
}

/**
 * Applies `applyImageCap` to the entries of one batch write answer. An entry with a `reason` answers
 * one failed condition. A dropped image loses `reason.item`, and its entry gets `itemOmitted`.
 */
export function applyBatchImageCap(
	failed: Array<{ opIndexes: number[]; reason?: RejectionReasonEncoded; imageBytes?: number; itemOmitted?: "response_too_large" }>,
): void {
	const views = failed.flatMap((entry) =>
		entry.reason
			? [
					{
						outcome: "rejected" as const,
						opIndex: entry.opIndexes[0],
						reason: entry.reason,
						imageBytes: entry.imageBytes,
						itemOmitted: entry.itemOmitted,
						entry,
					},
				]
			: [],
	);
	applyImageCap(views);
	for (const view of views) {
		if (view.itemOmitted) {
			view.entry.itemOmitted = view.itemOmitted;
		}
	}
}

/**
 * Enforces MAX_CONDITION_CHECK_IMAGE_BYTES_PER_TX over one answer, in request order.
 *
 * Sorts by opIndex, then walks: an image that would take the running total above the cap is dropped
 * and marked, and so is every later image. A result that already carries `itemOmitted` was dropped
 * one level down, so it is left alone and its bytes are not counted — they are not being sent.
 *
 * `imageBytes` is the byte count the partition measured with the image itself, so every level caps
 * on one number and no two levels measure the same image differently.
 */
export function applyImageCap(
	results: ParticipantOperationResultEncoded[],
	cap: number = MAX_CONDITION_CHECK_IMAGE_BYTES_PER_TX,
): ParticipantOperationResultEncoded[] {
	results.sort((a, b) => a.opIndex - b.opIndex);
	let runningBytes = 0;
	let exceeded = false;
	for (const r of results) {
		if (r.outcome !== "rejected" || r.itemOmitted || r.imageBytes === undefined) {
			continue;
		}
		if (exceeded || runningBytes + r.imageBytes > cap) {
			exceeded = true;
			if (r.reason.code === "condition_failed") {
				delete r.reason.item;
			}
			r.itemOmitted = "response_too_large";
		} else {
			runningBytes += r.imageBytes;
		}
	}
	return results;
}
