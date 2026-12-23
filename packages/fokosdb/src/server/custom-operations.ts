/**
 * The custom operations of a partition class: the checks of their declarations, their registry
 * entries, and the run of one handler call with its context and its local API.
 */
import type { FokosCustomOperation, FokosCustomOperationContext, FokosLocalItemsAPI } from "../shared/custom-operation-types.js";
import type { BatchGetItemsOptions, BatchWriteItemsOptions } from "../shared/batch-api-types.js";
import type {
	AnsweredPartitionMeta,
	DeleteItemOptions,
	GetItemOptions,
	PutItemOptions,
	QueryItemsOptions,
	UpdateItemOptions,
} from "../shared/types.js";
import type { FokosMeta, WirePartitionMeta } from "../protocol/fokosdb/meta.js";
import type {
	BatchGetItemsRpcRequest,
	BatchGetItemsRpcResponse,
	BatchWriteItemsRpcRequest,
	BatchWriteItemsRpcResponse,
	CustomOperationRpcRequest,
	CustomOperationRpcResponse,
	DeleteItemRpcRequest,
	DeleteItemRpcResponse,
	GetItemRpcRequest,
	GetItemRpcResponse,
	HashKey,
	ItemRpcPartitions,
	PutItemRpcRequest,
	PutItemRpcResponse,
	QueryItemsRpcRequest,
	QueryItemsRpcResponse,
	SkInterval,
	SortKey,
	UpdateItemRpcRequest,
	UpdateItemRpcResponse,
} from "../protocol/fokosdb/items.js";
import {
	batchGetItemsRequest,
	batchGetItemsResult,
	batchWriteItemsRequest,
	batchWriteItemsResult,
	conditionCheckError,
	deleteItemRequest,
	getItemAnswer,
	getItemRequest,
	putItemRequest,
	queryItemsSteps,
	updateItemRequest,
	writeImageItem,
	type BatchAnswerPart,
} from "../shared/item-api.js";
import { decodeItemKeys, encodeHashKey, encodeSortKey, validateItemKeys } from "../shared/transaction-limits.js";
import type { FokosDBLimits } from "../protocol/fokosdb/policy.js";
import {
	FokosError,
	FokosInternalError,
	FokosUnprocessableError,
	FokosValidationError,
	UNPROCESSABLE_CODES,
	VALIDATION_CODES,
	type FokosUnavailableError,
} from "../shared/errors.js";
import { sortKeyStorageInterval } from "../shared/query/sort-key-interval.js";
import { SHARDING_INTERNAL_CODES } from "../sharding/errors.js";
import { compareRoutingHashes } from "../sharding/hash-primitives.js";
import type { FokosStoragePosition, KeyBytes, RoutingHash } from "../protocol/sharding/keys.js";
import { KeyCodec } from "../sharding/key-codec.js";
import { compareStorageKeys } from "../sharding/storage-position.js";
import type { FokosLocalCall, FokosOperation } from "../sharding/runtime-types.js";

/** The prefix of the registry name of a custom operation, so that it cannot collide with a FokosDB operation. */
export const CUSTOM_OPERATION_PREFIX = "custom.";

/**
 * The parts of the partition that a custom operation uses. The partition makes it in
 * `#customOperationHost()`. The read and write methods are the local handlers of the item RPCs, so the
 * local API of a handler reads and writes items with the same code as `apiGetItem` or `apiPutItem`.
 *
 * The handler call runs in one storage transaction. Each item write of the local API opens its own
 * `transactionSync` in it, as on the RPC path. workerd makes a nested `transactionSync` a SQLite
 * savepoint, so a write that throws rolls back only its own item, and the handler can catch the error
 * and go on. A throw out of the handler rolls back the whole call:
 *
 * ```ts
 * host.transactionSync(() => {     // the transaction of the call
 *   handle(req, opCtx);            // opCtx.local.putItem(opts) calls host.put(request, call):
 *   //   conditionalWrite: transactionSync(() => checks, then write)   // a savepoint for one item
 * });
 * ```
 */
export type CustomOperationHost = {
	/** The key size limits of the policy of the table. */
	limits(): FokosDBLimits;
	/**
	 * Runs `fn` in one storage transaction. A throw rolls back every write of `fn`. `CustomOperationCall`
	 * calls it one time for each call, around the handler.
	 */
	transactionSync<T>(fn: () => T): T;
	routingHashForKey(hashKey: KeyBytes): RoutingHash;
	/** Throws when a repartition stopped the writes of the key. The runtime checks only the route key. */
	assertWritable(op: string, hashKey: KeyBytes): void;
	/** The local handler of `apiGetItem`. */
	readItem(req: GetItemRpcRequest): GetItemRpcResponse;
	/** The local handler of `apiBatchGetItems`. */
	batchGet(req: BatchGetItemsRpcRequest): BatchGetItemsRpcResponse;
	/** The local handler of `apiQueryItems`. */
	query(req: QueryItemsRpcRequest): QueryItemsRpcResponse;
	/** The local handler of `apiPutItem`. */
	put(req: PutItemRpcRequest, call: FokosLocalCall): PutItemRpcResponse;
	/** The local handler of `apiDeleteItem`. */
	delete(req: DeleteItemRpcRequest): DeleteItemRpcResponse;
	/** The local handler of `apiUpdateItem`. */
	update(req: UpdateItemRpcRequest, call: FokosLocalCall): UpdateItemRpcResponse;
	/** The local handler of `apiBatchWriteItems`. */
	batchWrite(req: BatchWriteItemsRpcRequest, call: FokosLocalCall): BatchWriteItemsRpcResponse;
	/** The error that refuses a put or an update on this partition because of its size, or undefined. */
	sizeRefusal(op: string): FokosUnavailableError | undefined;
	/** Asks the split decision now, also when the handler call fails. */
	requestSplitEvaluation(): void;
	/** The meta of this partition for the answer of the call. */
	answered(counts: { rowsRead: number; rowsWritten: number }): ItemRpcPartitions;
};

type Declaration = { readOnly: boolean; handle: (req: unknown, opCtx: FokosCustomOperationContext<FokosLocalItemsAPI>) => unknown };

/**
 * The checked, frozen copy of the declarations of a partition class. A declaration has only the fields
 * `readOnly` and `handle`, so a typo, or a field of a later version, fails here and does not run with a
 * default.
 */
export function checkCustomOperations(decls: unknown): ReadonlyMap<string, Declaration> {
	if (decls === null || typeof decls !== "object" || Array.isArray(decls)) {
		throw invalidDeclaration("fokosCustomOperations() must return an object of declarations", {});
	}
	const out = new Map<string, Declaration>();
	for (const [name, decl] of Object.entries(decls)) {
		if (name.length === 0) {
			throw invalidDeclaration("the name of a custom operation must not be empty", { operation: name });
		}
		if (decl === null || typeof decl !== "object") {
			throw invalidDeclaration("a custom operation must be an object with readOnly and handle", { operation: name });
		}
		const unknownFields = Object.keys(decl).filter((field) => field !== "readOnly" && field !== "handle");
		const { readOnly, handle } = decl as Partial<FokosCustomOperation<unknown, unknown>>;
		if (unknownFields.length > 0 || typeof readOnly !== "boolean" || typeof handle !== "function") {
			throw invalidDeclaration("a custom operation has only the fields readOnly, a boolean, and handle, a function", {
				operation: name,
				unknownFields,
			});
		}
		out.set(name, Object.freeze({ readOnly, handle: handle as Declaration["handle"] }));
	}
	return out;
}

function invalidDeclaration(message: string, attributes: Record<string, unknown>): FokosInternalError {
	return new FokosInternalError(SHARDING_INTERNAL_CODES.sharding_operation_invalid, { message, attributes });
}

/**
 * The registry entry of one custom operation, with the name `custom.<name>`. The runtime routes it to the
 * one partition that owns the route key. During an import, a read-only operation reads from the source,
 * and a write operation answers `partition_migrating`. All custom operations share the RPC method
 * `apiCustom`, so a forward calls `apiCustom` on the next partition.
 */
export function customOperationEntry(
	name: string,
	decl: Declaration,
	host: CustomOperationHost,
): FokosOperation<CustomOperationRpcRequest, CustomOperationRpcResponse> {
	return {
		footprint: (req) => [{ kind: "item", key: { hashKey: req.route.hashKey, sortKey: req.route.sortKey } }],
		execution: { kind: "one_owner" },
		whileMigrating: decl.readOnly ? "read_source" : "throw",
		readOnly: decl.readOnly,
		admissionTag: "custom",
		localMode: "sync",
		local: (req, call) => new CustomOperationCall(host, name, decl.readOnly, call).run(decl.handle, req),
		forward: async (stub, target, req) =>
			await (stub as unknown as { apiCustom: (ctx: unknown, req: CustomOperationRpcRequest) => Promise<never> }).apiCustom(target, req),
	};
}

/** The error of `apiCustom` for a name that this partition class does not declare. */
export function unknownCustomOperation(name: string): FokosValidationError {
	return new FokosValidationError(VALIDATION_CODES.custom_operation_unknown, {
		message: "the partition has no custom operation with this name",
		attributes: { operation: name },
	});
}

/** The meta of an error of the local API. The local API answers no meta. */
const NO_META: FokosMeta<AnsweredPartitionMeta> = { forwardCount: 0, partitions: [] };

/** The routing of a local answer, which no other partition served. */
const LOCAL_ROUTING = { servedBy: [], forwardCount: 0 };

/**
 * One call of a handler. The registry entry makes one instance for each call, and calls `run` one time:
 *
 * ```ts
 * new CustomOperationCall(host, name, readOnly, call).run(handle, req);
 * ```
 *
 * `run` makes the context `opCtx`, and runs `handle(req.req, opCtx)` in one storage transaction
 * (`host.transactionSync`). When the handler returns a value, the writes commit, and `run` returns the
 * value and the meta of the partition. When the handler throws or returns a promise, the transaction
 * rolls back every write of the call.
 *
 * Each method of `opCtx.local` checks its key against the scope of the call, and then calls the local
 * handler of the same item RPC on the host. For example, `opCtx.local.putItem` calls `host.put`.
 *
 * The fields keep the state that one handler call needs:
 *
 * - `#closed`: the handler returned. A later use of `opCtx`, for example after an `await`, would write
 *   outside the transaction of the call, so it throws.
 * - `#apiErrors`: the errors that the methods of `opCtx` threw. When the handler does not catch one, the
 *   caller gets it as it is. Any other error of the handler becomes `custom_operation_failed`. Thus an
 *   error of the storage does not change into an error of the handler.
 * - `#splitRequested`: a put found the partition too large. The runtime applies the signals of a call
 *   only when the call returns, so `run` asks the split decision itself when the call fails.
 * - `#rowsRead` and `#rowsWritten`: the counts for the meta of the answer.
 */
class CustomOperationCall {
	readonly #host: CustomOperationHost;
	readonly #name: string;
	readonly #readOnly: boolean;
	readonly #call: FokosLocalCall;
	readonly #limits: FokosDBLimits;
	#closed = false;
	#splitRequested = false;
	/**
	 * The errors that the local API threw. Such an error keeps its classification when the handler lets
	 * it go, so a fault of the storage does not become a caller error.
	 */
	readonly #apiErrors = new WeakSet<object>();
	#rowsRead = 0;
	#rowsWritten = 0;

	constructor(host: CustomOperationHost, name: string, readOnly: boolean, call: FokosLocalCall) {
		this.#host = host;
		this.#name = name;
		this.#readOnly = readOnly;
		this.#limits = host.limits();
		// The runtime applies the signals only when the handler returns. A size refusal must ask the split
		// decision also when the handler then throws.
		this.#call = {
			...call,
			signal: (signals) => {
				this.#splitRequested ||= signals.evaluateSplit === true;
				call.signal(signals);
			},
		};
	}

	run(handle: Declaration["handle"], req: CustomOperationRpcRequest): CustomOperationRpcResponse {
		const opCtx = this.#context(req);
		let value: unknown;
		try {
			value = this.#host.transactionSync(() => {
				let out: unknown;
				try {
					out = handle(req.req, opCtx);
				} catch (error) {
					throw this.#handlerError(error);
				} finally {
					this.#closed = true;
				}
				if (isThenable(out)) {
					// The handler can have written before its first await. The throw rolls that back.
					throw new FokosInternalError(SHARDING_INTERNAL_CODES.sharding_local_must_be_sync, {
						message: "the handler of a custom operation must be synchronous",
						attributes: { operation: this.#name },
					});
				}
				return out;
			});
		} catch (error) {
			if (this.#splitRequested) {
				this.#host.requestSplitEvaluation();
			}
			throw error;
		}
		return { value, partitions: this.#host.answered({ rowsRead: this.#rowsRead, rowsWritten: this.#rowsWritten }) };
	}

	#handlerError(error: unknown): unknown {
		if (FokosError.is(error) || (typeof error === "object" && error !== null && this.#apiErrors.has(error))) {
			return error;
		}
		const message = error instanceof Error ? error.message : String(error);
		// The caller gets no stack, so the partition logs it.
		console.error({
			message: "fokos/partition: a custom operation threw",
			operation: this.#name,
			error: String(error),
			stack: (error as Error)?.stack,
		});
		return new FokosUnprocessableError(UNPROCESSABLE_CODES.custom_operation_failed, {
			message: `the custom operation ${this.#name} failed: ${message}`,
			attributes: { operation: this.#name, message },
		});
	}

	#context(req: CustomOperationRpcRequest): FokosCustomOperationContext<FokosLocalItemsAPI> {
		const { hashKey, sortKey } = req.route;
		const routeKey = Object.freeze({
			hashKey: KeyCodec.decode(hashKey),
			...(sortKey.byteLength === 0 ? {} : { sortKey: KeyCodec.decode(sortKey) }),
		});
		const local: FokosLocalItemsAPI = {
			getItem: (opts: GetItemOptions) => this.#api(() => this.#getItem(opts)),
			batchGetItems: (opts: BatchGetItemsOptions) => this.#api(() => this.#batchGetItems(opts)),
			queryItems: (opts: QueryItemsOptions) => this.#api(() => this.#queryItems(opts)),
			putItem: (opts: PutItemOptions) => this.#api(() => this.#putItem(opts)),
			deleteItem: (opts: DeleteItemOptions) => this.#api(() => this.#deleteItem(opts)),
			updateItem: (opts: UpdateItemOptions) => this.#api(() => this.#updateItem(opts)),
			batchWriteItems: (opts: BatchWriteItemsOptions) => this.#api(() => this.#batchWriteItems(opts)),
		} as FokosLocalItemsAPI;
		return Object.freeze({
			name: this.#name,
			routeKey,
			local: Object.freeze(local),
			owns: (key: { hashKey: HashKey; sortKey?: SortKey }) =>
				this.#api(() => {
					this.#enter(false);
					const { hk, sk } = this.#encode(key);
					return this.#call.owns({ hashKey: hk, sortKey: sk });
				}),
			ownedSortKeyEnd: (key: { hashKey: HashKey; sortKey?: SortKey }) => this.#api(() => this.#ownedSortKeyEnd(key)),
		});
	}

	#ownedSortKeyEnd(key: { hashKey: HashKey; sortKey?: SortKey }): { sortKey: SortKey } | null {
		this.#enter(false);
		const { hk, sk } = this.#encode(key);
		const pos = this.#position(hk, sk);
		this.#assertOwns(hk, sk);
		const end = this.#call.ownedSliceEnd(pos);
		if (end === null || compareRoutingHashes(end.routingHash as RoutingHash, pos.routingHash) !== 0) {
			return null;
		}
		if (end.hk === undefined || KeyCodec.compare(end.hk, hk) !== 0) {
			return null;
		}
		return { sortKey: KeyCodec.decode(end.sk ?? KeyCodec.encodeOptional(undefined)) };
	}

	/** Runs one method of the context, and marks each error of it as an error of the local API. */
	#api<T>(fn: () => T): T {
		try {
			return fn();
		} catch (error) {
			if (typeof error === "object" && error !== null) {
				this.#apiErrors.add(error);
			}
			throw error;
		}
	}

	/** The checks of each method: the handler has not returned, and a write is allowed. */
	#enter(write: boolean): void {
		if (this.#closed) {
			throw new Error(`fokos/custom: the context of the custom operation ${this.#name} is used after its handler returned`);
		}
		if (write && this.#readOnly) {
			throw new FokosValidationError(VALIDATION_CODES.custom_operation_read_only, {
				message: "a read-only custom operation cannot write",
				attributes: { operation: this.#name },
			});
		}
	}

	#encode(key: { hashKey: HashKey; sortKey?: SortKey }): { hk: KeyBytes; sk: KeyBytes } {
		validateItemKeys(key.hashKey, key.sortKey);
		return { hk: encodeHashKey(key.hashKey, this.#limits), sk: encodeSortKey(key.sortKey, this.#limits) };
	}

	#position(hk: KeyBytes, sk: KeyBytes): { routingHash: RoutingHash; hk: KeyBytes; sk: KeyBytes } {
		return { routingHash: this.#host.routingHashForKey(hk), hk, sk };
	}

	#assertOwns(hashKey: KeyBytes, sortKey: KeyBytes): void {
		if (!this.#call.owns({ hashKey, sortKey })) {
			throw this.#notOwned(hashKey, sortKey);
		}
	}

	#assertCanWrite(hashKey: KeyBytes, sortKey: KeyBytes): void {
		this.#assertOwns(hashKey, sortKey);
		this.#host.assertWritable(CUSTOM_OPERATION_PREFIX + this.#name, hashKey);
	}

	#notOwned(hashKey: KeyBytes, sortKey: KeyBytes): FokosUnprocessableError {
		return new FokosUnprocessableError(UNPROCESSABLE_CODES.custom_operation_key_not_owned, {
			message: "a key of the local API is outside the scope of the call",
			attributes: { operation: this.#name, ...decodeItemKeys(hashKey, sortKey) },
		});
	}

	/** A query must start and end in one slice of the scope, so that its page never hides the rows of another partition. */
	#assertOwnsInterval(hashKey: KeyBytes, interval: SkInterval): void {
		const { start, end } = sortKeyStorageInterval(this.#host.routingHashForKey(hashKey), hashKey, interval);
		const startKey = { hashKey: start.hk ?? hashKey, sortKey: start.sk ?? KeyCodec.encodeOptional(undefined) };
		this.#assertOwns(startKey.hashKey, startKey.sortKey);
		const sliceEnd: FokosStoragePosition | null = this.#call.ownedSliceEnd(start);
		if (sliceEnd !== null && (end === null || compareStorageKeys(end, sliceEnd) > 0)) {
			throw this.#notOwned(startKey.hashKey, startKey.sortKey);
		}
	}

	#count(partitions: ReadonlyArray<WirePartitionMeta & { rowsRead?: number; rowsWritten?: number }>): void {
		for (const entry of partitions) {
			this.#rowsRead += entry.rowsRead ?? 0;
			this.#rowsWritten += entry.rowsWritten ?? 0;
		}
	}

	#getItem(opts: GetItemOptions) {
		this.#enter(false);
		const { request, names } = getItemRequest(opts, this.#limits);
		this.#assertOwns(request.hashKey, request.sortKey);
		const res = this.#host.readItem(request);
		this.#count(res.partitions);
		return getItemAnswer(opts, res, names);
	}

	#batchGetItems(opts: BatchGetItemsOptions) {
		this.#enter(false);
		const plan = batchGetItemsRequest(opts, this.#limits);
		for (const item of plan.items) {
			this.#assertOwns(item.hashKey, item.sortKey);
		}
		if (plan.items.length === 0) {
			return { items: [], unprocessedKeys: [] };
		}
		const res = this.#host.batchGet({
			items: plan.items,
			...(opts.projection === undefined ? {} : { projection: opts.projection }),
			maxResponseBytes: plan.maxResponseBytes,
		});
		this.#count(res.partitions);
		const part: BatchAnswerPart<BatchGetItemsRpcResponse> = {
			footprintIndexes: plan.items.map((_, i) => i),
			status: "fulfilled",
			value: { value: res, routing: LOCAL_ROUTING },
		};
		const { meta: _meta, ...result } = batchGetItemsResult(opts, plan, [part]);
		return result;
	}

	#queryItems(opts: QueryItemsOptions) {
		this.#enter(false);
		const steps = queryItemsSteps(opts, this.#limits, false);
		let step = steps.next();
		while (!step.done) {
			const { hashKey, interval, request } = step.value;
			this.#assertOwnsInterval(hashKey, interval);
			const res = this.#host.query(request);
			this.#count(res.partitions);
			step = steps.next(res);
		}
		const { items, count, scannedCount, cursor } = step.value;
		return { items, count, scannedCount, cursor };
	}

	#putItem(opts: PutItemOptions) {
		this.#enter(true);
		const request = putItemRequest(opts, this.#limits);
		this.#assertCanWrite(request.hashKey, request.sortKey);
		const refusal = this.#host.sizeRefusal(CUSTOM_OPERATION_PREFIX + this.#name);
		if (refusal) {
			this.#call.signal({ evaluateSplit: true });
			throw refusal;
		}
		const res = this.#host.put(request, this.#call);
		this.#count(res.partitions);
		if (res.outcome === "rejected") {
			throw conditionCheckError(opts, res, NO_META);
		}
		return { ...writeImageItem(opts, res.old), version: res.version };
	}

	#deleteItem(opts: DeleteItemOptions) {
		this.#enter(true);
		const request = deleteItemRequest(opts, this.#limits);
		this.#assertCanWrite(request.hashKey, request.sortKey);
		const res = this.#host.delete(request);
		this.#count(res.partitions);
		if (res.outcome === "rejected") {
			throw conditionCheckError(opts, res, NO_META);
		}
		return { ...writeImageItem(opts, res.old), deleted: res.deleted };
	}

	#updateItem(opts: UpdateItemOptions) {
		this.#enter(true);
		const request = updateItemRequest(opts, this.#limits);
		this.#assertCanWrite(request.hashKey, request.sortKey);
		const refusal = this.#host.sizeRefusal(CUSTOM_OPERATION_PREFIX + this.#name);
		if (refusal) {
			this.#call.signal({ evaluateSplit: true });
			throw refusal;
		}
		const res = this.#host.update(request, this.#call);
		this.#count(res.partitions);
		if (res.outcome === "rejected") {
			throw conditionCheckError(opts, res, NO_META);
		}
		return { ...writeImageItem(opts, res.old ?? res.new), version: res.version };
	}

	#batchWriteItems(opts: BatchWriteItemsOptions) {
		this.#enter(true);
		const items = batchWriteItemsRequest(opts, this.#limits);
		for (const item of items) {
			this.#assertCanWrite(item.hashKey, item.sortKey);
		}
		if (items.length === 0) {
			return { results: [], unprocessedItems: [] };
		}
		const res = this.#host.batchWrite({ items }, this.#call);
		this.#count(res.partitions);
		const part: BatchAnswerPart<BatchWriteItemsRpcResponse> = {
			footprintIndexes: items.map((_, i) => i),
			status: "fulfilled",
			value: { value: res, routing: LOCAL_ROUTING },
		};
		const { meta: _meta, ...result } = batchWriteItemsResult(opts, [part]);
		return result;
	}
}

function isThenable(value: unknown): value is PromiseLike<unknown> {
	return (
		(typeof value === "object" || typeof value === "function") && value !== null && typeof (value as { then?: unknown }).then === "function"
	);
}
