import { waitUntil } from "cloudflare:workers";
import {
	DeleteItemOptions,
	DeleteItemResult,
	DeleteItemsByQueryOptions,
	DeleteItemsByQueryResult,
	GetItemOptions,
	GetItemProjectedOptions,
	GetItemProjectedResult,
	GetItemResult,
	PutItemOptions,
	PutItemResult,
	ProjectedReadItem,
	QueryItemsOptions,
	QueryItemsProjectedOptions,
	QueryItemsProjectedResult,
	QueryItemsResult,
	FokosGsi,
	GsiQueryItemsResult,
	GsiScanItemsOptions,
	ScanItemsOptions,
	ScanItemsProjectedOptions,
	ScanItemsResult,
	SinglePartitionMeta,
	ReadItem,
	UpdateItemOptions,
	UpdateItemResult,
} from "../shared/types.js";
import { FokosMeta } from "../protocol/fokosdb/meta.js";
import { HashKey, type ItemRpcPartitions, SortKey } from "../protocol/fokosdb/items.js";
import {
	materializationStubByName,
	partitionStubByName,
	topologyAdminAddress,
	topologyAdminStub,
	txCoordinatorStubByName,
	type DataNamespaceKey,
} from "../shared/do-stubs.js";
import { gsiItemSortKey } from "../shared/gsi/sort-key.js";
import type { CoordinatorOps, MaterializationOps } from "../protocol/fokosdb/operations.js";
import { topologyCacheFor } from "../shared/topology-hooks.js";
import type { FokosTopologyCacheOptions } from "../sharding/topology-cache.js";
import { FOKOS_HASH_PARTITIONS_MAX } from "../sharding/route-context.js";
import type { FokosPartitionRef } from "../protocol/sharding/route-context.js";
import { asRoutingHash, type RoutingHashSeedResolver } from "../sharding/hash-primitives.js";
import type { FokosStoragePosition, KeyBytes, RoutingHash } from "../protocol/sharding/keys.js";
import { systemPlatform, type FokosPlatform } from "../shared/platform.js";
import { callFokosRpc, FokosShardingClient, dropCallCost, type FokosCallResult, type FokosRetryPolicy } from "../sharding/client.js";
import { compareStorageKeys, itemSpan, positionAfter } from "../sharding/storage-position.js";
import type { PartitionOps } from "../server/do-partition.js";
import type {
	BatchGetItemKey,
	BatchGetItemsOptions,
	BatchGetItemsResult,
	BatchWriteItemsOptions,
	BatchWriteItemsResult,
} from "../shared/batch-api-types.js";
import { isRpcTooLarge } from "../shared/batch-failure.js";
import type { CallPartitionOptions, CallPartitionResult, FokosCustomOperationSpec } from "../shared/custom-operation-types.js";
import {
	appendPageItems,
	batchGetItemsRequest,
	batchGetItemsResult,
	batchWriteItemsRequest,
	batchWriteItemsResult,
	conditionCheckError,
	decodeItemData,
	decodeRejectionReason,
	deleteItemRequest,
	deleteItemsByQueryPage,
	encodeItemData,
	getItemAnswer,
	getItemRequest,
	parseOptionsAndPrepareBudget,
	putItemRequest,
	queryItemsSteps,
	updateItemRequest,
	validateCondition,
	withAnswerMeta,
	writeImageItem,
} from "../shared/item-api.js";
import type {
	FokosDBAPI,
	TransactGetItemKey,
	TransactGetItemsOptions,
	TransactGetItemsResult,
	TransactWriteItemsOptions,
	TransactWriteItemsResult,
	TransactWriteOperationResult,
} from "../shared/transaction-api-types.js";
import type {
	CoordinatorOperationResultEncoded,
	IndexedReadItemEncoded,
	InitiateReadResponseEncoded,
	ParticipantsMeta,
	ReadForTransactionItemResultEncoded,
	SingleShotResponse,
	TCWriteOperation,
	TransactionReadItem,
} from "../protocol/fokosdb/transactions.js";
import {
	encodeHashKey,
	encodeSortKey,
	validateItemKeys,
	validateTransactGetItemCount,
	validateTransactGetItemKeys,
	validateTransactResponseBytes,
	validateTransactWriteOperations,
	validateExecutionMode,
	validateClientRequestToken,
	validateTtlAt,
	decodeItemKeys,
	resolveLimits,
} from "../shared/transaction-limits.js";
import type { FokosDBLimits, FokosDBPolicy, FokosDBTableConfig } from "../protocol/fokosdb/policy.js";
import {
	CONFLICT_CODES,
	FokosConflictError,
	FokosError,
	FokosTransactionPendingError,
	FokosUnavailableError,
	FokosValidationError,
	CORE_INTERNAL_CODES,
	TRANSACTION_PENDING_CODES,
	VALIDATION_CODES,
	isRuntimeFault,
	isRuntimeRetryableError,
} from "../shared/errors.js";
import { FokosTransactionCancelledError, TRANSACTION_CANCELLED_CODES, withExpressionErrors } from "../shared/errors-operations.js";
import invariant from "../shared/invariant.js";
import type { AnyDurableObjectNamespace, FokosNamespaceResolver } from "../shared/namespaces.js";
import { SHARDING_UNAVAILABLE_CODES, SHARDING_VALIDATION_CODES } from "../sharding/errors.js";
import { adminTargetRef } from "../sharding/partition-id.js";
import type { FokosAdminTarget } from "../protocol/sharding/control.js";
import {
	publicStatus,
	type FokosDBAdmin,
	type KeyTarget,
	type PartitionTarget,
	type RepartitionRequest,
	type RepartitionResult,
	type RepartitionStatus,
	type StatusTarget,
} from "./admin.js";
import { KeyCodec, KeyPairMap } from "../sharding/key-codec.js";
import { attachRouting, routedError } from "../sharding/envelope.js";
import type { FokosPublicRouting } from "../sharding/runtime-types.js";
import { sortKeyStorageInterval } from "../shared/query/sort-key-interval.js";
import { answerMeta, PartitionMetaJoin, routeNodeMeta } from "../shared/partition-meta.js";
import { estimateReadItemBytes } from "../shared/partition/item-wire-bytes.js";
import {
	decodeScanCursor,
	encodeScanCursor,
	inSegment,
	scanFingerprint,
	segmentBounds,
	type ScanResume,
	type ScanSegment,
} from "../shared/query/scan-cursor.js";
import { MAX_PARTITION_VISITS_PER_PAGE } from "../shared/query/page-budget.js";
import { validateProjectionExpression, validateUpdateExpression } from "../shared/expression/semantic.js";
import type { ProjectionExpression } from "../protocol/fokosdb/expressions.js";
import { projectedItemFromWireRow } from "../shared/expression/projection.js";
import {
	coordinatorShardGroup,
	createTableConfig,
	fokosDBRoutingHashSeedResolverOf,
	isValidRoutingHashBaseSeed,
	gsiShardGroup,
	gsiTableConfig,
	validateGsiIndexName,
	materializationShardGroup,
	materializationTableConfig,
	NAMESPACE_FINGERPRINT_FIELDS,
	type FokosDBStubContext,
	type FokosTableIdentity,
	type FokosTableOptions,
} from "../shared/partition-context.js";
import { FOKOS_PROTOCOL_LEVEL } from "../protocol/sharding/level.js";

// The default `coordinatorRootsN` comes from this value. Never change it: the coordinators of each
// table that uses the default would then reject every request.
const TX_COORDINATORS_PER_ROOT_TREE = 2;

/** The retries of the client, for the calls that can send a request again. */
export type FokosDBRetryOptions = {
	/** The first retry waits a random time up to this value, and each later retry doubles it. Default: 100 ms. */
	baseDelayMs?: number;
	/** The longest random wait between two attempts. It must be larger than `baseDelayMs`. Default: 2,000 ms. */
	maxDelayMs?: number;
	/**
	 * The maximum number of attempts with a transient fault of the runtime for each call of a read, and
	 * for each call of `transactWriteItems` to its coordinator. A read applies nothing, and the coordinator
	 * finds a transaction again by its token, so an attempt again is safe. A write to a partition does
	 * not send again after a fault, because the fault can come after the write applied.
	 *
	 * It is also the maximum number of calls with an error of each `FokosDBStd` batch retry helper. A call
	 * that only gets the next page of a batch read (`response_too_large`) does not count. For
	 * `FokosDBStd.deleteAllByQuery`, it is the maximum number of failed calls in sequence. Default: 5.
	 */
	maxAttempts?: number;
};

const DEFAULT_RETRY: Readonly<Required<FokosDBRetryOptions>> = Object.freeze({ baseDelayMs: 100, maxDelayMs: 2_000, maxAttempts: 5 });

/** The error of a `transactGetItems` answer above the RPC limit is the error of the response limit. */
function responseTooLargeError(err: unknown): unknown {
	if (!isRpcTooLarge(err)) {
		return err;
	}
	return new FokosValidationError(VALIDATION_CODES.transact_response_too_large, {
		message: "transactGetItems response is above the RPC limit, read fewer items or use a projection",
		cause: err,
	});
}

/**
 * The projection of each item in the second phase of a read transaction. That phase compares only
 * `version` and `maxDeletedV`, and every projected answer carries `version`, so the answers carry no
 * data.
 */
const KEY_ONLY_PROJECTION: readonly ProjectionExpression[] = Object.freeze([{ expr: { ref: "hashKey" } }]);

/** The default of `FokosDBOptions.partitionMigratingRetryDeadlineMs`. */
const PARTITION_MIGRATING_RETRY_DEADLINE_MS = 15_000;

/** The `meta` of a method that one partition ran, from the entry of its answer. */
function singleMeta(partitions: ItemRpcPartitions, routing: FokosPublicRouting): SinglePartitionMeta {
	return answerMeta(partitions, routing);
}

/** The meta of no answer. */
const NO_META: FokosMeta = { forwardCount: 0, partitions: [] };

/** `soFar` with the entry of the partition that raised an error, which `RouteCollector.build` keeps at the head. */
function withRaiser(soFar: FokosMeta, routing: FokosPublicRouting): FokosMeta {
	const raiser = routing.servedBy[0];
	return {
		forwardCount: soFar.forwardCount + routing.forwardCount,
		partitions: raiser ? [...soFar.partitions, routeNodeMeta(raiser)] : soFar.partitions,
	};
}

/**
 * Raises `e` as a public FokosError with the `meta` of the answers that the client has, and the entry
 * of the partition that raised `e` when it carries routing. The routing state stops here, as it does
 * on a result. A FokosError that has its `meta` already stays as it is.
 */
function withMetaSoFar(e: unknown, soFar: FokosMeta): FokosError {
	// The cost of the call is not part of the public error.
	dropCallCost(e);
	const err = mapInternalErrorToPublic(FokosError.wrap(e));
	const routed = routedError(err);
	if (!routed) {
		return soFar.partitions.length > 0 ? Object.assign(err, { meta: soFar }) : err;
	}
	const { routing } = routed;
	delete (routed as { routing?: unknown }).routing;
	return Object.assign(err, { meta: withRaiser(soFar, routing) });
}

/**
 * Gives an error of the coordinator path its `meta`. The coordinator sends the entries of the
 * participant answers of the request as the own `meta` of the error, and the routing names the
 * coordinator that raised it.
 */
function coordinatorError(e: unknown, idempotencyToken: string): FokosError {
	dropCallCost(e);
	const err = withReplayToken(undecidedOnRuntimeFault(mapInternalErrorToPublic(FokosError.wrap(e)), idempotencyToken), idempotencyToken);
	const routed = routedError(err);
	if (!routed) {
		return err;
	}
	const { routing } = routed;
	delete (routed as { routing?: unknown }).routing;
	const participants = (err as { meta?: ParticipantsMeta }).meta ?? NO_META;
	const raiser = routing.servedBy[0];
	return Object.assign(err, { meta: { ...participants, ...(raiser ? { txCoordinator: routeNodeMeta(raiser) } : {}) } satisfies FokosMeta });
}

/**
 * A runtime fault on the hop of the single-partition fast path, for example a lost reply, does not tell
 * whether the partition applied the write. The answer is `transaction_undecided` with no token, because
 * nothing stores the transaction: the caller reads the items to learn the outcome. A foreign error
 * with no runtime marker stays as it is.
 */
function fastPathUndecided(e: unknown): unknown {
	const err = FokosError.wrap(e);
	if (!FokosError.isCode(err, CORE_INTERNAL_CODES.foreign_error) || !isRuntimeFault(err)) {
		return e;
	}
	const undecided = new FokosTransactionPendingError(TRANSACTION_PENDING_CODES.transaction_undecided, {
		message: "a runtime fault hid the transaction outcome, and the write has no token to replay: read the items to learn the outcome",
		error_id: err.error_id,
		cause: err,
	});
	const routed = routedError(err);
	return routed ? attachRouting(undecided, routed.routing) : undecided;
}

/**
 * A pending answer asks the caller to send the same token again, so the error carries the token. When
 * `db.ts` made the token, the caller has no other copy of it.
 */
function withReplayToken(err: FokosError, idempotencyToken: string): FokosError {
	if (
		FokosError.isCode(err, TRANSACTION_PENDING_CODES.transaction_commit_pending) ||
		FokosError.isCode(err, TRANSACTION_PENDING_CODES.transaction_undecided)
	) {
		err.attributes.idempotencyToken = idempotencyToken;
	}
	return err;
}

/**
 * A runtime fault on the hop to the coordinator (a lost reply, or a reset of the coordinator) does not
 * tell whether the coordinator stored the transaction. When it did, the `tx_recovery` job finishes the
 * transaction. So the answer is `transaction_undecided`: a replay of `idempotencyToken` returns the
 * final outcome. The error carries the token, because the caller has no other copy of a token that
 * `db.ts` made. A foreign error with no runtime marker stays as it is. An overloaded coordinator
 * refuses the call before the work, so its error is a `FokosThrottledError` and stays as it is.
 */
function undecidedOnRuntimeFault(err: FokosError, idempotencyToken: string): FokosError {
	if (!FokosError.isCode(err, CORE_INTERNAL_CODES.foreign_error) || !isRuntimeFault(err)) {
		return err;
	}
	const undecided = new FokosTransactionPendingError(TRANSACTION_PENDING_CODES.transaction_undecided, {
		message: "a runtime fault hid the transaction outcome, retry with attributes.idempotencyToken as the clientRequestToken",
		error_id: err.error_id,
		cause: err,
		attributes: { idempotencyToken },
	});
	// The routing is an own property of the error object, so it moves to the new object.
	const routed = routedError(err);
	return routed ? attachRouting(undecided, routed.routing) : undecided;
}

/** The error `transactWriteItems` raises for a cancelled transaction, on either path. */
function transactionCancelledError(fields: {
	transactionId: string;
	idempotencyToken?: string;
	results: CoordinatorOperationResultEncoded[];
	meta: FokosMeta;
}): FokosTransactionCancelledError {
	return new FokosTransactionCancelledError(TRANSACTION_CANCELLED_CODES.transaction_cancelled, {
		message: "transaction cancelled",
		attributes: {
			transactionId: fields.transactionId,
			...(fields.idempotencyToken === undefined ? {} : { idempotencyToken: fields.idempotencyToken }),
		},
		results: withAnswerMeta(fields.meta, () => fields.results.map(decodeOperationResult)),
		meta: fields.meta,
	});
}

function decodeOperationResult(res: CoordinatorOperationResultEncoded): TransactWriteOperationResult {
	if (res.outcome === "failed") {
		return {
			outcome: "failed",
			code: res.code,
			error_id: res.error_id,
			...(res.partitionIndex === undefined ? {} : { partitionIndex: res.partitionIndex }),
		};
	}
	if (res.outcome !== "rejected") {
		return { outcome: res.outcome };
	}
	return {
		outcome: "rejected",
		reason: decodeRejectionReason(res.reason),
		...(res.partitionIndex === undefined ? {} : { partitionIndex: res.partitionIndex }),
		...(res.itemOmitted ? { itemOmitted: res.itemOmitted } : {}),
	};
}

/** `transactGetItems` raises it when a requested item holds a pending write of an in-progress transaction. */
function pendingWriteError(meta: FokosMeta): FokosConflictError {
	return Object.assign(
		new FokosConflictError(CONFLICT_CODES.pending_write, { message: "an item has a pending write of an in-progress transaction" }),
		{ meta },
	);
}

/** Runs the body of a public method, and raises any error from it as a FokosError. */
async function withFokosErrors<T>(fn: () => Promise<T>): Promise<T> {
	try {
		return await fn();
	} catch (e) {
		// A partition attaches its routing to its error, and the public error names that partition. A
		// method that has more answers gave the error its `meta` and dropped the routing already.
		throw withMetaSoFar(e, NO_META);
	}
}

/**
 * Translates an internal condition that reached the public boundary into the code a client already
 * knows how to handle.
 *
 * With `repartition_not_cut_over`, the repartition protocol tells a target that its source still
 * owns the slice. A client has no repartitions in its vocabulary, and the condition means to it what
 * `partition_migrating` means: retry shortly. The internal code stays in `attributes.runtimeCode`,
 * and the error keeps its original `error_id`, so one log line still joins the two ends.
 */
function mapInternalErrorToPublic(err: FokosError): FokosError {
	if (err.code !== SHARDING_UNAVAILABLE_CODES.repartition_not_cut_over.code) {
		return err;
	}
	const mapped = new FokosUnavailableError(SHARDING_UNAVAILABLE_CODES.partition_migrating, {
		message: "partition split in progress, please retry later",
		error_id: err.error_id,
		cause: err.cause,
		attributes: { ...err.attributes, runtimeCode: err.code },
	});
	// The routing is an own property of the error object, so a new object loses it. It must move with
	// the mapping. This code would otherwise be the only one that reaches a client with no meta.
	const routed = routedError(err);
	return routed ? attachRouting(mapped, routed.routing) : mapped;
}

/**
 * The options of a FokosDB client. `table` holds the identity of the table, and every client of the
 * table must give the same values. The other options can change between deploys.
 */
export type FokosDBOptions = FokosTableOptions & {
	/**
	 * Runs a transaction whose items are all owned by ONE partition against that partition directly,
	 * in a single round trip, instead of through a transaction coordinator. Defaults to true.
	 *
	 * It is an execution strategy, not a semantic: both paths give the same answer, so it belongs
	 * here and not on the per-call options. Set it to false to force every transaction through the
	 * coordinator.
	 */
	singlePartitionFastPath?: boolean;

	/**
	 * The retries of the client. `batchGetItems` and `batchWriteItems` do not retry: they give the keys
	 * and the items to send again in their result.
	 */
	retry?: FokosDBRetryOptions;

	/**
	 * How long a call is sent again while its partition or coordinator answers `partition_migrating`,
	 * because it splits, or `protocol_version_unsupported`, because it does not read the protocol level of
	 * the call, for example during a deploy that skips a level. The partition or the coordinator refuses
	 * the call before it runs, so a call again is safe for a read and for a write. It must stay longer than the `fallbackAlarmMs` of the runtime of
	 * the partitions and the coordinators (default 5,000 ms), so that an import that a crash stopped can
	 * finish inside it. The client cannot read that setting. Default: 15,000 ms.
	 */
	partitionMigratingRetryDeadlineMs?: number;

	/**
	 * Reads the topology of the table when the table has a `topologyEntrypoint`, so each request enters
	 * at the deepest known partition. False: the client sends no topology fetch, reads no topology, and
	 * each request enters at a root. The partitions and the coordinators do not read this option.
	 * Default: true.
	 */
	useTopologyCache?: boolean;
	/** The age of a cached topology that starts a refresh, in milliseconds. Default: 10,000. */
	topologyRefreshMs?: number;
	/** The time after which a topology refresh that did not end can start again, in milliseconds. Default: 30,000. */
	topologyRefreshTimeoutMs?: number;

	/**
	 * The base seed of the routingHashes of the deployment. Every shard group of the deployment uses the
	 * seed that comes from this value. It is not a secret and it does not protect data. Every client and every
	 * Durable Object class of the deployment (`fokosConfig()`) must give the same value, or none. Every
	 * stored routingHash depends on it, so it must never change: a deployment that wants another value
	 * starts on new namespaces or will get new DOs for the new seed and manual data transfer would be
	 * required.
	 * It must not be an empty string. Default: none.
	 */
	routingHashBaseSeed?: string;
	/**
	 * The clock, the timers, and the random values of the client: its transaction IDs, its deadlines,
	 * and its retry backoff. Default: `systemPlatform`.
	 */
	platform?: FokosPlatform;
};

/**
 * `FokosDBOptions` with the defaults of the client applied. The object, its `table` and its `retry` are
 * frozen. The other nested objects are the objects of the caller's options.
 */
export type FokosDBResolvedOptions = Readonly<
	Omit<FokosDBOptions, "table" | "singlePartitionFastPath" | "retry" | "partitionMigratingRetryDeadlineMs" | "platform"> & {
		table: FokosTableIdentity & { readonly coordinatorRootsN: number };
		singlePartitionFastPath: boolean;
		retry: Readonly<Required<FokosDBRetryOptions>>;
		partitionMigratingRetryDeadlineMs: number;
	}
>;

/** The retry options with the defaults applied, validated, and frozen. It throws `fokosdb_options_invalid` on a value that is not valid. */
export function resolveRetryOptions(retry: FokosDBRetryOptions | undefined): Readonly<Required<FokosDBRetryOptions>> {
	if (retry === undefined) {
		return DEFAULT_RETRY;
	}
	const resolved = {
		baseDelayMs: retry.baseDelayMs ?? DEFAULT_RETRY.baseDelayMs,
		maxDelayMs: retry.maxDelayMs ?? DEFAULT_RETRY.maxDelayMs,
		maxAttempts: retry.maxAttempts ?? DEFAULT_RETRY.maxAttempts,
	};
	validateRetryOptions(resolved);
	return Object.freeze(resolved);
}

const invalidOption = (option: string, value: number | string, message: string) =>
	new FokosValidationError(VALIDATION_CODES.fokosdb_options_invalid, { message, attributes: { option, value } });

/** Throws when an option is present and is not an integer of at least `min`. */
function checkIntegerOption(option: string, value: number | undefined, min: number): void {
	if (value !== undefined && (!Number.isSafeInteger(value) || value < min)) {
		throw invalidOption(option, value, `${option} must be an integer of at least ${min}`);
	}
}

function validateRetryOptions(retry: Required<FokosDBRetryOptions>): void {
	checkIntegerOption("retry.baseDelayMs", retry.baseDelayMs, 1);
	checkIntegerOption("retry.maxDelayMs", retry.maxDelayMs, 1);
	if (retry.baseDelayMs >= retry.maxDelayMs) {
		throw invalidOption("retry.baseDelayMs", retry.baseDelayMs, "retry.baseDelayMs must be less than retry.maxDelayMs");
	}
	checkIntegerOption("retry.maxAttempts", retry.maxAttempts, 1);
}

/** An explicit target, or a key target with the sort key of an item. */
type AdminTarget = PartitionTarget | (KeyTarget & { sortKey?: SortKey });

const adminInvalid = (message: string) => new FokosValidationError(SHARDING_VALIDATION_CODES.admin_repartition_invalid, { message });

/**
 * The client of one table. `Ops` lists the custom operations of the partition class of the table, for
 * `callPartition`. The default has none.
 */
export class FokosDB<Ops extends FokosCustomOperationSpec = Record<never, never>> implements FokosDBAPI {
	/**
	 * Type only, with no value at run time. It makes the type parameter checked: a client of a subset of
	 * the operations accepts this client, and a client with no operations or with other request types
	 * does not.
	 */
	declare private readonly customOperations?: { [K in keyof Ops]: (req: Ops[K]["req"]) => Ops[K]["res"] };
	#options: FokosDBResolvedOptions;
	/** The route context parts of the table, which every coordinator request carries. */
	#table: FokosDBTableConfig;
	/** The key size limits of the table, resolved once from its policy. */
	#limits: FokosDBLimits;
	readonly #platform: FokosPlatform;
	/** The partitions of the table. */
	#partitions: FokosShardingClient<FokosDBPolicy, PartitionOps>;
	/** The coordinator group of the table, `fokos.tc.<tableName>.<fp>`. */
	#coordinators: FokosShardingClient<FokosDBPolicy, CoordinatorOps>;
	/** The client of each GSI table, by index name. */
	#gsis = new Map<string, FokosShardingClient<FokosDBPolicy, PartitionOps>>();
	/** The routingHash seed resolver of the deployment, from `routingHashBaseSeed`. */
	#seedResolver: RoutingHashSeedResolver;
	#admin?: FokosDBAdmin;
	/** Finds each namespace of the table in `namespaces` of the options. */
	readonly #namespaces: FokosNamespaceResolver;

	/** The platform of this client. `FokosDBStd` uses it for the retry backoff. */
	get platform(): FokosPlatform {
		return this.#platform;
	}

	/** The retry options of this client, with the defaults applied. `FokosDBStd` uses them when its call gives no `retry`. */
	get retry(): Readonly<Required<FokosDBRetryOptions>> {
		return this.#options.retry;
	}

	/**
	 * The retry policy of one call. Make a new policy for each call, because it holds the deadline and
	 * the fault count of that call.
	 *
	 * A partition and a coordinator refuse a call with `partition_migrating` or
	 * `protocol_version_unsupported` before a handler runs, so the call applied nothing. The policy sends
	 * it again until `partitionMigratingRetryDeadlineMs`.
	 *
	 * With `transientFaults`, the policy also sends the call again after a transient fault of the
	 * runtime, up to `retry.maxAttempts` faults. A fault can come after the call applied, so only a read,
	 * or a write with a token that the coordinator stores, can take `transientFaults`.
	 */
	#retryPolicy(transientFaults: boolean): FokosRetryPolicy {
		const { baseDelayMs, maxDelayMs, maxAttempts } = this.#options.retry;
		const deadline = this.#platform.now() + this.#options.partitionMigratingRetryDeadlineMs;
		let faults = 0;
		return {
			shouldRetry: (err) =>
				FokosError.isCode(err, SHARDING_UNAVAILABLE_CODES.partition_migrating) ||
				FokosError.isCode(err, SHARDING_UNAVAILABLE_CODES.protocol_version_unsupported)
					? this.#platform.now() < deadline
					: transientFaults && isRuntimeRetryableError(err) && ++faults < maxAttempts,
			baseDelayMs,
			maxDelayMs,
		};
	}

	constructor(options: FokosDBOptions) {
		this.#platform = options.platform ?? systemPlatform;
		this.#table = createTableConfig(options);
		const { topology, rangeConfig, policy, policyVersion } = this.#table;
		// The default has the same maximum as the check below, so a large `rootTreesN` does not fail.
		this.#options = Object.freeze({
			...options,
			table: Object.freeze({
				...options.table,
				coordinatorRootsN:
					options.table.coordinatorRootsN ?? Math.min(TX_COORDINATORS_PER_ROOT_TREE * topology.rootTreesN, FOKOS_HASH_PARTITIONS_MAX),
			}),
			namespaces: Object.freeze({ ...options.namespaces }),
			singlePartitionFastPath: options.singlePartitionFastPath ?? true,
			// A client is made for each request, so the defaults are shared and not checked again.
			retry: resolveRetryOptions(options.retry),
			partitionMigratingRetryDeadlineMs: options.partitionMigratingRetryDeadlineMs ?? PARTITION_MIGRATING_RETRY_DEADLINE_MS,
		});
		checkIntegerOption("partitionMigratingRetryDeadlineMs", options.partitionMigratingRetryDeadlineMs, 1);
		this.#limits = resolveLimits(policy.limits);
		const { coordinatorRootsN } = this.#options.table;
		if (!Number.isInteger(coordinatorRootsN) || coordinatorRootsN < 1 || coordinatorRootsN > FOKOS_HASH_PARTITIONS_MAX) {
			throw new FokosValidationError(VALIDATION_CODES.num_tx_coordinators_invalid, {
				message: `coordinatorRootsN must be an integer between 1 and ${FOKOS_HASH_PARTITIONS_MAX}`,
				attributes: { coordinatorRootsN },
			});
		}
		if (!isValidRoutingHashBaseSeed(options.routingHashBaseSeed)) {
			throw invalidOption(
				"routingHashBaseSeed",
				String(options.routingHashBaseSeed),
				"routingHashBaseSeed must be a string that is not empty",
			);
		}
		this.#seedResolver = fokosDBRoutingHashSeedResolverOf(options.routingHashBaseSeed);
		checkIntegerOption("topologyRefreshMs", options.topologyRefreshMs, 0);
		checkIntegerOption("topologyRefreshTimeoutMs", options.topologyRefreshTimeoutMs, 1);
		// The policy holds the fingerprint of the namespace of each role, from the frozen copy of the
		// namespaces. A later change to the options object of the caller does not change a namespace.
		const { namespaces } = this.#options;
		this.#namespaces = (role, fingerprint) => {
			const ns: AnyDurableObjectNamespace | undefined = namespaces[role];
			if (ns === undefined || policy[NAMESPACE_FINGERPRINT_FIELDS[role]] !== fingerprint) {
				invariant(false, `fokos/client: the options give no ${role} namespace with the fingerprint ${fingerprint}`);
			}
			return ns;
		};
		// The coordinators take the topology of the table except its shard group and its number of roots:
		// the same hash split fan-out, and the same jurisdiction. The range config is not used, because
		// a coordinator has no range tree.
		const coordinatorTopology = {
			...topology,
			shardGroup: coordinatorShardGroup(topology, policy.nsFp),
			rootTreesN: coordinatorRootsN,
		};
		this.#partitions = new FokosShardingClient({
			topology,
			rangeConfig,
			policy,
			policyVersion,
			stub: (ctx, doName) => partitionStubByName(this.#namespaces, ctx, doName),
			routingHashSeedResolver: this.#seedResolver,
			platform: this.#platform,
			...this.#topologyCache({ topology, policy }, "nsFp"),
		});
		this.#coordinators = new FokosShardingClient({
			topology: coordinatorTopology,
			rangeConfig,
			policy,
			policyVersion,
			stub: (ctx, doName) => txCoordinatorStubByName(this.#namespaces, ctx, doName),
			routingHashSeedResolver: this.#seedResolver,
			platform: this.#platform,
			...this.#topologyCache({ topology: coordinatorTopology, policy }, "nsTxFp"),
		});
	}

	/**
	 * The topology cache options of the shard group of `ctx`, or an empty object when the table does
	 * not use the cache. `binding` selects the namespace that holds the shard group. Each client reads the
	 * topology of its own shard group from its own admin Durable Object. The imported `waitUntil`
	 * extends the request that runs a refresh, in a Worker and in a Durable Object.
	 */
	#topologyCache(ctx: FokosDBStubContext, binding: DataNamespaceKey): { topologyCache?: FokosTopologyCacheOptions } {
		if (this.#options.useTopologyCache === false) {
			return {};
		}
		const topologyCache = topologyCacheFor(ctx, binding, waitUntil, this.#platform, {
			refreshMs: this.#options.topologyRefreshMs,
			refreshTimeoutMs: this.#options.topologyRefreshTimeoutMs,
		});
		return topologyCache === undefined ? {} : { topologyCache };
	}

	/**
	 * The read view of the GSI `indexName`, a `targetId` of a GSI target of the `FokosDBMaterializationDO` of the
	 * table. A `sortKeyCondition` applies to the GSI sort key. An entry has the GSI keys and the keys of
	 * its base item. Throws `gsi_index_name_invalid` when `indexName` is empty or has a `~`.
	 */
	gsi(indexName: string): FokosGsi {
		validateGsiIndexName(indexName);
		return {
			queryItems: (async (opts: QueryItemsOptions) =>
				await withFokosErrors(async () => await this.#queryItems(opts, this.#gsiClient(indexName)))) as FokosGsi["queryItems"],
			scanItems: (async (opts: GsiScanItemsOptions) =>
				await withFokosErrors(async () => await this.#scanItems(opts, this.#gsiClient(indexName)))) as FokosGsi["scanItems"],
		};
	}

	#gsiClient(indexName: string): FokosShardingClient<FokosDBPolicy, PartitionOps> {
		let client = this.#gsis.get(indexName);
		if (client === undefined) {
			const table = gsiTableConfig(this.#table, indexName);
			client = new FokosShardingClient({
				...table,
				stub: (ctx, doName) => partitionStubByName(this.#namespaces, ctx, doName),
				routingHashSeedResolver: this.#seedResolver,
				platform: this.#platform,
				// The GSI partitions report their splits to the admin of the GSI shard group.
				...this.#topologyCache(table, "nsFp"),
			});
			this.#gsis.set(indexName, client);
		}
		return client;
	}

	/** The options of this client, with the defaults applied. */
	options(): FokosDBResolvedOptions {
		return this.#options;
	}

	// Each public method wraps its body, so every error that leaves FokosDB is a FokosError.

	// `T` types the json value of the old item, as in `getItem`.
	async putItem<T = never>(opts: PutItemOptions): Promise<PutItemResult<T>> {
		return (await withFokosErrors(async () => await this.#putItem(opts))) as PutItemResult<T>;
	}

	// `T` types the json value or the projected record of the result. The store holds opaque data, so
	// the library cannot check `T`: it is the caller's own statement about what the item holds.
	async getItem<T = never>(opts: GetItemProjectedOptions): Promise<GetItemProjectedResult<T>>;
	async getItem<T = never>(opts: GetItemOptions & { projection?: undefined }): Promise<GetItemResult<T>>;
	async getItem<T = never>(opts: GetItemOptions): Promise<GetItemResult<T> | GetItemProjectedResult<T>>;
	async getItem<T = never>(opts: GetItemOptions): Promise<GetItemResult<T> | GetItemProjectedResult<T>> {
		return (await withFokosErrors(async () => await this.#getItem(opts))) as GetItemResult<T> | GetItemProjectedResult<T>;
	}

	async deleteItem<T = never>(opts: DeleteItemOptions): Promise<DeleteItemResult<T>> {
		return (await withFokosErrors(async () => await this.#deleteItem(opts))) as DeleteItemResult<T>;
	}

	/**
	 * Applies an update expression to one item, and creates the item when it is absent. It is not
	 * transactional, and it is not idempotent: the client sends it again only after a refusal that the
	 * partition answers before it writes. `T` types the json value of `item`, as in `getItem`.
	 */
	async updateItem<T = never>(opts: UpdateItemOptions & { returnValues: "all_new" }): Promise<UpdateItemResult<T> & { item: ReadItem<T> }>;
	async updateItem<T = never>(opts: UpdateItemOptions): Promise<UpdateItemResult<T>>;
	async updateItem<T = never>(opts: UpdateItemOptions): Promise<UpdateItemResult<T>> {
		return (await withFokosErrors(async () => await this.#updateItem(opts))) as UpdateItemResult<T>;
	}

	/**
	 * Runs the custom operation `operation` on the one partition that owns the route key, and returns the
	 * value of its handler. The partition class declares the operation in `fokosCustomOperations()`, and
	 * the type parameter `Ops` of this client checks the name, the request, and the value:
	 *
	 * ```ts
	 * const db = new FokosDB<AppOps>(options);
	 * const { value } = await db.callPartition({ operation: "incrementCounter", hashKey: "user#1", request: { by: 1 } });
	 * ```
	 *
	 * The client sends the call again only after `partition_migrating` or `protocol_version_unsupported`,
	 * which the partition answers before the handler runs. A custom operation can write, so no other error
	 * sends it again.
	 */
	async callPartition<K extends keyof Ops & string>(opts: CallPartitionOptions<Ops, K>): Promise<CallPartitionResult<Ops[K]["res"]>> {
		return (await withFokosErrors(async () => await this.#callPartition(opts))) as CallPartitionResult<Ops[K]["res"]>;
	}

	async transactWriteItems(opts: TransactWriteItemsOptions): Promise<TransactWriteItemsResult> {
		return await withFokosErrors(async () => await this.#transactWriteItems(opts));
	}

	// `Ts` types each item by position, so one request can read unrelated items and answer each with its
	// own type. The store holds opaque data, so the library cannot check `Ts`: it is the caller's own
	// statement about what each item holds.
	async transactGetItems<Ts extends readonly unknown[] = never[]>(
		opts: NoInfer<TransactGetItemsOptions<Ts>>,
	): Promise<TransactGetItemsResult<Ts>> {
		return (await withFokosErrors(async () => await this.#transactGetItems(opts))) as TransactGetItemsResult<Ts>;
	}

	async queryItems<T = never>(opts: QueryItemsProjectedOptions): Promise<QueryItemsProjectedResult<T>>;
	async queryItems<T = never>(opts: QueryItemsOptions & { projection?: undefined }): Promise<QueryItemsResult<T>>;
	async queryItems<T = never>(opts: QueryItemsOptions): Promise<QueryItemsResult<T> | QueryItemsProjectedResult<T>>;
	async queryItems<T = never>(opts: QueryItemsOptions): Promise<QueryItemsResult<T> | QueryItemsProjectedResult<T>> {
		return (await withFokosErrors(async () => await this.#queryItems(opts))) as QueryItemsResult<T> | QueryItemsProjectedResult<T>;
	}

	/**
	 * Deletes the items that `queries` select and that `filter` accepts, one page for each call. A page
	 * evaluates at most `limit` candidates and 100 MiB of items. Send the `cursor` of each page in the next
	 * call until a page has none, or use `FokosDBStd.deleteAllByQuery`. The items of one partition visit are
	 * deleted together, and a page is not atomic across partitions.
	 *
	 * A page also stops, with a cursor, at an item that a transaction holds, or at a partition that fails.
	 * When it stops there before any progress, the method throws the error, and the caller can send the same
	 * page again.
	 *
	 * The client does not send a page again after a fault of the runtime, because the partition can have
	 * deleted items before the fault. A caller that sends the page again accepts two effects. The counts do
	 * not include the items of the lost answer. And the first call can still arrive late, and delete a
	 * matching item that the application created after it. A filter with an upper limit, for example on a
	 * creation time, prevents the second effect.
	 */
	async deleteItemsByQuery(opts: DeleteItemsByQueryOptions): Promise<DeleteItemsByQueryResult> {
		return await withFokosErrors(async () => await this.#deleteItemsByQuery(opts));
	}

	async scanItems<T = never>(opts: ScanItemsProjectedOptions): Promise<QueryItemsProjectedResult<T>>;
	async scanItems<T = never>(opts: ScanItemsOptions & { projection?: undefined }): Promise<ScanItemsResult<T>>;
	async scanItems<T = never>(opts: ScanItemsOptions): Promise<ScanItemsResult<T> | QueryItemsProjectedResult<T>>;
	async scanItems<T = never>(opts: ScanItemsOptions): Promise<ScanItemsResult<T> | QueryItemsProjectedResult<T>> {
		return (await withFokosErrors(async () => await this.#scanItems(opts))) as ScanItemsResult<T> | QueryItemsProjectedResult<T>;
	}

	/**
	 * Reads 0 to 1,000 items by key, and answers each key in request order. It is not a snapshot across
	 * partitions, and it does not retry: send `unprocessedKeys` again, with the `projection` and the
	 * `maxResponseBytes` of the request, or use `FokosDBStd.batchGetItemsWithRetry`. Only a request that is
	 * not valid throws.
	 * `Ts` types each item by position, as `transactGetItems` does. The library cannot check `Ts`: it is the
	 * caller's own statement about what each item holds.
	 */
	async batchGetItems<Ts extends readonly unknown[] = never[]>(opts: NoInfer<BatchGetItemsOptions<Ts>>): Promise<BatchGetItemsResult<Ts>> {
		return (await withFokosErrors(async () => await this.#batchGetItems(opts))) as BatchGetItemsResult<Ts>;
	}

	/**
	 * Puts or deletes 0 to 1,000 items, and answers each operation in request order. It is not atomic, and
	 * it does not retry: send `unprocessedItems` again, or use `FokosDBStd.batchWriteItemsWithRetry`. Only a
	 * request that is not valid throws, because after the first RPC an error for the whole call could
	 * not say which items applied.
	 */
	async batchWriteItems(opts: BatchWriteItemsOptions): Promise<BatchWriteItemsResult> {
		return await withFokosErrors(async () => await this.#batchWriteItems(opts));
	}

	/**
	 * WARNING: This operation is experimental, incomplete, destructive, and irreversible.
	 *
	 * A proper exhaustive delete workflow will be provided in a future version.
	 *
	 * Deletes all the Durable Objects of the table, and resets its topology in the admin Durable Objects.
	 * Stops at the first failure. A partial destroy stays partial, and a later call continues it.
	 *
	 * Limitation: a new table with the same name on the same partition namespace uses the same admin Durable
	 * Objects and the same topology cache entries. For a short time after the destroy, a topology cache
	 * (in an isolate and in Workers Cache) can still give hints for partitions that the destroy deleted.
	 * A read or a write of the new table falls back to the root after a hint misses. A transaction that a
	 * coordinator drives has no such fallback, so a participant with a deleted partition as its hint
	 * cancels the transaction. To prevent this, wait for the cache times to end (`max-age` 10 s and
	 * `stale-while-revalidate` 600 s of Workers Cache, `topologyRefreshMs` of the isolate cache) before
	 * you use the same table name again, or use a new table name.
	 */
	async destroy(): Promise<{ ok: true }> {
		return await withFokosErrors(async () => await this.#destroy());
	}

	/** The operator API of the table. An admin repartition is permanent, the same as an automatic one. */
	get admin(): FokosDBAdmin {
		return (this.#admin ??= {
			repartition: async (req) => await withFokosErrors(async () => await this.#repartition(req)),
			repartitionStatus: async (target) => await withFokosErrors(async () => await this.#repartitionStatus(target)),
		});
	}

	async #repartition(req: RepartitionRequest): Promise<RepartitionResult> {
		let target: AdminTarget;
		let item = false;
		switch (req.kind) {
			case "hash_split":
				target = req.target;
				break;
			case "key_promotion":
				target = { hashKey: req.hashKey };
				break;
			case "range_split":
				target = req.target;
				item = true;
				break;
			default:
				throw adminInvalid(`the repartition kind ${String((req as { kind: unknown }).kind)} is not known`);
		}
		const { client, at } = this.#adminTarget(target, item);
		// The policy does not retry a transient fault. The partition can queue the row before the fault, and
		// a second split by key can then split a child of the first split.
		const { ref, ...result } = await client.sendAdmin(
			"requestRepartition",
			{ at, repartition: req.kind, origin: "admin" },
			{ retry: this.#retryPolicy(false) },
		);
		return { ...result, kind: req.kind, partitionId: ref.partitionId } as RepartitionResult;
	}

	async #repartitionStatus(target: StatusTarget): Promise<RepartitionStatus> {
		const item = "hashKey" in target && target.sortKey !== undefined;
		const { client, at } = this.#adminTarget(target, item);
		const status = await client.sendAdmin("repartitionStatus", { at }, { retry: this.#retryPolicy(true) });
		if (status === null) {
			invariant(at.kind === "partition", "fokos/client: only a partition target can be not found");
			return { exists: false, partitionId: at.ref.partitionId };
		}
		return publicStatus(status);
	}

	/**
	 * The sharding client and the `at` of a target. The `group` of an explicit target selects its shard
	 * group. A key target is in the data shard group: the owner of its item when `item`, else its hash leaf. An
	 * unknown `group`, or a key target in the coordinator shard group, throws `admin_repartition_invalid`,
	 * because the request would then go to another partition than the caller wants.
	 */
	#adminTarget(target: AdminTarget, item: boolean) {
		const group: unknown = (target as { group?: unknown }).group;
		const key = "hashKey" in target;
		if (group !== undefined && group !== "data" && (group !== "coordinators" || key)) {
			throw adminInvalid(`the shard group ${JSON.stringify(group)} does not take this target`);
		}
		if (!key) {
			const client = group === "coordinators" ? this.#coordinators : this.#partitions;
			return { client, at: { kind: "partition", ref: adminTargetRef(client.shardGroup, target) } as const };
		}
		validateItemKeys(target.hashKey, target.sortKey);
		const hashKey = encodeHashKey(target.hashKey, this.#limits);
		const expected = target.expectedPartitionId === undefined ? {} : { expectedPartitionId: target.expectedPartitionId };
		const at: FokosAdminTarget = item
			? { kind: "item_owner", hashKey, sortKey: encodeSortKey(target.sortKey, this.#limits), ...expected }
			: { kind: "hash_leaf", hashKey, ...expected };
		return { client: this.#partitions, at };
	}

	async #putItem(opts: PutItemOptions): Promise<PutItemResult> {
		const request = putItemRequest(opts, this.#limits);
		const { hashKey, sortKey } = request;
		const { value: res, routing } = await this.#partitions.call(
			"apiPutItem",
			{ kind: "item", key: { hashKey, sortKey } },
			request,
			// A fault can come after the put applied, so only a refusal sends it again.
			{ retry: this.#retryPolicy(false) },
		);
		const meta = singleMeta(res.partitions, routing);
		if (res.outcome === "rejected") {
			throw conditionCheckError(opts, res, meta);
		}
		return { ...withAnswerMeta(meta, () => writeImageItem(opts, res.old)), version: res.version, meta };
	}

	async #getItem(opts: GetItemOptions): Promise<GetItemResult | GetItemProjectedResult> {
		const { request, names } = getItemRequest(opts, this.#limits);
		const { hashKey, sortKey } = request;
		const { value: res, routing } = await this.#partitions.call("apiGetItem", { kind: "item", key: { hashKey, sortKey } }, request, {
			retry: this.#retryPolicy(true),
		});
		const meta = singleMeta(res.partitions, routing);
		return withAnswerMeta(meta, () => ({ ...getItemAnswer(opts, res, names), meta }) as GetItemResult | GetItemProjectedResult);
	}

	async #callPartition(opts: {
		operation: string;
		hashKey: HashKey;
		sortKey?: SortKey;
		request: unknown;
	}): Promise<CallPartitionResult<unknown>> {
		validateItemKeys(opts.hashKey, opts.sortKey);
		const hashKey = encodeHashKey(opts.hashKey, this.#limits);
		const sortKey = encodeSortKey(opts.sortKey, this.#limits);
		const { value: res, routing } = await this.#partitions.call(
			"apiCustom",
			{ kind: "item", key: { hashKey, sortKey } },
			{ name: opts.operation, route: { kind: "key", hashKey, sortKey }, req: opts.request },
			{ retry: this.#retryPolicy(false) },
		);
		return { value: res.value, meta: singleMeta(res.partitions, routing) };
	}

	async #deleteItem(opts: DeleteItemOptions): Promise<DeleteItemResult> {
		const request = deleteItemRequest(opts, this.#limits);
		const { hashKey, sortKey } = request;
		const { value: res, routing } = await this.#partitions.call(
			"apiDeleteItem",
			{ kind: "item", key: { hashKey, sortKey } },
			request,
			// A fault can come after the delete applied, so only a refusal sends it again.
			{ retry: this.#retryPolicy(false) },
		);
		const meta = singleMeta(res.partitions, routing);
		if (res.outcome === "rejected") {
			throw conditionCheckError(opts, res, meta);
		}
		return { ...withAnswerMeta(meta, () => writeImageItem(opts, res.old)), deleted: res.deleted, meta };
	}

	async #updateItem(opts: UpdateItemOptions): Promise<UpdateItemResult> {
		const request = updateItemRequest(opts, this.#limits);
		const { hashKey, sortKey } = request;
		const { value: res, routing } = await this.#partitions.call(
			"apiUpdateItem",
			{ kind: "item", key: { hashKey, sortKey } },
			request,
			// A fault can come after the update applied, so only a refusal sends it again.
			{ retry: this.#retryPolicy(false) },
		);
		const meta = singleMeta(res.partitions, routing);
		if (res.outcome === "rejected") {
			throw conditionCheckError(opts, res, meta);
		}
		return { ...withAnswerMeta(meta, () => writeImageItem(opts, res.old ?? res.new)), version: res.version, meta };
	}

	async #transactWriteItems(opts: TransactWriteItemsOptions): Promise<TransactWriteItemsResult> {
		const executionMode = validateExecutionMode(opts.executionMode);
		if (opts.clientRequestToken !== undefined) {
			validateClientRequestToken(opts.clientRequestToken);
		}

		// Encode each put, and check each condition and each update, once at this boundary. Each operation
		// keeps its expression trees. A `data` field set on a non-put by a non-TypeScript caller stays
		// present so validation rejects it.
		const prepared = opts.items.map((item) => {
			validateCondition(item.condition);
			if (item.operation === "update") {
				validateTtlAt(item.ttlAt, "transactWriteItems");
				withExpressionErrors(() => validateUpdateExpression(item.update));
				return item;
			}
			if (item.operation !== "put") {
				return item;
			}
			validateTtlAt(item.ttlAt, "transactWriteItems");
			return { ...item, ...encodeItemData(item.data) };
		});
		// Validation encodes each key exactly once and hands the canonical bytes back in input order.
		const keys = validateTransactWriteOperations(prepared, this.#limits, executionMode);
		const items: TCWriteOperation[] = prepared.map((item, i) => {
			const { hashKey, sortKey } = keys[i];
			return { ...item, opIndex: i, hashKey, sortKey };
		});

		if (!opts.clientRequestToken) {
			// A transaction that carries a client request token does not use this path: an idempotent replay
			// is answered from the coordinator's ledger, and a partition keeps no record of finished
			// transactions.
			//
			// TODO: give the partition its own completed-transaction-token storage. Once a partition can
			// recognise a token it has already executed and return that outcome, this restriction lifts and
			// token-bearing single-partition transactions can take the same single round trip.
			const fastPathResult = await this.#writeSingleShotFastPath(items);
			if (fastPathResult) {
				return fastPathResult;
			}
		}

		// The token is the route key of the coordinator, so a request always carries one.
		const idempotencyToken = opts.clientRequestToken ?? this.#platform.randomId();

		// A coordinator answers `partition_migrating` while it splits: its root forwards the request to
		// the child that owns the token, and that child refuses it until its import is complete. A
		// transient fault can hide a transaction that the coordinator stored. The request carries the
		// token, so a retry finds the stored transaction and continues it, and never starts a second one.
		// The TC response carries no keys — nothing to decode at this boundary, unlike every other
		// method here. See TransactWriteItemsResult.
		let answer: FokosCallResult<CoordinatorOps["initiateWrite"]["res"]>;
		try {
			answer = await this.#coordinators.call(
				"initiateWrite",
				{ kind: "hash_key", hashKey: encodeHashKey(idempotencyToken, this.#limits) },
				{ clientRequestToken: idempotencyToken, table: this.#table, items, executionMode },
				{ retry: this.#retryPolicy(true) },
			);
		} catch (e) {
			throw coordinatorError(e, idempotencyToken);
		}
		const { value: encoded, routing } = answer;
		// The participant answers of this request, and the coordinator that answered it.
		const coordinator = routing.servedBy.find((node) => node.role === "executed") ?? routing.servedBy[0];
		const meta: FokosMeta = { ...encoded.meta, ...(coordinator ? { txCoordinator: routeNodeMeta(coordinator) } : {}) };
		// The outcome is the driver's, not the caller's: a committed transaction is the only value this
		// method returns, and a cancelled one raises instead.
		if (encoded.outcome === "committed") {
			return { transactionId: encoded.transactionId, idempotencyToken: encoded.idempotencyToken, meta };
		}
		throw transactionCancelledError({ ...encoded, meta });
	}

	/**
	 * One round trip to the owning partition when it owns every item, which applies the whole set
	 * atomically. Returns null when the fast path does not apply, so the caller runs the coordinator
	 * path: the option is off, the transaction carries a token, the client hint says the items span
	 * partitions, or the partition itself answered `not_applicable` because they do.
	 *
	 * `transactionId` is generated here, as the coordinator would generate it. Nothing on this path
	 * stores it, so the result and the errors of this path have no `idempotencyToken`: a second send of
	 * the same write runs it again.
	 */
	async #writeSingleShotFastPath(items: TCWriteOperation[]): Promise<TransactWriteItemsResult | null> {
		if (!this.#options.singlePartitionFastPath) {
			return null;
		}

		// A hint only: a split or a promotion below the entry can still spread the items over several
		// partitions. The partition then answers `not_applicable`.
		const entries = this.#partitions.plan(items.map(itemSpan));
		if (entries.length !== 1) {
			return null;
		}

		const transactionId = this.#platform.randomId();
		const request = { items };

		let answer: FokosCallResult<SingleShotResponse>;
		try {
			// Nothing stores this transaction, and a fault can come after it applied, so only a refusal
			// sends it again.
			answer = await this.#partitions.send("txExecuteSingleShot", entries[0].ctx, request, { retry: this.#retryPolicy(false) });
		} catch (err) {
			// The partition does not throw after its apply commits, so an error that partition code raised
			// means nothing applied: the transaction cancelled, and that one partition owns every operation,
			// as the coordinator reports the same refusal of a prepare. A foreign error can be a reply lost
			// after the apply, so its outcome is unknown. The error has no answer list, so its one entry is
			// the partition that raised it, and every operation names that entry.
			const routed = routedError(err);
			if (routed && !FokosError.isCode(routed, CORE_INTERNAL_CODES.foreign_error)) {
				dropCallCost(routed);
				throw transactionCancelledError({
					transactionId,
					results: items.map(() => ({
						outcome: "failed",
						code: routed.code,
						error_id: routed.error_id,
						partitionIndex: 0,
					})),
					meta: withRaiser(NO_META, routed.routing),
				});
			}
			throw fastPathUndecided(err);
		}

		const { value: response } = answer;
		// No single partition owns every item. Nothing was written, so the coordinator path runs instead.
		if (response.outcome === "not_applicable") {
			return null;
		}
		const meta = answerMeta(response.partitions, answer.routing);
		if (response.outcome === "committed") {
			return { transactionId, meta };
		}
		// The one partition of the answer rejected each rejected operation.
		const results = response.results.map((r) => (r.outcome === "rejected" ? { ...r, partitionIndex: 0 } : r));
		throw transactionCancelledError({ transactionId, results, meta });
	}

	// The positional types of the public method are erased here: every item takes the same path, and only
	// the caller knows which type belongs to which position.
	async #transactGetItems(opts: { items: readonly TransactGetItemKey[] }): Promise<TransactGetItemsResult> {
		validateTransactGetItemCount(opts.items.length);
		// Each item is built explicitly, and it carries its projection only when the caller asked for one.
		// `names[i]` holds the output names of the projection of item `i`.
		const names: (readonly string[] | undefined)[] = [];
		const items: TransactionReadItem[] = opts.items.map((item) => {
			validateItemKeys(item.hashKey, item.sortKey);
			const hashKey = encodeHashKey(item.hashKey, this.#limits);
			const sortKey = encodeSortKey(item.sortKey, this.#limits);
			const { projection } = item;
			names.push(projection === undefined ? undefined : withExpressionErrors(() => validateProjectionExpression(projection)).names);
			return { hashKey, sortKey, ...(projection === undefined ? {} : { projection }) };
		});
		validateTransactGetItemKeys(items);

		// TODO: Make the two-phase driver location configurable. A global caller Worker can be far from the
		// data partitions, so a coordinator near those partitions can reduce repeated cross-region trips.
		const response = (await this.#readSnapshotFastPath(items)) ?? (await this.#readTransaction(items));

		// The public boundary — the single exit where the internal representation becomes the public one:
		// decode the KeyBytes back to public keys (the empty sentinel maps to an absent sortKey, same as
		// queryItems), parse json text once into a JsonValue, and drop the read-transaction bookkeeping
		// (maxDeletedV / hasPendingWrite) so callers never depend on it. Those two are meaningless in a
		// committed read regardless — the driver raises an error when any item has a pending write.
		return withAnswerMeta(response.meta, () => ({
			items: response.items.map((encoded, index) => {
				const { hasPendingWrite: _hasPendingWrite, partitionIndex, hashKey, sortKey, ...item } = encoded;
				const keys = {
					hashKey: KeyCodec.decode(hashKey),
					sortKey: sortKey.byteLength === 0 ? undefined : KeyCodec.decode(sortKey),
				};
				if (!item.found) {
					return { partitionIndex };
				}
				if (item.kind === "projected") {
					// items[i] answers request.items[i], so the names of the record come from the projection of that item.
					const itemNames = names[index];
					invariant(itemNames, "fokos/transactGetItems: projected result without a projection");
					return { item: { kind: "projected" as const, data: projectedItemFromWireRow(itemNames, item.projected) }, partitionIndex };
				}
				const { found: _found, ...value } = item;
				return { item: { ...keys, ...value, ...decodeItemData(value.kind, value.data) }, partitionIndex };
			}),
			meta: response.meta,
		}));
	}

	/**
	 * One round trip to the owning partition when every requested key resolves to it. Returns null
	 * when the fast path does not apply, so the caller runs the two-phase path: either the client hint
	 * says the keys span partitions, or the partition itself answered `not_applicable` because they do.
	 */
	async #readSnapshotFastPath(items: TransactionReadItem[]): Promise<InitiateReadResponseEncoded | null> {
		if (!this.#options.singlePartitionFastPath) {
			return null;
		}
		// A hint only, as on the write fast path.
		const entries = this.#partitions.plan(items.map(itemSpan));
		if (entries.length !== 1) {
			return null;
		}

		// Every error, a transport failure included, is the caller's, exactly as on the two-phase path.
		const { value: response, routing } = await this.#partitions
			.send("txReadSnapshot", entries[0].ctx, { items }, { retry: this.#retryPolicy(true) })
			.catch((err: unknown) => {
				throw responseTooLargeError(err);
			});
		// No single partition owns every key. Nothing was read, so the two-phase path runs instead.
		if (response.outcome === "not_applicable") {
			return null;
		}
		const meta = answerMeta(response.partitions, routing);
		if (response.outcome === "aborted") {
			throw pendingWriteError(meta);
		}
		// One partition answers for every key, so its list of one entry needs no join, and the items are
		// positional to the request.
		return { outcome: "committed", items: response.items.map((item) => ({ ...item, partitionIndex: 0 })), meta };
	}

	async #readTransaction(requestedItems: TransactionReadItem[]): Promise<InitiateReadResponseEncoded> {
		const transactionId = this.#platform.randomId();
		// Both phases send the same groups.
		const groups = this.#partitions.plan(requestedItems.map(itemSpan)).map(({ ctx, footprintIndexes }) => {
			const items = footprintIndexes.map((i) => requestedItems[i]);
			return { ctx, items };
		});
		const readPhase = (phase: "first" | "second") =>
			Promise.allSettled(
				groups.map(({ ctx, items }) =>
					this.#partitions.send(
						"txReadForTransaction",
						ctx,
						{ transactionId, items: phase === "first" ? items : items.map((item) => ({ ...item, projection: KEY_ONLY_PROJECTION })) },
						{ retry: this.#retryPolicy(true) },
					),
				),
			);

		// The entries of every answer of both phases, one for each partition. Each item changes its index
		// from the list of its answer to the joined list.
		const join = new PartitionMetaJoin();
		let forwardCount = 0;
		const meta = (): FokosMeta => ({ forwardCount, partitions: join.partitions });
		// A read applies nothing, so the error of a failed phase call is the answer, as the partition raised
		// it. The error has the entries of every answer so far.
		const settlePhase = (settled: Awaited<ReturnType<typeof readPhase>>): IndexedReadItemEncoded[] => {
			const flat: IndexedReadItemEncoded[] = [];
			let failed: PromiseRejectedResult | undefined;
			for (const r of settled) {
				if (r.status === "rejected") {
					failed ??= r;
					continue;
				}
				const { value, routing } = r.value;
				const answer = answerMeta(value.partitions, routing);
				forwardCount += answer.forwardCount;
				const indexes = answer.partitions.map((entry) => join.add(entry));
				flat.push(...value.items.map((item) => ({ ...item, partitionIndex: indexes[item.partitionIndex] })));
			}
			if (failed) {
				throw withMetaSoFar(responseTooLargeError(failed.reason), meta());
			}
			if (flat.some((item) => item.hasPendingWrite)) {
				throw pendingWriteError(meta());
			}
			return flat;
		};

		// Phase 1. Each partition holds to the response limit, but the answers together can go above it.
		const phase1Flat = settlePhase(await readPhase("first"));
		try {
			validateTransactResponseBytes(phase1Flat.reduce((sum, item) => sum + estimateReadItemBytes(item), 0));
		} catch (err) {
			throw withMetaSoFar(err, meta());
		}

		// Phase 2 — verify no concurrent mutations
		const phase2Flat = settlePhase(await readPhase("second"));

		// Did both phases observe the same committed state? An item found in both phases compares
		// `version` (the item's `v`). The `v` of a key never repeats in a partition, also after a delete
		// and a recreate, so a different `v` shows each write between the phases. Unlike a wall-clock
		// timestamp, it cannot miss two writes in the same millisecond. This is the LSN comparison of the
		// DynamoDB paper for its read transactions. An item absent in both phases compares
		// `maxDeletedV`, the `max_deleted_v` of the owner partition: a create and a delete between the
		// phases raise it. A delete of another item can also raise it, which is a false conflict. Item
		// timestamps are not compared.
		const sameCommittedState = (a: ReadForTransactionItemResultEncoded, b: ReadForTransactionItemResultEncoded): boolean => {
			if (a.found !== b.found) {
				return false;
			}
			if (a.found && b.found) {
				return a.version === b.version;
			}
			return !a.found && !b.found && a.maxDeletedV === b.maxDeletedV;
		};

		// Walk the REQUEST, not the replies: the response is positionally matched to request.items, so
		// the caller reads result[i] as the answer to items[i] instead of re-matching on keys. Neither
		// the partition grouping above nor the fan-out inside a FokosDBPartitionDO preserves order, so the
		// request order is restored here, once.
		//
		// Pair the two phases by key, not by position: FokosDBPartitionDO fans items out to child partitions and
		// flattens the replies, so result order is not request order. KeyPairMap is the ONE identity
		// primitive for a (hashKey, sortKey) pair — the same one commitLocal's keyset check uses. It
		// compares the key bytes.
		const phase1ByKey = new KeyPairMap<IndexedReadItemEncoded>();
		for (const r of phase1Flat) {
			phase1ByKey.set(r.hashKey, r.sortKey, r);
		}
		const phase2ByKey = new KeyPairMap<ReadForTransactionItemResultEncoded>();
		for (const r of phase2Flat) {
			phase2ByKey.set(r.hashKey, r.sortKey, r);
		}
		const items: IndexedReadItemEncoded[] = [];
		for (const requested of requestedItems) {
			const p1 = phase1ByKey.get(requested.hashKey, requested.sortKey);
			const p2 = phase2ByKey.get(requested.hashKey, requested.sortKey);
			// A requested key with no reply means a participant dropped it — never expected, and not
			// something to answer with a short array.
			invariant(p1 && p2, "a participant of a read transaction dropped a requested key");
			if (!sameCommittedState(p1, p2)) {
				throw Object.assign(
					new FokosConflictError(CONFLICT_CODES.read_conflict, {
						message: "a write changed an item between the two phases of the read",
						attributes: decodeItemKeys(requested.hashKey, requested.sortKey),
					}),
					{ meta: meta() },
				);
			}
			items.push(p1);
		}
		return { outcome: "committed", items, meta: meta() };
	}

	/** `gsi` is the client of a GSI table, or undefined for the base table. */
	async #queryItems(
		opts: QueryItemsOptions,
		gsi?: FokosShardingClient<FokosDBPolicy, PartitionOps>,
	): Promise<QueryItemsResult | GsiQueryItemsResult | QueryItemsProjectedResult> {
		const partitions = gsi ?? this.#partitions;
		const steps = queryItemsSteps(opts, this.#limits, gsi !== undefined);
		// Each leaf writes its own entry, so the cap of the route list cannot drop a leaf. Only a name can
		// be absent. The entries of the sub-queries follow in order, so the items stay in entry order.
		const pageMeta: QueryItemsResult["meta"]["partitions"] = [];
		let forwardCount = 0;
		// The first step checks the options, before any call.
		let step = steps.next();
		while (!step.done) {
			const { hashKey, interval, request } = step.value;
			let answer: FokosCallResult<PartitionOps["apiQueryItems"]["res"]>;
			try {
				answer = await partitions.call(
					"apiQueryItems",
					{ kind: "interval", interval: sortKeyStorageInterval(partitions.routingHashOf(hashKey), hashKey, interval) },
					request,
					// Each call sends again by itself, so a fault does not lose the answers of the calls before it.
					{ retry: this.#retryPolicy(true) },
				);
			} catch (e) {
				throw withMetaSoFar(e, { forwardCount, partitions: pageMeta });
			}
			const { value: rpcResult, routing } = answer;
			pageMeta.push(...answerMeta(rpcResult.partitions, routing).partitions);
			forwardCount += routing.forwardCount;
			step = withAnswerMeta({ forwardCount, partitions: pageMeta }, () => steps.next(rpcResult));
		}
		const { items, count, scannedCount, cursor, rowsReturned } = step.value;
		const meta: QueryItemsResult["meta"] = { forwardCount, partitions: pageMeta, rowsReturned };
		return { items, count, scannedCount, cursor, meta } as QueryItemsResult | QueryItemsProjectedResult;
	}

	async #deleteItemsByQuery(opts: DeleteItemsByQueryOptions): Promise<DeleteItemsByQueryResult> {
		const { queries, start, cursorAt, filter, budget } = deleteItemsByQueryPage(opts, this.#limits);
		const meta: DeleteItemsByQueryResult["meta"] = { forwardCount: 0, partitions: [] };
		const page: DeleteItemsByQueryResult = { deletedCount: 0, scannedCount: 0, meta };
		let hasProgress = false;
		for (let i = start.queryIdx; i < queries.length; i++) {
			const { hashKey, interval, direction } = queries[i];
			if (interval === null) {
				continue;
			}
			if (budget.exhausted) {
				return { ...page, cursor: cursorAt(i, null) };
			}
			let answer: FokosCallResult<PartitionOps["apiDeleteItemsByQuery"]["res"]>;
			try {
				answer = await this.#partitions.call(
					"apiDeleteItemsByQuery",
					{ kind: "interval", interval: sortKeyStorageInterval(this.#partitions.routingHashOf(hashKey), hashKey, interval) },
					{
						hashKey,
						interval,
						direction,
						remainingEvaluatedItems: budget.remainingEvaluatedItems,
						remainingEvaluatedBytes: budget.remainingEvaluatedBytes,
						remainingPartitionVisits: budget.remainingPartitionVisits,
						cursor: i === start.queryIdx ? start.inner : null,
						filter,
					},
					// A fault can come after the deletes applied, so only a refusal sends the call again.
					{ retry: this.#retryPolicy(false) },
				);
			} catch (e) {
				if (!hasProgress) {
					throw e;
				}
				// The next page starts at this query, and throws the error when its cause is still there.
				const { code, error_id } = FokosError.wrap(e);
				console.warn({
					message: "fokos/client: a later query of a delete by query failed, so the page ends before it",
					code,
					error_id,
					error: String(e),
				});
				return { ...page, cursor: cursorAt(i, null) };
			}
			const { value: res, routing } = answer;
			hasProgress = true;
			page.deletedCount += res.deletedCount;
			page.scannedCount += res.scannedCount;
			meta.forwardCount += routing.forwardCount;
			meta.partitions.push(...answerMeta(res.partitions, routing).partitions);
			// The answer has no items, so the page uses no response budget.
			budget.consume({ ...res, responseBytes: 0, items: [] });
			if (res.nextCursor !== null) {
				return { ...page, cursor: cursorAt(i, res.nextCursor) };
			}
		}
		return page;
	}

	/**
	 * One page of a scan. The page walks the storage order from one owned slice to the next: each step goes
	 * to the owner of its start position and answers with the start of the next slice. The page stops at a
	 * budget, at `MAX_PARTITION_VISITS_PER_PAGE` steps, or at the end of the table or the segment. A step
	 * sends again by the retry policy of the client. A step error that stays after the retries ends the
	 * page with no item: a step only reads, so the caller can send the page again.
	 * `gsi` is the client of a GSI table, or undefined for the base table.
	 */
	async #scanItems(
		opts: GsiScanItemsOptions,
		gsi?: FokosShardingClient<FokosDBPolicy, PartitionOps>,
	): Promise<ScanItemsResult | GsiQueryItemsResult | QueryItemsProjectedResult> {
		const partitions = gsi ?? this.#partitions;
		const { select, expressions, projectionNames, budget } = parseOptionsAndPrepareBudget(opts);
		const segment = scanSegmentOf(opts);
		if (opts.cursor !== undefined && opts.exclusiveStartKey !== undefined) {
			throw new FokosValidationError(VALIDATION_CODES.scan_start_key_with_cursor, {
				message: "a scan takes a cursor or an exclusiveStartKey, not both",
			});
		}
		const bounds = segmentBounds(segment);
		const fingerprint = scanFingerprint(partitions.shardGroup, segment);
		let resume: ScanResume = { pos: { routingHash: bounds.start }, inclusive: true };
		if (opts.cursor !== undefined) {
			resume = decodeScanCursor(opts.cursor, fingerprint, bounds);
		} else if (opts.exclusiveStartKey !== undefined) {
			const key = this.#scanStartKey(opts.exclusiveStartKey, gsi !== undefined);
			const routingHash = partitions.routingHashOf(key.hk);
			if (!inSegment(routingHash, bounds)) {
				throw new FokosValidationError(VALIDATION_CODES.scan_start_key_outside_segment, {
					message: "the hash key of exclusiveStartKey is outside the segment",
				});
			}
			resume = { pos: { routingHash, ...key }, inclusive: false };
		}
		const end = bounds.end === null ? null : { routingHash: bounds.end };

		const items: Array<QueryItemsResult["items"][number] | ProjectedReadItem> = [];
		const pageMeta: QueryItemsResult["meta"]["partitions"] = [];
		let count = 0;
		let scannedCount = 0;
		let rowsReturned = 0;
		let forwardCount = 0;
		// The position where the next call starts, inclusive. An exclusive start begins at the position
		// after it: no key is between a key and `KeyCodec.after` of it.
		let next: FokosStoragePosition | null = resume.inclusive ? resume.pos : positionAfter(resume.pos);
		// Each call walks the part of the interval inside the deepest known hash partition of `next`, from
		// `next`, so it enters at the partition that serves it. It ends at a budget, at the visit budget, at
		// the limit of its plan, or at the end of the part.
		for (let calls = 0; next !== null && !budget.exhausted && calls < MAX_PARTITION_VISITS_PER_PAGE; calls++) {
			const start: FokosStoragePosition = next;
			const knownEnd = partitions.knownHashPartitionEnd(asRoutingHash(start.routingHash));
			const partEnd = end === null || (knownEnd !== null && compareStorageKeys(knownEnd, end) < 0) ? knownEnd : end;
			let answer: FokosCallResult<PartitionOps["apiScanItems"]["res"]>;
			try {
				answer = await partitions.call(
					"apiScanItems",
					{ kind: "interval", interval: { start, end: partEnd } },
					{
						start,
						end: partEnd,
						remainingEvaluatedItems: budget.remainingEvaluatedItems,
						remainingEvaluatedBytes: budget.remainingEvaluatedBytes,
						remainingResponseBytes: budget.remainingResponseBytes,
						remainingPartitionVisits: budget.remainingPartitionVisits,
						allowOversizedFirstItem: budget.allowOversizedFirstItem,
						select,
						plan: expressions,
					},
					// Each call sends again by itself, so a fault does not lose the answers of the calls before it.
					{ retry: this.#retryPolicy(true) },
				);
			} catch (e) {
				throw withMetaSoFar(e, { forwardCount, partitions: pageMeta });
			}
			const { value: step, routing } = answer;
			pageMeta.push(...answerMeta(step.partitions, routing).partitions);
			forwardCount += routing.forwardCount;
			count += step.count;
			scannedCount += step.scannedCount;
			rowsReturned += step.rowsReturned;
			if (select === "projection") {
				withAnswerMeta({ forwardCount, partitions: pageMeta }, () =>
					appendPageItems(items, step.items, projectionNames, gsi !== undefined),
				);
			}
			budget.consume(step);
			if (step.budgetStopped) {
				// A budget stopped the call: the page ends where it stopped. A row that does not fit the
				// remaining bytes leaves the budget not exhausted, so the loop condition does not stop the page.
				next = step.next;
				break;
			}
			// The call read its part to the end, or the limit of its plan stopped it. After the last part, the
			// end of the segment or of the table, the scan is complete.
			next = step.next ?? (partEnd === end ? null : partEnd);
		}
		const cursor =
			next === null
				? undefined
				: encodeScanCursor(fingerprint, { pos: { ...next, routingHash: asRoutingHash(next.routingHash) }, inclusive: true });
		const meta: QueryItemsResult["meta"] = { forwardCount, partitions: pageMeta, rowsReturned };
		return { items, count, scannedCount, cursor, meta } as ScanItemsResult | QueryItemsProjectedResult;
	}

	/** The encoded key of a start key. A GSI start key names its position in the GSI: the stored GSI sort key. */
	#scanStartKey(key: NonNullable<GsiScanItemsOptions["exclusiveStartKey"]>, gsi: boolean): { hk: KeyBytes; sk: KeyBytes } {
		validateItemKeys(key.hashKey, key.sortKey);
		const hk = encodeHashKey(key.hashKey, this.#limits);
		const sk = encodeSortKey(key.sortKey, this.#limits);
		if (!gsi) {
			if (key.baseHashKey !== undefined || key.baseSortKey !== undefined) {
				throw new FokosValidationError(VALIDATION_CODES.scan_start_key_invalid, {
					message: "exclusiveStartKey of a table scan has no baseHashKey or baseSortKey",
				});
			}
			return { hk, sk };
		}
		if (key.baseSortKey !== undefined && key.baseHashKey === undefined) {
			throw new FokosValidationError(VALIDATION_CODES.scan_start_key_invalid, {
				message: "baseSortKey of exclusiveStartKey needs baseHashKey",
			});
		}
		if (key.baseHashKey !== undefined) {
			validateItemKeys(key.baseHashKey, key.baseSortKey);
		}
		const baseHk = key.baseHashKey === undefined ? KeyCodec.encodeOptional(undefined) : encodeHashKey(key.baseHashKey, this.#limits);
		return { hk, sk: gsiItemSortKey(sk, baseHk, encodeSortKey(key.baseSortKey, this.#limits)) };
	}

	/**
	 * Fences each materialization partition, which stops its target runner, and returns the GSI
	 * targets of the table: the union of the stored target lists.
	 */
	async #fenceMaterializations(materializations: FokosShardingClient<FokosDBPolicy, MaterializationOps>): Promise<string[]> {
		const ids = new Set<string>();
		for await (const node of materializations.walk()) {
			const stub = materializationStubByName(this.#namespaces, node.ctx, node.ctx.doName);
			await callFokosRpc(stub, "prepareDestroy", {
				protocol: FOKOS_PROTOCOL_LEVEL,
				rootContext: node.parent === null ? node.ctx : undefined,
			});
			for (const id of (await stub.fokosGsiTargetIds({ protocol: FOKOS_PROTOCOL_LEVEL })) ?? []) {
				ids.add(id);
			}
		}
		return [...ids];
	}

	// The positional types of the public method are erased here, as in `#transactGetItems`.
	async #batchGetItems(opts: {
		items: readonly BatchGetItemKey[];
		projection?: readonly ProjectionExpression[];
		maxResponseBytes?: number;
	}): Promise<BatchGetItemsResult> {
		const plan = batchGetItemsRequest(opts, this.#limits);
		if (opts.items.length === 0) {
			return { items: [], unprocessedKeys: [], meta: { forwardCount: 0, partitions: [] } };
		}
		const { items, maxResponseBytes } = plan;
		const parts = await this.#partitions.fanOut("apiBatchGetItems", items.map(itemSpan), (at) => ({
			items: at.map((i) => items[i]),
			...(opts.projection === undefined ? {} : { projection: opts.projection }),
			maxResponseBytes,
		}));
		return batchGetItemsResult(opts, plan, parts);
	}

	async #batchWriteItems(opts: BatchWriteItemsOptions): Promise<BatchWriteItemsResult> {
		const items = batchWriteItemsRequest(opts, this.#limits);
		if (opts.items.length === 0) {
			return { results: [], unprocessedItems: [], meta: { forwardCount: 0, partitions: [] } };
		}
		// No retry: a write whose answer is lost could then apply twice.
		const parts = await this.#partitions.fanOut("apiBatchWriteItems", items.map(itemSpan), (at) => ({ items: at.map((i) => items[i]) }));
		return batchWriteItemsResult(opts, parts);
	}

	async #destroy(): Promise<{ ok: true }> {
		// Coordinators first, partitions second. A transaction still in flight is driven BY a coordinator,
		// so wiping the coordinators stops the drivers before the data goes; the reverse order lets a live
		// coordinator commit into a partition that was just emptied and leave rows behind the traversal has
		// already passed. Every root and every child is wiped, not only the ones that hold rows: the
		// coordinator of a given idempotency token is not knowable from here.
		//
		// The client owns the traversal: the fence, the target order and the dedup.
		const { topology, policy } = this.#table;
		const fp = policy.nsFp;
		const adminOf = (shardGroup: string, binding: DataNamespaceKey, routingHash?: RoutingHash) =>
			topologyAdminAddress({ topology: { ...topology, shardGroup }, policy }, binding, routingHash);
		// The admin of a promoted routingHash is reset after its range tree is gone, while the fenced
		// partition that promoted it still links it. A destroy that stops before the reset finds the link
		// again.
		const resetPromoted = (shardGroup: string, binding: DataNamespaceKey) => async (_ref: FokosPartitionRef, promoted: RoutingHash[]) => {
			for (const routingHash of promoted) {
				const admin = adminOf(shardGroup, binding, routingHash);
				if (admin !== undefined) {
					await topologyAdminStub(this.#namespaces, admin, shardGroup).resetShardGroup({ protocol: FOKOS_PROTOCOL_LEVEL }, shardGroup);
				}
			}
		};
		await this.#coordinators.destroy({
			onDestroyed: (ref) => console.warn(`Destroyed transaction coordinator ${ref.doName}`),
			beforeDestroy: resetPromoted(coordinatorShardGroup(topology, fp), "nsTxFp"),
		});
		await this.#partitions.destroy({
			onDestroyed: (ref) => console.warn(`Destroyed partition DO ${ref.doName} (partitionId=${ref.partitionId})`),
			beforeDestroy: resetPromoted(topology.shardGroup, "nsFp"),
		});
		// Each writer goes before its receiver: the base partitions export to the materialization
		// partitions, and these write the GSI tables.
		// The materialization partitions are fenced first, so that no GSI write follows the destroy of a
		// GSI table, and they are deleted last, so that a destroy that stops halfway can read the GSI
		// targets again.
		// Each shard group of the table, with the namespace that holds it.
		const shardGroups: Array<[string, DataNamespaceKey]> = [
			[topology.shardGroup, "nsFp"],
			[coordinatorShardGroup(topology, fp), "nsTxFp"],
		];
		if (policy.nsMatFp !== undefined) {
			const materializations = new FokosShardingClient<FokosDBPolicy, MaterializationOps>({
				...materializationTableConfig(this.#table, fp),
				stub: (ctx, doName) => materializationStubByName(this.#namespaces, ctx, doName),
				routingHashSeedResolver: this.#seedResolver,
				platform: this.#platform,
			});
			const indexNames = await this.#fenceMaterializations(materializations);
			for (const indexName of indexNames) {
				await this.#gsiClient(indexName).destroy({
					onDestroyed: (ref) => console.warn(`Destroyed GSI partition DO ${ref.doName}`),
					beforeDestroy: resetPromoted(gsiShardGroup(topology, indexName), "nsFp"),
				});
			}
			await materializations.destroy({
				onDestroyed: (ref) => console.warn(`Destroyed materialization DO ${ref.doName}`),
				beforeDestroy: resetPromoted(materializationShardGroup(topology, fp), "nsMatFp"),
			});
			shardGroups.push(
				[materializationShardGroup(topology, fp), "nsMatFp"],
				...indexNames.map((indexName): [string, DataNamespaceKey] => [gsiShardGroup(topology, indexName), "nsFp"]),
			);
		}
		// The topology goes last: a partition that the traversal has not reached can still report a split.
		// A report that completed before the reset is ignored. The reset does not clear the topology caches,
		// so their old hints stay for a short time. `destroy()` tells the limitation.
		for (const [shardGroup, binding] of shardGroups) {
			const admin = adminOf(shardGroup, binding);
			if (admin !== undefined) {
				await topologyAdminStub(this.#namespaces, admin, shardGroup).resetShardGroup({ protocol: FOKOS_PROTOCOL_LEVEL }, shardGroup);
			}
		}

		return { ok: true };
	}
}

/** The segment of a scan request, after its checks. */
function scanSegmentOf(opts: { segment?: number; totalSegments?: number }): ScanSegment {
	const { segment, totalSegments } = opts;
	if (segment === undefined && totalSegments === undefined) {
		return null;
	}
	if (
		segment === undefined ||
		totalSegments === undefined ||
		!Number.isSafeInteger(totalSegments) ||
		totalSegments < 1 ||
		totalSegments > MAX_SCAN_SEGMENTS ||
		!Number.isSafeInteger(segment) ||
		segment < 0 ||
		segment >= totalSegments
	) {
		throw new FokosValidationError(VALIDATION_CODES.scan_segment_invalid, {
			message: `segment and totalSegments go together: totalSegments from 1 to ${MAX_SCAN_SEGMENTS}, and segment from 0 to totalSegments - 1`,
			attributes: { segment, totalSegments },
		});
	}
	return { segment, totalSegments };
}

/** The largest `totalSegments` of a scan. */
const MAX_SCAN_SEGMENTS = 1_000_000;
