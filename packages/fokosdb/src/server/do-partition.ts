import { systemPlatform, type FokosPlatform } from "../shared/platform.js";
import { DurableObject } from "cloudflare:workers";
import type {
	DataKind,
	OperationMetrics,
	QuerySelect,
	ReturnValues,
	ReturnValuesOnConditionCheckFailure,
	WirePartitionMeta,
} from "../shared/types.js";
import type { ConditionExpression, ProjectionExpression, QueryExpressions } from "../shared/expression/types.js";
import type { ProjectedWireRow } from "../shared/expression/projection.js";
import type {
	CancelRequest,
	CancelResponse,
	CommitRequest,
	CommitResponse,
	AdminForceResolveTransactionRequest,
	AdminForceResolveTransactionResponse,
	IndexedReadItemEncoded,
	ParticipantOperationResultEncoded,
	PrepareRequest,
	PrepareResponse,
	ReadForTransactionRequest,
	ReadForTransactionResponse,
	ReadSnapshotRequest,
	ReadSnapshotResponse,
	RejectionReasonEncoded,
	SingleShotRequest,
	SingleShotResponse,
	TransactionItemKey,
	TransactionPartitionsAnswer,
} from "../shared/transaction-wire-types.js";
import type { FokosPartitionIdentity, FokosPartitionRef } from "../sharding/route-context.js";
import {
	fokosDBRoutingHashSeedResolverOf,
	gsiIndexNameOf,
	isGsiShardGroup,
	materializationTableConfig,
	type FokosDBPolicy,
	type FokosDBRouteContext,
} from "../shared/partition-context.js";
import { identityDepth } from "../sharding/partition-id.js";
import { KeyCodec, type KeyBytes } from "../sharding/key-codec.js";
import type { RoutingHash, RoutingHashSeedResolver } from "../sharding/hash-primitives.js";
import type { SplitType } from "../sharding/types.js";
import invariant from "../shared/invariant.js";
import { estimateItemBytes, estimateProjectedRowBytes, estimateReadItemBytes } from "../shared/partition/item-wire-bytes.js";
import {
	PartitionStore,
	type ItemImageRead,
	type StoredItem,
	type ScanCursor,
	type PromotedKeyStatus,
	type QueryCandidateConsumer,
} from "../shared/partition/partition-store.js";
import type { RepartitionState } from "../sharding/sharding-store.js";
import {
	ownsByHashKey,
	parseCoordinatorRef,
	TransactionParticipant,
	type PromotionCandidate,
} from "../shared/partition/transaction-participant.js";
import { TtlExpiry } from "../shared/partition/ttl-expiry.js";
import { promotionFloor, SplitPlanner } from "../shared/partition/split-planner.js";
import { promotedRoutingHashOf } from "../sharding/repartition-slice.js";
import { resolvePartitionConfig, type PartitionDOConfig, type PartitionDOConfigOverrides } from "./host-config.js";
import { FokosMigrationHost } from "../shared/partition/fokos-migration-host.js";
import { FokosShardingRuntime } from "../sharding/runtime.js";
import { INIT_RETRY_ALARM_MS } from "../sharding/scheduler.js";
import type { FokosRuntimeConfigOverrides } from "../sharding/runtime-config.js";
import type {
	FokosEnvelope,
	FokosPartFailure,
	FokosPart,
	FokosLifecycle,
	FokosLocalCall,
	FokosOperations,
	FokosSpan,
	FokosVisit,
	FokosShardingHooks,
	FokosStorageInterval,
	FokosStoragePosition,
} from "../sharding/runtime-types.js";
import type { FokosImportState, FokosShardingAction, FokosShardingActions, FokosShardingRpc } from "../sharding/repartition-types.js";
import {
	clipToChildRange,
	cursorFallsInChild,
	isChildFullyBeforeCursor,
	makeBoundaryCursor,
	rangeIntersects,
	type SkInterval,
} from "../shared/query/sk-interval.js";
import { QueryPageBudget } from "../shared/query/page-budget.js";
import { sortKeyStorageInterval } from "../shared/query/sort-key-interval.js";
import { itemSpan, sortKeysOf } from "../sharding/storage-position.js";
import { createQueryPageCollector } from "../shared/query/query-collector.js";
import { getColoInfo, type ColoInfo } from "../shared/cf-utils.js";
import { materializationStubByName, partitionStubByName, tableFingerprint, txCoordinatorStubForParticipant } from "../shared/do-stubs.js";
import { FokosShardingClient } from "../sharding/client.js";
import { MaterializationExporter, type ExportCall, type ExportItemOutcome } from "../shared/partition/materialization-export.js";
import type { MaterializationOps } from "./materialization/do-materialization.js";
import { TopologyCacheMemo } from "../shared/topology-hooks.js";
import { adminOutboxFor } from "./admin-outbox.js";
import {
	ADMISSION_MARGIN,
	applyBatchImageCap,
	applyImageCap,
	conditionFailedReason,
	decodeItemKeys,
	IDEMPOTENCY_WINDOW_MS,
	MAX_PAYLOAD_BYTES_PER_BATCH,
	txOrderTimestampNow,
	validateTransactResponseBytes,
} from "../shared/transaction-limits.js";
import {
	CONFLICT_CODES,
	FokosConflictError,
	FokosError,
	FokosInternalError,
	FokosRoutingError,
	FokosUnavailableError,
	FokosValidationError,
	newErrorId,
	UNAVAILABLE_CODES,
	VALIDATION_CODES,
} from "../shared/errors.js";
import { CONDITION_CHECK_CODES } from "../shared/errors-operations.js";
import type { ConditionEvaluationResult } from "../shared/expression/runtime.js";
import { SHARDING_INTERNAL_CODES, SHARDING_ROUTING_CODES } from "../sharding/errors.js";
import { classifyBatchFailure } from "../shared/batch-failure.js";
import { mergeBatchParts, raiserPartition, withOffset, type BatchFailure } from "../shared/batch-merge.js";
import { fitBatchResponse } from "../shared/batch-response.js";
import { compareStorageKeys } from "../sharding/storage-position.js";
import { MAX_EVALUATED_BYTES_PER_PAGE } from "../shared/query/page-budget.js";
import { computeOnElements, computeOnItem, type ComputeMetrics } from "../shared/partition/graph-compute.js";
import { withExpressionErrors } from "../shared/errors-operations.js";
import type {
	GraphCompute,
	GraphComputed,
	GraphComputedRow,
	GraphContinuation,
	GraphStepAnswer,
	GraphStepGet,
	GraphStepQuery,
	GraphStepRead,
	GraphStepRequest,
	GraphStepResponse,
} from "../shared/graph/wire.js";
import { stepQueryScan } from "../shared/graph/wire.js";
import { planGraph } from "../shared/graph/plan.js";
import { GraphState, type GraphReadyRead } from "../shared/graph/state.js";

// ─── item RPC types ───────────────────────────────────────────────────────────

/**
 * Wire types for the item RPCs (db.ts → FokosDBPartitionDO). Keys are canonical KeyBytes, encoded at the
 * db.ts entry, and `sortKey` is always present — the empty KeyBytes ([]) is the absent sentinel.
 * This matches the transaction and query RPCs, so every key crossing into a DO has one form.
 *
 * No response carries a key: `db.ts` answers with the caller's own keys, which are the only ones the
 * caller can recognise. No response carries a routing fact either: the envelope around it does. Each
 * response carries the entry of the partition that ran it, with its counts.
 */
export type ItemRpcKeys = { hashKey: KeyBytes; sortKey: KeyBytes };

/** The entry of the one partition that ran an item RPC. */
export type ItemRpcPartitions = [WirePartitionMeta & OperationMetrics];

export type PutItemRpcRequest = ItemRpcKeys & {
	/** Encoded at the db.ts boundary (json ⇒ JSON text). */
	data: string | Uint8Array;
	kind: DataKind;
	ttlAt?: number;
	condition?: ConditionExpression;
	returnValuesOnConditionCheckFailure?: ReturnValuesOnConditionCheckFailure;
	returnValues?: ReturnValues;
};

/**
 * The old item of a write that asked for `returnValues: "all_old"`: the row that the partition read
 * before the write. It has no keys, because db.ts has them, and db.ts drops `imageBytes`.
 */
export type WriteOldItem = NonNullable<ItemImageRead["row"]>;

export type PutItemRpcResponse =
	| { outcome: "ok"; version: number; old?: WriteOldItem; partitions: ItemRpcPartitions }
	| { outcome: "rejected"; reason: RejectionReasonEncoded; partitions: ItemRpcPartitions };

export type DeleteItemRpcRequest = ItemRpcKeys & {
	condition?: ConditionExpression;
	returnValuesOnConditionCheckFailure?: ReturnValuesOnConditionCheckFailure;
	returnValues?: ReturnValues;
};

export type DeleteItemRpcResponse =
	| { outcome: "ok"; deleted: boolean; old?: WriteOldItem; partitions: ItemRpcPartitions }
	| { outcome: "rejected"; reason: RejectionReasonEncoded; partitions: ItemRpcPartitions };

export type GetItemRpcRequest = ItemRpcKeys & { projection?: readonly ProjectionExpression[] };

// json data is JSON text here; db.ts parses it once at the public boundary. The type is free of the
// recursive JsonValue so the Workers-RPC type machinery does not instantiate infinitely deep.
//
// A projected read carries only the positional row, because the public result of a projection is
// only its record.
export type GetItemRpcItem =
	| { data: string | Uint8Array; kind: DataKind; ttlAt?: number; version: number }
	| { projected: ProjectedWireRow };

export type GetItemRpcResponse =
	| { found: true; item: GetItemRpcItem; partitions: ItemRpcPartitions }
	| { found: false; partitions: ItemRpcPartitions };

// ─── batch item RPC types ─────────────────────────────────────────────────────

/**
 * Wire types for the batch item RPCs. Each item carries its `opIndex`, the position of the item in the
 * batch, and every answer names its items by `opIndex` and carries no key: `db.ts` builds the public
 * results from its own request. An answer lists its partitions as a `group` answer does, and each
 * `partitionIndex` points into that list.
 */
export type BatchGetItemsRpcRequest = {
	items: Array<{ opIndex: number; hashKey: KeyBytes; sortKey: KeyBytes; projection?: readonly ProjectionExpression[] }>;
	/** The projection of each item that has no projection of its own. */
	projection?: readonly ProjectionExpression[];
	/** The `maxResponseBytes` of the batch. Every part gets the same value. */
	maxResponseBytes: number;
};

export type BatchGetItemsRpcResponse = {
	/** `bytes` is the estimate of the size of `item`, which `fitBatchResponse` adds up. */
	found: Array<{ opIndex: number; item: GetItemRpcItem; bytes: number; partitionIndex: number }>;
	notFound: Array<{ opIndex: number; partitionIndex: number }>;
	failed: BatchFailure[];
	partitions: WirePartitionMeta[];
};

export type BatchWriteRpcItem = {
	opIndex: number;
	hashKey: KeyBytes;
	sortKey: KeyBytes;
	condition?: ConditionExpression;
	returnValuesOnConditionCheckFailure?: ReturnValuesOnConditionCheckFailure;
} & ({ operation: "put"; data: string | Uint8Array; kind: DataKind; ttlAt?: number } | { operation: "delete" });

export type BatchWriteItemsRpcRequest = { items: BatchWriteRpcItem[] };

/**
 * One entry of a GSI write. `hashKey` is the GSI hash key and `sortKey` is the stored physical sort key
 * (`gsiItemSortKey`), so that the runtime routes the entry as any other item.
 */
export type GsiWriteEntry = { opIndex: number; hashKey: KeyBytes; sortKey: KeyBytes } & (
	| { op: "put"; data: string | Uint8Array; kind: DataKind; ttlAt?: number; baseRevision: number }
	| { op: "delete" }
);

/** An ancestor of the producer whose late calls the receiver must reject. */
export type GsiProducerFence = { ancestorId: string; minEpoch: number };

/** A write of one `FokosDBMaterializationDO` to a GSI table. Only `FokosDBMaterializationDO` sends it. */
export type GsiWriteEntriesRequest = {
	/** The `DurableObjectId` of the producer, as `DurableObjectId.toString()` gives it. */
	producerId: string;
	/** The epoch of the producer. A receiver that stored a higher epoch applies nothing. */
	epoch: number;
	ancestorFences: readonly GsiProducerFence[];
	items: GsiWriteEntry[];
};

export type GsiWriteEntriesResponse = {
	applied: Array<{ opIndex: number; partitionIndex: number }>;
	failed: BatchFailure[];
	partitions: WirePartitionMeta[];
};

export type BatchWriteItemsRpcResponse = {
	appliedPuts: Array<{ opIndex: number; version: number; partitionIndex: number }>;
	appliedDeletes: Array<{ opIndex: number; deleted: boolean; partitionIndex: number }>;
	failed: BatchFailure[];
	partitions: WirePartitionMeta[];
};

/** The answer of `conditionalWrite`. `image` is present only when the caller asked for it and the item exists. */
type ConditionalWriteResult<W> =
	| { outcome: "rejected"; conditionRes: ConditionEvaluationResult; image?: ItemImageRead }
	| { outcome: "ok"; writeRes: W; conditionRes: ConditionEvaluationResult | null; old?: ItemImageRead };

export type { BatchFailure } from "../shared/batch-merge.js";

// ─── queryItems internal types ────────────────────────────────────────────────

export type { SkInterval } from "../shared/query/sk-interval.js";
export type { ScanCursor } from "../shared/partition/partition-store.js";
export type { ProjectedWireRow } from "../shared/expression/projection.js";

export type QueryItemsRpcRequest = {
	hashKey: KeyBytes;
	interval: SkInterval;
	direction: "asc" | "desc";
	remainingEvaluatedItems: number;
	remainingEvaluatedBytes: number;
	remainingResponseBytes: number;
	/** Leaf partitions this request may still visit before it stops with a boundary cursor. Bounds the cross-DO fan-out of one page. */
	remainingPartitionVisits: number;
	/** True until any leaf of the page materialized an item. Lets the first item of a page exceed the response budget. */
	allowOversizedFirstItem: boolean;
	cursor: ScanCursor | null;
	select: QuerySelect;
	/** The filter and the projection, as expression trees, or null for a request with neither. */
	plan: QueryExpressions | null;
	/** The values that `graphGetItems` computes over each matched item, for the operations that depend on the query. */
	graphComputes?: readonly GraphCompute[];
};

/** The entry of one leaf scan, with its counts. `itemCount` is the number of items of the response that the leaf gave. */
export type LeafMetrics = WirePartitionMeta & OperationMetrics & { itemCount: number };

export type QueryItemsRpcResponse = {
	/** One shape per request: complete items, or positional projected rows. The client narrows by the plan it sent. */
	items: Array<StoredItem | ProjectedWireRow>;
	/** Matched items in this response. */
	count: number;
	/** Evaluated items in this response. */
	scannedCount: number;
	/** Stored bytes of the evaluated items, charged to the evaluated-byte budget. */
	evaluatedBytes: number;
	/** Estimated RPC bytes of the materialized items, charged to the response-byte budget. */
	responseBytes: number;
	/** SQL result rows that the leaf scans consumed in JavaScript. */
	rowsReturned: number;
	/** The last candidate that entered the logical page, or null when none did. */
	lastEvaluatedCursor: ScanCursor | null;
	nextCursor: ScanCursor | null;
	/**
	 * Leaf-only: hash leaves and non-split range partitions that scanned rows, in visit order. The items of
	 * a leaf are one contiguous block of `items`. Routers appear in the envelope only.
	 */
	partitions: LeafMetrics[];
	/** With `graphComputes`: for each compute, one row for each matched item, in item order. */
	graphComputed?: GraphComputedRow[][];
};

/** A scan of the storage interval `[start, end)`, which crosses routingHashes. */
export type ScanItemsRpcRequest = {
	/** The first position of the scan, inclusive. The position after a key is `(routingHash, hk, KeyCodec.after(sk))`. */
	start: FokosStoragePosition;
	/** The end of the scan, exclusive: the end of the segment or of the root of `start`. Null at the end of the table. */
	end: FokosStoragePosition | null;
	remainingEvaluatedItems: number;
	remainingEvaluatedBytes: number;
	remainingResponseBytes: number;
	remainingPartitionVisits: number;
	allowOversizedFirstItem: boolean;
	select: QuerySelect;
	plan: QueryExpressions | null;
};

export type ScanItemsRpcResponse = {
	items: Array<StoredItem | ProjectedWireRow>;
	count: number;
	scannedCount: number;
	/** Stored bytes of the evaluated items, charged to the evaluated-byte budget. */
	evaluatedBytes: number;
	/** Estimated RPC bytes of the materialized items, charged to the response-byte budget. */
	responseBytes: number;
	rowsReturned: number;
	/** The entry of the partition that read the slice. */
	partitions: LeafMetrics[];
	/** The key of the last row that the scan evaluated. Null when it evaluated no row. */
	lastEvaluated: { hk: KeyBytes; sk: KeyBytes } | null;
	/**
	 * The position where the scan continues, inclusive, or null when it read the whole interval. A budget,
	 * the visit budget, or the limit of a plan stops the scan before the end of the interval.
	 */
	next: FokosStoragePosition | null;
	/**
	 * True when a budget or the visit budget stopped the scan at `next`: the page ends there. False when
	 * the scan read the whole interval, or when the limit of a plan stopped it and the page continues.
	 * A row that does not fit the remaining bytes stops the scan, and leaves the budget not exhausted.
	 */
	budgetStopped: boolean;
};

export type { FokosPartitionRef } from "../sharding/repartition-types.js";

export type DebugForcePromoteKeyRequest = { hashKey: KeyBytes };

export type DebugForcePromoteKeyResponse = {
	/** False when the key already had a promotion entry, so this call changed nothing. */
	queued: boolean;
	/** The key's promotion status after the call. */
	status: PromotedKeyStatus | undefined;
};

// ─── the test view ────────────────────────────────────────────────────────────

/** The split lifecycle as the partition suites read it. Derived from the runtime on every call, and never stored. */
export type SplitStatusView =
	| { status: "split_queued"; splitType: SplitType }
	| {
			status: "split_started" | "split_completed";
			splitType: SplitType;
			/** Built from THIS partition's current context, never from a snapshot taken at split time. */
			childPartitionContexts: FokosDBRouteContext[];
			migratedChildDoNames: string[];
	  };

export type PartitionStatusView = {
	depth: number;
	partitionContext: FokosDBRouteContext;
	identityStored: FokosPartitionIdentity;
	splitStatus: SplitStatusView | undefined;
	migrationStatus: "migration_initialized" | "migration_migrating" | "migration_completed" | undefined;
	parentPartitionContext: FokosPartitionRef | undefined;
	parentSplitType: SplitType | undefined;
};

// ─── the operation spec ───────────────────────────────────────────────────────

/** The one span of a query: the interval of its hash key. */
export type QueryItemsSpan = Extract<FokosSpan, { kind: "interval" }>;

/** The operations of the partition. The registry, `dispatch`, `forward`, and the RPC surface derive from it. */
export type PartitionOps = {
	apiPutItem: { req: PutItemRpcRequest; res: PutItemRpcResponse };
	apiGetItem: { req: GetItemRpcRequest; res: GetItemRpcResponse };
	apiDeleteItem: { req: DeleteItemRpcRequest; res: DeleteItemRpcResponse };
	apiQueryItems: { req: QueryItemsRpcRequest; res: QueryItemsRpcResponse; span: QueryItemsSpan };
	apiScanItems: { req: ScanItemsRpcRequest; res: ScanItemsRpcResponse };
	apiBatchGetItems: { req: BatchGetItemsRpcRequest; res: BatchGetItemsRpcResponse };
	apiGraphGetStep: { req: GraphStepRequest; res: GraphStepResponse };
	apiBatchWriteItems: { req: BatchWriteItemsRpcRequest; res: BatchWriteItemsRpcResponse };
	gsiWriteEntries: { req: GsiWriteEntriesRequest; res: GsiWriteEntriesResponse };
	txPrepare: { req: PrepareRequest; res: PrepareResponse };
	txCommit: { req: CommitRequest; res: CommitResponse };
	txCancel: { req: CancelRequest; res: CancelResponse };
	txReadForTransaction: { req: ReadForTransactionRequest; res: ReadForTransactionResponse };
	txReadSnapshot: { req: ReadSnapshotRequest; res: ReadSnapshotResponse };
	txExecuteSingleShot: { req: SingleShotRequest; res: SingleShotResponse };
	adminForceResolveTransaction: { req: AdminForceResolveTransactionRequest; res: AdminForceResolveTransactionResponse };
	/** INTERNAL ONLY FOR TESTING. Refused unless `env.FOKOS_ENABLE_TEST_RPCS` is true. */
	debugForcePromoteKey: { req: DebugForcePromoteKeyRequest; res: DebugForcePromoteKeyResponse };
	/** INTERNAL ONLY FOR TESTING. Refused unless `env.FOKOS_ENABLE_TEST_RPCS` is true. */
	status: { req: null; res: PartitionStatusView };
	/** INTERNAL ONLY FOR TESTING. Refused unless `env.FOKOS_ENABLE_TEST_RPCS` is true. The promotion status this partition holds for one hash key. */
	promotedKeyStatus: { req: { hashKey: KeyBytes }; res: PromotedKeyStatus | null };
};

/** The RPC surface of the class. `db.ts` and the coordinator type their stubs with it. */
export type PartitionRpc = FokosShardingRpc & {
	[K in keyof PartitionOps]: (ctx: FokosDBRouteContext, req: PartitionOps[K]["req"]) => Promise<FokosEnvelope<PartitionOps[K]["res"]>>;
};

// ─────────────────────────────────────────────────────────────────────────────

/** The host job that asks the coordinator of each stale lock to resolve it. */
const JOB_STALE_TX_RECOVERY = "stale_tx_recovery";

/** The host job that starts the materialization export again after a restart or an eviction. */
const JOB_MATERIALIZATION_EXPORT = "materialization_export";

/**
 * The longest time that one step of the stale-transaction job starts coordinator calls. The passes of
 * the scheduler run one at a time, so a long step delays the import and repartition jobs.
 */
const STALE_RECOVERY_STEP_BUDGET_MS = 10_000;

const NO_SORT_KEY = KeyCodec.encodeOptional(undefined);

/** The most reads that one step of \`graphGetItems\` runs in a partition to continue the graph. */
const MAX_GRAPH_LOCAL_READS = 1000;

/** The committed state of one item, and its response bytes. `found` is absent for an absent item. */
type ItemRead = { found?: { item: GetItemRpcItem; bytes: number }; rowsRead: number; rowsWritten: number };

const keyOf = (item: TransactionItemKey) => ({ hashKey: item.hashKey, sortKey: item.sortKey });

/** The estimated bytes of the computed cells of one answer of `graphGetItems`. */
function computedBytes(computed: readonly GraphComputed[] | undefined): number {
	let bytes = 0;
	for (const c of computed ?? []) {
		if ("rows" in c) {
			for (const row of c.rows) {
				bytes += 1 + estimateProjectedRowBytes(row.cells);
			}
		}
	}
	return bytes;
}
const rowKeyOf = (row: { hk: KeyBytes; sk: KeyBytes }) => ({ hashKey: row.hk, sortKey: row.sk });

export class FokosDBPartitionDO extends DurableObject implements PartitionRpc {
	/** The sharding runtime: identity, routing, repartitions, and the alarm. Every public method is one `dispatch`. */
	protected readonly fokos: FokosShardingRuntime<FokosDBPolicy, PartitionOps>;
	/** The id of this instance as a string. The id never changes, so it is made one time. */
	readonly #actorId: string;
	#store: PartitionStore;
	#participant: TransactionParticipant;
	#ttl: TtlExpiry;
	#exporter: MaterializationExporter;
	/** The client of the materialization partitions, and the route context that it was made from. */
	#materialization: { routeCtx: FokosDBRouteContext; client: FokosShardingClient<FokosDBPolicy, MaterializationOps> } | undefined;
	#splitPlanner: SplitPlanner;
	/**
	 * The error of the migrations or of a config read of this host. While it stands, `#api` answers
	 * `partition_init_failed` and `alarm` re-arms at `INIT_RETRY_ALARM_MS`.
	 */
	#initError?: unknown;
	readonly #platform: FokosPlatform;
	/**
	 * Best-effort telemetry: which Cloudflare colo this isolate runs in. Populated
	 * non-blocking from the constructor, so it may be undefined for the first few
	 * requests after the DO wakes. Never gate correctness on it.
	 */
	#_coloInfo?: ColoInfo;

	/**
	 * The routingHash seed resolver of this class, from `routingHashBaseSeed` of `fokosConfig()`. It
	 * reads the setting when it computes a seed, so a subclass can read it from `this.env`.
	 */
	readonly #seedResolver: RoutingHashSeedResolver = (shardGroup) =>
		fokosDBRoutingHashSeedResolverOf(this.config().routingHashBaseSeed)(shardGroup);

	constructor(ctx: DurableObjectState, env: Env) {
		super(ctx, env);
		this.#platform = this.fokosPlatform(ctx);
		this.#actorId = ctx.id.toString();
		// The runtime is created after this store. The callbacks run only when a statement or a
		// decision needs the answer.
		this.#store = new PartitionStore(ctx.storage, {
			captureChanges: () => this.#captureEnabled(),
			onChangeCaptured: () => this.#exporter.wake(),
			gsiSortKey: () => isGsiShardGroup(this.fokos.routeContext().topology.shardGroup),
			promotionFloor: () => promotionFloor(this.fokos.identity(), this.fokos.policy(), this.config()),
			isRangeLeaf: () => this.fokos.identity().kind === "range",
			logParams: () => this.logParams(),
		});
		// A hash leaf probes `pending_transactions` when `items` is empty, because a pending payload
		// moves with its key.
		this.#splitPlanner = new SplitPlanner({
			itemStats: this.#store.itemStats,
			source: {
				probeRoutingHashes: () => this.#store.probeRoutingHashes("items") ?? this.#store.probeRoutingHashes("pending_transactions"),
				compositeKeyFacts: (routingHash, start, end, order) => this.#store.compositeKeyFacts(routingHash, start, end, order),
				countItems: (routingHash, start, end, limit) => this.#store.countItems(routingHash, start, end, limit),
			},
			databaseSize: () => this.#store.databaseSize,
			promotionFraction: () => this.config().promotionFraction,
			rangeSplitN: () => this.fokos.routeContext().rangeConfig.rangeSplitN,
			logName: "fokos/partition",
			logParams: () => this.logParams(),
		});
		this.#participant = new TransactionParticipant({
			store: this.#store,
			now: () => this.#platform.now(),
			maxClockSkewMs: () => this.config().maxClockSkewMs,
			staleTransactionMs: () => this.config().staleTransactionMs,
			ownerCheck: () => this.fokos.ownerCheck(),
			routingHashForKey: (hashKey) => this.fokos.routingHashForKey(hashKey),
		});
		this.#ttl = new TtlExpiry({
			store: this.#store,
			canSweep: () => this.canSweepLocally(this.fokos.lifecycle()),
			ownerCheck: () => ownsByHashKey(this.fokos.ownerCheck()),
			logParams: () => this.logParams(),
			config: () => this.config().ttlSweep,
			platform: this.#platform,
		});
		this.#exporter = new MaterializationExporter({
			store: this.#store,
			canRun: () => this.#captureEnabled() && this.canSweepLocally(this.fokos.lifecycle()),
			ownerCheck: () => ownsByHashKey(this.fokos.ownerCheck()),
			send: async (call) => await this.#sendExport(call),
			config: () => this.config().materializationExport,
			scheduleRetry: (runAt) => {
				this.fokos.scheduleJob(JOB_MATERIALIZATION_EXPORT, runAt).catch((error: unknown) => {
					console.error({
						...this.logParams(),
						message: "fokos/partition: failed to schedule the materialization export",
						error: String(error),
					});
				});
			},
			now: () => this.#platform.now(),
			logParams: () => this.logParams(),
			platform: this.#platform,
		});
		const topologyCache = new TopologyCacheMemo(
			(promise) => ctx.waitUntil(promise),
			(policy) => policy.ns,
			this.#platform,
		);
		// The runtime runs the sharding migrations in its own blockConcurrencyWhile, before the host's.
		this.fokos = new FokosShardingRuntime<FokosDBPolicy, PartitionOps>({
			ctx,
			// Host code: it reads the binding and the location hint from the policy and applies the jurisdiction.
			stub: (routeCtx, doName) => partitionStubByName(env, routeCtx, doName),
			routingHashSeedResolver: this.#seedResolver,
			hooks: this.hooks(),
			operations: this.operations(),
			config: () => this.fokosRuntimeConfig(),
			hostInitError: () => this.#initError,
			platform: this.#platform,
			// The table options select both. The runtime asks only after this partition has its identity.
			adminOutbox: () => adminOutboxFor(this.fokos.routeContext(), this.fokos.routeContext().policy.ns),
			topologyCache: () =>
				topologyCache.get(this.fokos.routeContext(), {
					refreshMs: this.config().topologyRefreshMs,
					refreshTimeoutMs: this.config().topologyRefreshTimeoutMs,
				}),
		});
		void ctx.blockConcurrencyWhile(async () => {
			try {
				this.#store.runMigrations();
			} catch (error) {
				this.#initError = error;
				console.error({
					actorId: ctx.id.toString(),
					actorName: ctx.id.name,
					message: "fokos/partition: the migrations of the host failed.",
					error: String(error),
					errorProps: error,
				});
			}
		});
		// The TTL sweep does not arm here: `config()` can throw, and the constructor must stay live.
		// `#api` and `alarm` arm it at their first use.

		// Best-effort, non-blocking: record the colo this isolate lives in for telemetry.
		// It swallows the errors, because telemetry must never affect the lifecycle of the DO.
		this.#platform.setTimeout(() => {
			void this.fokosGetColoInfo()
				.then((info) => {
					this.#_coloInfo = info;
				})
				.catch(() => {});
		}, 0);
	}

	// ═══ the RPC surface: one dispatch per method ════════════════════════════

	async apiPutItem(ctx: FokosDBRouteContext, req: PutItemRpcRequest) {
		return await this.#api("apiPutItem", ctx, req);
	}
	async apiGetItem(ctx: FokosDBRouteContext, req: GetItemRpcRequest) {
		return await this.#api("apiGetItem", ctx, req);
	}
	async apiDeleteItem(ctx: FokosDBRouteContext, req: DeleteItemRpcRequest) {
		return await this.#api("apiDeleteItem", ctx, req);
	}
	async apiQueryItems(ctx: FokosDBRouteContext, req: QueryItemsRpcRequest) {
		return await this.#api("apiQueryItems", ctx, req);
	}
	async apiScanItems(ctx: FokosDBRouteContext, req: ScanItemsRpcRequest) {
		return await this.#api("apiScanItems", ctx, req);
	}
	async apiBatchGetItems(ctx: FokosDBRouteContext, req: BatchGetItemsRpcRequest) {
		return await this.#api("apiBatchGetItems", ctx, req);
	}
	async apiGraphGetStep(ctx: FokosDBRouteContext, req: GraphStepRequest) {
		return await this.#api("apiGraphGetStep", ctx, req);
	}
	async apiBatchWriteItems(ctx: FokosDBRouteContext, req: BatchWriteItemsRpcRequest) {
		return await this.#api("apiBatchWriteItems", ctx, req);
	}
	async gsiWriteEntries(ctx: FokosDBRouteContext, req: GsiWriteEntriesRequest) {
		return await this.#api("gsiWriteEntries", ctx, req);
	}
	async txPrepare(ctx: FokosDBRouteContext, req: PrepareRequest) {
		return await this.#api("txPrepare", ctx, req);
	}
	async txCommit(ctx: FokosDBRouteContext, req: CommitRequest) {
		return await this.#api("txCommit", ctx, req);
	}
	/**
	 * Releases this transaction's locks in this partition and in the descendants that own `req.items`.
	 * Each hop releases the rows of the keys it owns, so a router releases nothing and a source keeps
	 * the copies of a key it moved away.
	 */
	async txCancel(ctx: FokosDBRouteContext, req: CancelRequest) {
		return await this.#api("txCancel", ctx, req);
	}
	async txReadForTransaction(ctx: FokosDBRouteContext, req: ReadForTransactionRequest) {
		return await this.#api("txReadForTransaction", ctx, req);
	}
	/** The single-partition fast path for `transactGetItems`: one round trip, no coordinator, nothing persisted. */
	async txReadSnapshot(ctx: FokosDBRouteContext, req: ReadSnapshotRequest) {
		return await this.#api("txReadSnapshot", ctx, req);
	}
	/** The single-partition fast path for `transactWriteItems`: one storage transaction applies the whole set. */
	async txExecuteSingleShot(ctx: FokosDBRouteContext, req: SingleShotRequest) {
		return await this.#api("txExecuteSingleShot", ctx, req);
	}
	async adminForceResolveTransaction(ctx: FokosDBRouteContext, req: AdminForceResolveTransactionRequest) {
		return await this.#api("adminForceResolveTransaction", ctx, req);
	}
	/**
	 * INTERNAL ONLY FOR TESTING. Refused unless `env.FOKOS_ENABLE_TEST_RPCS` is true.
	 *
	 * Promotes `hashKey` to its own range structure now, instead of waiting for the key to grow past
	 * `hashSplitConditions.maxSizeMb * promotionFraction`. It only queues the work: the same
	 * background pass performs the cutover, the migration and the acknowledgement. Idempotent: a key
	 * that already has a promotion entry comes back with `queued: false`.
	 */
	async debugForcePromoteKey(ctx: FokosDBRouteContext, req: DebugForcePromoteKeyRequest) {
		return await this.#api("debugForcePromoteKey", ctx, req);
	}
	/** INTERNAL ONLY FOR TESTING. Refused unless `env.FOKOS_ENABLE_TEST_RPCS` is true. */
	async status(ctx: FokosDBRouteContext) {
		return await this.#api("status", ctx, null);
	}
	/** INTERNAL ONLY FOR TESTING. Refused unless `env.FOKOS_ENABLE_TEST_RPCS` is true. */
	async promotedKeyStatus(ctx: FokosDBRouteContext, req: { hashKey: KeyBytes }) {
		return await this.#api("promotedKeyStatus", ctx, req);
	}

	async fokosRpc<A extends FokosShardingAction>(action: A, req: FokosShardingActions[A]["req"]): Promise<FokosShardingActions[A]["res"]> {
		if (action === "destroy") {
			this.#ttl.disarm();
		}
		const result = await this.fokos.fokosRpc(action, req);
		if (action === "prepareDestroy") {
			// After the pass the fence waited for, never before it: the pass can arm the sweep.
			this.#ttl.disarm();
			// The fence stops the export loop. No export call of this instance stays in flight after it.
			await this.#exporter.settled();
		}
		return result;
	}

	/**
	 * The background pass, and then the TTL sweep.
	 *
	 * The sweep runs from a timer, and its cycle stops without re-arming when it cannot sweep. A target
	 * that woke while it was still importing therefore holds no timer once its import finishes, and a
	 * partition that serves no public request would keep its expired rows until one arrived. The pass
	 * runs first, so the state the sweep reads is the state the pass left.
	 */
	async alarm(info: AlarmInvocationInfo): Promise<void> {
		if (this.#initError !== undefined) {
			await this.#armInitRetry();
			return;
		}
		await this.fokos.alarm(info);
		if (this.#initError !== undefined) {
			// A host job can resolve `config()` inside the pass and land here with the failure stored.
			await this.#armInitRetry();
			return;
		}
		try {
			if (!this.fokos.isFenced()) {
				this.#ttl.arm();
			}
		} catch (error) {
			// `config()` stores a throw into `#initError`; the next alarm takes the init retry.
			if (this.#initError === undefined) {
				throw error;
			}
			await this.#armInitRetry();
		}
	}

	/** The long retry of a failed host initialization. The alarm is the only clock the object has left. */
	async #armInitRetry(): Promise<void> {
		let logParams: Record<string, unknown> = {};
		try {
			logParams = this.logParams();
		} catch {}
		console.error({
			...logParams,
			message: "fokos/partition: the initialization failed; the alarm retries it at the init interval.",
			error: String(this.#initError as Error),
			errorProps: this.#initError,
		});
		try {
			await this.ctx.storage.setAlarm(this.#platform.now() + INIT_RETRY_ALARM_MS);
		} catch {}
	}

	/** The gate of every host entry that reads the schema: a failed initialization answers typed. */
	#checkInit(operation: string): void {
		if (this.#initError !== undefined) {
			throw new FokosInternalError(SHARDING_INTERNAL_CODES.partition_init_failed, {
				message: "the initialization of the partition failed",
				attributes: { operation },
			});
		}
	}

	/**
	 * Every request arms the TTL sweep, so a partition that serves traffic expires its rows. A fenced
	 * partition arms nothing: the `prepareDestroy` action disarms the sweep, and a request that
	 * arrives between the fence and the `destroy` action must not start the timer again.
	 */
	#api<K extends keyof PartitionOps>(op: K, ctx: FokosDBRouteContext, req: PartitionOps[K]["req"]) {
		this.#checkInit(op);
		try {
			if (!this.fokos.isFenced()) {
				this.#ttl.arm();
			}
		} catch {
			// A config read that throws lands in `#initError`, which the check below answers.
		}
		this.#checkInit(op);
		return this.fokos.dispatch(op, ctx, req);
	}

	/** True when the policy of this partition turns on the capture of item changes. */
	#captureEnabled(): boolean {
		return this.fokos.initialized() && this.fokos.policy().captureChanges === true;
	}

	/**
	 * The client of the materialization partitions of this table. The first export makes it, and each
	 * later export uses it. The runtime replaces its route context only when it stores a new identity
	 * or policy, and the client is made again only then, so it always sends the current policy.
	 */
	#materializationClient(): FokosShardingClient<FokosDBPolicy, MaterializationOps> {
		const self = this.fokos.routeContext();
		if (this.#materialization?.routeCtx === self) {
			return this.#materialization.client;
		}
		const table = materializationTableConfig(
			{ topology: self.topology, rangeConfig: self.rangeConfig, policy: self.policy, policyVersion: self.policyVersion },
			tableFingerprint(this.env, self),
		);
		const client = new FokosShardingClient<FokosDBPolicy, MaterializationOps>({
			...table,
			stub: (ctx, doName) => materializationStubByName(this.env, ctx, doName),
			routingHashSeedResolver: this.#seedResolver,
			platform: this.#platform,
		});
		this.#materialization = { routeCtx: self, client };
		return client;
	}

	/**
	 * Sends one export call. The images go to the materialization root of each key, one
	 * `applyLatestImages` call for each root, and each root forwards to the owner of each key. The
	 * call is sent one time: a failed group gives each of its items the outcome of its error.
	 */
	async #sendExport(call: ExportCall): Promise<ExportItemOutcome[]> {
		const client = this.#materializationClient();
		const outcomes: Array<ExportItemOutcome | undefined> = Array.from({ length: call.images.length });
		const producerId = this.#actorId;
		const parts = await client.fanOut("applyLatestImages", call.images.map(itemSpan), (at) => ({
			producerId,
			epoch: call.epoch,
			ancestorFences: call.ancestorFences,
			items: at.map((i) => call.images[i]),
		}));
		for (const part of parts) {
			if (part.status === "fulfilled") {
				const { value } = part.value;
				for (const { opIndex } of value.acknowledged) {
					outcomes[opIndex] = { outcome: "acknowledged" };
				}
				for (const failure of value.failed) {
					for (const opIndex of failure.opIndexes) {
						outcomes[opIndex] = { outcome: failure.outcome, code: failure.code };
					}
				}
				continue;
			}
			const failure = classifyBatchFailure(part.reason, { write: true, local: false });
			for (const image of part.request.items) {
				outcomes[image.opIndex] = { outcome: failure.outcome, code: failure.code };
			}
		}
		// An item with no answer can have applied.
		return outcomes.map((o) => o ?? { outcome: "unknown", code: "no_answer" });
	}

	//////////////////////////////
	// User overridable methods.
	//////////////////////////////

	/**
	 * Override to change the settings of this class. The class merges the result with
	 * `DEFAULT_PARTITION_CONFIG`, validates it, and keeps the result until the partition stores a new
	 * identity or policy. Then the next use calls this method again. The constructor of this class can
	 * call it, before `this.fokos` is assigned and before the fields of a subclass exist. An override
	 * that reads the identity or the policy of the partition must first check
	 * `this.fokos?.initialized()`, and return a fallback value when it is false.
	 */
	protected fokosConfig(): PartitionDOConfigOverrides {
		return {};
	}

	/**
	 * Override to change the settings of the sharding runtime of this class. The runtime merges the
	 * result with `DEFAULT_RUNTIME_CONFIG` and validates it. It calls this method in its own
	 * constructor, before `this.fokos` is assigned, and again at each use of a setting. An override that
	 * reads the identity or the policy of the partition must first check `this.fokos?.initialized()`,
	 * and return a fallback value when it is false.
	 */
	protected fokosRuntimeConfig(): FokosRuntimeConfigOverrides {
		return {};
	}

	/**
	 * The order of the walk of a scan. A scan walks an interval across routingHashes, which the runtime
	 * plans in ascending order only, so FokosDB always gives "asc". A test host overrides it to check that
	 * the runtime refuses "desc" on every path.
	 */
	protected scanOrder(): "asc" | "desc" {
		return "asc";
	}

	/**
	 * The clock, the timers, and the random values of this Durable Object. The constructor reads it
	 * once, before the fields of a subclass exist.
	 */
	protected fokosPlatform(_ctx: DurableObjectState): FokosPlatform {
		return systemPlatform;
	}

	/**
	 * Refuses a test-only RPC unless `env.FOKOS_ENABLE_TEST_RPCS` is true. The variable is for test
	 * deploys only, so a production deploy never serves these RPCs.
	 */
	#requireTestRpcs(operation: string): void {
		if ((this.env as { FOKOS_ENABLE_TEST_RPCS?: unknown }).FOKOS_ENABLE_TEST_RPCS !== true) {
			throw new FokosValidationError(VALIDATION_CODES.test_rpc_disabled, {
				message: `${operation} is a test-only RPC, and env.FOKOS_ENABLE_TEST_RPCS is not true`,
				attributes: { operation },
			});
		}
	}

	/**
	 * Overrideable method to get the location info.
	 */
	protected async fokosGetColoInfo(): Promise<ColoInfo> {
		if (this.env.FOKOS_SHOULD_FETCH_COLO_INFO) {
			return await getColoInfo();
		}
		return { cfColo: "", cfLoc: "", cfFl: "" };
	}

	/**
	 * The active settings: the overrides of `fokosConfig()` over the defaults, validated. The cache
	 * holds the route context that it was resolved for. The runtime replaces that object each time it
	 * stores a new identity or policy, so the first read after that resolves the settings again. Before
	 * the initialization the key is `undefined`, and the constructor can read this before `this.fokos`
	 * is assigned.
	 */
	private __cachedConfig?: { key: object | undefined; config: PartitionDOConfig };
	private config(): PartitionDOConfig {
		const key = this.fokos?.initialized() ? this.fokos.routeContext() : undefined;
		const cached = this.__cachedConfig;
		if (cached !== undefined && cached.key === key) {
			return cached.config;
		}
		try {
			const config = resolvePartitionConfig(this.fokosConfig());
			this.__cachedConfig = { key, config };
			return config;
		} catch (error) {
			// A config that cannot resolve behaves as a failed initialization: `#api` answers it
			// and the alarm retries it, so a fixed deploy heals the object.
			this.#initError = error;
			throw error;
		}
	}

	/**
	 * Both sweeps ask the same question, because both need complete local state. An uninitialized
	 * partition has none, and asking it for a route context throws. An importing target does not hold
	 * it yet. A split router no longer holds it: its targets own the keys and sweep their own rows. A
	 * fenced partition is on its way out and must make no transition.
	 *
	 * The identity check comes first and reads only memory. The TTL sweep runs from a timer, so it can
	 * ask this before any request gave the partition an identity, and a partition without one can hold
	 * no import and no repartition: reading storage to learn that is work the answer does not need.
	 * `lifecycle` reads storage only for the fields that this check reads, so a partition without an
	 * identity reads nothing.
	 */
	private canSweepLocally(lifecycle: FokosLifecycle): boolean {
		if (!this.fokos.initialized()) {
			return false;
		}
		if (lifecycle.destroying || lifecycle.role === "router") {
			return false;
		}
		return lifecycle.import === null || (lifecycle.import.state !== "awaiting_data" && lifecycle.import.state !== "importing");
	}

	// ═══ operations ══════════════════════════════════════════════════════════

	private operations(): FokosOperations<PartitionOps> {
		return {
			apiPutItem: {
				footprint: (req) => [{ kind: "item", key: { hashKey: req.hashKey, sortKey: req.sortKey } }],
				execution: { kind: "one_owner" },
				whileMigrating: "throw",
				admissionTag: "write",
				local: (req, call) => this.putItemLocal(req, call),
			},
			apiDeleteItem: {
				footprint: (req) => [{ kind: "item", key: { hashKey: req.hashKey, sortKey: req.sortKey } }],
				execution: { kind: "one_owner" },
				whileMigrating: "throw",
				admissionTag: "delete",
				local: (req) => this.deleteItemLocal(req),
			},
			apiGetItem: {
				footprint: (req) => [{ kind: "item", key: { hashKey: req.hashKey, sortKey: req.sortKey } }],
				execution: { kind: "one_owner" },
				whileMigrating: "read_source",
				readOnly: true,
				admissionTag: "read",
				local: (req) => this.readItemLocally(req),
			},
			// The footprint is the whole interval of the query. The cursor stays in the request: the walk and
			// the leaf skip the rows before it.
			apiQueryItems: {
				footprint: (req) => [
					{ kind: "interval", interval: sortKeyStorageInterval(this.fokos.routingHashForKey(req.hashKey), req.hashKey, req.interval) },
				],
				execution: {
					kind: "walk",
					order: (req) => req.direction,
					split: (req, spans) => clipQueryToVisit(req, visitSortKeys(req.hashKey, spans)),
					walk: ({ request, visits, local, forward }) => walkRangeVisits(request, visits, local, forward),
				},
				whileMigrating: "read_source",
				readOnly: true,
				admissionTag: "read",
				local: (req) => this.queryItemsLocal(req),
			},
			// A scan walks the storage interval `[start, end)` inside the partition tree. The runtime plans the
			// local rows between promoted routingHashes, and the range tree of each promoted routingHash.
			apiScanItems: {
				footprint: (req) => [{ kind: "interval", interval: { start: req.start, end: req.end } }],
				execution: {
					kind: "walk",
					order: () => this.scanOrder(),
					split: (req, spans) => {
						const [span] = spans;
						invariant(span?.kind === "interval", "fokos/partition.apiScanItems: a scan visit has one interval span");
						return { ...req, start: span.interval.start, end: span.interval.end };
					},
					walk: ({ request, visits, resume, local, forward }) => walkScanVisits(request, visits, resume, local, forward),
				},
				whileMigrating: "read_source",
				readOnly: true,
				admissionTag: "read",
				local: (req) => this.scanItemsLocal(req),
			},
			// A batch is not atomic, so a part that fails does not fail the request: `merge` gives each of
			// its items an outcome from the error.
			apiBatchGetItems: {
				footprint: (req) => req.items.map((item) => ({ kind: "item", key: keyOf(item) })),
				execution: {
					kind: "fan_out",
					failurePolicy: "collect",
					split: (req, _spans, footprintIndexes) => ({ ...req, items: footprintIndexes.map((i) => req.items[i]) }),
					// Each part fits in the limit, but the parts together can go above it. Every node trims its
					// answer, so no answer that crosses an RPC goes above it.
					merge: (parts) => {
						const merged = this.mergeBatch(parts, false, { found: [], notFound: [], failed: [], partitions: [] }, (out, result, offset) => {
							out.found.push(...result.found.map((entry) => withOffset(entry, offset)));
							out.notFound.push(...result.notFound.map((entry) => withOffset(entry, offset)));
						});
						const { kept, dropped } = fitBatchResponse(merged.found, Math.min(...parts.map((part) => part.request.maxResponseBytes)));
						merged.found = kept;
						for (const { opIndex, partitionIndex } of dropped) {
							merged.failed.push({ outcome: "unprocessed", code: "response_too_large", opIndexes: [opIndex], partitionIndex });
						}
						return merged;
					},
				},
				whileMigrating: "read_source",
				readOnly: true,
				admissionTag: "read",
				local: (req) => this.batchGetLocal(req),
			},
			// One step of `graphGetItems`: gets and queries of many operations. A query routes by the start of
			// its interval, and runs here only when this partition owns the whole interval.
			apiGraphGetStep: {
				footprint: (req) =>
					req.items.map((read) => ({
						kind: "item",
						key: { hashKey: read.hashKey, sortKey: read.kind === "get" ? read.sortKey : (read.interval.lower?.value ?? NO_SORT_KEY) },
					})),
				execution: {
					kind: "fan_out",
					failurePolicy: "collect",
					split: (req, _spans, footprintIndexes) => ({ ...req, items: footprintIndexes.map((i) => req.items[i]) }),
					merge: (parts) => this.mergeGraphStep(parts),
				},
				whileMigrating: "read_source",
				readOnly: true,
				admissionTag: "read",
				local: (req, call) => this.graphStepLocal(req, call),
			},
			// The handler checks the size of the partition itself, so a partition above its cap still
			// applies the deletes of a batch: the admission tag is one that `admit` allows.
			apiBatchWriteItems: {
				footprint: (req) => req.items.map((item) => ({ kind: "item", key: keyOf(item) })),
				execution: {
					kind: "fan_out",
					failurePolicy: "collect",
					split: (req, _spans, footprintIndexes) => ({ items: footprintIndexes.map((i) => req.items[i]) }),
					merge: (parts) => {
						const merged = this.mergeBatch(
							parts,
							true,
							{ appliedPuts: [], appliedDeletes: [], failed: [], partitions: [] },
							(out, result, offset) => {
								out.appliedPuts.push(...result.appliedPuts.map((entry) => withOffset(entry, offset)));
								out.appliedDeletes.push(...result.appliedDeletes.map((entry) => withOffset(entry, offset)));
							},
						);
						applyBatchImageCap(merged.failed);
						return merged;
					},
				},
				whileMigrating: "throw",
				admissionTag: "batch_write",
				local: (req, call) => this.batchWriteLocal(req, call),
			},
			gsiWriteEntries: {
				footprint: (req) => req.items.map((item) => ({ kind: "item", key: keyOf(item) })),
				execution: {
					kind: "fan_out",
					failurePolicy: "collect",
					split: (req, _spans, footprintIndexes) => ({ ...req, items: footprintIndexes.map((i) => req.items[i]) }),
					merge: (parts) =>
						this.mergeBatch(parts, true, { applied: [], failed: [], partitions: [] }, (out, result, offset) => {
							out.applied.push(...result.applied.map((entry) => withOffset(entry, offset)));
						}),
				},
				whileMigrating: "throw",
				admissionTag: "batch_write",
				local: (req, call) => this.gsiWriteLocal(req, call),
			},
			txPrepare: {
				footprint: (req) => req.items.map((item) => ({ kind: "item", key: keyOf(item) })),
				execution: {
					kind: "fan_out",
					failurePolicy: "fail_fast",
					split: (req, _spans, footprintIndexes) => ({ ...req, items: footprintIndexes.map((i) => req.items[i]) }),
					merge: mergePrepare,
				},
				whileMigrating: "throw",
				admissionTag: "write",
				local: (req, call) => {
					if (req.items.length === 0) {
						return this.ownAnswer({ outcome: "accepted" });
					}
					const response = this.#participant.prepareLocal(req);
					// The lock is durable, so its recovery deadline must be too, even when the coordinator never returns.
					if (response.outcome === "accepted") {
						call.signal({ jobs: [{ name: JOB_STALE_TX_RECOVERY, runAt: this.#platform.now() + this.config().staleTransactionMs }] });
						return this.ownAnswer(response);
					}
					// This partition rejected each rejected operation, and it is the first entry of its own list.
					const results = response.results.map((r) => (r.outcome === "rejected" ? { ...r, partitionIndex: 0 } : r));
					return this.ownAnswer({ ...response, results });
				},
			},
			// The coordinator has already decided this transaction, and commit cannot grow the partition:
			// prepare persisted the payload into pending_transactions, so commit moves those bytes into
			// `items` and drops the pending row. Size backpressure here would wedge a decided transaction.
			txCommit: {
				footprint: (req) => req.items.map((item) => ({ kind: "item", key: keyOf(item) })),
				execution: {
					kind: "fan_out",
					failurePolicy: "attempt_all",
					split: (req, _spans, footprintIndexes) => ({ ...req, items: footprintIndexes.map((i) => req.items[i]) }),
					merge: (parts) => ({ outcome: "committed", partitions: parts.flatMap((p) => p.result.partitions) }),
				},
				whileMigrating: "throw",
				admissionTag: "ignore_size_reject",
				local: (req, call) => {
					const { response, promotionCandidates } = this.#participant.commitLocal(req);
					this.signalGrowth(call, promotionCandidates);
					return this.ownAnswer(response);
				},
			},
			// Cancel only DELETEs pending rows, so size backpressure must not wedge it: cancel is the path
			// that brings an over-size partition back under its cap.
			txCancel: {
				footprint: (req) => req.items.map((item) => ({ kind: "item", key: keyOf(item) })),
				execution: {
					kind: "fan_out",
					failurePolicy: "attempt_all",
					split: (req, _spans, footprintIndexes) => ({ ...req, items: footprintIndexes.map((i) => req.items[i]) }),
					merge: (parts) => ({ outcome: "cancelled", partitions: parts.flatMap((p) => p.result.partitions) }),
				},
				whileMigrating: "throw",
				admissionTag: "ignore_size_reject",
				// The release takes the owned part of the request, which the runtime hands this handler, so
				// a router releases nothing and a source keeps the copies of the keys it forwards.
				local: (req) => {
					this.#participant.cancelLocal(req.transactionId, req.items);
					return this.ownAnswer({ outcome: "cancelled" });
				},
			},
			txReadForTransaction: {
				footprint: (req) => req.items.map((item) => ({ kind: "item", key: keyOf(item) })),
				execution: {
					kind: "fan_out",
					failurePolicy: "fail_fast",
					split: (req, _spans, footprintIndexes) => ({ ...req, items: footprintIndexes.map((i) => req.items[i]) }),
					// Each part holds to the response limit, but the parts together can go above it.
					merge: (parts) => {
						const items: IndexedReadItemEncoded[] = [];
						let offset = 0;
						for (const { result } of parts) {
							items.push(...result.items.map((item) => withOffset(item, offset)));
							offset += result.partitions.length;
						}
						validateTransactResponseBytes(items.reduce((sum, item) => sum + estimateReadItemBytes(item), 0));
						return { items, partitions: parts.flatMap((p) => p.result.partitions) };
					},
				},
				whileMigrating: "throw",
				admissionTag: "read",
				// This partition read each item, and it is the first entry of its own list.
				local: (req) =>
					this.ownAnswer({ items: this.#participant.readForTransactionLocal(req).items.map((item) => ({ ...item, partitionIndex: 0 })) }),
			},
			// A partition DO is single-threaded and reads the whole set with no `await` in between, so the
			// result already IS a consistent snapshot; the second phase of the coordinator's read exists
			// only to detect interleaving ACROSS partitions, and here there is none to detect.
			txReadSnapshot: {
				footprint: (req) => req.items.map((item) => ({ kind: "item", key: keyOf(item) })),
				execution: { kind: "one_owner", onManyOwners: { answer: { outcome: "not_applicable" } } },
				whileMigrating: "throw",
				admissionTag: "read",
				local: (req) => {
					const { items } = this.#participant.readForTransactionLocal(req);
					// Parity with the two-phase path: an item locked by an in-progress transaction has a write
					// that may or may not land, so the read cannot claim a committed snapshot.
					if (items.some((item) => item.hasPendingWrite)) {
						return this.ownAnswer({ outcome: "aborted", reason: "pending_write" });
					}
					return this.ownAnswer({ outcome: "committed", items });
				},
			},
			txExecuteSingleShot: {
				footprint: (req) => req.items.map((item) => ({ kind: "item", key: keyOf(item) })),
				execution: { kind: "one_owner", onManyOwners: { answer: { outcome: "not_applicable" } } },
				whileMigrating: "throw",
				admissionTag: "write",
				local: (req, call) => {
					invariant(req.items.length > 0, "fokos/partition.executeSingleShot: at least one item is required");
					const { response, promotionCandidates } = this.#participant.executeSingleShot(req);
					if (response.outcome !== "rejected") {
						this.signalGrowth(call, promotionCandidates);
					}
					return this.ownAnswer(response);
				},
			},
			// Re-enters `dispatch`, so the commit or cancel of each key applies on its current owner. A
			// row of a key that moved is a copy: its key sends the outcome to the new owner, and the
			// routed operation writes here only for a key that this partition owns.
			adminForceResolveTransaction: {
				execution: { kind: "local" },
				whileMigrating: "throw",
				local: async (req) => {
					const pendingRows = this.#store.listPendingTxItems(req.transactionId);
					const items = pendingRows.map(rowKeyOf);
					const resolvedLocally = this.#ownedRows(pendingRows).length;
					const counts = { resolvedLocally, forwarded: items.length - resolvedLocally };
					const ctx = this.fokos.routeContext();
					try {
						const response =
							req.outcome === "commit"
								? await this.fokos.dispatch("txCommit", ctx, {
										transactionId: req.transactionId,
										// Prepare writes one timestamp to every row of the transaction.
										transactionTimestamp: pendingRows[0]?.transaction_ts ?? txOrderTimestampNow(this.#platform.now()),
										items,
									})
								: await this.fokos.dispatch("txCancel", ctx, { transactionId: req.transactionId, items });
						console.info({
							...this.logParams(),
							...this.fokos.identity().ref,
							message: "fokos/partition: forced resolution applied",
							transactionId: req.transactionId,
							outcome: req.outcome,
							...counts,
						});
						return { outcome: response.value.outcome, ...counts };
					} catch (e) {
						// The runtime throws `partition_fanout_failed` only after the local part committed,
						// so the line keeps the local count. With every other code, no row changed here.
						const localApplied = FokosError.isCode(e, SHARDING_INTERNAL_CODES.partition_fanout_failed);
						console.error({
							...this.logParams(),
							...this.fokos.identity().ref,
							message: "fokos/partition: forced resolution failed",
							transactionId: req.transactionId,
							outcome: req.outcome,
							resolvedLocally: localApplied ? counts.resolvedLocally : 0,
							forwarded: counts.forwarded,
							...(FokosError.is(e) ? { errorCode: e.code, causeCode: e.attributes.causeCode } : { error: String(e) }),
						});
						throw e;
					}
				},
			},
			debugForcePromoteKey: {
				execution: { kind: "local" },
				whileMigrating: "throw",
				local: async (req) => {
					this.#requireTestRpcs("debugForcePromoteKey");
					const result = await this.fokos.requestPromotion(req.hashKey);
					if (result.queued) {
						return { queued: true, status: promotedKeyStatusOf(result.state) };
					}
					if (result.reason === "already_promoted") {
						return { queued: false, status: promotedKeyStatusOf(result.state) };
					}
					// The owner still holds the key and a split row refused the promotion: the key moves soon.
					// This is the answer a queued split has always given.
					throw errExceededDatabaseSize("debugForcePromoteKey");
				},
			},
			status: {
				execution: { kind: "local" },
				local: async () => {
					this.#requireTestRpcs("status");
					return await this.statusView();
				},
				// A read-only test view stays available behind the destroy fence.
				whileDestroying: "allow",
			},
			promotedKeyStatus: {
				execution: { kind: "local" },
				local: async (req) => {
					this.#requireTestRpcs("promotedKeyStatus");
					const state = this.fokos.promotionState(req.hashKey);
					return state === undefined ? null : promotedKeyStatusOf(state);
				},
				whileDestroying: "allow",
			},
		};
	}

	// ═══ hooks ═══════════════════════════════════════════════════════════════

	private hooks(): FokosShardingHooks<FokosDBPolicy> {
		return {
			evaluateSplit: (input) => this.#splitPlanner.evaluateSplit(input),
			computeRangeBoundaries: ({ routingHash, start, end, childCount }) =>
				this.#splitPlanner.rangeBoundaries(routingHash, start, end, childCount),
			migration: new FokosMigrationHost({
				store: this.#store,
				logParams: () => ({ ...this.logParams(), ...this.fokos.identity().ref }),
				captureChanges: () => this.#captureEnabled(),
				selfId: () => this.#actorId,
				routingHashForKey: (hashKey) => this.fokos.routingHashForKey(hashKey),
			}),
			// After the cutover the export claims skip the moved rows, so only the export calls from before
			// the cutover can carry them. The raise commits with the cutover, so each of those calls has an
			// epoch below the new epoch, which each target gets at the end of its outbox stream.
			onRepartitionCutover: () => {
				if (this.#captureEnabled()) {
					this.#store.raiseExportEpoch();
				}
			},
			// A promotion deletes the buckets of its routingHash, one key range. Every new write of it goes
			// to the range tree, so nothing here reads the facts again. Without the delete, it stays in the
			// promotion lookup of the split decision until the cleanup deletes its last row, and the split
			// behind it waits. The cleanup deletes the copies with no fact change, because the routingHash
			// has no bucket, and keeps its own delete of the buckets as a guard.
			beforeComplete: (plan) => {
				if (plan.kind === "key_promotion") {
					this.#store.itemStats.remove(promotedRoutingHashOf(plan));
				}
			},
			// Each target now holds its own locks, so the lock copies here are not necessary. The
			// cleanup deletes them in steps of a limited size, because one large delete holds every
			// request of this partition until its write is durable. Each step deletes complete
			// transactions, so no call can send on only a part of one transaction. A promotion deletes
			// the copies of its routingHash only, because the other keys stay here. A split deletes
			// all copies.
			//
			// A split keeps its item rows. Only a promotion has item rows to give back: its
			// routingHash moved, and the rest of its keys stay here. The rows of one routingHash
			// are one key range, so each delete is contiguous.
			cleanupSourceStep: (plan) => {
				const { cleanupTxLockCopyRows, cleanupPromotedKeyRows } = this.config();
				if (plan.kind !== "key_promotion") {
					// FIXME: A split keeps its item rows. A delete of the rows writes rows, and each row written
					// has a cost. Compare that cost with the storage cost before a split deletes them.
					return (
						this.#store.deletePendingTxCopiesBatch(null, cleanupTxLockCopyRows) &&
						this.#store.deleteOutboxCopiesBatch(null, cleanupTxLockCopyRows)
					);
				}
				const routingHash = promotedRoutingHashOf(plan);
				if (
					!this.#store.deletePendingTxCopiesBatch(routingHash, cleanupTxLockCopyRows) ||
					!this.#store.deleteOutboxCopiesBatch(routingHash, cleanupTxLockCopyRows)
				) {
					return false;
				}
				this.#store.deleteItemsBatchForRoutingHash(routingHash, cleanupPromotedKeyRows);
				if (this.#store.hasItemsForRoutingHash(routingHash)) {
					return false;
				}
				this.#store.itemStats.remove(routingHash);
				return true;
			},
			// Size backpressure gates on "write" alone, because only a write can grow a partition: a read
			// cannot; a delete is how a client brings an over-size partition back under its cap; and a
			// commit or cancel resolves a transaction the coordinator has already decided. The partition
			// accepts up to 10% above the maximum size, so the decision does not flap at the threshold and
			// the requests that trigger the split complete.
			admit: ({ op, admissionTag, spans, policy }) => {
				// An empty request grows nothing, so size cannot refuse it. The hook still runs for it,
				// because an admission that does not look at spans can still apply.
				if (admissionTag !== "write" || spans.length === 0) {
					return "allow";
				}
				const refusal = this.sizeRefusal(op, policy);
				return refusal ? { reject: refusal } : "allow";
			},
			jobs: [
				{
					name: JOB_STALE_TX_RECOVERY,
					canRun: (lifecycle) => this.canSweepLocally(lifecycle),
					deadline: () => this.#store.earliestPendingTxRecoveryAt(),
					runStep: async () => {
						await this.recoverStaleTransactions();
						return { nextRunAt: null };
					},
				},
				{
					name: JOB_MATERIALIZATION_EXPORT,
					canRun: (lifecycle) => this.#captureEnabled() && this.canSweepLocally(lifecycle),
					deadline: () => this.#exporter.deadline(),
					runStep: () => {
						this.#exporter.wake();
						return { nextRunAt: null };
					},
				},
			],
		};
	}

	/**
	 * Reports what a write handler learned and its response does not carry: the keys that grew past
	 * their share of the cap, and that the partition may need a split. Promotions are reported first,
	 * because a key that has grown past its own cap must get its own range tree, and an unfinished
	 * promotion blocks the split behind it.
	 */
	private signalGrowth(call: FokosLocalCall, candidates: readonly PromotionCandidate[]): void {
		const promotionCandidates = this.#splitPlanner.promotionCandidates(this.fokos.identity(), this.fokos.policy(), candidates);
		if (promotionCandidates.length > 0) {
			call.signal({ promotionCandidates });
		}
		call.signal({ evaluateSplit: true });
	}

	/**
	 * The size gate of a write: the error that refuses it when this partition is above 1.1 times its
	 * cap, or undefined. The `admit` hook and the batch write handler share it.
	 */
	private sizeRefusal(op: string, policy: FokosDBPolicy): FokosUnavailableError | undefined {
		const identity = this.fokos.identity();
		const maxSizeMb = (identity.kind === "hash" ? policy.hashSplitConditions : policy.rangeSplitConditions)?.maxSizeMb;
		if (maxSizeMb && this.#store.databaseSize > maxSizeMb * ADMISSION_MARGIN * 1024 * 1024) {
			return errExceededDatabaseSize(op);
		}
		return undefined;
	}

	// ═══ the write steps of the non-transactional writes ═════════════════════
	// `putItem`, `deleteItem`, and the batch write share them. Each runs inside the `transactionSync`
	// of its caller.

	/** Refuses a non-transactional write to an item that an in-progress transaction holds. It does not wait for the lock. */
	private assertNotLocked(routingHash: RoutingHash, hashKey: KeyBytes, sortKey: KeyBytes): void {
		const pendingRow = this.#store.pendingLockFor(routingHash, hashKey, sortKey);
		if (pendingRow) {
			// FIXME: ATC §4 describes optimizations where a non-tx write can proceed using a
			// higher timestamp to force the pending tx to abort on commit, avoiding this rejection.
			throw itemLockedError(pendingRow.transaction_id, hashKey, sortKey);
		}
	}

	private upsertNow(
		routingHash: RoutingHash,
		item: { hashKey: KeyBytes; sortKey: KeyBytes; data: string | Uint8Array; kind: DataKind; ttlAt?: number },
	) {
		return this.#store.upsertItem({
			routingHash,
			hk: item.hashKey,
			sk: item.sortKey,
			data: item.data,
			kind: item.kind,
			ttlAt: item.ttlAt ?? null,
			txOrderTs: txOrderTimestampNow(this.#platform.now()),
		});
	}

	/** The delete stamps the transaction order watermark, as a transactional delete does. */
	private deleteNow(routingHash: RoutingHash, hashKey: KeyBytes, sortKey: KeyBytes) {
		return this.#store.deleteItem({ routingHash, hk: hashKey, sk: sortKey, txOrderTs: txOrderTimestampNow(this.#platform.now()) });
	}

	/**
	 * Writes one item in its own `transactionSync`: the lock check, then the condition, then `write`.
	 * A failed condition writes nothing. It reads the old image when `wantsImage` is true and the item
	 * exists. With `readOld`, a condition that passes reads the old row before `write`, so `old` is the
	 * row that the write replaced. `putItem`, `deleteItem`, and each operation of a batch write share it.
	 */
	private conditionalWrite<W>(
		routingHash: RoutingHash,
		hashKey: KeyBytes,
		sortKey: KeyBytes,
		condition: ConditionExpression | undefined,
		wantsImage: boolean,
		write: () => W,
		readOld = false,
	): ConditionalWriteResult<W> {
		return this.#store.transactionSync((): ConditionalWriteResult<W> => {
			this.assertNotLocked(routingHash, hashKey, sortKey);

			const conditionRes = condition ? this.#store.evaluateCondition(condition, routingHash, hashKey, sortKey) : null;
			if (conditionRes && !conditionRes.conditionOk) {
				const image = wantsImage && conditionRes.itemPresent ? this.#store.getItemImage(routingHash, hashKey, sortKey) : undefined;
				return { outcome: "rejected", conditionRes, image };
			}

			// A condition that read the key already tells whether a row exists.
			const old = readOld && conditionRes?.itemPresent !== false ? this.#store.getItemImage(routingHash, hashKey, sortKey) : undefined;
			return { outcome: "ok", writeRes: write(), conditionRes, old };
		});
	}

	// ═══ local handlers ══════════════════════════════════════════════════════

	private putItemLocal(req: PutItemRpcRequest, call: FokosLocalCall): PutItemRpcResponse {
		const { hashKey, sortKey } = req;
		const wantsImage = req.returnValuesOnConditionCheckFailure === "all_old";
		const routingHash = this.fokos.routingHashForKey(hashKey);
		const localRes = this.conditionalWrite(
			routingHash,
			hashKey,
			sortKey,
			req.condition,
			wantsImage,
			() => this.upsertNow(routingHash, req),
			req.returnValues === "all_old",
		);

		if (localRes.outcome === "rejected") {
			return {
				outcome: "rejected",
				reason: conditionFailedReason(decodeItemKeys(hashKey, sortKey), localRes.image?.row),
				partitions: this.answered(localRes.image ? sumSqlMetrics(localRes.conditionRes, localRes.image) : localRes.conditionRes),
			};
		}

		const { writeRes, conditionRes, old } = localRes;
		// The row is committed. The handler learns `keyEstBytes` from the upsert result, and the response
		// does not carry it, so the promotion candidate is reported from here.
		this.signalGrowth(call, [{ hashKey, keyEstBytes: writeRes.keyEstBytes }]);
		const metrics = conditionRes ? sumSqlMetrics(conditionRes, writeRes) : writeRes;
		return {
			outcome: "ok",
			version: writeRes.version,
			old: old?.row,
			partitions: this.answered(old ? sumSqlMetrics(metrics, old) : metrics),
		};
	}

	private deleteItemLocal(req: DeleteItemRpcRequest): DeleteItemRpcResponse {
		const { hashKey, sortKey } = req;
		const wantsImage = req.returnValuesOnConditionCheckFailure === "all_old";
		const routingHash = this.fokos.routingHashForKey(hashKey);
		const localRes = this.conditionalWrite(
			routingHash,
			hashKey,
			sortKey,
			req.condition,
			wantsImage,
			() => this.deleteNow(routingHash, hashKey, sortKey),
			req.returnValues === "all_old",
		);

		if (localRes.outcome === "rejected") {
			return {
				outcome: "rejected",
				reason: conditionFailedReason(decodeItemKeys(hashKey, sortKey), localRes.image?.row),
				partitions: this.answered(localRes.image ? sumSqlMetrics(localRes.conditionRes, localRes.image) : localRes.conditionRes),
			};
		}

		const { writeRes, conditionRes, old } = localRes;
		const metrics = conditionRes ? sumSqlMetrics(conditionRes, writeRes) : writeRes;
		return {
			outcome: "ok",
			deleted: writeRes.deleted,
			old: old?.row,
			partitions: this.answered(old ? sumSqlMetrics(metrics, old) : metrics),
		};
	}

	private readItemLocally(req: GetItemRpcRequest): GetItemRpcResponse {
		const { found, rowsRead, rowsWritten } = this.readItem(req.hashKey, req.sortKey, req.projection);
		const partitions = this.answered({ rowsRead, rowsWritten });
		return found ? { found: true, item: found.item, partitions } : { found: false, partitions };
	}

	/**
	 * The committed state of one item, with the response bytes that `estimateItemBytes` or
	 * `estimateProjectedRowBytes` counts for it. `getItem` and the batch read share it.
	 */
	private readItem(hashKey: KeyBytes, sortKey: KeyBytes, projection: readonly ProjectionExpression[] | undefined): ItemRead {
		const routingHash = this.fokos.routingHashForKey(hashKey);
		if (projection !== undefined) {
			const { row, rowsRead, rowsWritten } = this.#store.getItemProjected(projection, routingHash, hashKey, sortKey);
			if (!row) {
				return { rowsRead, rowsWritten };
			}
			return { found: { item: { projected: row.projected }, bytes: estimateProjectedRowBytes(row.projected) }, rowsRead, rowsWritten };
		}
		const { row, rowsRead, rowsWritten } = this.#store.getItem(routingHash, hashKey, sortKey);
		if (!row) {
			return { rowsRead, rowsWritten };
		}
		const item: GetItemRpcItem = {
			// json arrives here as JSON text (decoded in SQL); db.ts parses it once at the public boundary.
			data: row.data,
			kind: row.kind,
			...(row.ttl_epoch_utc_seconds === null ? {} : { ttlAt: row.ttl_epoch_utc_seconds }),
			version: row.v,
		};
		return { found: { item, bytes: estimateItemBytes({ hk: hashKey, sk: sortKey, ...row }) }, rowsRead, rowsWritten };
	}

	/**
	 * Reads the items of one part of a batch read, in request order, as one snapshot of this partition.
	 * It stops to read at the first found item that does not fit in `maxResponseBytes`, clamped to
	 * `MAX_PAYLOAD_BYTES_PER_BATCH`. That item and each item after it are `unprocessed` with
	 * `response_too_large`, without a read. So for each call, this partition reads at most one found item
	 * more than fits in the limit. The item of `opIndex` 0 is always read, as `fitBatchResponse` always keeps it.
	 * `merge` applies the limit again, after it joins this part with the others.
	 */
	private batchGetLocal(req: BatchGetItemsRpcRequest): BatchGetItemsRpcResponse {
		const out: BatchGetItemsRpcResponse = { found: [], notFound: [], failed: [], partitions: [] };
		let rowsRead = 0;
		let rowsWritten = 0;
		let remaining = Math.min(req.maxResponseBytes, MAX_PAYLOAD_BYTES_PER_BATCH);
		const tooLarge: number[] = [];
		for (const { opIndex, hashKey, sortKey, projection } of req.items) {
			if (tooLarge.length > 0 && opIndex !== 0) {
				tooLarge.push(opIndex);
				continue;
			}
			let read: ItemRead;
			try {
				read = this.readItem(hashKey, sortKey, projection ?? req.projection);
			} catch (e) {
				out.failed.push({ ...classifyBatchFailure(e, { write: false, local: true }), opIndexes: [opIndex], partitionIndex: 0 });
				continue;
			}
			rowsRead += read.rowsRead;
			rowsWritten += read.rowsWritten;
			if (!read.found) {
				out.notFound.push({ opIndex, partitionIndex: 0 });
			} else if (opIndex === 0 || read.found.bytes <= remaining) {
				remaining -= read.found.bytes;
				out.found.push({ opIndex, ...read.found, partitionIndex: 0 });
			} else {
				tooLarge.push(opIndex);
			}
		}
		if (tooLarge.length > 0) {
			out.failed.push({ outcome: "unprocessed", code: "response_too_large", opIndexes: tooLarge, partitionIndex: 0 });
		}
		out.partitions = this.answered({ rowsRead, rowsWritten });
		return out;
	}

	/**
	 * Applies the operations of one part of a batch write, in request order, each in its own
	 * `transactionSync` block. A block that throws rolls back its own writes, and the next operation
	 * runs. A failed condition writes nothing and gives its operation `rejected` with `condition_failed`.
	 * After a block commits, the handler only appends to its answer, and that code does not throw, so the
	 * handler never throws after its first write. All blocks run in one synchronous call, so no other
	 * request runs between two operations.
	 *
	 * Above 1.1 times the cap, the puts are refused and the deletes still apply: a delete is how a
	 * client brings an over-size partition back under its cap.
	 */
	private batchWriteLocal(req: BatchWriteItemsRpcRequest, call: FokosLocalCall): BatchWriteItemsRpcResponse {
		const out: BatchWriteItemsRpcResponse = { appliedPuts: [], appliedDeletes: [], failed: [], partitions: [] };
		const puts = req.items.filter((item) => item.operation === "put").map((item) => item.opIndex);
		const overSize = puts.length > 0 ? this.sizeRefusal("apiBatchWriteItems", this.fokos.policy()) : undefined;
		if (overSize) {
			call.signal({ evaluateSplit: true });
			out.failed.push({ ...classifyBatchFailure(overSize, { write: true, local: true }), opIndexes: puts, partitionIndex: 0 });
		}
		const candidates: PromotionCandidate[] = [];
		let rowsRead = 0;
		let rowsWritten = 0;
		for (const item of req.items) {
			if (item.operation === "put" && overSize) {
				continue;
			}
			const { opIndex, hashKey, sortKey } = item;
			let local: ConditionalWriteResult<ReturnType<FokosDBPartitionDO["upsertNow"]> | ReturnType<FokosDBPartitionDO["deleteNow"]>>;
			try {
				const routingHash = this.fokos.routingHashForKey(hashKey);
				// TODO: This might be performance slowdown instead of doing a transaction for all the items.
				//       The only reason we do this is to allow partial application of the batch, but might reconsider.
				local = this.conditionalWrite(
					routingHash,
					hashKey,
					sortKey,
					item.condition,
					item.returnValuesOnConditionCheckFailure === "all_old",
					() => (item.operation === "put" ? this.upsertNow(routingHash, item) : this.deleteNow(routingHash, hashKey, sortKey)),
				);
			} catch (e) {
				out.failed.push({ ...classifyBatchFailure(e, { write: true, local: true }), opIndexes: [opIndex], partitionIndex: 0 });
				continue;
			}
			rowsRead += local.conditionRes?.rowsRead ?? 0;
			rowsWritten += local.conditionRes?.rowsWritten ?? 0;
			if (local.outcome === "rejected") {
				const code = CONDITION_CHECK_CODES.condition_failed;
				const row = local.image?.row;
				rowsRead += local.image?.rowsRead ?? 0;
				rowsWritten += local.image?.rowsWritten ?? 0;
				out.failed.push({
					outcome: "rejected",
					code: code.code,
					error_id: newErrorId(code),
					opIndexes: [opIndex],
					partitionIndex: 0,
					reason: conditionFailedReason(decodeItemKeys(hashKey, sortKey), row),
					...(row ? { imageBytes: row.imageBytes } : {}),
				});
				continue;
			}
			const res = local.writeRes;
			rowsRead += res.rowsRead;
			rowsWritten += res.rowsWritten;
			if (!("deleted" in res)) {
				out.appliedPuts.push({ opIndex, version: res.version, partitionIndex: 0 });
				candidates.push({ hashKey, keyEstBytes: res.keyEstBytes });
			} else {
				out.appliedDeletes.push({ opIndex, deleted: res.deleted, partitionIndex: 0 });
			}
		}
		if (candidates.length > 0) {
			this.signalGrowth(call, candidates);
		}
		applyBatchImageCap(out.failed);
		out.partitions = this.answered({ rowsRead, rowsWritten });
		return out;
	}

	/**
	 * Applies the entries of one GSI write, each in its own `transactionSync`. Each block raises the
	 * stored epochs of the ancestor fences, rejects the entry when the epoch of the call is below the
	 * stored epoch of the producer, raises that epoch, and then writes the entry. A GSI table has no
	 * transaction and no condition. Above 1.1 times the cap, the puts are refused and the deletes apply.
	 */
	private gsiWriteLocal(req: GsiWriteEntriesRequest, call: FokosLocalCall): GsiWriteEntriesResponse {
		const out: GsiWriteEntriesResponse = { applied: [], failed: [], partitions: [] };
		const puts = req.items.filter((item) => item.op === "put").map((item) => item.opIndex);
		const overSize = puts.length > 0 ? this.sizeRefusal("gsiWriteEntries", this.fokos.policy()) : undefined;
		if (overSize) {
			call.signal({ evaluateSplit: true });
			out.failed.push({ ...classifyBatchFailure(overSize, { write: true, local: true }), opIndexes: puts, partitionIndex: 0 });
		}
		const candidates: PromotionCandidate[] = [];
		let rowsRead = 0;
		let rowsWritten = 0;
		for (const item of req.items) {
			if (item.op === "put" && overSize) {
				continue;
			}
			try {
				const res = this.#store.transactionSync(() => {
					for (const fence of req.ancestorFences) {
						this.#store.raiseProducerEpoch(fence.ancestorId, fence.minEpoch);
					}
					const stored = this.#store.producerEpoch(req.producerId);
					if (req.epoch < stored) {
						return undefined;
					}
					if (req.epoch > stored) {
						this.#store.raiseProducerEpoch(req.producerId, req.epoch);
					}
					const routingHash = this.fokos.routingHashForKey(item.hashKey);
					return item.op === "put" ? this.upsertNow(routingHash, item) : this.deleteNow(routingHash, item.hashKey, item.sortKey);
				});
				if (res === undefined) {
					out.failed.push({
						...classifyBatchFailure(producerEpochFenced(req.epoch), { write: true, local: true }),
						opIndexes: [item.opIndex],
						partitionIndex: 0,
					});
					continue;
				}
				rowsRead += res.rowsRead;
				rowsWritten += res.rowsWritten;
				if (!("deleted" in res)) {
					candidates.push({ hashKey: item.hashKey, keyEstBytes: res.keyEstBytes });
				}
				out.applied.push({ opIndex: item.opIndex, partitionIndex: 0 });
			} catch (e) {
				out.failed.push({ ...classifyBatchFailure(e, { write: true, local: true }), opIndexes: [item.opIndex], partitionIndex: 0 });
			}
		}
		if (candidates.length > 0) {
			this.signalGrowth(call, candidates);
		}
		out.partitions = this.answered({ rowsRead, rowsWritten });
		return out;
	}

	/** Joins the parts of a batch operation of this class: `mergeBatchParts` with this partition as `self`. */
	private mergeBatch<
		Req extends { items: Array<{ opIndex: number }> },
		Res extends { failed: BatchFailure[]; partitions: WirePartitionMeta[] },
	>(
		parts: Array<FokosPart<Req, Res> | FokosPartFailure<Req>>,
		write: boolean,
		out: Res,
		addLists: (out: Res, result: Res, offset: number) => void,
	): Res {
		return mergeBatchParts(parts, { write, self: () => this.selfPartition() }, out, addLists);
	}

	private queryItemsLocal(req: QueryItemsRpcRequest): QueryItemsRpcResponse {
		const hk = req.hashKey;
		const { interval, cursor } = req;

		const lower = interval.lower?.value ?? NO_SORT_KEY;
		const lowerInclusive = interval.lower?.inclusive ?? true;
		const upper = interval.upper?.value ?? null;
		const upperInclusive = interval.upper?.inclusive ?? false;

		const collector = createQueryPageCollector({
			select: req.select,
			budget: req,
			estimateResponseBytes: (item) => (Array.isArray(item) ? estimateProjectedRowBytes(item) : estimateItemBytes(item)),
		});
		const matchedKeys = req.graphComputes === undefined ? undefined : this.collectMatchedKeys(collector);
		const { rowsRead, rowsWritten } = this.#store.scanQueryPage(
			{
				routingHash: this.fokos.routingHashForKey(hk),
				hk,
				lower,
				lowerInclusive,
				upper,
				upperInclusive,
				cursor,
				direction: req.direction,
				// One row beyond the budget tells a stopped page from a drained interval.
				limit: Math.max(0, req.remainingEvaluatedItems) + 1,
				select: req.select,
				plan: req.plan,
			},
			matchedKeys?.consume ?? collector.consume,
		);
		const page = collector.state;
		const metrics = { rowsRead, rowsWritten };
		const graphComputed =
			matchedKeys === undefined ? undefined : this.computeOverKeys(req.graphComputes!, req.hashKey, matchedKeys.keys, metrics);

		// A leaf (hash leaf or non-split range partition) is the only kind of DO that scans rows, so it
		// is the only kind that contributes a `partitions` entry. Routers appear in the envelope only.
		return {
			...(graphComputed === undefined ? {} : { graphComputed }),
			items: page.items,
			count: page.count,
			scannedCount: page.scannedCount,
			evaluatedBytes: page.evaluatedBytes,
			responseBytes: page.responseBytes,
			rowsReturned: page.rowsReturned,
			lastEvaluatedCursor: page.lastEvaluatedCursor,
			nextCursor: page.nextCursor,
			partitions: [{ ...this.answered(metrics)[0], itemCount: page.items.length }],
		};
	}

	/**
	 * A consumer that passes each candidate to `collector`, and keeps the sort key of each matched
	 * candidate that entered the page. The page takes a candidate when its evaluated count grows.
	 */
	private collectMatchedKeys(collector: ReturnType<typeof createQueryPageCollector>): {
		consume: QueryCandidateConsumer;
		keys: KeyBytes[];
	} {
		const keys: KeyBytes[] = [];
		const consume: QueryCandidateConsumer = (hk, sk, itemBytes, matched, decodePayload) => {
			const before = collector.state.scannedCount;
			const more = collector.consume(hk, sk, itemBytes, matched, decodePayload);
			if (matched && collector.state.scannedCount > before) {
				keys.push(sk);
			}
			return more;
		};
		return { consume, keys };
	}

	/** For each compute, one row for each item of `hashKey` with a sort key in `sortKeys`, in order. */
	private computeOverKeys(
		computes: readonly GraphCompute[],
		hashKey: KeyBytes,
		sortKeys: readonly KeyBytes[],
		metrics: ComputeMetrics,
	): GraphComputedRow[][] {
		const routingHash = this.fokos.routingHashForKey(hashKey);
		const gsi = isGsiShardGroup(this.fokos.routeContext().topology.shardGroup);
		return computes.map((compute) =>
			sortKeys.map((sk) => {
				const row = withExpressionErrors(() => computeOnItem(this.ctx.storage, compute, { routingHash, hk: hashKey, sk }, gsi, metrics));
				invariant(row !== undefined, "fokos/partition.graph: a matched item of a query is absent in the same handler call");
				return row;
			}),
		);
	}

	/**
	 * Runs the reads of one step of `graphGetItems`, in request order, as one snapshot of this
	 * partition. Each read adds its computes. A read that does not fit in the answer, and each read after
	 * it, is \`unprocessed\` with \`response_too_large\`. A read that throws fails alone. With a
	 * continuation, the partition then runs the reads below the step that it owns, in the same snapshot.
	 */
	private graphStepLocal(req: GraphStepRequest, call: FokosLocalCall): GraphStepResponse {
		const out: GraphStepResponse = { answers: [], failed: [], partitions: [] };
		const metrics: ComputeMetrics = { rowsRead: 0, rowsWritten: 0 };
		let remaining = Math.min(req.maxResponseBytes, MAX_PAYLOAD_BYTES_PER_BATCH);
		const tooLarge: number[] = [];
		const inSlice = (interval: FokosStorageInterval) => {
			const sliceEnd = call.ownedSliceEnd(interval.start);
			return sliceEnd === null || (interval.end !== null && compareStorageKeys(interval.end, sliceEnd) <= 0);
		};
		for (const read of req.items) {
			if (tooLarge.length > 0) {
				tooLarge.push(read.opIndex);
				continue;
			}
			let answer: GraphStepAnswer | "too_large";
			try {
				answer = read.kind === "get" ? this.graphGetLocal(read, metrics) : this.graphQueryLocal(read, inSlice, metrics, remaining);
			} catch (e) {
				const error = FokosError.wrap(e);
				out.failed.push({ opIndexes: [read.opIndex], code: error.code, partitionIndex: 0, error: FokosError.toWire(error) });
				continue;
			}
			if (answer === "too_large" || (answer.bytes > remaining && out.answers.length > 0)) {
				tooLarge.push(read.opIndex);
				continue;
			}
			remaining -= answer.bytes;
			out.answers.push(answer);
		}
		if (tooLarge.length > 0) {
			out.failed.push({ opIndexes: tooLarge, code: "response_too_large", partitionIndex: 0 });
		} else if (req.continuation !== undefined && remaining > 0) {
			this.graphContinue(req, req.continuation, out.answers, metrics, remaining);
		}
		out.partitions = this.answered(metrics);
		return out;
	}

	/**
	 * Continues the graph below the reads of a step, in the same snapshot. The partition runs only the
	 * reads that it owns, and adds each answer after the answers of its parents. A read that it does not
	 * own, that does not fit, or that fails goes back to the Worker, which runs it again. An error of the
	 * graph stops the continuation: the Worker gets the same error from the same answers.
	 */
	private graphContinue(
		req: GraphStepRequest,
		continuation: GraphContinuation,
		answers: GraphStepAnswer[],
		metrics: ComputeMetrics,
		remaining: number,
	): void {
		let state: GraphState;
		try {
			const plan = planGraph({ ops: continuation.ops });
			const scope = new Set<string>(Object.keys(continuation.known));
			const pending = Object.keys(continuation.counts);
			while (pending.length > 0) {
				const name = pending.pop()!;
				if (!scope.has(name)) {
					scope.add(name);
					pending.push(...plan.byName.get(name)!.dependents);
				}
			}
			state = new GraphState(plan, continuation.limits, scope);
			for (const [name, known] of Object.entries(continuation.known)) {
				state.seedKnown(name, known);
			}
			const elements = new Map<string, Array<number | null>>();
			for (const read of req.items) {
				const list = elements.get(read.op) ?? [];
				list.push(read.element);
				elements.set(read.op, list);
			}
			for (const [name, count] of Object.entries(continuation.counts)) {
				state.seedStep(name, count, elements.get(name) ?? [], 0);
			}
			for (const answer of answers) {
				if (answer.kind !== "deferred") {
					state.answer(answer.op, answer.element, answer, 0);
				}
			}
		} catch {
			return;
		}
		const shardGroup = this.fokos.routeContext().topology.shardGroup;
		const ownIndex = gsiIndexNameOf(shardGroup);
		const owns = this.fokos.ownerCheck();
		const ownedEnd = this.fokos.ownedStorageInterval()?.end ?? null;
		const inPartition = (interval: FokosStorageInterval) =>
			ownedEnd === null || (interval.end !== null && compareStorageKeys(interval.end, ownedEnd) <= 0);
		let reads = 0;
		for (;;) {
			let ready: GraphReadyRead[];
			try {
				ready = state.ready().reads;
			} catch {
				return;
			}
			if (ready.length === 0) {
				return;
			}
			for (const next of ready) {
				const { op, element } = next;
				const read = { ...next.read, opIndex: -1, op, element } as GraphStepRead;
				const key = { hashKey: read.hashKey, sortKey: read.kind === "get" ? read.sortKey : (read.interval.lower?.value ?? NO_SORT_KEY) };
				if (reads >= MAX_GRAPH_LOCAL_READS || next.index !== ownIndex || !owns(key)) {
					state.elsewhere(op, element);
					continue;
				}
				reads++;
				let answer: GraphStepAnswer | "too_large";
				try {
					answer = read.kind === "get" ? this.graphGetLocal(read, metrics) : this.graphQueryLocal(read, inPartition, metrics, remaining);
				} catch {
					state.elsewhere(op, element);
					continue;
				}
				if (answer === "too_large" || answer.kind === "deferred" || answer.bytes > remaining) {
					state.elsewhere(op, element);
					continue;
				}
				remaining -= answer.bytes;
				answers.push(answer);
				try {
					state.answer(op, element, answer, 0);
				} catch {
					return;
				}
			}
		}
	}

	private graphGetLocal(read: GraphStepGet, metrics: ComputeMetrics): GraphStepAnswer {
		const routingHash = this.fokos.routingHashForKey(read.hashKey);
		let found: boolean;
		let item: GetItemRpcItem | undefined;
		let bytes = 0;
		if (read.omitItem) {
			const stamp = this.#store.getItemStamp(routingHash, read.hashKey, read.sortKey);
			metrics.rowsRead += stamp.rowsRead;
			found = stamp.row !== undefined;
		} else {
			const r = this.readItem(read.hashKey, read.sortKey, read.projection);
			metrics.rowsRead += r.rowsRead;
			metrics.rowsWritten += r.rowsWritten;
			found = r.found !== undefined;
			item = r.found?.item;
			bytes = r.found?.bytes ?? 0;
		}
		const computed = this.graphComputesOf(read.computes, found, { routingHash, hk: read.hashKey, sk: read.sortKey }, metrics);
		return {
			op: read.op,
			element: read.element,
			opIndex: read.opIndex,
			partitionIndex: 0,
			kind: "get",
			found,
			...(item === undefined ? {} : { item }),
			...(computed === undefined ? {} : { computed }),
			bytes: bytes + computedBytes(computed),
		};
	}

	/** The computes of a get: none for an absent item, else one answer for each. */
	private graphComputesOf(
		computes: readonly GraphCompute[] | undefined,
		found: boolean,
		key: { routingHash: RoutingHash; hk: KeyBytes; sk: KeyBytes },
		metrics: ComputeMetrics,
	): GraphComputed[] | undefined {
		if (computes === undefined || computes.length === 0) {
			return undefined;
		}
		const gsi = isGsiShardGroup(this.fokos.routeContext().topology.shardGroup);
		return computes.map((compute): GraphComputed => {
			if (!found) {
				return { rows: [] };
			}
			if (compute.scope === "elements") {
				return withExpressionErrors(() => computeOnElements(this.ctx.storage, compute, key, gsi, metrics));
			}
			const row = withExpressionErrors(() => computeOnItem(this.ctx.storage, compute, key, gsi, metrics));
			invariant(row !== undefined, "fokos/partition.graph: a found item is absent in the same handler call");
			return { rows: [row] };
		});
	}

	/**
	 * A query of a step. It runs only when \`owns\` holds its whole interval, so the query is complete
	 * here. Else the answer is \`deferred\`. A query that a byte budget stops before its limit
	 * or the end of its interval does not fit.
	 */
	private graphQueryLocal(
		read: GraphStepQuery,
		owns: (interval: FokosStorageInterval) => boolean,
		metrics: ComputeMetrics,
		remaining: number,
	): GraphStepAnswer | "too_large" {
		const routingHash = this.fokos.routingHashForKey(read.hashKey);
		const { op, element, opIndex } = read;
		if (!owns(sortKeyStorageInterval(routingHash, read.hashKey, read.interval))) {
			return { op, element, opIndex, partitionIndex: 0, kind: "deferred", bytes: 0 };
		}
		const { select, plan } = stepQueryScan(read);
		const collector = createQueryPageCollector({
			select,
			budget: {
				remainingEvaluatedItems: read.limit,
				remainingEvaluatedBytes: MAX_EVALUATED_BYTES_PER_PAGE,
				remainingResponseBytes: remaining,
				allowOversizedFirstItem: false,
			},
			estimateResponseBytes: (item) => (Array.isArray(item) ? estimateProjectedRowBytes(item) : estimateItemBytes(item)),
		});
		const matched = read.computes === undefined || read.computes.length === 0 ? undefined : this.collectMatchedKeys(collector);
		const scan = this.#store.scanQueryPage(
			{
				routingHash,
				hk: read.hashKey,
				lower: read.interval.lower?.value ?? NO_SORT_KEY,
				lowerInclusive: read.interval.lower?.inclusive ?? true,
				upper: read.interval.upper?.value ?? null,
				upperInclusive: read.interval.upper?.inclusive ?? false,
				cursor: null,
				direction: read.direction,
				limit: read.limit + 1,
				select,
				plan,
			},
			matched?.consume ?? collector.consume,
		);
		metrics.rowsRead += scan.rowsRead;
		metrics.rowsWritten += scan.rowsWritten;
		const page = collector.state;
		if (page.nextCursor !== null && page.scannedCount < read.limit) {
			return "too_large";
		}
		const rows = matched === undefined ? undefined : this.computeOverKeys(read.computes!, read.hashKey, matched.keys, metrics);
		const computed = rows?.map((r): GraphComputed => ({ rows: r }));
		return {
			op,
			element,
			opIndex,
			partitionIndex: 0,
			kind: "query",
			items: page.items,
			count: page.count,
			scannedCount: page.scannedCount,
			...(computed === undefined ? {} : { computed }),
			bytes: page.responseBytes + computedBytes(computed),
		};
	}

	/**
	 * Joins the parts of a step, as \`mergeBatchParts\` does. A failed part gives all its reads one failure
	 * with its error. Each part fits in the limit, but the parts together can go above it, so the merge
	 * applies the limit again: first to the reads of the step, then to the reads that each part ran to
	 * continue the graph. Those come after all the reads of the step. A part keeps a prefix of them, and
	 * none when the merge drops a read of its step, because a continued read can depend on it.
	 */
	private mergeGraphStep(
		parts: Array<FokosPart<GraphStepRequest, GraphStepResponse> | FokosPartFailure<GraphStepRequest>>,
	): GraphStepResponse {
		const out: GraphStepResponse = { answers: [], failed: [], partitions: [] };
		const continued: GraphStepAnswer[][] = [];
		const partOf = new Map<GraphStepAnswer, number>();
		for (const part of parts) {
			const offset = out.partitions.length;
			if ("result" in part) {
				const own: GraphStepAnswer[] = [];
				for (const entry of part.result.answers) {
					const moved = withOffset(entry, offset);
					if (entry.opIndex === -1) {
						own.push(moved);
					} else {
						partOf.set(moved, continued.length);
						out.answers.push(moved);
					}
				}
				continued.push(own);
				out.failed.push(...part.result.failed.map((entry) => withOffset(entry, offset)));
				out.partitions.push(...part.result.partitions);
				continue;
			}
			const entry = part.target === "local" ? this.selfPartition() : raiserPartition(part.error);
			if (entry) {
				out.partitions.push(entry);
			}
			const error = FokosError.wrap(part.error);
			out.failed.push({
				opIndexes: part.request.items.map((item) => item.opIndex),
				code: error.code,
				error: FokosError.toWire(error),
				...(entry ? { partitionIndex: offset } : {}),
			});
		}
		let remaining = Math.min(...parts.map((part) => part.request.maxResponseBytes), MAX_PAYLOAD_BYTES_PER_BATCH);
		const { kept, dropped } = fitBatchResponse(out.answers, remaining);
		out.answers = kept;
		for (const entry of kept) {
			remaining -= entry.bytes;
		}
		for (const entry of dropped) {
			continued[partOf.get(entry)!] = [];
			out.failed.push({ opIndexes: [entry.opIndex], code: "response_too_large", partitionIndex: entry.partitionIndex });
		}
		for (const own of continued) {
			for (const entry of own) {
				if (entry.bytes > remaining) {
					break;
				}
				remaining -= entry.bytes;
				out.answers.push(entry);
			}
		}
		return out;
	}

	/**
	 * Reads the rows of `[req.start, req.end)`, until a budget stops the read. The runtime gives a local
	 * visit only a part of the interval that this partition owns, with no promoted routingHash in it.
	 */
	private scanItemsLocal(req: ScanItemsRpcRequest): ScanItemsRpcResponse {
		const collector = createQueryPageCollector({
			select: req.select,
			budget: req,
			estimateResponseBytes: (item) => (Array.isArray(item) ? estimateProjectedRowBytes(item) : estimateItemBytes(item)),
		});
		const { rowsRead, rowsWritten } = this.#store.scanStoragePage(
			{
				interval: { start: req.start, end: req.end },
				startInclusive: true,
				// One row beyond the budget tells a stopped read from a complete one.
				limit: Math.max(0, req.remainingEvaluatedItems) + 1,
				select: req.select,
				plan: req.plan,
			},
			collector.consume,
		);
		const page = collector.state;
		const last = page.lastEvaluatedCursor;
		const lastEvaluated = last && { hk: last.hk, sk: last.sk };
		let next: FokosStoragePosition | null = null;
		const budgetStopped = page.nextCursor !== null;
		if (budgetStopped) {
			// A budget stopped the read. It continues after the last evaluated row, or at its start when it
			// evaluated no row.
			next = lastEvaluated
				? { routingHash: this.fokos.routingHashForKey(lastEvaluated.hk), hk: lastEvaluated.hk, sk: KeyCodec.after(lastEvaluated.sk) }
				: req.start;
		}
		return {
			items: page.items,
			count: page.count,
			scannedCount: page.scannedCount,
			evaluatedBytes: page.evaluatedBytes,
			responseBytes: page.responseBytes,
			rowsReturned: page.rowsReturned,
			partitions: [{ ...this.answered({ rowsRead, rowsWritten })[0], itemCount: page.items.length }],
			lastEvaluated,
			next,
			budgetStopped,
		};
	}

	/** The entry of this partition, with the counts of the work it did itself. */
	private answered(counts: { rowsRead: number; rowsWritten: number }): ItemRpcPartitions {
		return [
			{ ...this.selfPartition(), rowsRead: counts.rowsRead, rowsWritten: counts.rowsWritten, databaseSize: this.#store.databaseSize },
		];
	}

	/**
	 * The entry of this partition in the `partitions` of an answer. Each partition writes only the depth
	 * that it has: a hash partition its hash depth, and a range partition its range depth.
	 */
	private selfPartition(): WirePartitionMeta {
		const identity = this.fokos.identity();
		const depth = identityDepth(identity);
		return { actorId: this.#actorId, ...(identity.kind === "hash" ? { hashDepth: depth } : { rangeDepth: depth }) };
	}

	/** The answer of a local transaction handler, which lists this partition only. */
	private ownAnswer<T>(outcome: T): T & TransactionPartitionsAnswer {
		return { ...outcome, partitions: [this.selfPartition()] };
	}

	// ═══ the test view ═══════════════════════════════════════════════════════

	/**
	 * The view the partition suites read. Every field derives from the runtime's public surface on
	 * each call, and nothing persists it. The suites read the promotion of one key with
	 * `promotedKeyStatus`.
	 */
	private async statusView(): Promise<PartitionStatusView> {
		const identity = this.fokos.identity();
		const routeContext = this.fokos.routeContext();
		const importInfo = this.fokos.lifecycle().import;
		const entries = (await this.fokos.fokosRpc("status", {})).split;

		const split = entries[0]?.repartition;
		let splitStatus: SplitStatusView | undefined;
		if (split) {
			const splitType: SplitType = split.kind === "hash_split" ? "hash" : "range";
			if (split.state === "queued" || split.state === "planned") {
				splitStatus = { status: "split_queued", splitType };
			} else {
				splitStatus = {
					status: split.state === "cutover" ? "split_started" : "split_completed",
					splitType,
					childPartitionContexts: this.fokos.children().map((child) => ({ ...routeContext, ...child.ref })),
					migratedChildDoNames: entries.filter((e) => e.target?.acknowledged).map((e) => e.target!.ref.doName),
				};
			}
		}

		return {
			depth: identityDepth(identity),
			partitionContext: routeContext,
			identityStored: identity,
			splitStatus,
			migrationStatus: derivedMigrationStatus(importInfo?.state),
			parentPartitionContext: importInfo?.source,
			parentSplitType: importInfo ? (importInfo.slice.kind === "hash_child" ? "hash" : "range") : undefined,
		};
	}

	// ═══ stale transaction recovery ══════════════════════════════════════════

	/**
	 * Asks the coordinator of each stale transaction to resolve it, and applies the answer to the rows
	 * that this partition owns. The answer goes through `dispatch`, which resolves the owner of each
	 * key again in the same synchronous block as the write.
	 */
	private async recoverStaleTransactions(): Promise<void> {
		const startedAt = this.#platform.now();
		const deadline = startedAt + STALE_RECOVERY_STEP_BUDGET_MS;
		// Each iteration claims one transaction and then asks its coordinator. A transaction that the
		// step does not reach keeps its place.
		const { staleLockScanRows } = this.config();
		for (let claimed = 0; claimed < staleLockScanRows; claimed++) {
			if (this.#platform.now() >= deadline) {
				return;
			}
			// FIXME: claim a batch of transactions in one storage transaction and drive them concurrently,
			// with a bounded fan-out.
			const [row] = this.#participant.claimStaleTransactions(startedAt, 1);
			if (!row) {
				return;
			}
			// A transaction whose rows here are all copies of a moved key belongs to the new owner, so
			// this partition does not ask the coordinator about it.
			if (this.#ownedRows(this.#store.listPendingTxKeys(row.transaction_id)).length === 0) {
				continue;
			}
			try {
				const ctx = this.fokos.routeContext();
				// The coordinator that drove the prepare. It forwards the call to the child that now owns the token.
				const { doName: coordinatorDoName, idempotencyToken } = parseCoordinatorRef(row.coordinator_json, row.transaction_id);
				const address = { nsTx: ctx.policy.nsTx, jurisdiction: ctx.topology.jurisdiction };
				const result = await txCoordinatorStubForParticipant(this.env, address, coordinatorDoName).recoverTransactionForParticipant({
					transactionId: row.transaction_id,
					idempotencyToken,
				});

				// This partition reads the rows and their owners again after the await, because a
				// promotion can cut over during the call to the coordinator. The decision applies only to
				// the rows that this partition owns now. The new owner of a moved key recovers its own
				// row of the lock after its import.
				const ownedRows = this.#ownedRows(this.#store.listPendingTxItems(row.transaction_id));
				if (ownedRows.length === 0) {
					continue;
				}
				const items = ownedRows.map(rowKeyOf);

				if (result.state === "COMMITTED") {
					await this.fokos.dispatch("txCommit", ctx, {
						transactionId: row.transaction_id,
						transactionTimestamp: ownedRows[0].transaction_ts,
						items,
					});
				} else if (result.state === "CANCELLED") {
					await this.fokos.dispatch("txCancel", ctx, { transactionId: row.transaction_id, items });
				} else if (result.state === "not_found") {
					const now = this.#platform.now();
					const lockCreatedAt = Math.min(...ownedRows.map((pending) => pending.created_at));
					const lockAgeMs = now - lockCreatedAt;
					if (lockAgeMs > IDEMPOTENCY_WINDOW_MS) {
						// A late prepare of a committed check can leave a lock that holds no decision:
						//
						//   1. The coordinator sends the prepare of a check of a present item. The answer gets
						//      lost, and the coordinator sends the prepare again. The first request is still in
						//      flight.
						//   2. The second prepare locks the key. The transaction commits, and this partition
						//      applies the check (last_read_ts rises to the timestamp T) and deletes the lock.
						//   3. The first prepare arrives now. It finds no lock of its transaction, so it is a
						//      new prepare to this partition. A check compares T only with last_write_ts, and
						//      the commit raised only last_read_ts, so the prepare passes and locks the key
						//      again.
						//
						// The stale job normally gets COMMITTED and releases this lock. But when the
						// coordinator has swept the transaction and the lock is older than the idempotency
						// window, the answer is not_found, and the lock must not be quarantined for an
						// operator: it refuses every writer of the key and has nothing to resolve. A put, an
						// update, or a delete in the same request makes the late prepare fail
						// (timestamp_conflict), so only a lock whose rows here are all checks gets here.
						//
						// Such a lock can be released with no decision. While a lock exists, no other request
						// changes its item, so the stamps below are the stamps from before the lock, plus the
						// commit of this transaction if it applied here. A check writes only its stamp. When
						// the stamp is already at or above T, a commit changes nothing, and a cancel changes
						// nothing, so a cancel is correct for either outcome of the transaction. When the
						// stamp is below T, the check did not apply here, and the quarantine stays.
						if (this.#checksAlreadyStamped(ownedRows)) {
							console.warn({
								...this.logParams(),
								message: "fokos/partition: released an over-age not_found lock of checks that are already stamped",
								transactionId: row.transaction_id,
								coordinatorDoName,
								idempotencyToken,
								keys: ownedRows.map((pending) => KeyCodec.pairForLog(pending.hk, pending.sk)),
								lockAgeMs,
							});
							await this.fokos.dispatch("txCancel", ctx, { transactionId: row.transaction_id, items });
							continue;
						}
						if (this.#store.guardPendingTx(row.transaction_id, now)) {
							console.error({
								...this.logParams(),
								message: "fokos/partition: lock-age guard: over-age lock with not_found",
								transactionId: row.transaction_id,
								coordinatorDoName,
								idempotencyToken,
								keys: ownedRows.map((pending) => KeyCodec.pairForLog(pending.hk, pending.sk)),
								lockCreatedAt,
								lockAgeMs,
								windowMs: IDEMPOTENCY_WINDOW_MS,
								doName: ctx.doName,
								partitionId: ctx.partitionId,
							});
						}
						continue;
					}

					await this.fokos.dispatch("txCancel", ctx, { transactionId: row.transaction_id, items });
				}
			} catch (e) {
				console.error({
					...this.logParams(),
					message: "fokos/partition: failed to poke stale TC",
					transactionId: row.transaction_id,
					error: String(e),
				});
			}
		}
	}

	/**
	 * True when each row holds only checks, and the stamp that a check of its item records is at or above
	 * the timestamp of the transaction: last_read_ts of a present item, and max_delete_tx_order_ts of an
	 * absent item. The caller must not await between this read and the release that depends on it.
	 */
	#checksAlreadyStamped(rows: ReturnType<PartitionStore["listPendingTxItems"]>): boolean {
		let maxDeleteTxOrderTs: number | undefined;
		return rows.every((pending) => {
			if (!pending.op_list.every(([, operation]) => operation === "check")) {
				return false;
			}
			const stamp = this.#store.getItemStamp(pending.routingHash, pending.hk, pending.sk).row;
			const recorded = stamp ? stamp.last_read_ts : (maxDeleteTxOrderTs ??= this.#store.getMaxDeleteTxOrderTs());
			return recorded >= pending.transaction_ts;
		});
	}

	/** The rows of `rows` that this partition owns now, with one owner check for each hash key. */
	#ownedRows<Row extends { hk: KeyBytes; sk: KeyBytes }>(rows: readonly Row[]): Row[] {
		return rows.filter(ownsByHashKey(this.fokos.ownerCheck()));
	}

	private logParams() {
		return {
			...this.#_coloInfo,
			actorId: this.#actorId,
			// Cloudflare Workers can truncate this to 1024 bytes. The runtime logs the full doName with its own lines.
			actorName: this.ctx.id.name,
			databaseSize: this.#store.databaseSize,
		};
	}
}

// ─── the range walk ───────────────────────────────────────────────────────────

/**
 * The sort keys of the hash key of a query inside the spans of one visit: the one interval span of the
 * query, clipped to the part that the visit serves.
 */
function visitSortKeys(hashKey: KeyBytes, spans: readonly QueryItemsSpan[]): { start: KeyBytes | null; end: KeyBytes | null } {
	invariant(spans.length === 1, "fokos/partition.visitSortKeys: a query visit has one interval span");
	const sortKeys = sortKeysOf(hashKey, spans[0].interval);
	invariant(sortKeys, "fokos/partition.visitSortKeys: a query visit holds sort keys of its hash key");
	return sortKeys;
}

/**
 * Restricts a query to one planned visit: the interval is clipped to the visit, and the cursor is kept
 * when it falls inside the visit, or dropped when the visit lies entirely after it. A visit that lies
 * entirely before the cursor is a routing defect: the walk filters those out first, and a read-through
 * caller that names one asks for rows it has already consumed.
 */
function clipQueryToVisit(req: QueryItemsRpcRequest, visit: { start: KeyBytes | null; end: KeyBytes | null }): QueryItemsRpcRequest {
	const start = visit.start ?? NO_SORT_KEY;
	let cursor: ScanCursor | null = null;
	if (req.cursor) {
		if (isChildFullyBeforeCursor(start, visit.end, req.cursor, req.direction)) {
			throw new FokosRoutingError(SHARDING_ROUTING_CODES.partition_misrouted, {
				message: "query cursor lies beyond the visited interval",
				attributes: { operation: "apiQueryItems" },
			});
		}
		cursor = cursorFallsInChild(start, visit.end, req.cursor) ? req.cursor : null;
	}
	return { ...req, interval: clipToChildRange(req.interval, visit.start, visit.end), cursor };
}

/**
 * The walk of a scan: each visit in storage order, while the budgets of the page last. A part that a
 * budget or its plan limit stopped ends the walk at the position where the part stopped. A visit that
 * the budgets leave no room for ends the walk at its start. After the last visit, the walk ends at
 * `resume`, where the plan stopped, or at the end of the interval.
 */
async function walkScanVisits(
	req: ScanItemsRpcRequest,
	visits: readonly FokosVisit[],
	resume: FokosStoragePosition | null,
	local: (req: ScanItemsRpcRequest) => ScanItemsRpcResponse | Promise<ScanItemsRpcResponse>,
	forward: (visit: FokosVisit, req: ScanItemsRpcRequest) => Promise<ScanItemsRpcResponse>,
): Promise<ScanItemsRpcResponse> {
	const budget = new QueryPageBudget(req);
	const out: ScanItemsRpcResponse = {
		items: [],
		count: 0,
		scannedCount: 0,
		evaluatedBytes: 0,
		responseBytes: 0,
		rowsReturned: 0,
		partitions: [],
		lastEvaluated: null,
		next: null,
		budgetStopped: false,
	};
	for (const visit of visits) {
		const [span] = visit.spans;
		invariant(span?.kind === "interval", "fokos/partition.walkScanVisits: a scan visit has one interval span");
		if (budget.exhausted) {
			out.next = span.interval.start;
			out.budgetStopped = true;
			return out;
		}
		const sub: ScanItemsRpcRequest = {
			...req,
			start: span.interval.start,
			end: span.interval.end,
			remainingEvaluatedItems: budget.remainingEvaluatedItems,
			remainingEvaluatedBytes: budget.remainingEvaluatedBytes,
			remainingResponseBytes: budget.remainingResponseBytes,
			remainingPartitionVisits: budget.remainingPartitionVisits,
			allowOversizedFirstItem: budget.allowOversizedFirstItem,
		};
		const part = visit.target === "local" ? await local(sub) : await forward(visit, sub);
		out.items.push(...part.items);
		out.count += part.count;
		out.scannedCount += part.scannedCount;
		out.evaluatedBytes += part.evaluatedBytes;
		out.responseBytes += part.responseBytes;
		out.rowsReturned += part.rowsReturned;
		out.partitions.push(...part.partitions);
		out.lastEvaluated = part.lastEvaluated ?? out.lastEvaluated;
		budget.consume(part);
		if (part.next !== null) {
			// A part that its plan limit stopped ends this walk too: the rest of the interval is after it.
			out.next = part.next;
			out.budgetStopped = part.budgetStopped;
			return out;
		}
	}
	out.next = resume;
	return out;
}

/**
 * Walks the frontier the runtime planned, in the order it planned it. The runtime owns the visits and
 * counts the forwards; this function owns the shared page budget, the cursor, and the early exits.
 */
async function walkRangeVisits(
	req: QueryItemsRpcRequest,
	visits: readonly FokosVisit<QueryItemsSpan>[],
	local: (req: QueryItemsRpcRequest) => QueryItemsRpcResponse | Promise<QueryItemsRpcResponse>,
	forward: (visit: FokosVisit<QueryItemsSpan>, req: QueryItemsRpcRequest) => Promise<QueryItemsRpcResponse>,
): Promise<QueryItemsRpcResponse> {
	const { interval, cursor, direction } = req;
	const budget = new QueryPageBudget(req);
	const out: QueryItemsRpcResponse = {
		items: [],
		count: 0,
		scannedCount: 0,
		evaluatedBytes: 0,
		responseBytes: 0,
		rowsReturned: 0,
		lastEvaluatedCursor: null,
		nextCursor: null,
		partitions: [],
		...(req.graphComputes === undefined ? {} : { graphComputed: req.graphComputes.map(() => []) }),
	};

	// The visits that can contribute to this page: they intersect the query interval, and they are not
	// entirely behind the resume cursor. Selecting them up front turns "could a later visit still
	// contribute?" into a plain index test, which both budget exits must answer before they emit a
	// continuation cursor.
	const candidates = visits
		.map((planned) => ({ planned, ...visitSortKeys(req.hashKey, planned.spans) }))
		.filter((visit) => {
			const start = visit.start ?? NO_SORT_KEY;
			return rangeIntersects(start, visit.end, interval) && !(cursor && isChildFullyBeforeCursor(start, visit.end, cursor, direction));
		});

	for (let i = 0; i < candidates.length; i++) {
		const visit = candidates[i];
		// A cursor is honest only if a later visit still holds rows for this query. Without this, a
		// budget exhausted by the LAST visit — one that drained itself and reported no cursor of its
		// own — would still hand the client a cursor, buying it one more round trip that returns zero
		// items. `db.ts:queryItems` applies the same rule across sub-queries.
		const hasLaterCandidate = i < candidates.length - 1;
		const sub: QueryItemsRpcRequest = {
			...clipQueryToVisit(req, visit),
			remainingEvaluatedItems: budget.remainingEvaluatedItems,
			remainingEvaluatedBytes: budget.remainingEvaluatedBytes,
			remainingResponseBytes: budget.remainingResponseBytes,
			remainingPartitionVisits: budget.remainingPartitionVisits,
			allowOversizedFirstItem: budget.allowOversizedFirstItem,
		};
		const part = visit.planned.target === "local" ? await local(sub) : await forward(visit.planned, sub);

		if (req.select === "projection") {
			out.items.push(...part.items);
		}
		out.partitions.push(...part.partitions);
		part.graphComputed?.forEach((rows, k) => out.graphComputed![k].push(...rows));
		out.count += part.count;
		out.scannedCount += part.scannedCount;
		out.evaluatedBytes += part.evaluatedBytes;
		out.responseBytes += part.responseBytes;
		out.rowsReturned += part.rowsReturned;
		out.lastEvaluatedCursor = part.lastEvaluatedCursor ?? out.lastEvaluatedCursor;
		budget.consume(part);

		if (part.nextCursor !== null) {
			out.nextCursor = part.nextCursor;
			break;
		}
		// The visit drained as a shared budget reached zero: resume strictly after the last evaluated
		// candidate (a leaf cursor carries no `inclusive` flag).
		if (budget.budgetExhausted) {
			if (hasLaterCandidate && out.lastEvaluatedCursor) {
				out.nextCursor = out.lastEvaluatedCursor;
			}
			break;
		}
		if (budget.visitsExhausted && hasLaterCandidate) {
			console.warn(
				`fokos/partition.walkRangeVisits: remainingPartitionVisits reached (${req.remainingPartitionVisits}), emitting boundary cursor`,
			);
			out.nextCursor = makeBoundaryCursor(req.hashKey, visit.start ?? NO_SORT_KEY, visit.end, direction);
			break;
		}
	}
	return out;
}

// ─── helpers ──────────────────────────────────────────────────────────────────

/**
 * This node answers for every operation it was given, whichever part evaluated it. An execution
 * failure belongs to no operation and outranks every per-operation rejection, so it travels up as it
 * arrived. An accepted part sends no array, so its operations passed. The answer lists the partitions
 * of every part, in part order.
 */
function mergePrepare(parts: Array<FokosPart<PrepareRequest, PrepareResponse>>): PrepareResponse {
	const partitions = parts.flatMap((p) => p.result.partitions);
	const executionFailure = parts.find((p) => p.result.outcome === "rejected" && !p.result.results);
	if (executionFailure) {
		return { ...executionFailure.result, partitions };
	}
	if (!parts.some((p) => p.result.outcome === "rejected")) {
		return { outcome: "accepted", partitions };
	}
	const merged: ParticipantOperationResultEncoded[] = [];
	let offset = 0;
	for (const { request, result } of parts) {
		if (result.outcome === "accepted") {
			merged.push(...request.items.map((item) => ({ outcome: "passed" as const, opIndex: item.opIndex })));
		} else {
			merged.push(...result.results.map((r) => withOffset(r, offset)));
		}
		offset += result.partitions.length;
	}
	applyImageCap(merged);
	return { outcome: "rejected", results: merged, partitions };
}

/** The migration status the partition suites read, taken from the import state. */
function derivedMigrationStatus(state: FokosImportState | undefined): PartitionStatusView["migrationStatus"] {
	switch (state) {
		case undefined:
			return undefined;
		case "awaiting_data":
			return "migration_initialized";
		case "importing":
			return "migration_migrating";
		default:
			return "migration_completed";
	}
}

/** The promotion status the partition suites read, taken from the repartition state. */
function promotedKeyStatusOf(state: RepartitionState): PromotedKeyStatus {
	if (state === "queued" || state === "planned") {
		return "queued";
	}
	if (state === "cutover") {
		return "promoting";
	}
	return "promoted";
}

/** Transient: the partition is healthy but past its cap, and a split will bring it back under. */
function errExceededDatabaseSize(operationName: string): FokosUnavailableError {
	return new FokosUnavailableError(UNAVAILABLE_CODES.partition_over_size, {
		message: "partition exceeded its limits, please retry later",
		attributes: { operation: operationName },
	});
}

/** A non-transactional write reached an item that an in-progress transaction holds. */
function itemLockedError(transactionId: string, hashKey: KeyBytes, sortKey: KeyBytes): FokosConflictError {
	return new FokosConflictError(CONFLICT_CODES.item_locked_by_transaction, {
		message: "item is locked by an in-progress transaction, retry later",
		attributes: { transactionId, ...decodeItemKeys(hashKey, sortKey) },
	});
}

function sumSqlMetrics(...results: Array<{ rowsRead: number; rowsWritten: number }>) {
	let rowsRead = 0;
	let rowsWritten = 0;
	for (const r of results) {
		rowsRead += r.rowsRead;
		rowsWritten += r.rowsWritten;
	}
	return { rowsRead, rowsWritten };
}

function producerEpochFenced(epoch: number): FokosConflictError {
	return new FokosConflictError(CONFLICT_CODES.producer_epoch_fenced, {
		message: "the producer sent this call with an epoch below the epoch that the receiver stored",
		attributes: { epoch },
	});
}
