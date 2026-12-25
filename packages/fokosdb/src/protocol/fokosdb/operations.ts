/**
 * The RPC methods of the FokosDB Durable Objects: the request and the answer of each operation that
 * `dispatch` runs, and the methods that do not go through `dispatch`. A method name, its arguments, and
 * its answer are part of the wire format.
 */
import type { FokosProtocolField } from "../sharding/level.js";
import type { GraphStepRequest, GraphStepResponse } from "./graph.js";
import type { FokosInspectRequest, FokosInspectResponse } from "./inspect.js";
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
	PutItemRpcRequest,
	PutItemRpcResponse,
	QueryItemsRpcRequest,
	QueryItemsRpcResponse,
	ScanItemsRpcRequest,
	ScanItemsRpcResponse,
	UpdateItemRpcRequest,
	UpdateItemRpcResponse,
} from "./items.js";
import type {
	ApplyLatestImagesRequest,
	ApplyLatestImagesResponse,
	GsiWriteEntriesRequest,
	GsiWriteEntriesResponse,
} from "./materialization.js";
import type {
	AdminForceResolveTransactionRequest,
	AdminForceResolveTransactionResponse,
	CancelRequest,
	CancelResponse,
	CommitRequest,
	CommitResponse,
	InitiateWriteRequest,
	InitiateWriteResponseEncoded,
	PrepareRequest,
	PrepareResponse,
	ReadForTransactionRequest,
	ReadForTransactionResponse,
	ReadSnapshotRequest,
	ReadSnapshotResponse,
	RecoverTransactionRequest,
	RecoverTransactionResult,
	SingleShotRequest,
	SingleShotResponse,
} from "./transactions.js";

// ─── FokosDBPartitionDO ──────────────────────────────────────────────────────

/**
 * The operations of `FokosDBPartitionDO` that other components call. The operations that only a test
 * calls are not here.
 */
export type PartitionWireOps = {
	apiPutItem: { req: PutItemRpcRequest; res: PutItemRpcResponse };
	apiGetItem: { req: GetItemRpcRequest; res: GetItemRpcResponse };
	apiDeleteItem: { req: DeleteItemRpcRequest; res: DeleteItemRpcResponse };
	apiUpdateItem: { req: UpdateItemRpcRequest; res: UpdateItemRpcResponse };
	apiQueryItems: { req: QueryItemsRpcRequest; res: QueryItemsRpcResponse };
	apiScanItems: { req: ScanItemsRpcRequest; res: ScanItemsRpcResponse };
	apiBatchGetItems: { req: BatchGetItemsRpcRequest; res: BatchGetItemsRpcResponse };
	apiBatchWriteItems: { req: BatchWriteItemsRpcRequest; res: BatchWriteItemsRpcResponse };
	/** Runs the reads of one step of `graphGetItems`. */
	apiGraphGetStep: { req: GraphStepRequest; res: GraphStepResponse };
	/** Runs the custom operation `name`. The registry holds it as `custom.<name>`. */
	apiCustom: { req: CustomOperationRpcRequest; res: CustomOperationRpcResponse };
	gsiWriteEntries: { req: GsiWriteEntriesRequest; res: GsiWriteEntriesResponse };
	txPrepare: { req: PrepareRequest; res: PrepareResponse };
	txCommit: { req: CommitRequest; res: CommitResponse };
	txCancel: { req: CancelRequest; res: CancelResponse };
	txReadForTransaction: { req: ReadForTransactionRequest; res: ReadForTransactionResponse };
	txReadSnapshot: { req: ReadSnapshotRequest; res: ReadSnapshotResponse };
	txExecuteSingleShot: { req: SingleShotRequest; res: SingleShotResponse };
	adminForceResolveTransaction: { req: AdminForceResolveTransactionRequest; res: AdminForceResolveTransactionResponse };
};

/** The RPC methods of `FokosDBPartitionDO` that do not go through `dispatch`. */
export type PartitionMethods = {
	/** The read-only view of the protocol state of the partition. It takes no route context and creates no identity. */
	fokosInspect(req: FokosInspectRequest): Promise<FokosInspectResponse>;
};

// ─── FokosDBTransactionCoordinatorDO ─────────────────────────────────────────

/**
 * The operations of the coordinator. Both are keyed by the idempotency token, and both handlers
 * await partitions, so each durable transition tests ownership itself (see `transition`).
 */
export type CoordinatorOps = {
	initiateWrite: { req: InitiateWriteRequest; res: InitiateWriteResponseEncoded };
	recoverTransaction: { req: RecoverTransactionRequest; res: RecoverTransactionResult };
};

/** The RPC methods of the coordinator that do not go through `dispatch`. */
export type CoordinatorMethods = {
	/** Called by a partition whose lock is stale. `protocol` is the level of the partition. */
	recoverTransactionForParticipant(req: RecoverTransactionRequest & FokosProtocolField): Promise<RecoverTransactionResult>;
	/** The read-only view of the protocol state of the coordinator. It takes no route context and creates no identity. */
	fokosInspect(req: FokosInspectRequest): Promise<FokosInspectResponse>;
};

// ─── FokosDBMaterializationDO ────────────────────────────────────────────────

export type MaterializationOps = {
	applyLatestImages: { req: ApplyLatestImagesRequest; res: ApplyLatestImagesResponse };
};

/** The RPC methods of `FokosDBMaterializationDO` that do not go through `dispatch`. */
export type MaterializationMethods = {
	/** The `targetId` of each GSI target of the stored target list, or null when the object has no list. */
	fokosGsiTargetIds(args: FokosProtocolField): string[] | null;
};
