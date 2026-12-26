/**
 * Client entry point: everything a Worker needs to talk to a FokosDB table.
 *
 * This file IS the public surface. Every name is listed, never `export *`, so adding a type to a
 * shared module does not publish it and the list below is the whole inventory a caller can reach.
 *
 * It reaches into `../shared/` per module rather than through a barrel, so an entry pulls in only
 * the modules it names. Nothing here imports a Durable Object class as a value, which keeps the
 * server implementation out of this bundle.
 */
export { FokosDB } from "./db.js";
export type { FokosDBOptions, FokosDBResolvedOptions, FokosDBRetryOptions } from "./db.js";
export { FokosDBStd } from "./fokos-std.js";
export { systemPlatform } from "../shared/platform.js";
export type { FokosPlatform, FokosTimer } from "../shared/platform.js";

// ─── Item data and single-item operations ─────────────────────────────────────

export { DATA_KINDS } from "../protocol/fokosdb/items.js";
export type {
	AnsweredPartitionMeta,
	DecodedItemData,
	DeleteItemOptions,
	DeleteItemResult,
	GetItemOptions,
	GetItemResult,
	GetItemProjectedOptions,
	GetItemProjectedResult,
	ItemDeleter,
	ItemGetter,
	ItemKey,
	ItemPutter,
	ItemQuerier,
	ItemScanner,
	ItemUpdater,
	GsiReader,
	PutItemOptions,
	PutItemResult,
	QueryItemsOptions,
	QueryItemsPage,
	QueryItemsProjectedOptions,
	QueryItemsProjectedResult,
	QueryItemsResult,
	FokosGsi,
	GsiQueryItemsResult,
	GsiReadItem,
	GsiScanItemsOptions,
	GsiScanItemsProjectedOptions,
	ReadItem,
	ReadItemValue,
	ProjectedReadItem,
	ReadResultItem,
	ScanItemsOptions,
	ScanItemsProjectedOptions,
	ScanItemsResult,
	SinglePartitionMeta,
	SortKeyCondition,
	UpdateItemOptions,
	UpdateItemResult,
} from "../shared/types.js";
export type {
	ConditionCheckImage,
	DataKind,
	FokosTypeOverrides,
	HashKey,
	QuerySelect,
	ReturnValues,
	ReturnValuesOnConditionCheckFailure,
	SortKey,
	UpdateReturnValues,
} from "../protocol/fokosdb/items.js";
export type { FokosMeta, OperationMetrics, PartitionMeta } from "../protocol/fokosdb/meta.js";

// ─── Transactions ─────────────────────────────────────────────────────────────

// Only what a caller of FokosDB needs. The 2PC wire types — the coordinator requests, the driver
// items, and the encoded read results that carry `projected` as a positional row — live in
// `protocol/fokosdb/transactions.ts`, so the public surface shows one read envelope and never the
// wire beneath it.
export type {
	FokosDBAPI,
	ItemTransactor,
	TransactGetItemResult,
	RejectionReason,
	TransactGetItemKey,
	TransactGetItemsOptions,
	TransactGetItemsResult,
	TransactWriteItem,
	TransactWriteItemsOptions,
	TransactWriteItemsResult,
	TransactWriteOperationResult,
} from "../shared/transaction-api-types.js";
export type { TransactWriteExecutionMode } from "../protocol/fokosdb/transactions.js";

// ─── Batch item operations ────────────────────────────────────────────────────

export type {
	BatchGetItemKey,
	BatchGetItemResult,
	BatchGetItemsOptions,
	BatchGetItemsResult,
	BatchWriteItem,
	BatchWriteItemResult,
	BatchWriteItemsOptions,
	BatchWriteItemsResult,
	ItemBatcher,
} from "../shared/batch-api-types.js";
export type { BatchUnprocessedCode } from "../protocol/fokosdb/items.js";

// ─── Graph reads ──────────────────────────────────────────────────────────────

export type {
	ElementValue,
	FromValue,
	GraphForEachOk,
	GraphForEachOp,
	GraphGetItemsOptions,
	GraphGetItemsResult,
	GraphFailure,
	GraphGetOk,
	GraphGetOp,
	GraphGetResult,
	GraphNotRun,
	GraphOk,
	GraphOmittedOk,
	GraphOp,
	GraphOpCommon,
	GraphQueryOk,
	GraphQueryOp,
	GraphQueryResult,
	GraphRejected,
	GraphResultOf,
	GraphSkipped,
	GraphTransactGetOk,
	GraphTransactGetOp,
	GraphUnprocessed,
	ItemGraphReader,
} from "../shared/graph/types.js";
export type { GraphSortKeyCondition } from "../protocol/fokosdb/graph.js";

// ─── Custom partition operations ──────────────────────────────────────────────

export type { CallPartitionOptions, CallPartitionResult, FokosCustomOperationSpec } from "../shared/custom-operation-types.js";

// ─── Expressions ──────────────────────────────────────────────────────────────

export type { JsonComposite, JsonPrimitive, JsonValue } from "../protocol/fokosdb/json.js";

export { EXPRESSION_LIMITS } from "../shared/expression/limits.js";
export type { ExpressionLimitName } from "../shared/expression/limits.js";
export { EXPRESSION_NATIVE_TYPES } from "../protocol/fokosdb/expressions.js";
export type {
	ConditionExpression,
	ExpressionNativeType,
	ExpressionReference,
	ExpressionValue,
	ProjectionExpression,
	UpdateAction,
	UpdateExpression,
	UpdateTarget,
} from "../protocol/fokosdb/expressions.js";
export type { ProjectedItem, ProjectedValue } from "../shared/expression/projection.js";
export type { ExpressionErrorCode } from "../shared/expression/errors.js";

// ─── Admin ────────────────────────────────────────────────────────────────────

export type {
	AdminShardGroup,
	FokosDBAdmin,
	KeyTarget,
	PartitionTarget,
	RangeBoundary,
	RangeInterval,
	RepartitionRefusal,
	RepartitionRequest,
	RepartitionResult,
	RepartitionStatus,
	StatusTarget,
} from "./admin.js";
export type { FokosImportState, RepartitionKind, RepartitionState, TargetInitialization } from "../protocol/sharding/control.js";

// ─── Table options ────────────────────────────────────────────────────────────

export type { FokosDBNamespaces, FokosTableIdentity, FokosTableOptions } from "../shared/partition-context.js";
export type { RangeBoundaryRestriction, RangeSplitConditions, SplitConditions } from "../protocol/fokosdb/policy.js";
export { DEFAULT_LIMITS } from "../shared/transaction-limits.js";
export type { FokosDBLimitOverrides, FokosDBLimits } from "../protocol/fokosdb/policy.js";

// ─── Errors ───────────────────────────────────────────────────────────────────

export {
	FokosError,
	FokosValidationError,
	FokosUnprocessableError,
	FokosConflictError,
	FokosUnavailableError,
	FokosThrottledError,
	FokosTransactionPendingError,
	FokosInternalError,
} from "../shared/errors.js";
export type { FokosErrorOrigin, FokosErrorWire } from "../protocol/sharding/errors.js";
export { FOKOS_DB_CODES, FokosConditionCheckError, FokosTransactionCancelledError, isFokosDBError } from "../shared/errors-operations.js";
export type { FokosDBError } from "../shared/errors-operations.js";
