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
export { FokosDB, isFokosDBError } from "./db.js";
export type { FokosDBError, FokosDBOptions, FokosDBResolvedOptions, FokosDBRetryOptions } from "./db.js";
export { FokosDBStd } from "./fokos-std.js";
export { systemPlatform } from "../shared/platform.js";
export type { FokosPlatform, FokosTimer } from "../shared/platform.js";

// ─── Item data and single-item operations ─────────────────────────────────────

export { DATA_KINDS } from "../shared/types.js";
export type {
	AnsweredPartitionMeta,
	ConditionCheckImage,
	DataKind,
	DecodedItemData,
	DeleteItemOptions,
	DeleteItemResult,
	FokosMeta,
	FokosTypeOverrides,
	GetItemOptions,
	GetItemResult,
	GetItemProjectedOptions,
	GetItemProjectedResult,
	HashKey,
	ItemDeleter,
	ItemGetter,
	ItemKey,
	ItemPutter,
	ItemQuerier,
	ItemScanner,
	GsiReader,
	OperationMetrics,
	PartitionMeta,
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
	QuerySelect,
	ReadItem,
	ReadItemValue,
	ProjectedReadItem,
	ReadResultItem,
	ReturnValues,
	ReturnValuesOnConditionCheckFailure,
	ScanItemsOptions,
	ScanItemsProjectedOptions,
	ScanItemsResult,
	SinglePartitionMeta,
	SortKey,
	SortKeyCondition,
} from "../shared/types.js";

// ─── Transactions ─────────────────────────────────────────────────────────────

// Only what a caller of FokosDB needs. The 2PC wire types — the coordinator requests, the driver
// items, and the encoded read results that carry `projected` as a positional row — live in
// `shared/transaction-wire-types.ts`, so the public surface shows one read envelope and never the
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
	TransactWriteExecutionMode,
	TransactWriteItemsResult,
	TransactWriteOperationResult,
} from "../shared/transaction-api-types.js";

// ─── Batch item operations ────────────────────────────────────────────────────

export type {
	BatchGetItemKey,
	BatchGetItemResult,
	BatchGetItemsOptions,
	BatchGetItemsResult,
	BatchUnprocessedCode,
	BatchWriteItem,
	BatchWriteItemResult,
	BatchWriteItemsOptions,
	BatchWriteItemsResult,
	ItemBatcher,
} from "../shared/batch-api-types.js";

// ─── Graph reads ──────────────────────────────────────────────────────────────

export type {
	GraphCondition,
	GraphDerivedValue,
	GraphEach,
	GraphEachOk,
	GraphFailure,
	GraphGetItemsOptions,
	GraphGetItemsResult,
	GraphGetItemsStats,
	GraphGetOk,
	GraphGetOp,
	GraphGetResult,
	GraphGiven,
	GraphNotRun,
	GraphOk,
	GraphOmittedOk,
	GraphOp,
	GraphOpCommon,
	GraphQueryOk,
	GraphQueryOp,
	GraphQueryResult,
	GraphRejected,
	GraphResult,
	GraphResultOf,
	GraphSkipped,
	GraphSkipReason,
	GraphSortKeyCondition,
	GraphTransactGetOk,
	GraphTransactGetOp,
	GraphUnprocessed,
	GraphValueSource,
	ItemGraphReader,
} from "../shared/graph/types.js";

// ─── Expressions ──────────────────────────────────────────────────────────────

export type { JsonComposite, JsonPrimitive, JsonValue } from "../shared/json-types.js";

export { EXPRESSION_LIMITS } from "../shared/expression/limits.js";
export type { ExpressionLimitName } from "../shared/expression/limits.js";
export { EXPRESSION_NATIVE_TYPES } from "../shared/expression/types.js";
export type {
	ConditionExpression,
	ExpressionNativeType,
	ExpressionReference,
	ExpressionValue,
	ProjectionExpression,
	UpdateAction,
	UpdateExpression,
	UpdateTarget,
} from "../shared/expression/types.js";
export type { ProjectedItem, ProjectedValue } from "../shared/expression/projection.js";
export type { ExpressionErrorCode } from "../shared/expression/errors.js";

// ─── Table options ────────────────────────────────────────────────────────────

export type { FokosTableIdentity, FokosTableOptions, SplitConditions } from "../shared/partition-context.js";
export { DEFAULT_LIMITS } from "../shared/transaction-limits.js";
export type { FokosDBLimitOverrides, FokosDBLimits } from "../shared/transaction-limits.js";

// ─── Errors ───────────────────────────────────────────────────────────────────

export {
	FokosError,
	FokosValidationError,
	FokosExpressionError,
	FokosConflictError,
	FokosUnavailableError,
	FokosTransactionPendingError,
	FokosRoutingError,
	FokosInternalError,
} from "../shared/errors.js";
export type { FokosErrorOrigin, FokosErrorWire } from "../shared/errors.js";
export { FokosConditionCheckError, FokosTransactionCancelledError, isFokosAnyError } from "../shared/errors-operations.js";
export type { FokosAnyError, FokosErrorCode } from "../shared/errors-operations.js";
