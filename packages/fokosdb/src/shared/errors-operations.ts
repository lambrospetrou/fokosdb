/**
 * The errors of the FokosDB operations: the categories whose fields hold types of the FokosDB data
 * model, and the union of every error the library raises.
 *
 * `errors.ts` holds the machinery and the generic categories, and imports nothing. This module adds
 * what depends on the types of the library, in the same way that another package extends `errors.ts`.
 */

import {
	CONFLICT_CODES,
	CORE_INTERNAL_CODES,
	EXPRESSION_CODES,
	FOKOS_CODE_TABLES,
	FokosConflictError,
	FokosError,
	FokosInternalError,
	FokosThrottledError,
	FokosTransactionPendingError,
	FokosUnavailableError,
	FokosUnprocessableError,
	FokosValidationError,
	INTERNAL_CODES,
	THROTTLED_CODES,
	TRANSACTION_PENDING_CODES,
	UNAVAILABLE_CODES,
	UNPROCESSABLE_CODES,
	VALIDATION_CODES,
	defineCategoryGuard,
	defineCodes,
	defineErrorGuard,
	type FokosCodeDef,
	type FokosCodesOf,
	type FokosErrorOptions,
} from "./errors.js";
import {
	FOKOS_SHARDING_CODE_TABLES,
	SHARDING_UNAVAILABLE_CODES,
	SHARDING_VALIDATION_CODES,
	type FokosShardingAnyError,
} from "../sharding/errors.js";
import type { ExpressionError, ExpressionErrorCode } from "./expression/errors.js";
import type { ConditionFailedReason, TransactWriteOperationResult } from "./transaction-api-types.js";
import type { AnsweredPartitionMeta } from "./types.js";
import type { FokosMeta } from "../protocol/fokosdb/meta.js";

export const CONDITION_CHECK_CODES = defineCodes("FokosConditionCheckError", "caller", 409, {
	condition_failed: "usbs9w",
});

/**
 * Not retryable: the transaction applied nothing, but a premise did not hold, and a retry of the same call
 * can commit a stale value. Only the caller can decide if the request is still correct. It reads `results`.
 */
export const TRANSACTION_CANCELLED_CODES = defineCodes("FokosTransactionCancelledError", "caller", 409, {
	transaction_cancelled: "zd7rzd",
});

/**
 * `putItem`, `deleteItem`, and `updateItem` raise it when their condition fails, in the client and in the
 * local API of a custom operation.
 */
export class FokosConditionCheckError<C extends string = string> extends FokosError<"FokosConditionCheckError", C> {
	static readonly tag = "FokosConditionCheckError";
	/**
	 * The same record that a rejected transaction result holds. `reason.item` is the old item image when
	 * the caller asked for one and the item exists.
	 */
	readonly reason: ConditionFailedReason;
	/** The partition that evaluated the condition, with its counts. */
	readonly meta: FokosMeta<AnsweredPartitionMeta>;

	constructor(
		code: FokosCodeDef<"FokosConditionCheckError", C>,
		options: FokosErrorOptions & { reason: ConditionFailedReason; meta: FokosMeta<AnsweredPartitionMeta> },
	) {
		super(code, options);
		this.reason = options.reason;
		this.meta = options.meta;
	}
}

/**
 * `transactWriteItems` raises it when the transaction cancelled. The transaction applied nothing.
 *
 * Its origin and hint come from the codes of the rejected entries, unless the call site passes others.
 * The first origin in the order `caller`, `internal`, `service` wins: a premise that must change comes
 * before a defect, and only a cancel whose every failure clears on its own is a service condition.
 */
export class FokosTransactionCancelledError<C extends string = string> extends FokosError<"FokosTransactionCancelledError", C> {
	static readonly tag = "FokosTransactionCancelledError";
	/**
	 * One entry for each operation, in request order. A rejected entry carries the premise of that
	 * operation that did not hold. A failed entry carries the error of the partition that owns it.
	 */
	readonly results: TransactWriteOperationResult[];
	/** The partitions that the operations of `results` name by `partitionIndex`. */
	readonly meta: FokosMeta;

	constructor(
		code: FokosCodeDef<"FokosTransactionCancelledError", C>,
		options: FokosErrorOptions & { results: TransactWriteOperationResult[]; meta: FokosMeta },
	) {
		// The first rejected or failed entry of each origin, in request order. A caller entry wins, so the loop stops at the first one.
		let caller: FokosCodeDef | undefined;
		let internal: FokosCodeDef | undefined;
		let service: FokosCodeDef | undefined;
		for (const r of options.results) {
			if (r.outcome !== "rejected" && r.outcome !== "failed") {
				continue;
			}
			const def = FOKOS_LIBRARY_CODES.get(r.outcome === "rejected" ? r.reason.code : r.code);
			if (def?.origin === "caller") {
				caller = def;
				break;
			}
			if (def?.origin === "internal") {
				internal ??= def;
			} else if (def?.origin === "service") {
				service ??= def;
			}
		}
		const decisive = caller ?? internal ?? service;
		super(code, { origin: decisive?.origin, httpStatusHint: decisive?.httpStatusHint, ...options });
		this.results = options.results;
		this.meta = options.meta;
	}
}

/**
 * The error that every FokosDB method raises. The category (`_tag`) tells the action of the caller, and
 * the set of categories is closed. The code is open: a new code is not a breaking change. Narrow a known
 * code with `FokosError.isCode` and a definition of `FOKOS_DB_CODES`.
 *
 * `meta` names the partitions that answered the request before the error, and the partition that raised
 * it. It is absent when nothing answered: a validation error before any I/O, or a failure of the RPC
 * from the Worker to the first partition.
 */
export type FokosDBError = (
	| FokosValidationError<string>
	| FokosUnprocessableError<string>
	| FokosConditionCheckError<string>
	| FokosConflictError<string>
	| FokosTransactionCancelledError<string>
	| FokosTransactionPendingError<string>
	| FokosUnavailableError<string>
	| FokosThrottledError<string>
	| FokosInternalError<string>
) & { readonly meta?: FokosMeta };

/** True for an error of a category of `FokosDBError`, after any number of hops. It does not read the code. */
export const isFokosDBError = defineCategoryGuard<FokosDBError>(
	FokosValidationError,
	FokosUnprocessableError,
	FokosConditionCheckError,
	FokosConflictError,
	FokosTransactionCancelledError,
	FokosTransactionPendingError,
	FokosUnavailableError,
	FokosThrottledError,
	FokosInternalError,
);

// Only a test RPC raises `test_rpc_disabled`, only `fokosInspect` raises `inspect_request_invalid`, and
// only partitions and materialization objects exchange `producer_epoch_fenced`. No FokosDB method raises
// them to its caller.
const {
	test_rpc_disabled: _testRpcDisabled,
	inspect_request_invalid: _inspectRequestInvalid,
	...CALLER_VALIDATION_CODES
} = VALIDATION_CODES;
const { producer_epoch_fenced: _producerEpochFenced, ...CALLER_CONFLICT_CODES } = CONFLICT_CODES;

/**
 * The codes that a caller of FokosDB can act on, with the sharding codes that a FokosDB method raises to
 * its caller. Each entry is the definition object of its source table. The internal codes are not here:
 * a caller reports them all in the same way.
 */
export const FOKOS_DB_CODES = {
	...CALLER_VALIDATION_CODES,
	...EXPRESSION_CODES,
	...UNPROCESSABLE_CODES,
	...CONDITION_CHECK_CODES,
	...CALLER_CONFLICT_CODES,
	...TRANSACTION_CANCELLED_CODES,
	...TRANSACTION_PENDING_CODES,
	...UNAVAILABLE_CODES,
	...THROTTLED_CODES,
	key_not_well_formed_utf16: SHARDING_VALIDATION_CODES.key_not_well_formed_utf16,
	key_encode_empty: SHARDING_VALIDATION_CODES.key_encode_empty,
	partition_context_options_invalid: SHARDING_VALIDATION_CODES.partition_context_options_invalid,
	partition_migrating: SHARDING_UNAVAILABLE_CODES.partition_migrating,
	protocol_version_unsupported: SHARDING_UNAVAILABLE_CODES.protocol_version_unsupported,
} as const;

/**
 * Every error the library raises, with each code that this version knows. `_tag` and `code` are
 * literals here, so a switch narrows and stays exhaustive. For the server code and the tests.
 */
export type FokosAnyError =
	| FokosValidationError<FokosCodesOf<typeof VALIDATION_CODES>>
	| (FokosValidationError<FokosCodesOf<typeof EXPRESSION_CODES>> & {
			readonly attributes: { readonly expressionCode: ExpressionErrorCode };
	  })
	| FokosUnprocessableError<Exclude<FokosCodesOf<typeof UNPROCESSABLE_CODES>, "expression_evaluation_failed">>
	| (FokosUnprocessableError<"expression_evaluation_failed"> & {
			readonly attributes: { readonly expressionCode: ExpressionErrorCode };
	  })
	| FokosConditionCheckError<FokosCodesOf<typeof CONDITION_CHECK_CODES>>
	| FokosConflictError<FokosCodesOf<typeof CONFLICT_CODES>>
	| FokosTransactionCancelledError<FokosCodesOf<typeof TRANSACTION_CANCELLED_CODES>>
	| FokosTransactionPendingError<FokosCodesOf<typeof TRANSACTION_PENDING_CODES>>
	| FokosUnavailableError<FokosCodesOf<typeof UNAVAILABLE_CODES>>
	| FokosThrottledError<FokosCodesOf<typeof THROTTLED_CODES>>
	| FokosInternalError<FokosCodesOf<typeof INTERNAL_CODES>>
	| FokosInternalError<FokosCodesOf<typeof CORE_INTERNAL_CODES>>
	| FokosShardingAnyError;

export type FokosErrorCode = FokosAnyError["code"];

/** Every code table of the library. */
export const FOKOS_LIBRARY_CODE_TABLES = [
	...FOKOS_CODE_TABLES,
	...FOKOS_SHARDING_CODE_TABLES,
	CONDITION_CHECK_CODES,
	TRANSACTION_CANCELLED_CODES,
] as const;

/** Every code definition of the library by its code. */
const FOKOS_LIBRARY_CODES: ReadonlyMap<string, FokosCodeDef> = new Map(
	FOKOS_LIBRARY_CODE_TABLES.flatMap((table) => Object.values(table).map((def) => [def.code, def] as const)),
);

/** True for an error of `FokosAnyError`, after any number of hops. */
export const isFokosAnyError = defineErrorGuard<FokosAnyError>(...FOKOS_LIBRARY_CODE_TABLES);

/**
 * Runs `fn`, and raises an `ExpressionError` from it as a FokosError. The original error is the
 * `cause`, and its `ExpressionErrorCode` is `attributes.expressionCode`.
 *
 * SQLite could not evaluate the expression on the data of the item (`runtime_capability`): a
 * `FokosUnprocessableError` with `expression_evaluation_failed`. The compiler rejects the static
 * defects first, so this error comes mostly from the data of the item. Each other code: a
 * `FokosValidationError` with `expression_invalid`.
 */
export function withExpressionErrors<T>(fn: () => T): T {
	try {
		return fn();
	} catch (e) {
		const expressionError = e as Partial<ExpressionError> | null;
		if (expressionError?.name !== "ExpressionError") {
			throw e;
		}
		const attributes = { expressionCode: expressionError.code };
		if (expressionError.code === "runtime_capability") {
			throw new FokosUnprocessableError(UNPROCESSABLE_CODES.expression_evaluation_failed, {
				message: "expression cannot be evaluated on this item",
				cause: e,
				attributes,
			});
		}
		throw new FokosValidationError(EXPRESSION_CODES.expression_invalid, { message: "expression is not valid", cause: e, attributes });
	}
}

/** The error that says the stored or reported answers of a transaction cannot be read back. */
export function unexpectedTransactionStateError(detail: string, attributes: Record<string, unknown> = {}): FokosInternalError {
	return new FokosInternalError(INTERNAL_CODES.unexpected_transaction_state, {
		message: "unexpected transaction state",
		attributes: { detail, ...attributes },
	});
}
