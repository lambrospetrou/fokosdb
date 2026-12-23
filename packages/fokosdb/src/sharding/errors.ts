/**
 * The error codes that the sharding runtime raises: the key and context validation, routing, identity,
 * and the repartition protocol.
 *
 * They extend the categories of `shared/errors.ts` with `defineCodes`, as `shared/errors-operations.ts`
 * does for the FokosDB operations. A caller of the runtime checks a code with `FokosError.isCode` and a
 * definition of these tables. The runtime also raises `invariant_failed` and `foreign_error`, which stay
 * in `CORE_INTERNAL_CODES` of `shared/errors.ts`, and `overloaded` of `THROTTLED_CODES`, which
 * `FokosError.wrap` raises.
 */
import {
	CORE_INTERNAL_CODES,
	defineCategoryGuard,
	defineCodes,
	type FokosCodesOf,
	FokosError,
	FokosInternalError,
	FokosThrottledError,
	FokosUnavailableError,
	FokosValidationError,
	THROTTLED_CODES,
} from "../shared/errors.js";

export const SHARDING_VALIDATION_CODES = defineCodes("FokosValidationError", "caller", 400, {
	key_not_well_formed_utf16: "4767pp",
	key_encode_empty: "58sjts",
	partition_context_options_invalid: "nr8nsg",
	/** A topology report is not valid, or it disagrees with the stored topology of its shard group. */
	topology_event_invalid: "zs77yh",
	/** A repartition request or a status request names a kind or a target that does not match. */
	admin_repartition_invalid: "8gtm5j",
});

/** The routing defects. They are internal errors, and partition code raises each one before any handler runs. */
export const SHARDING_ROUTING_CODES = defineCodes("FokosInternalError", "internal", 500, {
	/** The key cannot belong to this partition or to the caller slice. A routing defect, not backpressure. */
	partition_misrouted: "6ddzyj",
	/** A non-root hash partition has no identity. A caller that used a cache invalidates that hint and falls back. */
	hash_partition_not_initialized: "3njh4c",
	/** A range partition has no identity. A speculative caller falls back to the range root. */
	range_partition_not_initialized: "6ue24c",
});

export const SHARDING_UNAVAILABLE_CODES = defineCodes(
	"FokosUnavailableError",
	"service",
	503,
	{
		/** The partition imports, or it moved the key after a split cutover. A retry to the same entry succeeds later. */
		partition_migrating: "4rpgyu",
		/** The repartition source still owns the slice, so the target must ask again after cutover. */
		repartition_not_cut_over: "spf2v8",
		/**
		 * The level of the request is outside the window of the receiver, or the request has no valid level.
		 * The receiver refused the request before it had an effect. The category, the code, and the attributes
		 * `senderLevel`, `receiverLevel`, `min`, and `max` never change.
		 */
		protocol_version_unsupported: "hd3uu8",
	},
	{ retryable: true },
);

export const SHARDING_INTERNAL_CODES = defineCodes("FokosInternalError", "internal", 500, {
	/** The route context disagrees with the stored identity. */
	partition_context_mismatch: "8hv63q",
	/** The storage initialization of the object failed; the destroy and status RPCs still answer. */
	partition_init_failed: "k4w8nq",
	/** An `attempt_all` group had a failed remote group. */
	partition_fanout_failed: "f3aqhc",
	/** The named repartition does not exist on this partition. */
	repartition_unknown: "ns5maa",
	/** A read-through or migration caller is not a target of any repartition this partition owns. */
	repartition_target_unknown: "8hqw3n",
	/** A read-through caller asked the source for a slice whose rows the source already gave back. */
	repartition_slice_reclaimed: "7tjj5t",
	/** A synchronous `local` handler returned a thenable. */
	sharding_local_must_be_sync: "5zt4je",
	/** A descriptor is inconsistent, or the `executeLocal` action named an unknown or non-`readOnly` operation. */
	sharding_operation_invalid: "fdqcab",
	/**
	 * A stored record has a `schema` that this code does not know, for example after a rollback to an
	 * older version. The partition does not use the record, because it can read it wrong.
	 */
	stored_record_schema_unknown: "w2kx7d",
});

/** Every code table of this module. */
export const FOKOS_SHARDING_CODE_TABLES = [
	SHARDING_VALIDATION_CODES,
	SHARDING_ROUTING_CODES,
	SHARDING_UNAVAILABLE_CODES,
	SHARDING_INTERNAL_CODES,
] as const;

/**
 * Every error that the sharding runtime raises, with an open code. A new code is not a breaking change.
 * Narrow a known code with `FokosError.isCode` and a definition of the code tables.
 */
export type FokosShardingError =
	| FokosValidationError<string>
	| FokosUnavailableError<string>
	| FokosThrottledError<string>
	| FokosInternalError<string>;

/** True for an error of a category of `FokosShardingError`, after any number of hops. */
export const isFokosShardingError = defineCategoryGuard<FokosShardingError>(
	FokosValidationError,
	FokosUnavailableError,
	FokosThrottledError,
	FokosInternalError,
);

/** Every error that the sharding runtime raises, with each code that this version knows. For the server code and the tests. */
export type FokosShardingAnyError =
	| FokosValidationError<FokosCodesOf<typeof SHARDING_VALIDATION_CODES>>
	| FokosInternalError<FokosCodesOf<typeof CORE_INTERNAL_CODES>>
	| FokosThrottledError<FokosCodesOf<typeof THROTTLED_CODES>>
	| FokosInternalError<FokosCodesOf<typeof SHARDING_ROUTING_CODES>>
	| FokosUnavailableError<FokosCodesOf<typeof SHARDING_UNAVAILABLE_CODES>>
	| FokosInternalError<FokosCodesOf<typeof SHARDING_INTERNAL_CODES>>;

/**
 * True when the lifecycle gate of a target in `awaiting_data` or in `staging` refused the request. The gate
 * refuses before any handler runs, so nothing applied.
 *
 * The error can come from a partition below the one that the sender called. For example, a range root
 * cuts over and splits, and its range child stays in `awaiting_data` until its first page arrives. The
 * fallback is still safe: the exact resolution names the same range root again, and the error of the
 * second forward goes to the caller. The node of the child stays in the routing of the request.
 */
export function isAwaitingData(e: unknown): boolean {
	return (
		FokosError.isCode(e, SHARDING_UNAVAILABLE_CODES.partition_migrating) &&
		(e.attributes.importState === "awaiting_data" || e.attributes.importState === "staging")
	);
}
