/**
 * The outcome of the items that one error stopped, in a batch operation. A partition and `db.ts` both
 * classify with this function, so an error gets the same outcome wherever it lands.
 */
import { routedError } from "../sharding/envelope.js";
import type { BatchUnprocessedCode } from "../protocol/fokosdb/items.js";
import {
	FokosError,
	FokosInternalError,
	FokosThrottledError,
	FokosUnprocessableError,
	FokosValidationError,
	VALIDATION_CODES,
} from "./errors.js";
import { SHARDING_ROUTING_CODES, SHARDING_UNAVAILABLE_CODES } from "../sharding/errors.js";
import { WORKERS_RPC_MAX_BYTES } from "../sharding/rpc-limits.js";

export type BatchFailureOutcome = "rejected" | "unprocessed" | "unknown";

export type BatchFailureClass = { outcome: BatchFailureOutcome; code: BatchUnprocessedCode; error_id: string };
export type BatchReadFailureClass = BatchFailureClass & { outcome: Exclude<BatchFailureOutcome, "unknown"> };

/**
 * The start of the message of the error that workerd raises for an RPC value above
 * `WORKERS_RPC_MAX_BYTES`. The text is the text of workerd. The full message continues with the limit
 * (for example `32MiB`) and the size of the value. The prefix stops before the limit, so a change of
 * the limit in workerd does not break the match.
 */
const RPC_TOO_LARGE_PREFIX = "Serialized RPC arguments or return values are limited to ";

/**
 * The outcome, the code, and the `error_id` of `error`. `write` is true for a batch write. `local`
 * is true for an error of the local part of this partition. The rules apply in this order:
 *
 * 1. An RPC value above `WORKERS_RPC_MAX_BYTES` is `rejected` with `batch_request_too_large`. In a batch, that value is
 *    the arguments of a request, which the caller serializes, so the request never left the caller.
 * 2. A `FokosValidationError` or a `FokosUnprocessableError` is `rejected`: the same item fails the same
 *    way again.
 * 3. `protocol_version_unsupported` is `unprocessed`: the receiver refuses the request before it has an
 *    effect, also when the receiver has no identity and so attaches no routing.
 * 4. An error of the local part is `unprocessed`. A local batch handler throws only before its first
 *    write, and a write block that throws rolls back its own writes.
 * 5. A `FokosThrottledError` is `unprocessed`: the runtime raises it before the request runs on the
 *    overloaded object, so it applied nothing.
 * 6. A `FokosError` with routing is `unprocessed`: partition code raised it before any handler ran on
 *    that part. For a write, a `FokosInternalError` is the exception, because runtime code can raise
 *    one after a handler wrote. The codes of `SHARDING_ROUTING_CODES` are not in the exception: partition
 *    code raises each one before any handler runs.
 * 7. Any other error is `unknown` for a write, and `unprocessed` for a read, which applies nothing.
 *
 * It never throws.
 */
export function classifyBatchFailure(error: unknown, opts: { write: false; local: boolean }): BatchReadFailureClass;
export function classifyBatchFailure(error: unknown, opts: { write: boolean; local: boolean }): BatchFailureClass;
export function classifyBatchFailure(error: unknown, opts: { write: boolean; local: boolean }): BatchFailureClass {
	if (isRpcTooLarge(error)) {
		const err = new FokosValidationError(VALIDATION_CODES.batch_request_too_large, {
			message: `the batch request is above the RPC limit of ${WORKERS_RPC_MAX_BYTES / (1024 * 1024)} MiB, send its items in smaller batches`,
			cause: error,
		});
		return { outcome: "rejected", code: err.code, error_id: err.error_id };
	}
	const err = FokosError.wrap(error);
	const code = err.code;
	if (FokosValidationError.is(err) || FokosUnprocessableError.is(err)) {
		return { outcome: "rejected", code, error_id: err.error_id };
	}
	// Rules 3, 4, and 5, and rules 6 and 7 for a read.
	if (
		FokosError.isCode(err, SHARDING_UNAVAILABLE_CODES.protocol_version_unsupported) ||
		opts.local ||
		!opts.write ||
		FokosThrottledError.is(err)
	) {
		return { outcome: "unprocessed", code, error_id: err.error_id };
	}
	// Each code of `SHARDING_ROUTING_CODES` has the category `FokosInternalError`.
	if (routedError(err) && (!FokosInternalError.is(err) || Object.hasOwn(SHARDING_ROUTING_CODES, err.code))) {
		return { outcome: "unprocessed", code, error_id: err.error_id };
	}
	return { outcome: "unknown", code, error_id: err.error_id };
}

/** True for the error of workerd, or for an error that has it as its cause. */
export function isRpcTooLarge(error: unknown): boolean {
	const cause = error instanceof Error ? error.cause : undefined;
	return [error, cause].some((e) => e instanceof Error && e.message.startsWith(RPC_TOO_LARGE_PREFIX));
}
