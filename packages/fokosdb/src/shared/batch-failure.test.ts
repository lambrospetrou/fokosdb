import { describe, expect, it } from "vitest";
import { attachRouting } from "../sharding/envelope.js";
import { SHARDING_ROUTING_CODES, SHARDING_UNAVAILABLE_CODES } from "../sharding/errors.js";
import { classifyBatchFailure } from "./batch-failure.js";
import {
	CORE_INTERNAL_CODES,
	EXPRESSION_CODES,
	FokosError,
	FokosInternalError,
	FokosUnavailableError,
	FokosUnprocessableError,
	FokosValidationError,
	UNPROCESSABLE_CODES,
	VALIDATION_CODES,
} from "./errors.js";

const ROUTING = {
	servedBy: [
		{
			ref: { partitionId: "00000000", doName: "p~h.0" },
			actorId: "a".repeat(64),
			hashDepth: 0,
			rangeDepth: 0,
			role: "executed" as const,
		},
	],
	forwardCount: 0,
	servedByTruncated: false,
};

const routed = <E extends FokosError>(e: E): E => attachRouting(e, ROUTING) as unknown as E;
const unavailable = () => new FokosUnavailableError(SHARDING_UNAVAILABLE_CODES.partition_migrating, { message: "x" });
const internal = () => new FokosInternalError(CORE_INTERNAL_CODES.invariant_failed, { message: "x" });

describe("classifyBatchFailure", () => {
	it("rejects an RPC value above 32 MiB with batch_request_too_large, also as a cause", () => {
		const rpc = new Error(
			"Serialized RPC arguments or return values are limited to 32MiB, but the size of this value was: 40000000 bytes.",
		);
		// A different limit in workerd still matches: the prefix stops before the limit value.
		const otherLimit = new Error(
			"Serialized RPC arguments or return values are limited to 64MiB, but the size of this value was: 70000000 bytes.",
		);
		for (const error of [rpc, new Error("outer", { cause: rpc }), otherLimit]) {
			const result = classifyBatchFailure(error, { write: true, local: false });
			expect(result).toMatchObject({ outcome: "rejected", code: VALIDATION_CODES.batch_request_too_large.code });
			expect(result.error_id).toMatch(/^e_nhncs4_/);
		}
	});

	it("rejects a validation or an unprocessable error, wherever it lands", () => {
		const unprocessable = new FokosUnprocessableError(UNPROCESSABLE_CODES.item_too_large, { message: "x" });
		const validation = new FokosValidationError(EXPRESSION_CODES.expression_invalid, { message: "x" });
		for (const opts of [
			{ write: true, local: true },
			{ write: true, local: false },
			{ write: false, local: false },
		]) {
			expect(classifyBatchFailure(routed(unprocessable), opts)).toEqual({
				outcome: "rejected",
				code: "item_too_large",
				error_id: unprocessable.error_id,
			});
			expect(classifyBatchFailure(validation, opts).outcome).toBe("rejected");
		}
	});

	it("gives unprocessed to an error of the local part, an internal error included", () => {
		expect(classifyBatchFailure(internal(), { write: true, local: true }).outcome).toBe("unprocessed");
		expect(classifyBatchFailure(new Error("boom"), { write: true, local: true })).toMatchObject({
			outcome: "unprocessed",
			code: CORE_INTERNAL_CODES.foreign_error.code,
		});
	});

	it("gives unprocessed to a remote error with routing, except an internal error of a write", () => {
		expect(classifyBatchFailure(routed(unavailable()), { write: true, local: false })).toMatchObject({
			outcome: "unprocessed",
			code: "partition_migrating",
		});
		expect(classifyBatchFailure(routed(internal()), { write: true, local: false }).outcome).toBe("unknown");
		expect(classifyBatchFailure(routed(internal()), { write: false, local: false }).outcome).toBe("unprocessed");
	});

	it("gives unprocessed to protocol_version_unsupported of a write, with or without routing, because it applied nothing", () => {
		const refused = () => new FokosUnavailableError(SHARDING_UNAVAILABLE_CODES.protocol_version_unsupported, { message: "x" });
		for (const error of [refused(), routed(refused())]) {
			expect(classifyBatchFailure(error, { write: true, local: false })).toMatchObject({
				outcome: "unprocessed",
				code: "protocol_version_unsupported",
			});
		}
	});

	it("gives unprocessed to a routed routing defect of a write, because partition code raises it before any handler runs", () => {
		const misrouted = () => new FokosInternalError(SHARDING_ROUTING_CODES.partition_misrouted, { message: "x" });
		expect(classifyBatchFailure(routed(misrouted()), { write: true, local: false })).toMatchObject({
			outcome: "unprocessed",
			code: "partition_misrouted",
		});
		expect(classifyBatchFailure(misrouted(), { write: true, local: false }).outcome).toBe("unknown");
	});

	it("gives unprocessed to an overloaded object, with or without routing, because it applied nothing", () => {
		const overloaded = () => Object.assign(new Error("overloaded"), { retryable: true, overloaded: true });
		for (const error of [overloaded(), routed(FokosError.wrap(overloaded()))]) {
			expect(classifyBatchFailure(error, { write: true, local: false })).toMatchObject({ outcome: "unprocessed", code: "overloaded" });
			expect(classifyBatchFailure(error, { write: false, local: false }).outcome).toBe("unprocessed");
		}
	});

	it("gives unknown to a write and unprocessed to a read for an error with no routing", () => {
		expect(classifyBatchFailure(new Error("Network connection lost."), { write: true, local: false }).outcome).toBe("unknown");
		expect(classifyBatchFailure(unavailable(), { write: true, local: false }).outcome).toBe("unknown");
		expect(classifyBatchFailure(new Error("Network connection lost."), { write: false, local: false }).outcome).toBe("unprocessed");
	});
});
