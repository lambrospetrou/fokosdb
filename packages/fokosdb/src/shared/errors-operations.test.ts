import { describe, expect, expectTypeOf, it } from "vitest";
import {
	CONFLICT_CODES,
	FOKOS_CODE_TABLES,
	FOKOS_ERROR_CATEGORIES,
	FokosError,
	FokosValidationError,
	VALIDATION_CODES,
	defineCodes,
	type FokosCodeDef,
} from "./errors.js";
import {
	CONDITION_CHECK_CODES,
	FOKOS_DB_CODES,
	FOKOS_LIBRARY_CODE_TABLES,
	FokosConditionCheckError,
	FokosTransactionCancelledError,
	TRANSACTION_CANCELLED_CODES,
	isFokosAnyError,
	isFokosDBError,
	type FokosDBError,
} from "./errors-operations.js";
import { SHARDING_UNAVAILABLE_CODES, SHARDING_VALIDATION_CODES } from "../sharding/errors.js";
import type { ConditionCheckImage } from "../protocol/fokosdb/items.js";
import type { RejectionReason, TransactWriteOperationResult } from "./transaction-api-types.js";

const DEFS = FOKOS_LIBRARY_CODE_TABLES.flatMap((table) => Object.values(table));

function cancelled(results: TransactWriteOperationResult[], options: { origin?: "service"; httpStatusHint?: number } = {}) {
	return new FokosTransactionCancelledError(TRANSACTION_CANCELLED_CODES.transaction_cancelled, {
		message: "transaction cancelled",
		results,
		meta: { forwardCount: 0, partitions: [{ servedByActorId: "actor" }] },
		...options,
	});
}

function rejected(reason: RejectionReason): TransactWriteOperationResult {
	return { outcome: "rejected", reason };
}

const conditionFailed = rejected({ code: "condition_failed", hashKey: "hk" });
const migrating: TransactWriteOperationResult = { outcome: "failed", code: "partition_migrating", error_id: "e_4rpgyu_1" };

describe("the code tables of the library", () => {
	it("give every code a unique name and a unique segment, across every category", () => {
		expect(new Set(DEFS.map((def) => def.code)).size).toBe(DEFS.length);
		expect(new Set(DEFS.map((def) => def.segment)).size).toBe(DEFS.length);
	});

	it("hold at least one table for each category of the library, and one category per table", () => {
		for (const table of FOKOS_LIBRARY_CODE_TABLES) {
			expect(new Set(Object.values(table).map((def) => def.tag)).size).toBe(1);
		}
		const tags = [...new Set(FOKOS_LIBRARY_CODE_TABLES.map((table) => Object.values(table)[0].tag))].sort((a, b) => a.localeCompare(b));
		const categories = [...FOKOS_ERROR_CATEGORIES.keys(), FokosConditionCheckError.tag, FokosTransactionCancelledError.tag];
		expect(tags).toEqual(categories.sort((a, b) => a.localeCompare(b)));
	});
});

describe("the categories of errors-operations", () => {
	const condition = new FokosConditionCheckError(CONDITION_CHECK_CODES.condition_failed, {
		message: "condition failed",
		reason: { code: "condition_failed", hashKey: "hk" },
		meta: { forwardCount: 0, partitions: [{ servedByActorId: "a", servedByActorName: "n", rowsRead: 1, rowsWritten: 0, databaseSize: 1 }] },
	});
	const transaction = cancelled([conditionFailed]);

	it("declare no prototype member, and use the category as name and _tag", () => {
		for (const [e, Category] of [
			[condition, FokosConditionCheckError],
			[transaction, FokosTransactionCancelledError],
		] as const) {
			expect(Object.getOwnPropertyNames(Category.prototype)).toEqual(["constructor"]);
			expect([e.name, e._tag]).toEqual([Category.tag, Category.tag]);
			expect(isFokosAnyError(e)).toBe(true);
		}
	});

	it("carry their fields as own data properties", () => {
		for (const [e, fields] of [
			[condition, ["reason", "meta"]],
			[transaction, ["results", "meta"]],
		] as const) {
			for (const field of fields) {
				expect(Object.hasOwn(e, field), field).toBe(true);
			}
		}
	});
});

describe("FokosTransactionCancelledError", () => {
	it("is a service condition only when every rejected and failed entry has a service code", () => {
		const clockSkew = rejected({ code: "clock_skew", hashKey: "hk", serverTimestampMicros: 1, transactionTimestampMicros: 2 });
		expect(cancelled([migrating, clockSkew, { outcome: "passed" }])).toMatchObject({ origin: "service", httpStatusHint: 503 });
	});

	it("puts a premise that must change first, then a defect, then a service condition", () => {
		const foreign: TransactWriteOperationResult = { outcome: "failed", code: "foreign_error", error_id: "e_jvufz5_1" };
		expect(cancelled([migrating, conditionFailed])).toMatchObject({ origin: "caller", httpStatusHint: 409 });
		expect(cancelled([migrating, foreign])).toMatchObject({ origin: "internal", httpStatusHint: 500 });
		expect(cancelled([foreign, conditionFailed])).toMatchObject({ origin: "caller", httpStatusHint: 409 });
	});

	it("takes the hint of the first rejected entry of the deciding origin, in request order", () => {
		const tooLarge = rejected({ code: "item_too_large", hashKey: "hk" });
		expect(cancelled([tooLarge, conditionFailed])).toMatchObject({ origin: "caller", httpStatusHint: 422 });
		expect(cancelled([conditionFailed, tooLarge])).toMatchObject({ origin: "caller", httpStatusHint: 409 });
	});

	it("falls back to the defaults of transaction_cancelled, and keeps what the call site passes", () => {
		expect(cancelled([{ outcome: "not_evaluated" }])).toMatchObject({ origin: "caller", httpStatusHint: 409 });
		expect(cancelled([conditionFailed], { origin: "service", httpStatusHint: 503 })).toMatchObject({
			origin: "service",
			httpStatusHint: 503,
		});
	});

	it("is never retryable, also when each failure of the cancel clears on its own", () => {
		const service = cancelled([migrating]);
		expect([service.origin, service.retryable]).toEqual(["service", false]);
		expect(cancelled([conditionFailed]).retryable).toBe(false);
	});

	it("keeps its results in fromWire from an error that crossed a hop, as the generic class of its category", () => {
		const e = cancelled([conditionFailed, migrating]);
		const copy = Object.assign(new Error(e.message), e);
		const back = FokosError.fromWire(copy);
		expect(FokosTransactionCancelledError.is(back)).toBe(true);
		if (!FokosTransactionCancelledError.is(back)) {
			throw new Error("unreachable");
		}
		expect([back.error_id, back.results, back.meta]).toEqual([e.error_id, e.results, e.meta]);
	});
});

describe("TransactWriteOperationResult", () => {
	it("narrows a rejected reason by its code, and puts the error of a partition in a failed entry", () => {
		const read = (r: TransactWriteOperationResult) => {
			if (r.outcome === "rejected" && r.reason.code === "condition_failed") {
				expectTypeOf(r.reason.item).toEqualTypeOf<ConditionCheckImage | undefined>();
			}
			if (r.outcome === "rejected" && r.reason.code === "pending_conflict") {
				expectTypeOf(r.reason.conflictingTransactionId).toEqualTypeOf<string>();
			}
			if (r.outcome === "failed") {
				expectTypeOf(r.code).toEqualTypeOf<string>();
				expectTypeOf(r.error_id).toEqualTypeOf<string>();
				// @ts-expect-error a failed entry holds no keys
				void r.hashKey;
			}
		};
		read(conditionFailed);
		read(migrating);
	});
});

describe("FokosDBError", () => {
	// A code that a later version adds, in a category that this version knows.
	const LATER_CODES = defineCodes("FokosValidationError", "caller", 400, { later_code: "zzzzzz" });
	const later = new FokosValidationError(LATER_CODES.later_code, { message: "a later code" });

	it("is the type of an error with a code that this version does not know, and a switch on _tag is exhaustive", () => {
		const e: FokosDBError = later;
		const action = (err: FokosDBError): string => {
			switch (err._tag) {
				case "FokosValidationError":
				case "FokosUnprocessableError":
				case "FokosConditionCheckError":
					return "fix";
				case "FokosConflictError":
				case "FokosUnavailableError":
				case "FokosThrottledError":
					return "retry";
				case "FokosTransactionCancelledError":
				case "FokosTransactionPendingError":
					return "read";
				case "FokosInternalError":
					return "report";
				default: {
					const unknownCategory: never = err;
					return unknownCategory;
				}
			}
		};
		expect(action(e)).toBe("fix");
	});

	it("narrows a known code with a definition of FOKOS_DB_CODES", () => {
		const e: FokosDBError = new FokosValidationError(FOKOS_DB_CODES.hash_key_empty, { message: "hash key is empty" });
		if (!FokosError.isCode(e, FOKOS_DB_CODES.hash_key_empty)) {
			throw new Error("unreachable");
		}
		expectTypeOf(e.code).toEqualTypeOf<"hash_key_empty">();
		// @ts-expect-error FOKOS_DB_CODES has no misspelled code
		void FOKOS_DB_CODES.hash_key_emtpy;
		expect(FokosError.isCode(later, FOKOS_DB_CODES.hash_key_empty)).toBe(false);
	});

	it("is claimed by isFokosDBError for a code that this version does not know, also after a wire hop", () => {
		for (const e of [later, FokosError.fromWire(FokosError.toWire(later)), Object.assign({}, later)]) {
			expect(isFokosDBError(e)).toBe(true);
			expect(isFokosAnyError(e)).toBe(false);
		}
	});

	it("is not claimed by isFokosDBError for a category that this version does not know", () => {
		class FokosOtherError<C extends string = string> extends FokosError<"FokosOtherError", C> {
			static readonly tag = "FokosOtherError";
		}
		const [otherDef] = Object.values(defineCodes("FokosOtherError", "caller", 400, { hash_key_empty: "zzzzzy" }));
		for (const e of [
			new FokosOtherError(otherDef, { message: "other" }),
			new Error("hash_key_empty"),
			{ code: "hash_key_empty" },
			undefined,
		]) {
			expect(isFokosDBError(e)).toBe(false);
		}
	});

	it("is claimed by isFokosDBError for every code of the library", () => {
		for (const def of DEFS) {
			const Category = FOKOS_ERROR_CATEGORIES.get(def.tag);
			if (Category) {
				expect(isFokosDBError(new Category(def, { message: "a fixed phrase" })), def.code).toBe(true);
			}
		}
	});
});

describe("FOKOS_DB_CODES", () => {
	const fokosDBTables = [...FOKOS_CODE_TABLES, CONDITION_CHECK_CODES, TRANSACTION_CANCELLED_CODES];

	it("holds each code of FokosDB that a caller can get, as the definition object of its source table", () => {
		const notToCaller: FokosCodeDef[] = [
			VALIDATION_CODES.test_rpc_disabled,
			VALIDATION_CODES.inspect_request_invalid,
			CONFLICT_CODES.producer_epoch_fenced,
		];
		const expected = fokosDBTables
			.flatMap((table) => Object.values(table))
			.filter((def) => def.origin !== "internal" && !notToCaller.includes(def));
		for (const def of expected) {
			expect(FOKOS_DB_CODES[def.code as keyof typeof FOKOS_DB_CODES], def.code).toBe(def);
		}
		for (const def of notToCaller) {
			expect(Object.hasOwn(FOKOS_DB_CODES, def.code), def.code).toBe(false);
		}
		expect(Object.values(FOKOS_DB_CODES).every((def) => def.origin !== "internal")).toBe(true);
		expect(Object.entries(FOKOS_DB_CODES).every(([code, def]) => def.code === code)).toBe(true);
	});

	it("holds the sharding codes that a FokosDB caller acts on, and no other sharding code", () => {
		const sharding = Object.values(FOKOS_DB_CODES).filter((def) => !fokosDBTables.some((table) => Object.values(table).includes(def)));
		expect(sharding).toEqual([
			SHARDING_VALIDATION_CODES.key_not_well_formed_utf16,
			SHARDING_VALIDATION_CODES.key_encode_empty,
			SHARDING_VALIDATION_CODES.partition_context_options_invalid,
			SHARDING_UNAVAILABLE_CODES.partition_migrating,
			SHARDING_UNAVAILABLE_CODES.protocol_version_unsupported,
		]);
	});
});
