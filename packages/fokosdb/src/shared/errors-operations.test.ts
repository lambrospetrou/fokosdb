import { describe, expect, expectTypeOf, it } from "vitest";
import { FokosError, FOKOS_ERROR_CATEGORIES } from "./errors.js";
import {
	CONDITION_CHECK_CODES,
	FOKOS_LIBRARY_CODE_TABLES,
	FokosConditionCheckError,
	FokosTransactionCancelledError,
	TRANSACTION_CANCELLED_CODES,
	isFokosAnyError,
} from "./errors-operations.js";
import type { ConditionCheckImage } from "./types.js";
import type { ExecutionFailureCode, RejectionReason, TransactWriteOperationResult } from "./transaction-api-types.js";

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
		expect(cancelled([tooLarge, conditionFailed])).toMatchObject({ origin: "caller", httpStatusHint: 400 });
		expect(cancelled([conditionFailed, tooLarge])).toMatchObject({ origin: "caller", httpStatusHint: 409 });
	});

	it("falls back to the defaults of transaction_cancelled, and keeps what the call site passes", () => {
		expect(cancelled([{ outcome: "not_evaluated" }])).toMatchObject({ origin: "caller", httpStatusHint: 409 });
		expect(cancelled([conditionFailed], { origin: "service", httpStatusHint: 503 })).toMatchObject({
			origin: "service",
			httpStatusHint: 503,
		});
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
				expectTypeOf(r.code).toEqualTypeOf<ExecutionFailureCode>();
				expectTypeOf(r.error_id).toEqualTypeOf<string>();
				// @ts-expect-error a failed entry holds no keys
				void r.hashKey;
			}
		};
		read(conditionFailed);
		read(migrating);
	});
});
