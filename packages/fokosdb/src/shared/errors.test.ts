import fc from "fast-check";
import { describe, expect, it } from "vitest";
import {
	CONFLICT_CODES,
	CORE_INTERNAL_CODES,
	FOKOS_CODE_TABLES,
	FOKOS_ERROR_CATEGORIES,
	FokosConflictError,
	FokosError,
	FokosInternalError,
	FokosThrottledError,
	FokosUnavailableError,
	FokosValidationError,
	UNAVAILABLE_CODES,
	VALIDATION_CODES,
	defineCodes,
	defineErrorGuard,
	isRuntimeFault,
	isRuntimeRetryableError,
	type FokosCodeDef,
	type FokosErrorOptions,
} from "./errors.js";
import type { FokosErrorWire } from "../protocol/sharding/errors.js";
import { FOKOS_LIBRARY_CODE_TABLES, isFokosAnyError, type FokosAnyError } from "./errors-operations.js";
import {
	FOKOS_SHARDING_CODE_TABLES,
	SHARDING_INTERNAL_CODES,
	SHARDING_UNAVAILABLE_CODES,
	isFokosShardingError,
	type FokosShardingError,
} from "../sharding/errors.js";

/** Every code of the library, the sharding and the operation tables included, so the uniqueness checks cover them all. */
const ALL_DEFS: FokosCodeDef[] = FOKOS_LIBRARY_CODE_TABLES.flatMap((table) => Object.values(table));

/** Every code whose category is a class of this module, so `errorOf` can build it. */
const DEFS: FokosCodeDef[] = [...FOKOS_CODE_TABLES, ...FOKOS_SHARDING_CODE_TABLES].flatMap((table) => Object.values(table));

/** One error of `def`, built through the class of its category. */
function errorOf(def: FokosCodeDef, options: Partial<FokosErrorOptions> = {}): FokosError {
	const Category = FOKOS_ERROR_CATEGORIES.get(def.tag)!;
	return new Category(def, { message: "a fixed phrase", ...options });
}

/** The fields that make up the contract of an error. */
function contractOf(e: FokosError) {
	return {
		name: e.name,
		_tag: e._tag,
		code: e.code,
		error_id: e.error_id,
		origin: e.origin,
		httpStatusHint: e.httpStatusHint,
		retryable: e.retryable,
		attributes: e.attributes,
		message: e.message,
	};
}

describe("the code tables", () => {
	it("give every code a unique segment", () => {
		const segments = ALL_DEFS.map((def) => def.segment);
		expect(new Set(segments).size).toBe(segments.length);
	});

	it("define every code once, under its own name", () => {
		expect(new Set(ALL_DEFS.map((def) => def.code)).size).toBe(ALL_DEFS.length);
		for (const table of FOKOS_LIBRARY_CODE_TABLES) {
			for (const [key, def] of Object.entries(table)) {
				expect(def.code).toBe(key);
			}
		}
	});

	it("take every segment from the unambiguous alphabet", () => {
		for (const def of ALL_DEFS) {
			expect(def.segment, def.code).toMatch(/^[a-hjkmnp-z2-9]{6}$/);
		}
	});

	it("give each table of this module one category, and every category a class", () => {
		const tagsOfTables = FOKOS_CODE_TABLES.map((table) => [...new Set(Object.values(table).map((def) => def.tag))]);
		for (const tags of tagsOfTables) {
			expect(tags).toHaveLength(1);
		}
		const categories = [...FOKOS_ERROR_CATEGORIES.keys()];
		for (const tag of tagsOfTables.flat()) {
			expect(categories).toContain(tag);
		}
		expect(categories.filter((tag) => !tagsOfTables.flat().includes(tag))).toEqual([]);
	});

	it("give retryable to the unavailable and conflict codes, except producer_epoch_fenced", () => {
		const retryableTags = new Set([FokosUnavailableError.tag, FokosConflictError.tag]);
		for (const def of ALL_DEFS) {
			expect(def.retryable, def.code).toBe(retryableTags.has(def.tag) && def.code !== CONFLICT_CODES.producer_epoch_fenced.code);
		}
	});

	it("give clock_skew the service origin, not the one of its category", () => {
		expect([CONFLICT_CODES.clock_skew.origin, CONFLICT_CODES.clock_skew.httpStatusHint]).toEqual(["service", 503]);
		expect([CONFLICT_CODES.read_conflict.origin, CONFLICT_CODES.read_conflict.httpStatusHint]).toEqual(["caller", 409]);
	});
});

describe("the category classes", () => {
	it("declare no prototype member", () => {
		for (const Category of [FokosError, ...FOKOS_ERROR_CATEGORIES.values()]) {
			expect(Object.getOwnPropertyNames(Category.prototype), Category.name).toEqual(["constructor"]);
		}
	});

	it("assign every field as an own property", () => {
		for (const def of DEFS) {
			const e = errorOf(def, { cause: new Error("inner") });
			for (const key of ["name", "message", "_tag", "code", "error_id", "origin", "httpStatusHint", "attributes", "cause"]) {
				expect(Object.hasOwn(e, key), `${def.code}.${key}`).toBe(true);
			}
		}
	});

	it("use the category as name and _tag", () => {
		for (const [tag, Category] of FOKOS_ERROR_CATEGORIES) {
			const e = new Category(DEFS.find((def) => def.tag === tag)!, { message: "x" });
			expect([e.name, e._tag]).toEqual([tag, tag]);
		}
	});

	it("accept only a code definition of their category, and take its code as a literal", () => {
		const e = new FokosValidationError(VALIDATION_CODES.hash_key_empty, { message: "x" });
		const code: "hash_key_empty" = e.code;
		expect(code).toBe("hash_key_empty");
		// @ts-expect-error foreign_error is a code of the internal category
		expect(new FokosValidationError(CORE_INTERNAL_CODES.foreign_error, { message: "x" })._tag).toBe("FokosInternalError");
	});

	it("start the message with the code, then the fixed phrase", () => {
		expect(errorOf(VALIDATION_CODES.hash_key_empty).message).toBe("fokos/hash_key_empty: a fixed phrase");
	});

	it("mint an error_id from the segment of the code", () => {
		const a = errorOf(CONFLICT_CODES.item_locked_by_transaction);
		const b = errorOf(CONFLICT_CODES.item_locked_by_transaction);
		expect(a.error_id).toMatch(/^e_vnfeg6_[0-9a-f]{32}$/);
		expect(a.error_id).not.toBe(b.error_id);
	});

	it("keep an error_id that the call site passes", () => {
		expect(errorOf(CORE_INTERNAL_CODES.foreign_error, { error_id: "e_jvufz5_abc" }).error_id).toBe("e_jvufz5_abc");
	});

	it("take the origin and the hint from the code definition unless the call site passes others", () => {
		for (const def of DEFS) {
			const e = errorOf(def);
			expect([e.origin, e.httpStatusHint], def.code).toEqual([def.origin, def.httpStatusHint]);
		}
		const e = errorOf(CORE_INTERNAL_CODES.foreign_error, { origin: "service", httpStatusHint: 503 });
		expect([e.origin, e.httpStatusHint]).toEqual(["service", 503]);
	});

	it("take retryable from the code definition unless the call site passes another value", () => {
		for (const def of DEFS) {
			expect(errorOf(def).retryable, def.code).toBe(def.retryable);
			expect(errorOf(def, { retryable: !def.retryable }).retryable, def.code).toBe(!def.retryable);
		}
	});
});

describe("FokosError.is", () => {
	it("holds for every category on the base class", () => {
		for (const def of DEFS) {
			expect(FokosError.is(errorOf(def)), def.code).toBe(true);
		}
	});

	it("holds for its own category only on a category class", () => {
		expect(FokosConflictError.is(errorOf(CONFLICT_CODES.item_locked_by_transaction))).toBe(true);
		expect(FokosConflictError.is(errorOf(VALIDATION_CODES.hash_key_empty))).toBe(false);
		expect(FokosValidationError.is(errorOf(VALIDATION_CODES.hash_key_empty))).toBe(true);
	});

	it("reads own properties, so a plain copy of an error holds as well", () => {
		const copy = Object.assign(new Error("fokos/read_conflict: x"), errorOf(CONFLICT_CODES.read_conflict));
		expect(FokosError.is(copy)).toBe(true);
		expect(FokosConflictError.is(copy)).toBe(true);
	});

	it("does not hold for a foreign error, a wire record, or a value that is not an object", () => {
		expect(FokosError.is(new Error("x"))).toBe(false);
		expect(FokosError.is(Object.assign(new Error("x"), { _tag: "FokosConflictError", code: "x" }))).toBe(false);
		expect(FokosError.is(FokosError.toWire(errorOf(CONFLICT_CODES.read_conflict)))).toBe(false);
		for (const value of [null, undefined, "FokosConflictError", 42]) {
			expect(FokosError.is(value)).toBe(false);
		}
	});
});

describe("FokosError.isCode", () => {
	it("holds for the code of a definition, and narrows the code to its literal", () => {
		const e: unknown = errorOf(SHARDING_UNAVAILABLE_CODES.partition_migrating);
		expect(FokosError.isCode(e, SHARDING_UNAVAILABLE_CODES.partition_migrating)).toBe(true);
		if (!FokosError.isCode(e, SHARDING_UNAVAILABLE_CODES.partition_migrating)) {
			throw new Error("unreachable");
		}
		const code: "partition_migrating" = e.code;
		const tag: "FokosUnavailableError" = e._tag;
		expect([code, tag]).toEqual(["partition_migrating", "FokosUnavailableError"]);
	});

	it("holds for a plain string, which compares the code only, and narrows the code as well", () => {
		const e: unknown = errorOf(SHARDING_UNAVAILABLE_CODES.partition_migrating);
		expect(FokosError.isCode(e, "partition_migrating")).toBe(true);
		if (!FokosError.isCode(e, "partition_migrating")) {
			throw new Error("unreachable");
		}
		const code: "partition_migrating" = e.code;
		expect(code).toBe("partition_migrating");
	});

	it("does not hold for another code, a code of the same name in another category, or a value that is not a FokosError", () => {
		const e = errorOf(SHARDING_UNAVAILABLE_CODES.partition_migrating);
		const [sameNameOtherCategory] = Object.values(defineCodes("FokosInternalError", "internal", 500, { partition_migrating: "zzzzzz" }));
		expect(FokosError.isCode(e, UNAVAILABLE_CODES.partition_over_size)).toBe(false);
		expect(FokosError.isCode(e, "partition_over_size")).toBe(false);
		expect(FokosError.isCode(e, sameNameOtherCategory)).toBe(false);
		for (const value of [new Error("partition_migrating"), { code: "partition_migrating" }, undefined, null]) {
			expect(FokosError.isCode(value, SHARDING_UNAVAILABLE_CODES.partition_migrating)).toBe(false);
			expect(FokosError.isCode(value, "partition_migrating")).toBe(false);
		}
	});
});

describe("isFokosAnyError", () => {
	it("holds for every code of the library", () => {
		for (const def of DEFS) {
			expect(isFokosAnyError(errorOf(def)), def.code).toBe(true);
		}
	});

	it("does not hold for a code that the library does not define, or for a code in the wrong category", () => {
		const [otherCode] = Object.values(defineCodes("FokosConflictError", "caller", 409, { other_conflict: "zzzzzz" }));
		expect(isFokosAnyError(errorOf(otherCode))).toBe(false);
		const wrongCategory = Object.assign({}, errorOf(CONFLICT_CODES.read_conflict), { _tag: "FokosValidationError" });
		expect(isFokosAnyError(wrongCategory)).toBe(false);
	});

	it("narrows to the union, so a switch on _tag narrows the code", () => {
		const e: unknown = errorOf(CONFLICT_CODES.item_locked_by_transaction);
		if (!isFokosAnyError(e)) {
			throw new Error("unreachable");
		}
		switch (e._tag) {
			case "FokosConflictError": {
				const code: keyof typeof CONFLICT_CODES = e.code;
				// @ts-expect-error a conflict error never carries a validation code
				const wrong: "hash_key_empty" = e.code;
				expect([code, wrong]).toEqual(["item_locked_by_transaction", "item_locked_by_transaction"]);
				break;
			}
			default:
				throw new Error("unreachable");
		}
	});
});

describe("isFokosShardingError", () => {
	it("holds for every code of the sharding tables, and for a code of a sharding category that this version does not know", () => {
		for (const def of FOKOS_SHARDING_CODE_TABLES.flatMap((table) => Object.values(table))) {
			expect(isFokosShardingError(errorOf(def)), def.code).toBe(true);
		}
		const [laterDef] = Object.values(defineCodes("FokosUnavailableError", "service", 503, { later_code: "zzzzzz" }));
		const later = errorOf(laterDef);
		for (const e of [later, FokosError.fromWire(FokosError.toWire(later)), Object.assign({}, later)]) {
			expect(isFokosShardingError(e)).toBe(true);
		}
		const typed: FokosShardingError = new FokosUnavailableError(laterDef, { message: "a later code" });
		expect(typed.code).toBe("later_code");
	});

	it("does not hold for a category that the sharding layer does not raise", () => {
		for (const e of [errorOf(CONFLICT_CODES.read_conflict), new Error("partition_migrating"), { code: "partition_migrating" }, undefined]) {
			expect(isFokosShardingError(e)).toBe(false);
		}
	});
});

describe("an extension in another package", () => {
	// A package adds a code to a category of this module, and a category of its own.
	const SHARD_UNAVAILABLE_CODES = defineCodes("FokosUnavailableError", "service", 503, { shard_migrating: "k3m9xz" });
	const SHARD_CODES = defineCodes("FokosShardError", "internal", 500, { shard_moved: "p7q2rs" });
	class FokosShardError<C extends string = string> extends FokosError<"FokosShardError", C> {
		static readonly tag = "FokosShardError";
	}
	type ShardAnyError = FokosAnyError | FokosUnavailableError<"shard_migrating"> | FokosShardError<"shard_moved">;
	const isShardAnyError = defineErrorGuard<ShardAnyError>(...FOKOS_CODE_TABLES, SHARD_UNAVAILABLE_CODES, SHARD_CODES);

	const migrating = new FokosUnavailableError(SHARD_UNAVAILABLE_CODES.shard_migrating, { message: "shard is migrating" });
	const moved = new FokosShardError(SHARD_CODES.shard_moved, { message: "shard moved" });

	it("raises errors that every guard of this module reads", () => {
		for (const e of [migrating, moved]) {
			expect(FokosError.is(e)).toBe(true);
		}
		expect(FokosUnavailableError.is(migrating)).toBe(true);
		expect(FokosShardError.is(moved)).toBe(true);
		expect([migrating.origin, migrating.httpStatusHint, moved.origin, moved.httpStatusHint]).toEqual(["service", 503, "internal", 500]);
	});

	it("is claimed by the guard of its own union, and not by the guard of this library", () => {
		expect([isFokosAnyError(migrating), isFokosAnyError(moved)]).toEqual([false, false]);
		expect([isShardAnyError(migrating), isShardAnyError(moved)]).toEqual([true, true]);
		expect(isShardAnyError(errorOf(UNAVAILABLE_CODES.partition_over_size))).toBe(true);
	});

	it("narrows a switch over its union to the codes of both packages", () => {
		const e: unknown = migrating;
		if (!isShardAnyError(e)) {
			throw new Error("unreachable");
		}
		switch (e._tag) {
			case "FokosUnavailableError": {
				const code:
					| "partition_over_size"
					| "partition_migrating"
					| "repartition_not_cut_over"
					| "protocol_version_unsupported"
					| "coordinator_over_size"
					| "prepare_unanswered"
					| "shard_migrating" = e.code;
				expect(code).toBe("shard_migrating");
				break;
			}
			case "FokosShardError": {
				const code: "shard_moved" = e.code;
				expect(code).toBe("unreachable");
				break;
			}
			default:
				throw new Error("unreachable");
		}
	});

	it("keeps the tag and the fields of a category that fromWire does not know", () => {
		for (const input of [FokosError.toWire(moved), Object.assign(new Error(moved.message), moved)]) {
			const back = FokosError.fromWire(input);
			expect(contractOf(back)).toEqual(contractOf(moved));
			expect(FokosShardError.is(back)).toBe(true);
			expect(isShardAnyError(back)).toBe(true);
		}
	});
});

describe("FokosError.wrap", () => {
	it("returns a FokosError unchanged", () => {
		const e = errorOf(SHARDING_UNAVAILABLE_CODES.partition_migrating);
		expect(FokosError.wrap(e)).toBe(e);
	});

	it("wraps a foreign error as foreign_error, keeps it as cause, and copies its own properties", () => {
		const foreign = Object.assign(new Error("boom"), { remote: true, detail: { n: 1 } });
		const e = FokosError.wrap(foreign);
		expect(e).toBeInstanceOf(FokosInternalError);
		expect([e.code, e.origin, e.httpStatusHint]).toEqual(["foreign_error", "internal", 500]);
		expect(e.cause).toBe(foreign);
		expect(e.attributes).toEqual({ remote: true, detail: { n: 1 } });
		expect(e.message.startsWith("fokos/foreign_error: ")).toBe(true);
	});

	it("drops the properties that cannot cross an RPC hop and keeps the rest", () => {
		const foreign = Object.assign(new Error("boom"), {
			fn: () => 1,
			nested: { deep: { fn: () => 1 } },
			stream: new ReadableStream(),
			bytes: new Uint8Array([1, 2]),
			map: new Map([["k", 1]]),
		});
		const e = FokosError.wrap(foreign);
		expect(e.attributes).toEqual({ bytes: new Uint8Array([1, 2]), map: new Map([["k", 1]]) });
	});

	it("gives a foreign error that the runtime marks retryable the service origin, and copies the marker to retryable", () => {
		const e = FokosError.wrap(Object.assign(new Error("transient"), { retryable: true }));
		expect([e.code, e.origin, e.httpStatusHint, e.retryable]).toEqual(["foreign_error", "service", 503, true]);
		expect(e.attributes).toEqual({ retryable: true });
	});

	it("gives retryable false to a foreign error with no runtime marker", () => {
		const e = FokosError.wrap(new Error("defect"));
		expect([e.code, e.origin, e.httpStatusHint, e.retryable]).toEqual(["foreign_error", "internal", 500, false]);
	});

	it.each([true, false])("makes an error that the runtime marks overloaded a FokosThrottledError, and copies retryable %s", (retryable) => {
		const raw = Object.assign(new Error("overloaded"), { retryable, overloaded: true });
		const e = FokosError.wrap(raw);
		expect(FokosThrottledError.is(e)).toBe(true);
		expect([e.code, e.origin, e.httpStatusHint, e.retryable, e.cause]).toEqual(["overloaded", "service", 429, retryable, raw]);
		expect(e.attributes).toEqual({ retryable, overloaded: true });
		// The runtime helpers read the markers, so they answer as they do for the raw error.
		expect([isRuntimeRetryableError(e), isRuntimeFault(e)]).toEqual([false, true]);
	});

	it("wraps a value that is not an object", () => {
		const e = FokosError.wrap("a thrown string");
		expect([e.code, e.cause, e.attributes]).toEqual(["foreign_error", "a thrown string", {}]);
	});
});

describe("FokosError.toWire and FokosError.fromWire", () => {
	it("round-trip every category without loss", () => {
		for (const def of DEFS) {
			const e = errorOf(def, { attributes: { hashKey: "hk", n: 1 } });
			const wire = FokosError.toWire(e);
			expect(JSON.parse(JSON.stringify(wire)), def.code).toEqual(wire);
			const back = FokosError.fromWire(wire);
			expect(back).toBeInstanceOf(FOKOS_ERROR_CATEGORIES.get(e._tag)!);
			expect(contractOf(back), def.code).toEqual(contractOf(e));
		}
	});

	it("give retryable false to a record with no retryable", () => {
		const { retryable: _retryable, ...wire } = FokosError.toWire(errorOf(UNAVAILABLE_CODES.partition_over_size));
		expect(FokosError.fromWire(wire as FokosErrorWire).retryable).toBe(false);
	});

	it("give back an Error cause as an Error, with its name, message, own fields and cause", () => {
		const root = new RangeError("root");
		const inner = Object.assign(new TypeError("inner", { cause: root }), { status: 7, key: new Uint8Array([9]) });
		const wire = FokosError.toWire(errorOf(SHARDING_INTERNAL_CODES.partition_fanout_failed, { cause: inner }));
		expect(wire.cause).toEqual({
			error: {
				name: "TypeError",
				message: "inner",
				fields: { status: 7, key: null },
				cause: { error: { name: "RangeError", message: "root", fields: {} } },
			},
		});
		const back = FokosError.fromWire(JSON.parse(JSON.stringify(wire))).cause;
		expect(back).toBeInstanceOf(Error);
		expect(back).toEqual(inner);
		expect([(back as Error).name, Object.keys(back as Error)]).toEqual(["TypeError", ["status", "key"]]);
		expect((back as Error).cause).toEqual(root);
	});

	it("give back a cause that is not an Error as the same data", () => {
		for (const cause of ["ab", 7, null, { error: "x", errorProps: {} }, [new Uint8Array([1])]]) {
			const wire = FokosError.toWire(errorOf(CONFLICT_CODES.read_conflict, { cause }));
			expect(FokosError.fromWire(JSON.parse(JSON.stringify(wire))).cause).toEqual(cause);
		}
	});

	it("wrap a foreign value before it goes on the wire", () => {
		const wire = FokosError.toWire(new Error("boom"));
		expect([wire.name, wire.code]).toEqual(["FokosInternalError", "foreign_error"]);
		expect(wire.cause).toEqual({ error: { name: "Error", message: "boom", fields: {} } });
	});

	it("rebuild the class from an error that has no prototype", () => {
		const e = errorOf(DEFS.find((def) => def.code === "transaction_undecided")!, { cause: new Error("inner") });
		const copy = Object.assign(new Error(e.message), e, { cause: e.cause });
		const back = FokosError.fromWire(copy);
		expect(back).toBeInstanceOf(FOKOS_ERROR_CATEGORIES.get("FokosTransactionPendingError")!);
		expect(contractOf(back)).toEqual(contractOf(e));
		expect(back.cause).toEqual(e.cause);
	});

	it("keep the own fields of a category, with their bytes, through JSON", () => {
		const e = withFields(errorOf(CONFLICT_CODES.read_conflict, { attributes: { hashKey: new Uint8Array([0, 255]) } }), {
			reason: { code: "condition_failed", item: { sortKey: new Uint8Array([7]), data: "x" } },
			meta: { forwardCount: 2 },
		});
		const wire = FokosError.toWire(e);
		expect(wire.attributes).toEqual({ hashKey: null });
		const back = FokosError.fromWire(JSON.parse(JSON.stringify(wire)));
		expect(contractOf(back)).toEqual(contractOf(e));
		expect(ownFields(back)).toEqual(ownFields(e));
	});

	it("keep a key named __proto__ as data", () => {
		const value = {};
		Object.defineProperty(value, "__proto__", {
			value: { bytes: new Uint8Array([1]) },
			writable: true,
			enumerable: true,
			configurable: true,
		});
		const e = withFields(errorOf(CONFLICT_CODES.read_conflict), { value });
		const back = FokosError.fromWire(JSON.parse(JSON.stringify(FokosError.toWire(e))));
		const got = (back as unknown as { value: object }).value;
		expect(Object.getPrototypeOf(got)).toBe(Object.prototype);
		expect(Object.getOwnPropertyDescriptor(got, "__proto__")?.value).toEqual({ bytes: new Uint8Array([1]) });
	});

	it("store a FokosError cause as its own record, and a second cycle changes nothing", () => {
		const inner = withFields(errorOf(CONFLICT_CODES.read_conflict, { attributes: { k: new Uint8Array([3]) } }), { detail: 1 });
		const wire: FokosErrorWire = JSON.parse(JSON.stringify(FokosError.toWire(errorOf(CONFLICT_CODES.pending_write, { cause: inner }))));
		const back = FokosError.fromWire(wire);
		expect(FokosError.isCode(back.cause, CONFLICT_CODES.read_conflict)).toBe(true);
		expect(contractOf(back.cause as FokosError)).toEqual(contractOf(inner));
		expect(ownFields(back.cause as FokosError)).toEqual({ detail: 1 });
		expect(FokosError.toWire(back)).toEqual(wire);
	});

	it("end a cycle of causes", () => {
		const e = errorOf(CONFLICT_CODES.read_conflict);
		Object.defineProperty(e, "cause", { value: e });
		let depth = 0;
		let cause = FokosError.toWire(e).cause;
		while (cause && "fokos" in cause) {
			depth += 1;
			cause = cause.fokos.cause;
		}
		expect(depth).toBe(8);
		// The last cause stores as an Error with no cause of its own.
		expect(cause).toEqual({ error: expect.objectContaining({ name: "FokosConflictError", message: e.message }) });
		expect(cause && "error" in cause && cause.error.cause).toBeUndefined();
	});

	it("refuse a bytes path that does not end at a value", () => {
		const wire = FokosError.toWire(errorOf(CONFLICT_CODES.read_conflict, { attributes: { k: new Uint8Array([1]) } }));
		wire.bytes![0][0] = ["attributes", "missing"];
		expect(() => FokosError.fromWire(wire)).toThrow(expect.objectContaining({ code: "invariant_failed" }));
	});

	it("give every error back from its JSON record, and give every record back from its error", () => {
		const reserved = new Set(["name", "message", "stack", "cause", "_tag", "code", "error_id", "origin", "httpStatusHint", "attributes"]);
		const { value } = fc.letrec((tie) => ({
			value: fc.oneof(
				{ depthSize: "small" },
				fc.string(),
				fc.integer(),
				fc.boolean(),
				fc.constant(null),
				fc.uint8Array({ maxLength: 4 }),
				fc.array(tie("value"), { maxLength: 3 }),
				fc.dictionary(fc.string(), tie("value"), { maxKeys: 3, noNullPrototype: true }),
			),
		}));
		const fields = fc.dictionary(
			fc.string().filter((key) => !reserved.has(key)),
			value,
			{ maxKeys: 3, noNullPrototype: true },
		);
		const attributes = fc.dictionary(fc.string(), value, { maxKeys: 3, noNullPrototype: true });
		const error = fc.record({ def: fc.constantFrom(...DEFS), attributes, fields });
		// A cause of each kind: none, a FokosError, another Error, and plain data.
		const cause = fc.oneof(
			fc.constant(undefined),
			error.map((inner) => withFields(errorOf(inner.def, { attributes: inner.attributes }), inner.fields)),
			fc.record({ message: fc.string(), fields }).map(({ message, fields }) => withFields(new Error(message), fields)),
			value,
		);
		fc.assert(
			fc.property(error, cause, (outer, cause) => {
				const e = withFields(errorOf(outer.def, { attributes: outer.attributes, cause }), outer.fields);
				const wire: FokosErrorWire = JSON.parse(JSON.stringify(FokosError.toWire(e)));
				const back = FokosError.fromWire(wire);
				expect(contractOf(back)).toEqual(contractOf(e));
				expect(ownFields(back)).toEqual(ownFields(e));
				if (FokosError.is(cause)) {
					expect(contractOf(back.cause as FokosError)).toEqual(contractOf(cause));
					expect(ownFields(back.cause as FokosError)).toEqual(ownFields(cause));
				} else {
					expect(back.cause).toEqual(cause);
				}
				expect(FokosError.toWire(back)).toEqual(wire);
			}),
		);
	});
});

/** `e` with `fields` as own data properties, as a category constructor assigns them. */
function withFields<E extends Error>(e: E, fields: Record<string, unknown>): E {
	for (const [key, value] of Object.entries(fields)) {
		Object.defineProperty(e, key, { value, writable: true, enumerable: true, configurable: true });
	}
	return e;
}

/** The own enumerable properties of `e` that are not in its contract. */
function ownFields(e: FokosError): Record<string, unknown> {
	const contract = new Set(Object.keys(contractOf(e)));
	return Object.fromEntries(Object.entries(e).filter(([key]) => !contract.has(key)));
}

describe("isRuntimeRetryableError", () => {
	it("reads the runtime markers on a raw error, and in the attributes after wrap", () => {
		const transient = Object.assign(new Error("transient"), { retryable: true });
		const overloaded = Object.assign(new Error("overloaded"), { retryable: true, overloaded: true });
		expect([isRuntimeRetryableError(transient), isRuntimeRetryableError(FokosError.wrap(transient))]).toEqual([true, true]);
		expect([isRuntimeRetryableError(overloaded), isRuntimeRetryableError(FokosError.wrap(overloaded))]).toEqual([false, false]);
	});

	it("does not hold for an error without the marker, or for a value that is not an object", () => {
		for (const e of [new Error("x"), errorOf(SHARDING_UNAVAILABLE_CODES.partition_migrating), undefined, null, "retryable"]) {
			expect(isRuntimeRetryableError(e)).toBe(false);
		}
	});

	it("does not read the own field retryable of a FokosError, which is not the runtime marker", () => {
		const e = errorOf(CONFLICT_CODES.read_conflict, { retryable: true });
		expect(e.retryable).toBe(true);
		expect([isRuntimeRetryableError(e), isRuntimeFault(e)]).toEqual([false, false]);
	});
});
