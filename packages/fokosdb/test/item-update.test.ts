import { describe, expect, expectTypeOf, it } from "vitest";
import type { FokosDB } from "../src/client/db.js";
import { FokosConditionCheckError, isFokosDBError, type FokosDBError } from "../src/shared/errors-operations.js";
import type { FokosLocalItemsAPI } from "../src/shared/custom-operation-types.js";
import type { ReadItem, UpdateItemOptions } from "../src/shared/types.js";
import type { UpdateExpression } from "../src/protocol/fokosdb/expressions.js";
import { fokosErrorWith } from "./errors-matchers.js";
import { makeDB } from "./transactions/tx-helpers.js";

const N = { ref: "data", path: "$.n" } as const;
const inc: UpdateExpression = [{ action: "set", target: N, value: { fn: "+", args: [N, { val: 1 }] } }];
const setOne: UpdateExpression = [{ action: "set", target: N, value: { val: 1 } }];
const nowSec = () => Math.floor(Date.now() / 1000);

async function errorOf(call: () => Promise<unknown>): Promise<FokosDBError> {
	try {
		await call();
	} catch (e) {
		expect(isFokosDBError(e), String(e)).toBe(true);
		return e as FokosDBError;
	}
	throw new Error("the call did not throw");
}

describe("updateItem", () => {
	const db = makeDB();
	const newKey = (name: string) => ({ hashKey: `${name}-${crypto.randomUUID()}`, sortKey: "s" });

	it("returns the version, and the old or the new item that returnValues asks for", async () => {
		const key = newKey("u1");
		await db.putItem({ ...key, data: { n: 1 } });

		expect(await db.updateItem({ ...key, update: inc })).toEqual({ version: 2, meta: expect.anything() });
		expect(await db.updateItem({ ...key, update: inc, returnValues: "all_old" })).toEqual({
			item: { ...key, kind: "json", data: { n: 2 }, version: 2 },
			version: 3,
			meta: expect.anything(),
		});
		expect(await db.updateItem({ ...key, update: inc, returnValues: "all_new" })).toEqual({
			item: { ...key, kind: "json", data: { n: 4 }, version: 4 },
			version: 4,
			meta: expect.anything(),
		});
		expect(await db.getItem(key)).toMatchObject({ item: { data: { n: 4 }, version: 4 } });
	});

	it("creates an absent item, and returns no old item for it", async () => {
		const created = newKey("new");
		expect(await db.updateItem({ ...created, update: setOne, returnValues: "all_old" })).toEqual({
			version: expect.any(Number),
			meta: expect.anything(),
		});
		const createdNew = newKey("new2");
		const res = await db.updateItem({ ...createdNew, update: setOne, returnValues: "all_new" });
		expect(res).toEqual({
			item: { ...createdNew, kind: "json", data: { n: 1 }, version: res.version },
			version: res.version,
			meta: expect.anything(),
		});
		expect(await db.getItem(createdNew)).toMatchObject({ item: { data: { n: 1 }, version: res.version } });
	});

	it("keeps the TTL of the pre-image, and sets the TTL from the ttlAt field", async () => {
		const key = newKey("ttl");
		const ttlAt = nowSec() + 3600;
		await db.putItem({ ...key, data: { n: 1 }, ttlAt });

		expect(await db.updateItem({ ...key, update: inc, returnValues: "all_new" })).toMatchObject({ item: { ttlAt, data: { n: 2 } } });
		expect(await db.updateItem({ ...key, update: inc, ttlAt: ttlAt + 60, returnValues: "all_new" })).toMatchObject({
			item: { ttlAt: ttlAt + 60, data: { n: 3 } },
		});
	});

	it("raises update_not_applicable for a missing operand, and condition_failed for a condition that fails", async () => {
		const absent = newKey("absent");
		const notApplicable = await errorOf(() => db.updateItem({ ...absent, update: inc }));
		expect(notApplicable).toMatchObject({ _tag: "FokosUnprocessableError", code: "update_not_applicable", attributes: absent });
		expect(notApplicable.meta).toBeDefined();

		const exists = { op: "exists", args: [{ ref: "hashKey" }] } as const;
		const failed = await errorOf(() => db.updateItem({ ...absent, update: inc, condition: exists }));
		expect(FokosConditionCheckError.is(failed)).toBe(true);
		expect(failed).toMatchObject({ code: "condition_failed", reason: { code: "condition_failed", hashKey: absent.hashKey } });
		expect((await db.getItem(absent)).item).toBeUndefined();
	});

	it("returns the old image of a failed condition with returnValuesOnConditionCheckFailure", async () => {
		const key = newKey("image");
		await db.putItem({ ...key, data: { n: 1 } });
		const err = await errorOf(() =>
			db.updateItem({
				...key,
				update: inc,
				condition: { op: "eq", args: [{ ref: "version" }, { val: 9 }] },
				returnValuesOnConditionCheckFailure: "all_old",
			}),
		);
		expect(err).toMatchObject({
			code: "condition_failed",
			reason: { code: "condition_failed", item: { ...key, kind: "json", data: { n: 1 }, version: 1 } },
		});
	});

	const ttlAction: UpdateExpression = [{ action: "set", target: { ref: "ttlAt" }, value: { val: 2_000_000_000 } }];
	const invalid: Array<[string, () => Promise<unknown>, string]> = [
		["an empty hash key", () => db.updateItem({ hashKey: "", update: setOne }), "hash_key_empty"],
		["a ttlAt that is not valid", () => db.updateItem({ hashKey: "h", update: setOne, ttlAt: 1.5 }), "ttl_at_invalid"],
		["an update tree that is not valid", () => db.updateItem({ hashKey: "h", update: [] }), "expression_invalid"],
		[
			"a condition that is not valid",
			() => db.updateItem({ hashKey: "h", update: setOne, condition: { op: "nope" } as never }),
			"expression_invalid",
		],
		[
			"the ttlAt field and an action on ttlAt",
			() => db.updateItem({ hashKey: "h", update: ttlAction, ttlAt: 2_000_000_001 }),
			"update_ttl_sources_invalid",
		],
		[
			"a returnValues that is not valid",
			() => db.updateItem({ hashKey: "h", update: setOne, returnValues: "updated_new" as never }),
			"return_values_option_invalid",
		],
		[
			"a returnValuesOnConditionCheckFailure that is not valid",
			() => db.updateItem({ hashKey: "h", update: setOne, returnValuesOnConditionCheckFailure: "all_new" as never }),
			"return_values_option_invalid",
		],
	];

	it.each(invalid)("refuses %s before any RPC", async (_name, call, code) => {
		const err = await errorOf(call);
		expect(err).toMatchObject({ _tag: "FokosValidationError", code });
		// A validation error before any I/O has no meta.
		expect(err.meta).toBeUndefined();
	});

	it("names the keys of an update with two TTL sources, in updateItem and in transactWriteItems", async () => {
		const key = newKey("two-sources");
		await expect(db.updateItem({ ...key, update: ttlAction, ttlAt: nowSec() + 60 })).rejects.toThrow(
			fokosErrorWith("update_ttl_sources_invalid", key),
		);
		await expect(
			db.transactWriteItems({ items: [{ ...key, operation: "update", update: ttlAction, ttlAt: nowSec() + 60 }] }),
		).rejects.toThrow(fokosErrorWith("update_ttl_sources_invalid", { ...key, opIndex: 0, operation: "update" }));
	});

	// Type-level contract, never executed.
	async function _types(db: FokosDB) {
		const none = await db.updateItem<{ n: number }>({ hashKey: "a", update: inc });
		expectTypeOf(none.item).toEqualTypeOf<ReadItem<{ n: number }> | undefined>();
		expectTypeOf(none.version).toEqualTypeOf<number>();
		const old = await db.updateItem({ hashKey: "a", update: inc, returnValues: "all_old" });
		expectTypeOf(old.item).toEqualTypeOf<ReadItem | undefined>();
		// The first overload: "all_new" always returns the item.
		const next = await db.updateItem<{ n: number }>({ hashKey: "a", update: inc, returnValues: "all_new" });
		expectTypeOf(next.item).toEqualTypeOf<ReadItem<{ n: number }>>();
		const opts: UpdateItemOptions = { hashKey: "a", update: inc };
		expectTypeOf((await db.updateItem(opts)).item).toEqualTypeOf<ReadItem | undefined>();
		// @ts-expect-error a write result has no keys
		void none.hashKey;
	}
	void _types;

	// The local API of a custom operation has the same overloads, and its results have no meta.
	function _localTypes(local: FokosLocalItemsAPI) {
		const next = local.updateItem<{ n: number }>({ hashKey: "a", update: inc, returnValues: "all_new" });
		expectTypeOf(next.item).toEqualTypeOf<ReadItem<{ n: number }>>();
		const old = local.updateItem({ hashKey: "a", update: inc, returnValues: "all_old" });
		expectTypeOf(old.item).toEqualTypeOf<ReadItem | undefined>();
		// @ts-expect-error a local result has no meta
		void old.meta;
	}
	void _localTypes;
});
