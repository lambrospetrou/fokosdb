import { describe, expect, it, vi } from "vitest";
import type { UpdateItemRpcRequest } from "../../src/protocol/fokosdb/items.js";
import type { ExpressionValue, UpdateExpression } from "../../src/protocol/fokosdb/expressions.js";
import { MAX_ITEM_BYTES, txOrderTimestampNow } from "../../src/shared/transaction-limits.js";
import type { KeyBytes } from "../../src/protocol/sharding/keys.js";
import { fokosErrorWith } from "../errors-matchers.js";
import { testCoordinatorRef } from "../stub-helpers.js";
import { conditionTree, kb, latestImage, makeStub, materializationOf, TARGET_WAIT, withOpIndex } from "./helpers.js";

const N = { ref: "data", path: "$.n" } as const;
const TTL = { ref: "ttlAt" } as const;
const inc: UpdateExpression = [{ action: "set", target: N, value: { fn: "+", args: [N, { val: 1 }] } }];
const setN = (val: number): UpdateExpression => [{ action: "set", target: N, value: { val } }];
const exists = conditionTree({ op: "exists", args: [{ ref: "hashKey" }] });
const nowSec = () => Math.floor(Date.now() / 1000);
const json = (value: unknown) => JSON.stringify(value);

type Keys = { hashKey: KeyBytes; sortKey: KeyBytes };
const keysOf = (name: string): Keys => ({ hashKey: kb(name), sortKey: kb("s") });

/**
 * `apiUpdateItem` runs the lock check, the condition, the probe, and the write in one
 * `transactionSync` block on the partition that owns the item.
 */
describe.concurrent("FokosDBPartitionDO - updateItem", () => {
	it("increments a present item: the version goes up by 1", async () => {
		const { ctx, rpc } = makeStub();
		const keys = keysOf("present");
		await rpc.apiPutItem(ctx, { ...keys, data: json({ n: 1 }), kind: "json" });

		const res = await rpc.apiUpdateItem(ctx, { ...keys, update: inc });
		expect(res).toMatchObject({ outcome: "ok", version: 2 });
		expect(res).not.toHaveProperty("old", expect.anything());
		expect(res).not.toHaveProperty("new", expect.anything());
		expect(await rpc.apiGetItem(ctx, keys)).toMatchObject({ found: true, item: { data: json({ n: 2 }), kind: "json", version: 2 } });
	});

	it("creates an absent item at max_deleted_v + 1 of the partition", async () => {
		const { ctx, rpc } = makeStub();
		const other = keysOf("other");
		// A delete of an item at v = 1 has the delete revision 2, so a new item starts at 3.
		await rpc.apiPutItem(ctx, { ...other, data: "x", kind: "text" });
		await rpc.apiDeleteItem(ctx, other);

		const keys = keysOf("created");
		const res = await rpc.apiUpdateItem(ctx, { ...keys, update: setN(1) });
		expect(res).toMatchObject({ outcome: "ok", version: 3 });
		expect(await rpc.apiGetItem(ctx, keys)).toMatchObject({ found: true, item: { data: json({ n: 1 }), kind: "json", version: 3 } });
	});

	it("returns the image that returnValues asks for, for a present and an absent item", async () => {
		const { ctx, rpc } = makeStub();
		const ttlAt = nowSec() + 3600;
		const present = (name: string) => keysOf(`present-${name}`);
		for (const name of ["none", "all_old", "all_new"]) {
			await rpc.apiPutItem(ctx, { ...present(name), data: json({ n: 1 }), kind: "json", ttlAt });
		}

		const none = await rpc.apiUpdateItem(ctx, { ...present("none"), update: setN(5), returnValues: "none" });
		expect(none.outcome === "ok" && [none.old, none.new]).toEqual([undefined, undefined]);
		const oldRes = await rpc.apiUpdateItem(ctx, { ...present("all_old"), update: setN(5), returnValues: "all_old" });
		expect(oldRes).toMatchObject({ outcome: "ok", version: 2, old: { data: json({ n: 1 }), kind: "json", version: 1, ttlAt } });
		expect(oldRes.outcome === "ok" && oldRes.new).toBeUndefined();
		const newRes = await rpc.apiUpdateItem(ctx, { ...present("all_new"), update: setN(5), returnValues: "all_new" });
		expect(newRes).toMatchObject({ outcome: "ok", version: 2, new: { data: json({ n: 5 }), kind: "json", version: 2, ttlAt } });
		expect(newRes.outcome === "ok" && newRes.old).toBeUndefined();

		// An absent item has no old image, and its new image is the created item.
		const absentOld = await rpc.apiUpdateItem(ctx, { ...keysOf("absent-old"), update: setN(1), returnValues: "all_old" });
		expect(absentOld.outcome === "ok" && [absentOld.old, absentOld.new]).toEqual([undefined, undefined]);
		const absentNone = await rpc.apiUpdateItem(ctx, { ...keysOf("absent-none"), update: setN(1) });
		expect(absentNone.outcome === "ok" && [absentNone.old, absentNone.new]).toEqual([undefined, undefined]);
		const absentNew = await rpc.apiUpdateItem(ctx, { ...keysOf("absent-new"), update: setN(1), returnValues: "all_new" });
		expect(absentNew).toMatchObject({ outcome: "ok", version: 1, new: { data: json({ n: 1 }), kind: "json", version: 1 } });
		expect(absentNew.outcome === "ok" && absentNew.new?.ttlAt).toBeUndefined();
	});

	it("returns an all_new image that equals the stored row, and counts its read", async () => {
		const { ctx, rpc } = makeStub();
		const keys = keysOf("stored");
		const ttlAt = nowSec() + 3600;
		await rpc.apiPutItem(ctx, { ...keys, data: json({ n: 1, s: 'he said "hi"' }), kind: "json" });

		const plain = await rpc.apiUpdateItem(ctx, { ...keys, update: inc, ttlAt });
		const res = await rpc.apiUpdateItem(ctx, { ...keys, update: inc, ttlAt, returnValues: "all_new" });
		if (res.outcome !== "ok" || plain.outcome !== "ok") {
			throw new Error("expected ok");
		}
		const got = await rpc.apiGetItem(ctx, keys);
		if (!got.found || !("data" in got.item)) {
			throw new Error("expected the item");
		}
		expect(res.new).toMatchObject({ data: got.item.data, kind: got.item.kind, version: got.item.version, ttlAt: got.item.ttlAt });
		expect(res.version).toBe(3);
		// The read of the new image adds the row it reads.
		expect(res.meta.partitions[0].rowsRead).toBe(plain.meta.partitions[0].rowsRead + 1);
	});

	it("applies an update whose condition passes, and refuses one whose condition fails", async () => {
		const { ctx, rpc } = makeStub();
		const keys = keysOf("conditional");
		await rpc.apiPutItem(ctx, { ...keys, data: json({ n: 1 }), kind: "json" });
		const versionIs = (v: number) => conditionTree({ op: "eq", args: [{ ref: "version" }, { val: v }] });

		expect(await rpc.apiUpdateItem(ctx, { ...keys, update: inc, condition: versionIs(1) })).toMatchObject({ outcome: "ok", version: 2 });

		const rejected = await rpc.apiUpdateItem(ctx, { ...keys, update: inc, condition: versionIs(1) });
		expect(rejected).toMatchObject({ outcome: "rejected", reason: { code: "condition_failed" } });
		expect(rejected.outcome === "rejected" && rejected.reason).not.toHaveProperty("item");

		const withImage = await rpc.apiUpdateItem(ctx, {
			...keys,
			update: inc,
			condition: versionIs(1),
			returnValuesOnConditionCheckFailure: "all_old",
		});
		expect(withImage).toMatchObject({
			outcome: "rejected",
			reason: { code: "condition_failed", item: { data: json({ n: 2 }), kind: "json", version: 2 } },
		});
		expect(await rpc.apiGetItem(ctx, keys)).toMatchObject({ found: true, item: { data: json({ n: 2 }), version: 2 } });

		// An absent item fails `exists`, and nothing is created.
		const absent = keysOf("absent");
		expect(await rpc.apiUpdateItem(ctx, { ...absent, update: inc, condition: exists })).toMatchObject({ outcome: "rejected" });
		expect(await rpc.apiGetItem(ctx, absent)).toMatchObject({ found: false });
	});

	it("answers condition_failed when the condition fails and the update does not apply", async () => {
		const { ctx, rpc } = makeStub();
		const keys = keysOf("both");
		await rpc.apiPutItem(ctx, { ...keys, data: "text", kind: "text" });

		const res = await rpc.apiUpdateItem(ctx, {
			...keys,
			update: setN(1),
			condition: conditionTree({ op: "not_exists", args: [{ ref: "hashKey" }] }),
		});
		expect(res).toMatchObject({ outcome: "rejected", reason: { code: "condition_failed" } });
	});

	// coalesce can give a number or bytes, so validation accepts it, and the item decides.
	const bytesValue: ExpressionValue = { fn: "sqlite.coalesce", args: [{ fn: "sqlite.unhex", args: [{ val: "01" }] }, { val: 1 }] };
	const probeFailures: Array<{
		name: string;
		stored: { data: string | Uint8Array; kind: "json" | "text" | "bytes" };
		update: UpdateExpression;
		code: string;
	}> = [
		{ name: "a text item", stored: { data: "raw", kind: "text" }, update: setN(1), code: "update_not_applicable" },
		{ name: "a bytes item", stored: { data: new Uint8Array([1, 2]), kind: "bytes" }, update: setN(1), code: "update_not_applicable" },
		{
			name: "a missing parent path",
			stored: { data: json({ n: 1 }), kind: "json" },
			update: [{ action: "set", target: { ref: "data", path: "$.missing.child" }, value: { val: 1 } }],
			code: "update_not_applicable",
		},
		{
			name: "a missing operand",
			stored: { data: json({ m: 1 }), kind: "json" },
			update: inc,
			code: "update_not_applicable",
		},
		{
			name: "a value that is bytes",
			stored: { data: json({ n: 1 }), kind: "json" },
			update: [{ action: "set", target: N, value: bytesValue }],
			code: "update_value_is_bytes",
		},
		{
			name: "a ttlAt value that is not a whole number",
			stored: { data: json({ n: 1, at: 1.5 }), kind: "json" },
			update: [{ action: "set", target: TTL, value: { ref: "data", path: "$.at" } }],
			code: "update_ttl_invalid",
		},
		{
			// An expression literal is at most 512 KiB, so the stored item is 1 KiB below the limit, and
			// the update adds 2 KiB.
			name: "a new item above MAX_ITEM_BYTES",
			stored: { data: json({ s: "x".repeat(MAX_ITEM_BYTES - 1024) }), kind: "json" },
			update: [{ action: "set", target: { ref: "data", path: "$.more" }, value: { val: "y".repeat(2048) } }],
			code: "item_too_large",
		},
	];

	it.each(probeFailures)("refuses $name with $code and writes nothing", async ({ stored, update, code }) => {
		const { ctx, rpc } = makeStub();
		const keys = keysOf("refused");
		await rpc.apiPutItem(ctx, { ...keys, ...stored });
		const before = await rpc.apiGetItem(ctx, keys);

		const err = await rpc.apiUpdateItem(ctx, { ...keys, update, returnValues: "all_new" }).catch((e: unknown) => e);
		expect(err).toEqual(fokosErrorWith(code as never, { hashKey: "refused", sortKey: "s" }));
		expect(err).toMatchObject({ _tag: "FokosUnprocessableError" });
		const after = await rpc.apiGetItem(ctx, keys);
		expect(after).toEqual({ ...before, meta: expect.anything() });
	});

	it("refuses an update of an absent item whose operand is missing, and creates nothing", async () => {
		const { ctx, rpc } = makeStub();
		const keys = keysOf("absent-inc");

		await expect(rpc.apiUpdateItem(ctx, { ...keys, update: inc })).rejects.toThrow(fokosErrorWith("update_not_applicable"));
		expect(await rpc.apiGetItem(ctx, keys)).toMatchObject({ found: false });
	});

	it("takes the TTL from the ttlAt field, from an action on ttlAt, and from the pre-image", async () => {
		const { ctx, rpc } = makeStub();
		const ttlAt = nowSec() + 3600;
		const field = keysOf("field");
		const action = keysOf("action");
		const kept = keysOf("kept");
		for (const keys of [field, action, kept]) {
			await rpc.apiPutItem(ctx, { ...keys, data: json({ n: 1 }), kind: "json", ttlAt });
		}

		await rpc.apiUpdateItem(ctx, { ...field, update: inc, ttlAt: ttlAt + 10 });
		await rpc.apiUpdateItem(ctx, { ...action, update: [{ action: "set", target: TTL, value: { fn: "+", args: [TTL, { val: 20 }] } }] });
		await rpc.apiUpdateItem(ctx, { ...kept, update: inc });

		expect(await rpc.apiGetItem(ctx, field)).toMatchObject({ item: { ttlAt: ttlAt + 10, data: json({ n: 2 }) } });
		expect(await rpc.apiGetItem(ctx, action)).toMatchObject({ item: { ttlAt: ttlAt + 20, data: json({ n: 1 }) } });
		expect(await rpc.apiGetItem(ctx, kept)).toMatchObject({ item: { ttlAt, data: json({ n: 2 }) } });
	});

	it("refuses the ttlAt field and an action on ttlAt together, also from a caller that skips the client", async () => {
		const { ctx, rpc } = makeStub();
		const keys = keysOf("two-sources");
		const req: UpdateItemRpcRequest = {
			...keys,
			ttlAt: nowSec() + 60,
			update: [{ action: "set", target: TTL, value: { val: nowSec() + 3600 } }],
		};

		await expect(rpc.apiUpdateItem(ctx, req)).rejects.toThrow(
			fokosErrorWith("update_ttl_sources_invalid", { hashKey: "two-sources", sortKey: "s" }),
		);
		expect(await rpc.apiGetItem(ctx, keys)).toMatchObject({ found: false });
	});

	it("refuses an item that a prepared transaction holds, and leaves the item as it is", async () => {
		const { ctx, rpc } = makeStub();
		const keys = keysOf("locked");
		await rpc.apiPutItem(ctx, { ...keys, data: json({ n: 1 }), kind: "json" });
		const transactionId = crypto.randomUUID();
		const prepared = await rpc.txPrepare(ctx, {
			transactionId,
			// 1 ms after the put, so that the prepare is above the write stamp of the item.
			transactionTimestamp: txOrderTimestampNow(Date.now() + 1),
			coordinator: testCoordinatorRef(),
			items: withOpIndex([{ ...keys, operation: "put", data: "pending", kind: "text" }]),
		});
		expect(prepared).toMatchObject({ outcome: "accepted" });

		await expect(rpc.apiUpdateItem(ctx, { ...keys, update: inc })).rejects.toThrow(fokosErrorWith("item_locked_by_transaction"));
		expect(await rpc.apiGetItem(ctx, keys)).toMatchObject({ item: { data: json({ n: 1 }), version: 1 } });

		await rpc.txCancel(ctx, { transactionId, items: [keys] });
		expect(await rpc.apiUpdateItem(ctx, { ...keys, update: inc })).toMatchObject({ outcome: "ok", version: 2 });
	});

	it("refuses the update on a partition above 1.1 times its size cap", async () => {
		// An empty SQLite database is already several KB, so this cap refuses every write for size.
		const { ctx, rpc } = makeStub({ hashSplitConditions: { maxSizeMb: 0.000_001 } });
		const keys = keysOf("over-size");

		await expect(rpc.apiUpdateItem(ctx, { ...keys, update: setN(1) })).rejects.toThrow(fokosErrorWith("partition_over_size"));
		expect(await rpc.apiGetItem(ctx, keys)).toMatchObject({ found: false });
	});

	// The same update against the same stored row, through updateItem and through a one-operation
	// single-shot transaction, on two items that start equal.
	const parityCases: Array<{
		name: string;
		stored?: { data: string | Uint8Array; kind: "json" | "text" | "bytes"; ttlAt?: number };
		update: UpdateExpression;
		ttlAt?: number;
	}> = [
		{ name: "an increment", stored: { data: json({ n: 1, s: 'q"uote' }), kind: "json" }, update: inc },
		{ name: "a create", update: setN(7), ttlAt: 2_000_000_000 },
		{
			name: "a remove and a TTL action",
			stored: { data: json({ n: 1, a: [1, 2] }), kind: "json", ttlAt: 2_000_000_000 },
			update: [
				{ action: "remove", target: { ref: "data", path: "$.a[0]" } },
				{ action: "set", target: TTL, value: { fn: "+", args: [TTL, { val: 5 }] } },
			],
		},
		{ name: "a text item", stored: { data: "t", kind: "text" }, update: setN(1) },
		{ name: "a missing operand", stored: { data: json({}), kind: "json" }, update: inc },
		{ name: "a bytes value", stored: { data: json({ n: 1 }), kind: "json" }, update: [{ action: "set", target: N, value: bytesValue }] },
	];

	it.each(parityCases)("gives the same document and the same rejection as a transaction for $name", async ({ stored, update, ttlAt }) => {
		const { ctx, rpc } = makeStub();
		const viaUpdate = keysOf("via-update");
		const viaTx = keysOf("via-tx");
		if (stored) {
			for (const keys of [viaUpdate, viaTx]) {
				await rpc.apiPutItem(ctx, { ...keys, ...stored });
			}
		}

		const updated = await rpc.apiUpdateItem(ctx, { ...viaUpdate, update, ttlAt }).then(
			() => ({ outcome: "committed" }),
			(e: { code: string }) => ({ outcome: "rejected", code: e.code }),
		);
		const tx = await rpc.txExecuteSingleShot(ctx, { items: withOpIndex([{ ...viaTx, operation: "update", update, ttlAt }]) });
		const txOutcome =
			tx.outcome === "rejected"
				? { outcome: "rejected", code: tx.results.find((r) => r.outcome === "rejected")?.reason.code }
				: { outcome: tx.outcome };
		expect(updated).toEqual(txOutcome);

		const [a, b] = [await rpc.apiGetItem(ctx, viaUpdate), await rpc.apiGetItem(ctx, viaTx)];
		const { meta: _a, ...itemA } = a;
		const { meta: _b, ...itemB } = b;
		expect(itemA).toEqual(itemB);
	});

	it("exports the update to the materialization partition of its key", async () => {
		const { ctx, rpc } = makeStub({ captureChanges: true });
		await rpc.apiUpdateItem(ctx, { ...keysOf("a"), update: setN(1) });
		await rpc.apiUpdateItem(ctx, { ...keysOf("a"), update: inc });

		await vi.waitFor(
			async () => expect(await latestImage(materializationOf(ctx, "a"), "a")).toMatchObject({ revision: 2, deleted: false }),
			TARGET_WAIT,
		);
	});
});
