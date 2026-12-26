/**
 * The custom operations of a partition class: the `apiCustom` RPC, the handler call in one storage
 * transaction, and the local API that checks each key against the scope of the call.
 *
 * The partitions are of `CustomPartitionDO`, or of `ControlledPartitionDO` for a test that holds an
 * import. Both classes have the operations of `test/custom-ops.ts`.
 */
import { runInDurableObject } from "cloudflare:test";
import { describe, expect, it } from "vitest";
import type { FokosDBPartitionDO } from "../../src/server/do-partition.js";
import type { CustomOperationRpcResponse } from "../../src/protocol/fokosdb/items.js";
import { checkCustomOperations } from "../../src/server/custom-operations.js";
import type { FokosDBRouteContext } from "../../src/protocol/fokosdb/policy.js";
import { MAX_ITEM_BYTES } from "../../src/shared/transaction-limits.js";
import { KeyCodec } from "../../src/sharding/key-codec.js";
import { testCoordinatorRef } from "../stub-helpers.js";
import { fokosErrorWith } from "../errors-matchers.js";
import type { ScriptRequest, ScriptResponse, ScriptStep } from "../custom-ops.js";
import { kb, makeStub, type OpenedPartitionRpc } from "./helpers.js";
import { FokosDB } from "../../src/client/db.js";
import type { TestCustomOps } from "../custom-ops.js";
import { testNamespaces } from "../namespaces.js";
import { owningPartition } from "../transactions/tx-helpers.js";
import {
	CONTROLLED_NS,
	makePartition,
	makeRangeRoot,
	makeSplitRangeRoot,
	rangeOf,
	TestPartition,
	withMigrationHeld,
} from "./partition-harness.js";

const NS = "CUSTOM_PARTITION_DO";
const MB = 1024 * 1024;

type Target = { ctx: FokosDBRouteContext; rpc: OpenedPartitionRpc };

const route = (hashKey: string, sortKey?: string) => ({
	kind: "key" as const,
	hashKey: kb(hashKey),
	sortKey: sortKey === undefined ? KeyCodec.encodeOptional(undefined) : kb(sortKey),
});

/** The value of the handler, and the `meta` that the test helper makes from the `partitions` of the answer. */
async function custom(target: Target, name: string, key: [string, string?], req: unknown) {
	return (await target.rpc.apiCustom(target.ctx, { name, route: route(...key), req })) as unknown as {
		value: CustomOperationRpcResponse["value"];
		meta: { partitions: Array<{ rowsRead: number; rowsWritten: number }> };
	};
}

async function script(target: Target, key: [string, string?], steps: ScriptStep[], opts: Partial<ScriptRequest> = {}, name = "script") {
	const { value } = await custom(target, name, key, { steps, ...opts } satisfies ScriptRequest);
	return value as ScriptResponse;
}

async function dataOf(target: Target, hashKey: string, sortKey?: string): Promise<unknown> {
	const res = await target.rpc.apiGetItem(target.ctx, { hashKey: kb(hashKey), sortKey: KeyCodec.encodeOptional(sortKey) });
	return res.found ? (res.item as { data: unknown }).data : undefined;
}

const N = { ref: "data", path: "$.n" };
const setN = (val: number) => [{ action: "set", target: N, value: { val } }];
const update = (hashKey: string, sortKey: string, actions: unknown, extra: object = {}): ScriptStep => ({
	op: "updateItem",
	args: { hashKey, sortKey, update: actions, ...extra },
});

const put = (hashKey: string, sortKey: string, data: unknown, extra: object = {}): ScriptStep => ({
	op: "putItem",
	args: { hashKey, sortKey, data, ...extra },
});

describe("custom operations on one partition", () => {
	it("runs a handler that reads and writes in one call, and reports the rows of the call", async () => {
		const target = makeStub({ ns: NS });
		expect((await custom(target, "increment", ["user#1"], { by: 1 })).value).toEqual({ value: 1 });
		const second = await custom(target, "increment", ["user#1"], { by: 2 });
		expect(second.value).toEqual({ value: 3 });
		expect(second.meta.partitions).toHaveLength(1);
		expect(second.meta.partitions[0].rowsRead).toBeGreaterThan(0);
		expect(second.meta.partitions[0].rowsWritten).toBeGreaterThan(0);
		expect(await dataOf(target, "user#1")).toEqual(JSON.stringify({ value: 3 }));
	});

	it("gives the route key as the client gave it", async () => {
		const target = makeStub({ ns: NS });
		expect((await script(target, ["h"], [])).routeKey).toEqual({ hashKey: "h" });
		expect((await script(target, ["h", "s"], [])).routeKey).toEqual({ hashKey: "h", sortKey: "s" });
	});

	it("serves the batch and query methods with the results of the client methods, without meta", async () => {
		const target = makeStub({ ns: NS });
		const { results } = await script(
			target,
			["h"],
			[
				{
					op: "batchWriteItems",
					args: {
						items: [
							{ operation: "put", hashKey: "h", sortKey: "a", data: "A" },
							{ operation: "put", hashKey: "h", sortKey: "b", data: { n: 1 } },
							{ operation: "delete", hashKey: "h", sortKey: "c" },
						],
					},
				},
				{
					op: "batchGetItems",
					args: {
						items: [
							{ hashKey: "h", sortKey: "a" },
							{ hashKey: "h", sortKey: "z" },
						],
					},
				},
				{ op: "queryItems", args: { queries: [{ hashKey: "h" }] } },
				{ op: "deleteItem", args: { hashKey: "h", sortKey: "a", returnValues: "all_old" } },
				{ op: "getItem", args: { hashKey: "h", sortKey: "a" } },
			],
		);
		expect(results).toMatchObject([
			{
				ok: {
					results: [
						{ outcome: "ok", operation: "put" },
						{ outcome: "ok", operation: "put" },
						{ outcome: "ok", deleted: false },
					],
				},
			},
			{ ok: { items: [{ outcome: "ok", item: { hashKey: "h", sortKey: "a", data: "A" } }, { outcome: "ok" }], unprocessedKeys: [] } },
			{
				ok: {
					count: 2,
					items: [
						{ sortKey: "a", data: "A" },
						{ sortKey: "b", kind: "json", data: { n: 1 } },
					],
				},
			},
			{ ok: { deleted: true, item: { hashKey: "h", sortKey: "a", data: "A" } } },
			{ ok: {} },
		]);
		for (const result of results) {
			expect("ok" in result && result.ok !== null && typeof result.ok === "object" && "meta" in result.ok).toBe(false);
		}
	});

	it("applies none of its writes when the handler throws", async () => {
		const target = makeStub({ ns: NS });
		await expect(script(target, ["h"], [put("h", "a", "A"), put("h", "b", "B")], { throwAfter: "boom" })).rejects.toThrow(
			fokosErrorWith("custom_operation_failed", { operation: "script", message: "boom" }),
		);
		expect(await dataOf(target, "h", "a")).toBeUndefined();
		expect(await dataOf(target, "h", "b")).toBeUndefined();
	});

	it("goes on after a failed condition and a lock refusal, and commits its other writes", async () => {
		const target = makeStub({ ns: NS });
		await target.rpc.txPrepare(target.ctx, {
			transactionId: crypto.randomUUID().replaceAll("-", ""),
			coordinator: testCoordinatorRef(),
			transactionTimestamp: Date.now(),
			items: [{ opIndex: 0, hashKey: kb("h"), sortKey: kb("locked"), operation: "put", data: "held", kind: "text" }],
		});
		const { results } = await script(
			target,
			["h"],
			[
				{ ...put("h", "locked", "mine"), catch: true },
				{ ...put("h", "cond", "mine", { condition: { op: "exists", args: [{ ref: "hashKey" }] } }), catch: true },
				put("h", "ok", "mine"),
			],
		);
		expect(results).toMatchObject([
			{ error: { code: "item_locked_by_transaction" } },
			{ error: { code: "condition_failed" } },
			{ ok: { version: 1 } },
		]);
		expect(await dataOf(target, "h", "ok")).toBe("mine");
		expect(await dataOf(target, "h", "cond")).toBeUndefined();
	});

	it("rolls back only the item of a write statement that throws, and the handler goes on", async () => {
		const target = makeStub({ ns: NS });
		// The store measures the stored row in the write statement, and refuses a row above the item limit.
		// The first put of a new partition also reserves the first block of item ids in that statement's
		// savepoint, so the rollback must give the block back.
		const big = { ...put("h", "big", new Uint8Array(MAX_ITEM_BYTES)), catch: true };
		const { results } = await script(target, ["h"], [big, put("h", "a", "A"), big, put("h", "b", "B")]);
		expect(results).toMatchObject([
			{ error: { code: "item_too_large" } },
			{ ok: { version: 1 } },
			{ error: { code: "item_too_large" } },
			{ ok: { version: 1 } },
		]);
		expect(await dataOf(target, "h", "a")).toBe("A");
		expect(await dataOf(target, "h", "b")).toBe("B");
		expect(await dataOf(target, "h", "big")).toBeUndefined();
		// The item ids stay unique after the rollbacks: new items of later calls get their own rows.
		await script(target, ["h"], [put("h", "c", "C"), put("h", "d", "D")]);
		for (const [sk, data] of [
			["a", "A"],
			["b", "B"],
			["c", "C"],
			["d", "D"],
		]) {
			expect(await dataOf(target, "h", sk)).toBe(data);
		}
	});

	it("keeps the classification of an error of the local API that the handler lets go", async () => {
		const target = makeStub({ ns: NS });
		// The handler code throws an error of its own: a caller error of the operation.
		await expect(script(target, ["h"], [], { throwAfter: "mine" })).rejects.toThrow(fokosErrorWith("custom_operation_failed"));
		// The local API throws a TypeError for options that are not an object. It is not an error that the
		// handler code made, so it does not become custom_operation_failed.
		const err = await script(target, ["h"], [{ op: "getItem", args: null }]).then(
			() => undefined,
			(e: unknown) => e as { code?: string },
		);
		expect(err?.code).toBeDefined();
		expect(err?.code).not.toBe("custom_operation_failed");
	});

	it("applies nothing when the handler returns a thenable", async () => {
		const target = makeStub({ ns: NS });
		await expect(custom(target, "asyncPut", ["h"], { hashKey: "h", data: "A" })).rejects.toThrow(
			fokosErrorWith("sharding_local_must_be_sync", { operation: "asyncPut" }),
		);
		expect(await dataOf(target, "h")).toBeUndefined();
	});

	it("refuses a write of a read-only operation", async () => {
		const target = makeStub({ ns: NS });
		await expect(script(target, ["h"], [put("h", "a", "A")], {}, "readScript")).rejects.toThrow(
			fokosErrorWith("custom_operation_read_only", { operation: "readScript" }),
		);
		expect(await dataOf(target, "h", "a")).toBeUndefined();
		await expect(script(target, ["h"], [update("h", "a", setN(1))], {}, "readScript")).rejects.toThrow(
			fokosErrorWith("custom_operation_read_only", { operation: "readScript" }),
		);
		expect(await dataOf(target, "h", "a")).toBeUndefined();
	});

	it("updates items, and goes on after a failed condition and an update that does not apply", async () => {
		const target = makeStub({ ns: NS });
		const inc = [{ action: "set", target: N, value: { fn: "+", args: [N, { val: 1 }] } }];
		const { results } = await script(
			target,
			["h"],
			[
				update("h", "a", setN(1)),
				update("h", "a", inc, { returnValues: "all_new" }),
				{ ...update("h", "a", inc, { condition: { op: "eq", args: [{ ref: "version" }, { val: 9 }] } }), catch: true },
				// The text item has no JSON document, so the probe refuses the update.
				put("h", "t", "text"),
				{ ...update("h", "t", setN(1)), catch: true },
				update("h", "a", inc, { returnValues: "all_old" }),
			],
		);
		expect(results).toEqual([
			{ ok: { version: 1 } },
			{ ok: { item: { hashKey: "h", sortKey: "a", kind: "json", data: { n: 2 }, version: 2 }, version: 2 } },
			{ error: expect.objectContaining({ code: "condition_failed" }) },
			{ ok: { version: 1 } },
			{ error: expect.objectContaining({ code: "update_not_applicable" }) },
			{ ok: { item: { hashKey: "h", sortKey: "a", kind: "json", data: { n: 2 }, version: 2 }, version: 3 } },
		]);
		expect(await dataOf(target, "h", "a")).toBe(JSON.stringify({ n: 3 }));
		expect(await dataOf(target, "h", "t")).toBe("text");
	});

	it("answers custom_operation_unknown for a name that the class does not have", async () => {
		await expect(custom(makeStub({ ns: NS }), "nope", ["h"], null)).rejects.toThrow(
			fokosErrorWith("custom_operation_unknown", { operation: "nope" }),
		);
		// The base class has no custom operation.
		await expect(custom(makeStub(), "script", ["h"], { steps: [] })).rejects.toThrow(
			fokosErrorWith("custom_operation_unknown", { operation: "script" }),
		);
	});

	it("refuses a put on an over-size partition and applies a delete", async () => {
		const filled = makeStub({ ns: NS });
		await script(filled, ["h"], [put("h", "keep", "x".repeat(64 * 1024)), put("h", "gone", "v")]);
		const size = await runInDurableObject(
			filled.stub,
			(_instance: FokosDBPartitionDO, state: DurableObjectState) => state.storage.sql.databaseSize,
		);
		// A policy change needs a higher version, or the partition keeps its stored policy.
		const ctx: FokosDBRouteContext = {
			...filled.ctx,
			policyVersion: filled.ctx.policyVersion + 1,
			policy: { ...filled.ctx.policy, hashSplitConditions: { ...filled.ctx.policy.hashSplitConditions, maxSizeMb: size / 1.3 / MB } },
		};
		const low = { ctx, rpc: filled.rpc };
		const { results } = await script(
			low,
			["h"],
			[
				{ ...put("h", "new", "v"), catch: true },
				{ ...update("h", "updated", setN(1)), catch: true },
				{ op: "deleteItem", args: { hashKey: "h", sortKey: "gone" } },
			],
		);
		expect(results).toMatchObject([
			{ error: { code: "partition_over_size" } },
			{ error: { code: "partition_over_size" } },
			{ ok: { deleted: true } },
		]);
		expect(await dataOf(low, "h", "new")).toBeUndefined();
		expect(await dataOf(low, "h", "updated")).toBeUndefined();
		expect(await dataOf(low, "h", "gone")).toBeUndefined();
	});
});

describe("the declarations of the custom operations", () => {
	it("refuses a declaration that is not valid with sharding_operation_invalid", () => {
		const handle = () => null;
		for (const decls of [
			null,
			[],
			{ "": { readOnly: true, handle } },
			{ op: null },
			{ op: { handle } },
			{ op: { readOnly: "yes", handle } },
			{ op: { readOnly: true } },
			{ op: { readOnly: true, handle, footprint: () => [] } },
		]) {
			expect(() => checkCustomOperations(decls), JSON.stringify(decls)).toThrow(fokosErrorWith("sharding_operation_invalid"));
		}
		expect([...checkCustomOperations({ op: { readOnly: false, handle } }).keys()]).toEqual(["op"]);
	});
});

describe("custom operations after a repartition", () => {
	it("serves only the slice of a range partition, and a query clipped with ownedSortKeyEnd", async () => {
		const { root, sks } = await makeSplitRangeRoot(2, { ns: NS });
		const [first] = await root.children();
		const end = rangeOf(first.ctx).endBoundary;
		expect(end, "the first range child ends at a boundary").not.toBeNull();
		const boundary = KeyCodec.decode(end!) as string;
		const owned = sks.filter((sk) => sk < boundary);
		expect(owned.length).toBeGreaterThan(0);

		const { results } = await script(
			first,
			["alice", owned[0]],
			[
				{ op: "owns", args: { hashKey: "alice", sortKey: owned[0] } },
				{ op: "owns", args: { hashKey: "alice", sortKey: boundary } },
				{ op: "owns", args: { hashKey: "bob" } },
				{ op: "ownedSortKeyEnd", args: { hashKey: "alice", sortKey: owned[0] } },
				{ op: "getItem", args: { hashKey: "alice", sortKey: boundary }, catch: true },
				{ op: "queryItems", args: { queries: [{ hashKey: "alice" }], select: "count" }, catch: true },
				{ op: "queryItems", args: { queries: [{ hashKey: "alice", sortKeyCondition: { op: "lt", value: boundary } }], select: "count" } },
				{
					op: "queryItems",
					args: {
						queries: [{ hashKey: "alice", sortKeyCondition: { op: "lt", value: boundary }, exclusiveStartKey: { sortKey: owned[0] } }],
						select: "count",
					},
				},
			],
		);
		expect(results).toMatchObject([
			{ ok: true },
			{ ok: false },
			{ ok: false },
			{ ok: { sortKey: boundary } },
			{ error: { code: "custom_operation_key_not_owned" } },
			{ error: { code: "custom_operation_key_not_owned" } },
			{ ok: { count: owned.length } },
			{ ok: { count: owned.length - 1 } },
		]);
	});

	it("sends the route key of a promoted hash key to its range tree, and the hash partition does not serve that key", async () => {
		const { root, hashPartition } = await makeRangeRoot(2, { ns: NS });
		await script(hashPartition, ["alice", "s1"], [put("alice", "s1", "A")]);
		expect(await dataOf(root, "alice", "s1")).toBe("A");

		const { results } = await script(
			hashPartition,
			["bob"],
			[
				{ op: "owns", args: { hashKey: "bob" } },
				{ op: "owns", args: { hashKey: "alice", sortKey: "s1" } },
				{ op: "ownedSortKeyEnd", args: { hashKey: "bob", sortKey: "a" } },
				{ op: "getItem", args: { hashKey: "alice", sortKey: "s1" }, catch: true },
			],
		);
		expect(results).toMatchObject([{ ok: true }, { ok: false }, { ok: null }, { error: { code: "custom_operation_key_not_owned" } }]);
	});

	it("reads a read-only operation from the source during an import, and refuses a write operation", async () => {
		const partition = makePartition({ ns: CONTROLLED_NS, hashSplitN: 2 });
		const names = Array.from({ length: 16 }, (_, i) => `user-${i}`);
		for (const name of names) {
			await script(partition, [name], [put(name, "s", name)]);
		}
		await withMigrationHeld(partition, async (waitForAllChildRequests) => {
			await partition.requestSplit();
			await partition.awaitSplitStarted();
			await waitForAllChildRequests();

			const child = await partition.childOwning(names[0]);
			const children = await Promise.all(names.map(async (name) => (await partition.childOwning(name)).doName));
			const other = names[children.findIndex((doName) => doName !== child.doName)];
			expect(other, "a key of the other child").toBeDefined();

			const { results } = await script(
				child,
				[names[0]],
				[
					{ op: "getItem", args: { hashKey: names[0], sortKey: "s" } },
					{ op: "owns", args: { hashKey: other } },
					{ op: "getItem", args: { hashKey: other, sortKey: "s" }, catch: true },
				],
				{},
				"readScript",
			);
			expect(results).toMatchObject([
				{ ok: { item: { data: names[0] } } },
				{ ok: false },
				{ error: { code: "custom_operation_key_not_owned" } },
			]);
			await expect(script(child, [names[0]], [put(names[0], "s", "new")])).rejects.toThrow(fokosErrorWith("partition_migrating"));
		});
		const owner = await partition.leafOwning(names[0]);
		expect(await dataOf(owner as TestPartition, names[0], "s")).toBe(names[0]);
	});

	it("the client sends a write operation again after partition_migrating, until the import completes", async () => {
		const db = new FokosDB<TestCustomOps>({
			table: { name: `ops.${crypto.randomUUID()}`, rootTreesN: 1, hashSplitN: 2 },
			namespaces: testNamespaces("CONTROLLED_PARTITION_DO"),
		});
		const { pCtx, stub } = owningPartition(db, { hashKey: "any", sortKey: "sk" });
		const root = TestPartition.at(pCtx, stub);
		await db.callPartition({ operation: "increment", hashKey: "user#1", request: { by: 1 } });
		let call: Promise<unknown> | undefined;
		await withMigrationHeld(root, async (waitForAllChildRequests) => {
			await root.requestSplit();
			await root.awaitSplitStarted();
			await waitForAllChildRequests();
			const child = await root.childOwning("user#1");
			// The child imports, so it refuses a write operation before its handler runs.
			await expect(
				child.rpc.apiCustom(child.ctx, {
					name: "increment",
					route: { kind: "key", hashKey: KeyCodec.encode("user#1"), sortKey: KeyCodec.encodeOptional(undefined) },
					req: { by: 1 },
				}),
			).rejects.toThrow(fokosErrorWith("partition_migrating"));
			call = db.callPartition({ operation: "increment", hashKey: "user#1", request: { by: 1 } });
			call.catch(() => {});
		});
		await expect(call).resolves.toMatchObject({ value: { value: 2 } });
	});
});
