import { runInDurableObject } from "cloudflare:test";
import { describe, expect, it } from "vitest";
import type { FokosDBPartitionDO } from "../../src/server/do-partition.js";
import { KeyCodec } from "../../src/sharding/key-codec.js";
import { testCoordinatorRef, testPartitionStub } from "../stub-helpers.js";
import { inspect, inspectAll, selfCheckViolations } from "../inspect.js";
import { fokosErrorWith } from "../errors-matchers.js";
import { kb, makeStub, withOpIndex } from "./helpers.js";
import { makeRangeRoot } from "./partition-harness.js";

const hex = (bytes: Uint8Array) => bytes.toHex();

describe("FokosDBPartitionDO — fokosInspect", () => {
	it("answers on a partition with no identity, and does not create one", async () => {
		const stub = testPartitionStub(`inspect-cold.${crypto.randomUUID()}`);
		const res = await inspect(stub, { what: ["items", "locks", "repartition", "jobs", "selfCheck"], hashKey: kb("k") });
		expect(res).toMatchObject({
			items: [],
			locks: [],
			repartition: { initialized: false, ref: null },
			jobs: { alarmAt: null },
			selfCheck: { violations: [] },
		});
		expect(res.cursor).toBeUndefined();
		expect((await inspect(stub, { what: ["repartition"] })).repartition?.initialized).toBe(false);
	});

	it("lists the committed items with their versions, kinds and TTLs, and filters by hash key", async () => {
		const { ctx, stub, rpc } = makeStub();
		await rpc.apiPutItem(ctx, { hashKey: kb("a"), sortKey: kb("1"), data: "text", kind: "text" });
		await rpc.apiPutItem(ctx, { hashKey: kb("a"), sortKey: kb("1"), data: "text-2", kind: "text" });
		await rpc.apiPutItem(ctx, { hashKey: kb("a"), sortKey: kb("2"), data: '{"x": 1}', kind: "json", ttlAt: 4_000_000_000 });
		await rpc.apiPutItem(ctx, { hashKey: kb("b"), sortKey: kb("1"), data: new Uint8Array([1, 2, 3]), kind: "bytes" });

		const items = await inspectAll(stub, "items");
		const byKey = new Map(items.map((item) => [`${String(KeyCodec.decode(item.hashKey))}/${String(KeyCodec.decode(item.sortKey))}`, item]));
		expect(byKey.size).toBe(3);
		expect(byKey.get("a/1")).toMatchObject({ kind: "text", data: "text-2" });
		expect(byKey.get("a/1")!.expiresAt).toBeUndefined();
		expect(byKey.get("a/2")).toMatchObject({ kind: "json", data: '{"x":1}', expiresAt: 4_000_000_000 });
		expect(byKey.get("b/1")).toMatchObject({ kind: "bytes", data: new Uint8Array([1, 2, 3]) });
		// The second put of a/1 gives it a higher version.
		const fetched = await rpc.apiGetItem(ctx, { hashKey: kb("a"), sortKey: kb("1") });
		expect(byKey.get("a/1")!.version).toBe((fetched as { item: { version: number } }).item.version);

		const onlyA = await inspectAll(stub, "items", { hashKey: kb("a") });
		expect(onlyA.map((item) => KeyCodec.decode(item.sortKey))).toEqual(["1", "2"]);
	});

	it("pages the items with a cursor, with no item twice and none left out", async () => {
		const { ctx, stub, rpc } = makeStub();
		const written = new Set<string>();
		for (let i = 0; i < 7; i++) {
			await rpc.apiPutItem(ctx, { hashKey: kb(`h${i % 3}`), sortKey: kb(`s${i}`), data: `v${i}`, kind: "text" });
			written.add(`h${i % 3}/s${i}`);
		}
		const first = await inspect(stub, { what: ["items"], limit: 3 });
		expect(first.items).toHaveLength(3);
		expect(first.cursor).toBeDefined();

		const paged = await inspectAll(stub, "items", { limit: 2 });
		const seen = paged.map((item) => `${String(KeyCodec.decode(item.hashKey))}/${String(KeyCodec.decode(item.sortKey))}`);
		expect(seen).toHaveLength(7);
		expect(new Set(seen)).toEqual(written);
		// The pages follow the storage order, the same order as one page with no limit.
		const whole = await inspect(stub, { what: ["items"], limit: 1_000 });
		expect(paged.map((item) => hex(item.hashKey) + hex(item.sortKey))).toEqual(
			whole.items!.map((item) => hex(item.hashKey) + hex(item.sortKey)),
		);
	});

	it("continues only the lists that are not done", async () => {
		const { ctx, stub, rpc } = makeStub();
		for (let i = 0; i < 3; i++) {
			await rpc.apiPutItem(ctx, { hashKey: kb(`h${i}`), sortKey: kb("s"), data: "v", kind: "text" });
		}
		// No lock exists, so the locks list is done after the first page, and the next page gives it empty.
		const first = await inspect(stub, { what: ["items", "locks"], limit: 2 });
		expect(first.items).toHaveLength(2);
		expect(first.locks).toEqual([]);
		const second = await inspect(stub, { what: ["items", "locks"], limit: 2, cursor: first.cursor });
		expect(second.items).toHaveLength(1);
		expect(second.locks).toEqual([]);
		expect(second.cursor).toBeUndefined();
	});

	it("lists the locks of a prepared transaction with its coordinator, and none after the cancel", async () => {
		const { ctx, stub, rpc } = makeStub();
		const transactionId = crypto.randomUUID();
		const coordinator = testCoordinatorRef("inspect-token");
		const items = withOpIndex([
			{ hashKey: kb("x"), sortKey: kb("1"), operation: "put", data: "v", kind: "text" },
			{ hashKey: kb("y"), sortKey: kb("1"), operation: "delete" },
		]);
		expect(await rpc.txPrepare(ctx, { transactionId, transactionTimestamp: Date.now(), coordinator, items })).toMatchObject({
			outcome: "accepted",
		});

		const locks = await inspectAll(stub, "locks");
		expect(locks).toHaveLength(2);
		for (const lock of locks) {
			expect(lock).toMatchObject({
				transactionId,
				transaction: { coordinator: coordinator.doName, idempotencyToken: "inspect-token", guardedAt: null },
			});
		}
		expect(locks.map((lock) => `${String(KeyCodec.decode(lock.hashKey))}:${lock.operation}`).sort()).toEqual(["x:put", "y:delete"]);
		expect(await inspectAll(stub, "locks", { hashKey: kb("y") })).toHaveLength(1);
		expect(await inspectAll(stub, "locks", { transactionId: "another" })).toEqual([]);
		expect(await inspectAll(stub, "locks", { transactionId, limit: 1 })).toHaveLength(2);
		// The lock is not a committed item.
		expect(await inspectAll(stub, "items")).toEqual([]);
		expect(await selfCheckViolations(stub)).toEqual([]);

		// The prepare scheduled the stale-transaction job, and the alarm is armed for it.
		const { jobs } = await inspect(stub, { what: ["jobs"] });
		const stale = jobs!.entries.find((job) => job.name === "stale_tx_recovery");
		expect(stale).toMatchObject({ canRun: true, failed: false });
		expect(jobs!.alarmAt).not.toBeNull();
		expect(jobs!.alarmAt!).toBeLessThanOrEqual(stale!.dueAt!);

		await rpc.txCancel(ctx, { transactionId, items: items.map(({ hashKey, sortKey }) => ({ hashKey, sortKey })) });
		expect(await inspectAll(stub, "locks")).toEqual([]);
		expect(await selfCheckViolations(stub)).toEqual([]);
	});

	it("reports the identity of the partition in the repartition section", async () => {
		const { ctx, stub, rpc } = makeStub();
		await rpc.apiPutItem(ctx, { hashKey: kb("k"), sortKey: kb("s"), data: "v", kind: "text" });
		const { repartition } = await inspect(stub, { what: ["repartition"] });
		expect(repartition).toMatchObject({ initialized: true, destroying: false, role: "owner", importState: null, split: [] });
		expect(repartition!.ref?.doName).toBe(ctx.doName);
	});

	describe("selfCheck", () => {
		/** Puts enough items under one hash key that a hash leaf keeps a bucket for its routingHash. */
		async function partitionWithBucket() {
			const partition = makeStub();
			for (let i = 0; i < 20; i++) {
				await partition.rpc.apiPutItem(partition.ctx, { hashKey: kb("big"), sortKey: kb(`s${i}`), data: `v${i}`, kind: "text" });
			}
			const buckets = await runInDurableObject(
				partition.stub,
				(_instance: FokosDBPartitionDO, state: DurableObjectState) =>
					state.storage.sql.exec<{ n: number }>(`SELECT COUNT(*) AS n FROM item_stats`).one().n,
			);
			expect(buckets).toBeGreaterThan(0);
			return partition;
		}

		it("finds no violation after writes and deletes", async () => {
			const { ctx, stub, rpc } = await partitionWithBucket();
			for (let i = 0; i < 10; i++) {
				await rpc.apiDeleteItem(ctx, { hashKey: kb("big"), sortKey: kb(`s${i}`) });
			}
			expect(await selfCheckViolations(stub)).toEqual([]);
		});

		it("finds a bucket whose facts disagree with its items", async () => {
			const { stub } = await partitionWithBucket();
			await runInDurableObject(stub, (_instance: FokosDBPartitionDO, state: DurableObjectState) => {
				state.storage.sql.exec(`UPDATE item_stats SET item_count = item_count + 1`);
			});
			const violations = await selfCheckViolations(stub);
			expect(violations).toHaveLength(1);
			expect(violations[0]).toMatch(/item_stats: .* disagree with the items/);
		});

		it("finds a routingHash with items and no bucket on a range leaf", async () => {
			const { root } = await makeRangeRoot(4);
			for (let i = 0; i < 3; i++) {
				await root.put({ hashKey: kb("alice"), sortKey: kb(`s${i}`), data: `v${i}`, kind: "text" });
			}
			expect(await selfCheckViolations(root.stub)).toEqual([]);
			await runInDurableObject(root.stub, (_instance: FokosDBPartitionDO, state: DurableObjectState) => {
				state.storage.sql.exec(`DELETE FROM item_stats`);
			});
			const violations = await selfCheckViolations(root.stub);
			expect(violations).toHaveLength(1);
			expect(violations[0]).toMatch(/item_stats: routingHash [0-9a-f]+ has items and no bucket on a range leaf/);
		});

		it("finds a lock with no transaction row, and a transaction row with no lock", async () => {
			const { ctx, stub, rpc } = makeStub();
			const transactionId = crypto.randomUUID();
			const items = withOpIndex([{ hashKey: kb("x"), sortKey: kb("1"), operation: "put", data: "v", kind: "text" }]);
			await rpc.txPrepare(ctx, { transactionId, transactionTimestamp: Date.now(), coordinator: testCoordinatorRef(), items });
			await runInDurableObject(stub, (_instance: FokosDBPartitionDO, state: DurableObjectState) => {
				state.storage.sql.exec(`DELETE FROM pending_tx_info`);
				state.storage.sql.exec(
					`INSERT INTO pending_tx_info (transaction_id, transaction_ts, created_at, coordinator_json, next_recovery_at) VALUES ('orphan', 1, 1, '{}', 1)`,
				);
			});
			const violations = await selfCheckViolations(stub);
			expect(violations).toEqual([
				`pending_transactions: the locks of transaction ${transactionId} have no pending_tx_info row`,
				"pending_tx_info: transaction orphan has no lock row",
			]);
			// The lock is still listed, with no transaction facts.
			expect(await inspectAll(stub, "locks")).toMatchObject([{ transactionId, transaction: null }]);
		});
	});

	describe("refuses a request that is not valid", () => {
		it.each([
			["no section", { what: [] }],
			["a section of the coordinator", { what: ["transactions"] }],
			["a limit of 0", { what: ["items"], limit: 0 }],
			["a limit above the maximum", { what: ["items"], limit: 1_001 }],
			["a cursor that is not a cursor", { what: ["items"], cursor: "nope" }],
			["a locks cursor without the lock fields", { what: ["locks"], cursor: JSON.stringify({ v: 1, locks: { rh: "00".repeat(8) } }) }],
		] as const)("%s", async (_name, req) => {
			// An item gives the partition its identity, so each list reads its cursor.
			const { ctx, stub, rpc } = makeStub();
			await rpc.apiPutItem(ctx, { hashKey: kb("k"), sortKey: kb("s"), data: "v", kind: "text" });
			await expect(inspect(stub, req as never)).rejects.toThrow(fokosErrorWith("inspect_request_invalid"));
		});
	});
});
