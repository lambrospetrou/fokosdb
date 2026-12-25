import { runInDurableObject } from "cloudflare:test";
import { beforeAll, describe, expect, it, vi } from "vitest";
import type { ConditionExpression } from "../../src/protocol/fokosdb/expressions.js";
import type { DeleteItemsByQueryRpcRequest, ScanCursor } from "../../src/protocol/fokosdb/items.js";
import type { KeyBytes } from "../../src/protocol/sharding/keys.js";
import type { FokosDBRouteContext } from "../../src/protocol/fokosdb/policy.js";
import type { FokosDBPartitionDO } from "../../src/server/do-partition.js";
import { KeyCodec } from "../../src/sharding/key-codec.js";
import { conditionTree } from "../../src/shared/expression/test-fixtures.js";
import { PartitionStore } from "../../src/shared/partition/partition-store.js";
import { MAX_EVALUATED_BYTES_PER_PAGE, MAX_EVALUATED_ITEMS_PER_PAGE } from "../../src/shared/query/page-budget.js";
import { txOrderTimestampNow } from "../../src/shared/transaction-limits.js";
import { fokosErrorWith } from "../errors-matchers.js";
import { inspectAll, selfCheckViolations } from "../inspect.js";
import { partitionRoutingHashOf } from "../routing-hash.js";
import { insertLock, kb, makeStub } from "./helpers.js";
import { CONTROLLED_NS, makePartition, makeRangeRoot, rangeOf, withMigrationHeld, type TestPartition } from "./partition-harness.js";

type Stub = DurableObjectStub<FokosDBPartitionDO>;

/** One request with every limit wide open. A test overrides the fields that it exercises. */
const request = (overrides: Partial<DeleteItemsByQueryRpcRequest> = {}): DeleteItemsByQueryRpcRequest => ({
	hashKey: kb("alice"),
	interval: {},
	direction: "asc",
	remainingEvaluatedItems: MAX_EVALUATED_ITEMS_PER_PAGE,
	remainingEvaluatedBytes: MAX_EVALUATED_BYTES_PER_PAGE,
	remainingPartitionVisits: 100,
	cursor: null,
	filter: null,
	...overrides,
});

const sk = (i: number) => String(i).padStart(5, "0");
const sks = (from: number, to: number) => Array.from({ length: to - from }, (_, i) => sk(from + i));
const dataIs = (value: string): ConditionExpression => conditionTree({ op: "eq", args: [{ ref: "data" }, { val: value }] });
const at = (cursor: ScanCursor | null) => cursor && { sk: KeyCodec.decode(cursor.sk), inclusive: cursor.inclusive ?? false };
const LOCKED = fokosErrorWith("item_locked_by_transaction", {});

/** Writes `count` items straight into the storage. An item of an odd number has the data "odd". */
async function seed(stub: Stub, hashKey: KeyBytes, count: number): Promise<void> {
	await runInDurableObject(stub, (_instance: FokosDBPartitionDO, state: DurableObjectState) => {
		const store = new PartitionStore(state.storage);
		const routingHash = partitionRoutingHashOf(state)(hashKey);
		store.transactionSync(() => {
			for (let i = 0; i < count; i++) {
				const data = i % 2 === 0 ? "even" : "odd";
				store.upsertItem({ routingHash, hk: hashKey, sk: kb(sk(i)), data, kind: "text", ttlAt: null, txOrderTs: 0 });
			}
		});
	});
}

/** The sort keys that the storage of the partition holds, in key order. */
async function storedSortKeys(stub: Stub, hashKey: KeyBytes): Promise<Array<string | Uint8Array | undefined>> {
	return (await inspectAll(stub, "items", { hashKey })).map((item) => KeyCodec.decode(item.sortKey));
}

const lock = async (stub: Stub, hashKey: string, sortKey: string, transactionId = "tx") =>
	await runInDurableObject(stub, (_instance: FokosDBPartitionDO, state: DurableObjectState) => {
		insertLock(state, transactionId, { hashKey, sortKey, createdAt: Date.now() });
	});

describe("apiDeleteItemsByQuery on one partition", () => {
	// Each test uses a hash key of its own, so the partition is built once.
	let leaf: ReturnType<typeof makeStub>;
	beforeAll(() => {
		leaf = makeStub();
	});

	for (const direction of ["asc", "desc"] as const) {
		it(`deletes the matched items of the interval only (${direction})`, async () => {
			const { ctx, stub, rpc } = leaf;
			const hashKey = kb(`interval-${direction}`);
			const otherKey = kb(`interval-${direction}-other`);
			await seed(stub, hashKey, 20);
			await seed(stub, otherKey, 3);

			const interval = { lower: { value: kb(sk(4)), inclusive: false }, upper: { value: kb(sk(11)), inclusive: true } };
			const res = await rpc.apiDeleteItemsByQuery(ctx, request({ hashKey, direction, interval, filter: dataIs("odd") }));

			expect(res).toMatchObject({ deletedCount: 4, scannedCount: 7, nextCursor: null });
			expect(await storedSortKeys(stub, hashKey)).toEqual(sks(0, 20).filter((key) => ![5, 7, 9, 11].map(sk).includes(key)));
			expect(await storedSortKeys(stub, otherKey)).toHaveLength(3);
		});

		it(`stops at the limit of candidates, and the cursor continues at the next candidate (${direction})`, async () => {
			const { ctx, stub, rpc } = leaf;
			const hashKey = kb(`limit-${direction}`);
			await seed(stub, hashKey, 10);
			const page = { hashKey, direction, remainingEvaluatedItems: 4, filter: dataIs("odd") };
			const order = direction === "asc" ? sks(0, 10) : sks(0, 10).reverse();

			const first = await rpc.apiDeleteItemsByQuery(ctx, request(page));
			expect(first).toMatchObject({ deletedCount: 2, scannedCount: 4 });
			expect(at(first.nextCursor)).toEqual({ sk: order[4], inclusive: true });
			const second = await rpc.apiDeleteItemsByQuery(ctx, request({ ...page, cursor: first.nextCursor }));
			expect(second).toMatchObject({ deletedCount: 2, scannedCount: 4 });
			expect(at(second.nextCursor)).toEqual({ sk: order[8], inclusive: true });
			const last = await rpc.apiDeleteItemsByQuery(ctx, request({ ...page, cursor: second.nextCursor }));
			expect(last).toMatchObject({ deletedCount: 1, scannedCount: 2, nextCursor: null });
			expect(await storedSortKeys(stub, hashKey)).toEqual(sks(0, 10).filter((_, i) => i % 2 === 0));
		});
	}

	it("gives no cursor when the limit of candidates ends on the last item", async () => {
		const { ctx, stub, rpc } = leaf;
		const hashKey = kb("limit-last");
		await seed(stub, hashKey, 5);
		const res = await rpc.apiDeleteItemsByQuery(ctx, request({ hashKey, remainingEvaluatedItems: 5 }));
		expect(res).toMatchObject({ deletedCount: 5, scannedCount: 5, nextCursor: null });
	});

	it("stops at the limit of evaluated bytes", async () => {
		const { ctx, stub, rpc } = leaf;
		const hashKey = kb("bytes");
		await seed(stub, hashKey, 6);
		const itemBytes = await runInDurableObject(stub, (_instance: FokosDBPartitionDO, state: DurableObjectState) =>
			state.storage.sql
				.exec<{ b: number }>(`SELECT item_bytes AS b FROM items WHERE hk = ? ORDER BY sk`, hashKey)
				.toArray()
				.map((row) => row.b),
		);
		const firstThree = itemBytes[0] + itemBytes[1] + itemBytes[2];
		const res = await rpc.apiDeleteItemsByQuery(ctx, request({ hashKey, remainingEvaluatedBytes: firstThree + 1 }));
		expect(res).toMatchObject({ deletedCount: 3, scannedCount: 3, evaluatedBytes: firstThree });
		expect(at(res.nextCursor)).toEqual({ sk: sk(3), inclusive: true });
		expect(await storedSortKeys(stub, hashKey)).toEqual(sks(3, 6));
	});

	it("deletes an item with no sort key", async () => {
		const { ctx, rpc, stub } = leaf;
		const hashKey = kb("no-sort-key");
		await rpc.apiPutItem(ctx, { hashKey, sortKey: kb(), data: "d", kind: "text" });
		await seed(stub, hashKey, 1);
		for (const direction of ["asc", "desc"] as const) {
			const res = await rpc.apiDeleteItemsByQuery(ctx, request({ hashKey, direction, filter: dataIs("none") }));
			expect(res).toMatchObject({ deletedCount: 0, scannedCount: 2 });
		}
		expect(await rpc.apiDeleteItemsByQuery(ctx, request({ hashKey }))).toMatchObject({ deletedCount: 2, nextCursor: null });
		expect(await rpc.apiGetItem(ctx, { hashKey, sortKey: kb() })).toMatchObject({ found: false });
	});

	it("answers zero for a hash key with no items", async () => {
		const { ctx, rpc } = leaf;
		const res = await rpc.apiDeleteItemsByQuery(ctx, request({ hashKey: kb("absent") }));
		expect(res).toMatchObject({ deletedCount: 0, scannedCount: 0, evaluatedBytes: 0, nextCursor: null });
		expect(res.meta.partitions).toHaveLength(1);
	});

	it("raises the deletion metadata as deleteItem does, and a new item starts above the deleted revisions", async () => {
		const { ctx, stub, rpc } = makeStub();
		const hashKey = kb("alice");
		for (let v = 1; v <= 3; v++) {
			await rpc.apiPutItem(ctx, { hashKey, sortKey: kb("a"), data: `v${v}`, kind: "text", ttlAt: 4_000_000_000 });
		}
		await rpc.apiPutItem(ctx, { hashKey, sortKey: kb("b"), data: "v1", kind: "text" });
		await rpc.apiPutItem(ctx, { hashKey: kb("bob"), sortKey: kb("b"), data: "v1", kind: "text" });
		// The read stamp of one item is in the future, as a transaction with a higher timestamp leaves it.
		const readTs = txOrderTimestampNow(Date.now() + 60_000);
		const metadata = async () =>
			await runInDurableObject(stub, (_instance: FokosDBPartitionDO, state: DurableObjectState) => {
				return new PartitionStore(state.storage).getDeletionMetadata();
			});
		const before = txOrderTimestampNow(Date.now());

		// The far ttlAt of "a" does not raise the timestamp of its delete.
		await rpc.apiDeleteItemsByQuery(ctx, request({ hashKey, interval: { upper: { value: kb("a"), inclusive: true } } }));
		const afterA = await metadata();
		expect(afterA).toMatchObject({ maxDeletedV: 4 });
		expect(afterA.maxDeleteTxOrderTs).toBeGreaterThanOrEqual(before);
		expect(afterA.maxDeleteTxOrderTs).toBeLessThanOrEqual(txOrderTimestampNow(Date.now()));

		await runInDurableObject(stub, (_instance: FokosDBPartitionDO, state: DurableObjectState) => {
			new PartitionStore(state.storage).bumpItemReadTs(partitionRoutingHashOf(state)(hashKey), hashKey, kb("b"), readTs);
		});
		await rpc.apiDeleteItemsByQuery(ctx, request({ hashKey }));
		expect(await metadata()).toEqual({ maxDeletedV: 4, maxDeleteTxOrderTs: readTs });

		expect(await selfCheckViolations(stub)).toEqual([]);
		expect(await rpc.apiPutItem(ctx, { hashKey, sortKey: kb("a"), data: "new", kind: "text" })).toMatchObject({ version: 5 });
	});

	it("is accepted on a partition above its size cap, which refuses a put", async () => {
		const { ctx, stub, rpc } = makeStub();
		const hashKey = kb("alice");
		await seed(stub, hashKey, 10);
		const small: FokosDBRouteContext = {
			...ctx,
			policyVersion: ctx.policyVersion + 1,
			policy: { ...ctx.policy, hashSplitConditions: { ...ctx.policy.hashSplitConditions, maxSizeMb: 0.01 } },
		};
		await expect(rpc.apiPutItem(small, { hashKey, sortKey: kb("new"), data: "d", kind: "text" })).rejects.toThrow(
			fokosErrorWith("partition_over_size", {}),
		);
		expect(await rpc.apiDeleteItemsByQuery(small, request({ hashKey }))).toMatchObject({ deletedCount: 10 });
	});

	it("records a tombstone for each exported item, and removes the row of an item that was never exported", async () => {
		const { ctx, stub, rpc } = makeStub({ captureChanges: true });
		const hashKey = kb("alice");
		for (const key of ["exported", "local"]) {
			await rpc.apiPutItem(ctx, { hashKey, sortKey: kb(key), data: "d", kind: "text" });
		}
		const rows = await runInDurableObject(stub, async (instance: FokosDBPartitionDO, state: DurableObjectState) => {
			const { sql } = state.storage;
			// The state before any export of "local" and after an export of "exported".
			sql.exec(`DELETE FROM materialization_outbox`);
			const routingHash = partitionRoutingHashOf(state)(hashKey);
			const insert = `INSERT INTO materialization_outbox (routing_hash, hk, sk, revision, is_deleted, is_local_only, next_attempt_at) VALUES (?, ?, ?, 1, 0, 1, 0)`;
			sql.exec(insert, routingHash, hashKey, kb("local"));
			const answer = instance.apiDeleteItemsByQuery(ctx, request({ hashKey }));
			// The handler commits before `dispatch` awaits, so no export ran yet.
			const outbox = sql
				.exec<{ sk: ArrayBuffer; revision: number; is_deleted: number }>(`SELECT sk, revision, is_deleted FROM materialization_outbox`)
				.toArray()
				.map((row) => ({ ...row, sk: KeyCodec.decode(new Uint8Array(row.sk) as KeyBytes) }));
			await answer;
			return outbox;
		});
		expect(rows).toEqual([{ sk: "exported", revision: 2, is_deleted: 1 }]);
	});
});

describe("apiDeleteItemsByQuery and the locks of a transaction", () => {
	for (const direction of ["asc", "desc"] as const) {
		it(`stops before a locked match, and the next page throws until the lock ends (${direction})`, async () => {
			const { ctx, stub, rpc } = makeStub();
			const hashKey = kb("alice");
			await seed(stub, hashKey, 6);
			await lock(stub, "alice", sk(3));

			const first = await rpc.apiDeleteItemsByQuery(ctx, request({ direction }));
			expect(first).toMatchObject(direction === "asc" ? { deletedCount: 3, scannedCount: 3 } : { deletedCount: 2, scannedCount: 2 });
			expect(at(first.nextCursor)).toEqual({ sk: sk(3), inclusive: true });
			const next = request({ direction, cursor: first.nextCursor });
			await expect(rpc.apiDeleteItemsByQuery(ctx, next)).rejects.toThrow(LOCKED);
			expect(await storedSortKeys(stub, hashKey)).toEqual(direction === "asc" ? sks(3, 6) : sks(0, 4));
			expect(await selfCheckViolations(stub)).toEqual([]);

			await rpc.txCancel(ctx, { transactionId: "tx", items: [{ hashKey, sortKey: kb(sk(3)) }] });
			expect(await rpc.apiDeleteItemsByQuery(ctx, next)).toMatchObject({ nextCursor: null });
			expect(await storedSortKeys(stub, hashKey)).toEqual([]);
		});
	}

	it("a locked item that does not match does not stop the page", async () => {
		const { ctx, stub, rpc } = makeStub();
		const hashKey = kb("alice");
		await seed(stub, hashKey, 6);
		await lock(stub, "alice", sk(0));
		await lock(stub, "alice", sk(2), "tx2");
		expect(await rpc.apiDeleteItemsByQuery(ctx, request({ filter: dataIs("odd") }))).toMatchObject({
			deletedCount: 3,
			scannedCount: 6,
			nextCursor: null,
		});
	});

	it("evaluated items before a locked match are progress, also when none matched", async () => {
		const { ctx, stub, rpc } = makeStub();
		await seed(stub, kb("alice"), 6);
		await lock(stub, "alice", sk(1));
		const res = await rpc.apiDeleteItemsByQuery(ctx, request({ filter: dataIs("odd") }));
		expect(res).toMatchObject({ deletedCount: 0, scannedCount: 1 });
		expect(at(res.nextCursor)).toEqual({ sk: sk(1), inclusive: true });
	});
});

describe("apiDeleteItemsByQuery with more than one chunk", () => {
	it("deletes every match of three chunks, in both directions", async () => {
		for (const direction of ["asc", "desc"] as const) {
			const { ctx, stub, rpc } = makeStub();
			await seed(stub, kb("alice"), 2_500);
			const res = await rpc.apiDeleteItemsByQuery(ctx, request({ direction, filter: dataIs("odd") }));
			expect(res).toMatchObject({ deletedCount: 1_250, scannedCount: 2_500, nextCursor: null });
			expect(res.meta.partitions[0].rowsWritten).toBeGreaterThanOrEqual(1_250);
			expect(await storedSortKeys(stub, kb("alice"))).toEqual(sks(0, 2_500).filter((_, i) => i % 2 === 0));
			expect(await selfCheckViolations(stub)).toEqual([]);
		}
	});

	it("deletes an interval whose size is a multiple of the chunk", async () => {
		const { ctx, stub, rpc } = makeStub();
		await seed(stub, kb("alice"), 2_000);
		expect(await rpc.apiDeleteItemsByQuery(ctx, request())).toMatchObject({ deletedCount: 2_000, scannedCount: 2_000, nextCursor: null });
	});

	// 999, 1000, and 1001 candidates put the row that tells a stopped page in the first chunk or in the second.
	for (const limit of [999, 1_000, 1_001, 1_500]) {
		it(`stops at a limit of ${limit} candidates`, async () => {
			const { ctx, stub, rpc } = makeStub();
			await seed(stub, kb("alice"), 1_600);
			const res = await rpc.apiDeleteItemsByQuery(ctx, request({ remainingEvaluatedItems: limit }));
			expect(res).toMatchObject({ deletedCount: limit, scannedCount: limit });
			expect(at(res.nextCursor)).toEqual({ sk: sk(limit), inclusive: true });
			expect((await storedSortKeys(stub, kb("alice")))[0]).toBe(sk(limit));
		});
	}

	it("a locked match in the second chunk keeps the deletes of both chunks before it", async () => {
		for (const locked of [1_000, 1_200]) {
			const { ctx, stub, rpc } = makeStub();
			await seed(stub, kb("alice"), 1_600);
			await lock(stub, "alice", sk(locked));
			const res = await rpc.apiDeleteItemsByQuery(ctx, request());
			expect(res).toMatchObject({ deletedCount: locked, scannedCount: locked });
			expect(at(res.nextCursor)).toEqual({ sk: sk(locked), inclusive: true });
			expect(await storedSortKeys(stub, kb("alice"))).toEqual(sks(locked, 1_600));
		}
	});

	it("a throw in the second chunk deletes nothing", async () => {
		const { ctx, stub, rpc } = makeStub();
		await seed(stub, kb("alice"), 1_600);
		// The delete of one item in the second chunk fails, after the first chunk was deleted.
		await runInDurableObject(stub, (_instance: FokosDBPartitionDO, state: DurableObjectState) => {
			state.storage.sql.exec(
				`CREATE TRIGGER fail_delete BEFORE DELETE ON items WHEN OLD.sk = x'${kb(sk(1_300)).toHex()}' BEGIN SELECT RAISE(ABORT, 'no delete'); END`,
			);
		});
		await expect(rpc.apiDeleteItemsByQuery(ctx, request())).rejects.toThrow(fokosErrorWith("foreign_error"));
		expect(await storedSortKeys(stub, kb("alice"))).toHaveLength(1_600);
		expect(await selfCheckViolations(stub)).toEqual([]);
		await runInDurableObject(stub, (_instance: FokosDBPartitionDO, state: DurableObjectState) => {
			state.storage.sql.exec(`DROP TRIGGER fail_delete`);
		});
		expect(await rpc.apiDeleteItemsByQuery(ctx, request())).toMatchObject({ deletedCount: 1_600 });
	});
});

describe("apiDeleteItemsByQuery across a range tree", () => {
	/** A range root in the controlled namespace, split into three leaves of "alice", in key order. */
	async function threeLeaves() {
		const { root, hashPartition } = await makeRangeRoot(3, { ns: CONTROLLED_NS });
		const sortKeys = await root.fillRange("sk");
		await root.requestSplit();
		await root.awaitSplitCompleted();
		const start = (leaf: TestPartition) => rangeOf(leaf.ctx).startBoundary ?? kb();
		const leaves = (await root.children()).sort((a, b) => KeyCodec.compare(start(a), start(b)));
		const held = await Promise.all(leaves.map((leaf) => storedSortKeys(leaf.stub, kb("alice"))));
		expect(held.every((keys) => keys.length > 0)).toBe(true);
		expect(held.flat()).toEqual([...sortKeys].sort());
		return { root, hashPartition, leaves, held, total: sortKeys.length };
	}
	const remaining = async (leaves: TestPartition[]) =>
		(await Promise.all(leaves.map((leaf) => storedSortKeys(leaf.stub, kb("alice"))))).map((keys) => keys.length);
	const failNext = async (leaf: TestPartition) =>
		await leaf.controlled.testTxResponse("apiDeleteItemsByQuery", { migrating: true, times: 1 });

	for (const direction of ["asc", "desc"] as const) {
		it(`the visits and each limit give pages with no gap and no repeat (${direction})`, async () => {
			const { root, hashPartition, leaves, held, total } = await threeLeaves();
			const order = direction === "asc" ? [0, 1, 2] : [2, 1, 0];

			// A limit of visits ends the first page after one leaf.
			const visits = await root.rpc.apiDeleteItemsByQuery(root.ctx, request({ direction, remainingPartitionVisits: 1 }));
			expect(visits.deletedCount).toBe(held[order[0]].length);
			expect(visits.nextCursor).not.toBeNull();

			// A limit of candidates that ends at the end of the second leaf.
			const limit = held[order[1]].length;
			const items = await root.rpc.apiDeleteItemsByQuery(
				root.ctx,
				request({ direction, remainingEvaluatedItems: limit, cursor: visits.nextCursor }),
			);
			expect(items).toMatchObject({ deletedCount: limit, scannedCount: limit });
			expect(items.meta.partitions).toHaveLength(1);
			expect(items.nextCursor).not.toBeNull();

			// The last page goes through the hash partition, and the limits end on the last item.
			const last = await hashPartition.rpc.apiDeleteItemsByQuery(
				hashPartition.ctx,
				request({ direction, remainingEvaluatedItems: held[order[2]].length, remainingPartitionVisits: 1, cursor: items.nextCursor }),
			);
			expect(last).toMatchObject({ deletedCount: held[order[2]].length, nextCursor: null });
			expect(visits.deletedCount + items.deletedCount + last.deletedCount).toBe(total);
			expect(await remaining(leaves)).toEqual([0, 0, 0]);
			for (const leaf of leaves) {
				expect(await selfCheckViolations(leaf.stub)).toEqual([]);
			}
		});

		it(`a failure of the second leaf ends the page before it, and the next page starts there (${direction})`, async () => {
			const { root, leaves, held } = await threeLeaves();
			const [first, second, third] = direction === "asc" ? [0, 1, 2] : [2, 1, 0];
			await failNext(leaves[second]);
			const warn = vi.spyOn(console, "warn").mockImplementation(() => {});

			const page = await root.stub.apiDeleteItemsByQuery(root.ctx, request({ direction }));
			expect(page.value).toMatchObject({ deletedCount: held[first].length, scannedCount: held[first].length });
			expect(page.value.partitions).toHaveLength(1);
			expect((await remaining(leaves))[third]).toBe(held[third].length);
			const logs = warn.mock.calls.map(([entry]) => entry as { message?: string; code?: string; error_id?: string });
			warn.mockRestore();
			expect(logs.filter((entry) => entry.message?.includes("delete by query"))).toEqual([
				expect.objectContaining({ code: "partition_migrating", error_id: expect.any(String) }),
			]);

			// The page of the first visit has no progress of its own, so its error goes to the caller.
			await failNext(leaves[second]);
			const rest = request({ direction, cursor: page.value.nextCursor });
			await expect(root.rpc.apiDeleteItemsByQuery(root.ctx, rest)).rejects.toThrow(fokosErrorWith("partition_migrating"));
			expect(await root.rpc.apiDeleteItemsByQuery(root.ctx, rest)).toMatchObject({
				deletedCount: held[second].length + held[third].length,
				nextCursor: null,
			});
			expect(await remaining(leaves)).toEqual([0, 0, 0]);
		});

		it(`a locked match at the start of the second leaf ends the page before that leaf (${direction})`, async () => {
			const { root, leaves, held } = await threeLeaves();
			const [first, second] = direction === "asc" ? [0, 1] : [2, 1];
			const lockedKey = held[second].at(direction === "asc" ? 0 : -1) as string;
			await lock(leaves[second].stub, "alice", lockedKey);

			const { value: page, routing } = await root.stub.apiDeleteItemsByQuery(root.ctx, request({ direction }));
			expect(page.deletedCount).toBe(held[first].length);
			// The answer has no raiser: the leaf that failed is the last of the list, and not its head.
			expect(routing.servedBy.at(-1)?.ref.doName).toBe(leaves[second].doName);
			const rest = request({ direction, cursor: page.nextCursor });
			await expect(root.rpc.apiDeleteItemsByQuery(root.ctx, rest)).rejects.toThrow(LOCKED);
			await root.rpc.txCancel(root.ctx, { transactionId: "tx", items: [{ hashKey: kb("alice"), sortKey: kb(lockedKey) }] });
			expect((await root.rpc.apiDeleteItemsByQuery(root.ctx, rest)).nextCursor).toBeNull();
			expect(await remaining(leaves)).toEqual([0, 0, 0]);
		});
	}

	it("a lock inside a later leaf keeps the deletes before it, and the cursor names the locked item", async () => {
		const { root, leaves, held } = await threeLeaves();
		const lockedKey = held[1][1] as string;
		await lock(leaves[1].stub, "alice", lockedKey);
		const page = await root.rpc.apiDeleteItemsByQuery(root.ctx, request());
		expect(page.deletedCount).toBe(held[0].length + 1);
		expect(page.meta.partitions).toHaveLength(2);
		expect(at(page.nextCursor)).toEqual({ sk: lockedKey, inclusive: true });
	});

	it("the limit of evaluated bytes covers all the leaves of the page", async () => {
		const { root, leaves, held } = await threeLeaves();
		const [first, second] = await Promise.all(
			leaves.map((leaf) =>
				runInDurableObject(leaf.stub, (_instance: FokosDBPartitionDO, state: DurableObjectState) =>
					state.storage.sql
						.exec<{ b: number }>(`SELECT item_bytes AS b FROM items ORDER BY sk`)
						.toArray()
						.map((row) => row.b),
				),
			),
		);
		const budget = first.reduce((sum, bytes) => sum + bytes, 0) + second[0] + 1;
		const page = await root.rpc.apiDeleteItemsByQuery(root.ctx, request({ remainingEvaluatedBytes: budget }));
		expect(page).toMatchObject({ deletedCount: held[0].length + 1, evaluatedBytes: budget - 1 });
		expect(at(page.nextCursor)).toEqual({ sk: held[1][1], inclusive: true });
	});

	it("a first leaf with no match is progress when the second leaf fails", async () => {
		const { root, leaves, held } = await threeLeaves();
		const lockedKey = held[1][0] as string;
		await lock(leaves[1].stub, "alice", lockedKey);
		const filter = conditionTree({ op: "gte", args: [{ ref: "sortKey" }, { val: lockedKey }] });
		const page = await root.rpc.apiDeleteItemsByQuery(root.ctx, request({ filter }));
		expect(page).toMatchObject({ deletedCount: 0, scannedCount: held[0].length });
		expect(page.nextCursor).not.toBeNull();
	});

	it("a router below the walk gets the visits that the page has left", async () => {
		const { root } = await makeRangeRoot(2);
		const sortKeys = await root.fillRange("sk");
		await root.requestSplit();
		await root.awaitSplitCompleted();
		const left = (await root.children()).find((child) => rangeOf(child.ctx).startBoundary === null)!;
		const right = (await root.children()).find((child) => child.doName !== left.doName)!;
		const grandchildren = await left.splitRange("aa");
		const total = sortKeys.length + root.ctx.rangeConfig.rangeSplitN;

		// The right leaf is the first visit, so the router on the left has one visit left.
		const first = await root.rpc.apiDeleteItemsByQuery(root.ctx, request({ direction: "desc", remainingPartitionVisits: 2 }));
		expect(first.meta.partitions).toHaveLength(2);
		expect(first.nextCursor).not.toBeNull();
		const last = await root.rpc.apiDeleteItemsByQuery(root.ctx, request({ direction: "desc", cursor: first.nextCursor }));
		expect(last.meta.partitions).toHaveLength(1);
		expect(first.deletedCount + last.deletedCount).toBe(total);
		expect(await remaining([right, ...grandchildren])).toEqual([0, 0, 0]);
	});

	it("refuses a request while the owners import their items, and no item is lost", { concurrent: false }, async () => {
		const { root } = await makeRangeRoot(2, { ns: CONTROLLED_NS });
		const sortKeys = await root.fillRange("sk");
		await withMigrationHeld(root, async (waitForAllChildRequests) => {
			await root.requestSplit();
			await root.awaitSplitStarted();
			await waitForAllChildRequests();
			await expect(root.rpc.apiDeleteItemsByQuery(root.ctx, request())).rejects.toThrow(fokosErrorWith("partition_migrating"));
		});
		await root.awaitSplitCompleted();
		expect(await root.rpc.apiDeleteItemsByQuery(root.ctx, request())).toMatchObject({ deletedCount: sortKeys.length, nextCursor: null });
	});

	it("goes through a hash split to the partition of the hash key, and another hash key stays", async () => {
		const partition = makePartition({ hashSplitN: 2 });
		await partition.put({ hashKey: kb("k1"), sortKey: kb("a"), data: "d", kind: "text" });
		await partition.put({ hashKey: kb("k2"), sortKey: kb("a"), data: "d", kind: "text" });
		await partition.splitHash();
		const res = await partition.rpc.apiDeleteItemsByQuery(partition.ctx, request({ hashKey: kb("k1") }));
		expect(res).toMatchObject({ deletedCount: 1, nextCursor: null });
		expect(res.meta.forwardCount).toBe(1);
		expect(await partition.get({ hashKey: kb("k2"), sortKey: kb("a") })).toMatchObject({ found: true });
	});
});
