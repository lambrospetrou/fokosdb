/**
 * Checks that each write of one write turn gets its own result: a write that fails does not change the
 * result or the stored state of the other writes of the same turn. Run it with
 * `pnpm --filter fokosdb bench:workerd test/write-batching-bench/write-turn-errors`.
 */
import { describe, expect, it } from "vitest";
import type { UpdateExpression } from "../../src/protocol/fokosdb/expressions.js";
import type { PutItemRpcRequest, UpdateItemRpcRequest } from "../../src/protocol/fokosdb/items.js";
import type { KeyBytes } from "../../src/protocol/sharding/keys.js";
import type { FokosEnvelope } from "../../src/protocol/sharding/envelope.js";
import { txOrderTimestampNow } from "../../src/shared/transaction-limits.js";
import { fokosErrorWith } from "../errors-matchers.js";
import { testCoordinatorRef } from "../stub-helpers.js";
import { conditionTree, kb, makeStub, opened, withOpIndex } from "../partition-do/helpers.js";
import type { GroupCommitPartitionDO } from "./bench-dos.js";

const N = { ref: "data", path: "$.n" } as const;
const inc: UpdateExpression = [{ action: "set", target: N, value: { fn: "+", args: [N, { val: 1 }] } }];
const notExists = conditionTree({ op: "not_exists", args: [{ ref: "hashKey" }] });
const json = (value: unknown) => JSON.stringify(value);
const keysOf = (name: string): { hashKey: KeyBytes; sortKey: KeyBytes } => ({ hashKey: kb(name), sortKey: kb("s") });
const MAX = 64;

type Write = { op: "put"; req: PutItemRpcRequest } | { op: "update"; req: UpdateItemRpcRequest };
type Settled = { ok: unknown } | { err: unknown };

const put = (name: string, n: number, condition?: PutItemRpcRequest["condition"]): Write => ({
	op: "put",
	req: { ...keysOf(name), data: json({ n }), kind: "json", condition },
});
const update = (name: string): Write => ({ op: "update", req: { ...keysOf(name), update: inc } });

/** Writes that succeed and writes that fail, in one list. */
const MIXED: Write[] = [
	put("ok-1", 1),
	put("cond", 9, notExists),
	update("text"),
	update("locked"),
	update("inc"),
	put("dup", 1, notExists),
	put("dup", 2, notExists),
	update("absent"),
	put("ok-2", 2),
];

/** Starts every write in one macrotask of the Durable Object, so that all of them share one write turn. */
async function many(turn: DurableObjectStub<GroupCommitPartitionDO>, ctx: ReturnType<typeof makeStub>["ctx"], writes: Write[]) {
	// The RPC type of the stub drops the `object` of each result, so the result takes the local type again.
	return (await (turn.turnMany(ctx, writes, MAX) as Promise<unknown>)) as Settled[];
}

async function settle(call: Promise<FokosEnvelope<unknown>>): Promise<Settled> {
	try {
		return { ok: opened(await call) };
	} catch (err) {
		return { err };
	}
}

/** A partition with the items that `MIXED` needs, and a prepared transaction that holds "locked". */
async function mixedPartition() {
	const { ctx, stub, rpc } = makeStub({ ns: "GROUP_COMMIT_PARTITION_DO" as never });
	const turn = stub as unknown as DurableObjectStub<GroupCommitPartitionDO>;
	await rpc.apiPutItem(ctx, { ...keysOf("cond"), data: json({ n: 1 }), kind: "json" });
	await rpc.apiPutItem(ctx, { ...keysOf("text"), data: "raw", kind: "text" });
	await rpc.apiPutItem(ctx, { ...keysOf("locked"), data: json({ n: 1 }), kind: "json" });
	await rpc.apiPutItem(ctx, { ...keysOf("inc"), data: json({ n: 1 }), kind: "json" });
	expect(
		await rpc.txPrepare(ctx, {
			transactionId: crypto.randomUUID(),
			transactionTimestamp: txOrderTimestampNow(Date.now() + 1),
			coordinator: testCoordinatorRef(),
			items: withOpIndex([{ ...keysOf("locked"), operation: "put", data: "pending", kind: "text" }]),
		}),
	).toMatchObject({ outcome: "accepted" });
	await turn.groupStats();
	return { ctx, rpc, turn };
}

/** The result of each write of `MIXED`, and the state that the writes leave. */
async function expectMixed(
	results: Settled[],
	rpc: Awaited<ReturnType<typeof mixedPartition>>["rpc"],
	ctx: Awaited<ReturnType<typeof mixedPartition>>["ctx"],
) {
	const [ok1, cond, text, locked, incRes, dup1, dup2, absent, ok2] = results;
	expect(ok1).toMatchObject({ ok: { outcome: "ok", version: 1 } });
	expect(cond).toMatchObject({ ok: { outcome: "rejected" } });
	expect(text).toEqual({ err: fokosErrorWith("update_not_applicable", { hashKey: "text", sortKey: "s" }) });
	expect(locked).toEqual({ err: fokosErrorWith("item_locked_by_transaction") });
	expect(incRes).toMatchObject({ ok: { outcome: "ok", version: 2 } });
	// The writes run in the order they arrived: the first put of "dup" creates the item, so the condition
	// of the second put fails.
	expect(dup1).toMatchObject({ ok: { outcome: "ok" } });
	expect(dup2).toMatchObject({ ok: { outcome: "rejected" } });
	expect(absent).toEqual({ err: fokosErrorWith("update_not_applicable") });
	expect(ok2).toMatchObject({ ok: { outcome: "ok" } });

	expect(await rpc.apiGetItem(ctx, keysOf("ok-1"))).toMatchObject({ item: { data: json({ n: 1 }) } });
	expect(await rpc.apiGetItem(ctx, keysOf("cond"))).toMatchObject({ item: { data: json({ n: 1 }), version: 1 } });
	expect(await rpc.apiGetItem(ctx, keysOf("text"))).toMatchObject({ item: { data: "raw", kind: "text", version: 1 } });
	expect(await rpc.apiGetItem(ctx, keysOf("locked"))).toMatchObject({ item: { data: json({ n: 1 }), version: 1 } });
	expect(await rpc.apiGetItem(ctx, keysOf("inc"))).toMatchObject({ item: { data: json({ n: 2 }), version: 2 } });
	expect(await rpc.apiGetItem(ctx, keysOf("dup"))).toMatchObject({ item: { data: json({ n: 1 }) } });
	expect(await rpc.apiGetItem(ctx, keysOf("absent"))).toMatchObject({ found: false });
	expect(await rpc.apiGetItem(ctx, keysOf("ok-2"))).toMatchObject({ item: { data: json({ n: 2 }) } });
}

describe("write turn: errors of one write stay with that write", () => {
	it("gives each write of one turn its own result and keeps only the writes that succeed", async () => {
		const { ctx, rpc, turn } = await mixedPartition();
		const results = await many(turn, ctx, MIXED);
		// One turn held all the writes.
		expect(await turn.groupStats()).toEqual({ flushes: 1, items: MIXED.length, maxBatch: MIXED.length });
		await expectMixed(results, rpc, ctx);
	});

	it("gives the same results when each write is its own RPC", async () => {
		const { ctx, rpc, turn } = await mixedPartition();
		const calls = MIXED.map((w) => (w.op === "put" ? turn.apiPutItemTurn(ctx, w.req, MAX) : turn.apiUpdateItemTurn(ctx, w.req, MAX)));
		const read = turn.apiGetItemAfterWrites(ctx, keysOf("dup"));
		const results = await Promise.all(calls.map(settle));
		// The RPCs arrive over more than one macrotask, so they can take more than one turn.
		const stats = await turn.groupStats();
		expect(stats.items).toBe(MIXED.length);
		expect(stats.maxBatch).toBeGreaterThan(1);
		await expectMixed(results, rpc, ctx);
		// A read that arrived after the writes sees them.
		expect(opened(await read)).toMatchObject({ found: true, item: { data: json({ n: 1 }) } });
	});

	it("serves the next turn after a turn in which every write failed", async () => {
		const { ctx, rpc, turn } = await mixedPartition();
		const failed = await many(
			turn,
			ctx,
			Array.from({ length: 8 }, () => update("text")),
		);
		for (const each of failed) {
			expect(each).toEqual({ err: fokosErrorWith("update_not_applicable") });
		}
		const next = await many(
			turn,
			ctx,
			Array.from({ length: 8 }, (_, i) => put(`next-${i}`, i)),
		);
		for (const each of next) {
			expect(each).toMatchObject({ ok: { outcome: "ok", version: 1 } });
		}
		expect(await turn.groupStats()).toEqual({ flushes: 2, items: 16, maxBatch: 8 });
		expect(await rpc.apiGetItem(ctx, keysOf("text"))).toMatchObject({ item: { data: "raw", version: 1 } });
	});

	it("gives every write of one turn the refusal of a partition over its size cap", async () => {
		const { ctx, stub } = makeStub({ ns: "GROUP_COMMIT_PARTITION_DO" as never, hashSplitConditions: { maxSizeMb: 0.000_001 } });
		const turn = stub as unknown as DurableObjectStub<GroupCommitPartitionDO>;
		const results = await many(
			turn,
			ctx,
			Array.from({ length: 5 }, (_, i) => put(`big-${i}`, i)),
		);
		for (const each of results) {
			expect(each).toEqual({ err: fokosErrorWith("partition_over_size") });
		}
		expect(await turn.groupStats()).toEqual({ flushes: 1, items: 5, maxBatch: 5 });
	});
});
