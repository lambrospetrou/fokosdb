/**
 * The `executeLocal` action: the read a repartition target sends its source while the target is still
 * importing. The source reads local rows only — no forwarding, no lifecycle gate — so the caller
 * check and the slice it resolves are the only things standing between a target and data it does
 * not own.
 */
import { runInDurableObject } from "cloudflare:test";
import { beforeAll, describe, expect, it } from "vitest";
import { FokosDBPartitionDO } from "../../src/server/do-partition.js";
import type {
	BatchGetItemsRpcRequest,
	BatchGetItemsRpcResponse,
	GetItemRpcResponse,
	QueryItemsRpcRequest,
	QueryItemsRpcResponse,
} from "../../src/protocol/fokosdb/items.js";
import type { FokosEnvelope } from "../../src/protocol/sharding/envelope.js";
import { MAX_EVALUATED_BYTES_PER_PAGE, MAX_EVALUATED_ITEMS_PER_PAGE } from "../../src/shared/query/page-budget.js";
import { MAX_PAYLOAD_BYTES_PER_BATCH } from "../../src/shared/transaction-limits.js";
import { KeyCodec } from "../../src/sharding/key-codec.js";
import { fokosErrorWith } from "../errors-matchers.js";
import { kb, opened } from "./helpers.js";
import {
	CONTROLLED_NS,
	drainUntil,
	FINISHED,
	makePartition,
	makeTriggeredRangeRoot,
	withMigrationHeld,
	rangeOf,
	type TestPartition,
} from "./partition-harness.js";
import { callFokosRpc } from "../../src/sharding/client.js";
import { fullItems } from "../full-items.js";
import { FOKOS_PROTOCOL_LEVEL } from "../../src/protocol/sharding/level.js";

const batchRequest = (keys: Array<[string, string]>): BatchGetItemsRpcRequest => ({
	items: keys.map(([hashKey, sortKey], opIndex) => ({ opIndex, hashKey: kb(hashKey), sortKey: kb(sortKey) })),
	maxResponseBytes: MAX_PAYLOAD_BYTES_PER_BATCH,
});

const queryRequest = (hashKey: string, overrides: Partial<QueryItemsRpcRequest> = {}): QueryItemsRpcRequest => ({
	hashKey: kb(hashKey),
	interval: {},
	direction: "asc",
	remainingEvaluatedItems: MAX_EVALUATED_ITEMS_PER_PAGE,
	remainingEvaluatedBytes: MAX_EVALUATED_BYTES_PER_PAGE,
	remainingResponseBytes: 64 * 1024 * 1024,
	remainingPartitionVisits: 100,
	allowOversizedFirstItem: true,
	cursor: null,
	select: "projection" as const,
	plan: null,
	...overrides,
});

// The tests in this file operate one after the other. Some tests hold a migration open on a
// partition of `ControlledPartitionDO`. The hold is a field of that one instance, thus a test that
// operates at the same time cannot remove it.
describe("FokosDBPartitionDO — the executeLocal action", () => {
	// The two hash-split tests exercise the same two-child topology, so the split runs once.
	let shared: { partition: TestPartition; children: TestPartition[]; repartitionId: string };
	beforeAll(async () => {
		const partition = makePartition({ hashSplitN: 2, hashSplitConditions: { maxSizeMb: 1 } });
		await partition.put({ hashKey: kb("hk"), sortKey: kb("sk"), data: "v", kind: "text" as const });
		await partition.put({ hashKey: kb("alpha"), sortKey: kb("s1"), data: "alpha-value", kind: "text" as const });
		const children = await partition.splitHash();
		const repartitionId = await partition.splitRepartitionId();
		shared = { partition, children, repartitionId };
	});

	it("rejects a caller that is not a target of any repartition it owns", async () => {
		const { partition, children, repartitionId } = shared;

		// A name alone is a value the caller chose, so a real child's name with someone else's identity
		// must not pass either.
		const impostors = [
			{ partitionId: children[0].ctx.partitionId, doName: "not-a-child" },
			{ partitionId: "00ffff00", doName: children[0].doName },
		];
		// runInDurableObject keeps the caught rejection inside the DO's execution context, so it does not
		// leak as an unhandled rejection at the worker level.
		await runInDurableObject(partition.stub, async (instance: FokosDBPartitionDO) => {
			for (const caller of impostors) {
				await expect(
					instance.fokosRpc("executeLocal", {
						protocol: FOKOS_PROTOCOL_LEVEL,
						op: "apiGetItem",
						repartitionId,
						caller,
						request: { hashKey: kb("hk"), sortKey: kb("sk") },
					}),
				).rejects.toThrow(fokosErrorWith("repartition_target_unknown", { caller: caller.doName }));
			}
			// An id that no repartition carries is a different defect, and it says so.
			await expect(
				instance.fokosRpc("executeLocal", {
					protocol: FOKOS_PROTOCOL_LEVEL,
					op: "apiGetItem",
					repartitionId: "r999",
					caller: { partitionId: children[0].ctx.partitionId, doName: children[0].doName },
					request: { hashKey: kb("hk"), sortKey: kb("sk") },
				}),
			).rejects.toThrow(fokosErrorWith("repartition_unknown"));
		});
	});

	it("serves a hash child only the keys that hash to it", async () => {
		const { partition, repartitionId } = shared;
		const owner = await partition.childOwning("alpha");
		const sibling = (await partition.children()).find((c) => c.doName !== owner.doName);
		expect(sibling, "a two-way split should have a sibling").toBeDefined();

		const mine = await Promise.resolve(
			callFokosRpc(partition.stub, "executeLocal", {
				protocol: FOKOS_PROTOCOL_LEVEL,
				op: "apiGetItem",
				repartitionId,
				caller: { partitionId: owner.ctx.partitionId, doName: owner.doName },
				request: { hashKey: kb("alpha"), sortKey: kb("s1") },
			}) as Promise<FokosEnvelope<GetItemRpcResponse>>,
		);
		expect(mine.value).toMatchObject({ found: true, item: { data: "alpha-value" } });

		// The sibling asking for the same key is a routing defect, not an empty answer: an empty answer
		// would let it cache "absent" for a key another child owns.
		await runInDurableObject(partition.stub, async (instance: FokosDBPartitionDO) => {
			await expect(
				instance.fokosRpc("executeLocal", {
					protocol: FOKOS_PROTOCOL_LEVEL,
					op: "apiGetItem",
					repartitionId,
					caller: { partitionId: sibling!.ctx.partitionId, doName: sibling!.doName },
					request: { hashKey: kb("alpha"), sortKey: kb("s1") },
				}),
			).rejects.toThrow(fokosErrorWith("partition_misrouted"));
		});
	});

	it("serves a batch read of a hash child for the keys that hash to it", async () => {
		const { partition, repartitionId } = shared;
		const owner = await partition.childOwning("alpha");
		const sibling = (await partition.children()).find((c) => c.doName !== owner.doName)!;
		const request = (caller: TestPartition, keys: Array<[string, string]>) => ({
			protocol: FOKOS_PROTOCOL_LEVEL,
			op: "apiBatchGetItems",
			repartitionId,
			caller: { partitionId: caller.ctx.partitionId, doName: caller.doName },
			request: batchRequest(keys),
		});

		const mine = await Promise.resolve(
			callFokosRpc(partition.stub, "executeLocal", request(owner, [["alpha", "s1"]])) as Promise<FokosEnvelope<BatchGetItemsRpcResponse>>,
		);
		expect(mine.value.found).toEqual([
			{ opIndex: 0, item: expect.objectContaining({ data: "alpha-value" }), bytes: expect.any(Number), partitionIndex: 0 },
		]);
		expect(mine.value.partitions[0].actorId).toBe(partition.stub.id.toString());

		// One key outside the caller slice refuses the whole request, before any read.
		await runInDurableObject(partition.stub, async (instance: FokosDBPartitionDO) => {
			await expect(instance.fokosRpc("executeLocal", request(sibling, [["alpha", "s1"]]))).rejects.toThrow(
				fokosErrorWith("partition_misrouted"),
			);
		});
	});

	it("follows a completed promotion to the range tree instead of reading its own stale rows", { concurrent: false }, async () => {
		// The defect: a hash child importing from its parent read a promoted key out of the parent's
		// local rows. Promotion GC makes those rows stale and then deletes them, so the child served a
		// stale value and later an empty answer, for a key whose data lives in the range tree.
		const partition = makePartition({ ns: CONTROLLED_NS, hashSplitConditions: { maxSizeMb: 1 } });
		await partition.triggerPromotion("alice", (i) => `sk${i + 1}`);
		const rangeRoot = await partition.awaitPromoted("alice");
		await drainUntil(
			[partition, rangeRoot],
			async () => (await partition.localItemCount("alice")) === 0,
			"alice to be garbage-collected from the hash DO",
		);

		// Split with the child transaction-metadata responses held: the children have pulled their items
		// but not yet the promoted-key forward pointers, which is exactly the window the defect lives in.
		await withMigrationHeld(partition, async (waitForAllChildRequests) => {
			await partition.triggerHashSplit();
			await partition.awaitSplitStarted();
			await waitForAllChildRequests();

			const child = await partition.childOwning("alice");
			// The overrides phase runs before any item page, so the child already holds the forward
			// pointer here. That is the point of the case: the child must follow the pointer, and not
			// read the rows of the source, which the promotion has reclaimed.
			expect(FINISHED, "the child inherits the override first").toContain(await child.promotionState("alice"));

			const point = await child.get({ hashKey: kb("alice"), sortKey: kb("sk1") });
			expect(point.found, "a promoted key must stay readable through an importing hash child").toBe(true);
			expect(point.meta.partitions[0].servedByActorName, "the range tree owns the key, not the hash parent").toBe(rangeRoot.doName);

			// A batch read of the importing child reads through its source, and the source sends the
			// promoted keys to the range tree in one sub-request.
			const batch = (await child.stub.apiBatchGetItems(
				child.ctx,
				batchRequest([
					["alice", "sk1"],
					["alice", "sk2"],
				]),
			)) as unknown as FokosEnvelope<BatchGetItemsRpcResponse>;
			expect(batch.value.failed).toEqual([]);
			expect(batch.value.found.map((f) => f.opIndex)).toEqual([0, 1]);
			expect(batch.value.partitions.map((p) => p.actorId)).toEqual([rangeRoot.stub.id.toString()]);
			expect(batch.routing.servedBy.find((n) => n.ref.doName === child.doName)?.role).toBe("read_through");

			const page = opened(
				await Promise.resolve(
					callFokosRpc(partition.stub, "executeLocal", {
						protocol: FOKOS_PROTOCOL_LEVEL,
						op: "apiQueryItems",
						repartitionId: await partition.splitRepartitionId(),
						caller: { partitionId: child.ctx.partitionId, doName: child.doName },
						request: queryRequest("alice"),
					}) as Promise<FokosEnvelope<QueryItemsRpcResponse>>,
				),
			);
			expect(page.items.length, "a query of a promoted key must reach the range tree too").toBeGreaterThan(0);
			expect(page.meta.partitions[0].servedByActorName).toBe(rangeRoot.doName);

			const sibling = (await partition.children()).find((c) => c.doName !== child.doName);
			expect(sibling, "a two-way split should have a sibling").toBeDefined();
			const repartitionId = await partition.splitRepartitionId();
			await runInDurableObject(partition.stub, async (instance: FokosDBPartitionDO) => {
				await expect(
					instance.fokosRpc("executeLocal", {
						protocol: FOKOS_PROTOCOL_LEVEL,
						op: "apiGetItem",
						repartitionId,
						caller: { partitionId: sibling!.ctx.partitionId, doName: sibling!.doName },
						request: { hashKey: kb("alice"), sortKey: kb("sk1") },
					}),
				).rejects.toThrow(fokosErrorWith("partition_misrouted"));
			});
		});
	});

	it("clips a range child's query to the slice it owns", async () => {
		const { root, sks } = await makeTriggeredRangeRoot(2);
		await root.awaitSplitCompleted();
		const children = await root.children();
		const repartitionId = await root.splitRepartitionId();

		// The split source keeps its item rows, so the router can still answer for every one of them —
		// which is exactly why it has to narrow the answer to the caller's slice.
		const caller = children[0];
		const end = rangeOf(caller.ctx).endBoundary;
		expect(end, "the leftmost child must have a bounded upper edge").not.toBeNull();

		const page = opened(
			await Promise.resolve(
				callFokosRpc(root.stub, "executeLocal", {
					protocol: FOKOS_PROTOCOL_LEVEL,
					op: "apiQueryItems",
					repartitionId,
					caller: { partitionId: caller.ctx.partitionId, doName: caller.doName },
					// The caller asks for the whole key; the source narrows it to what this child owns.
					request: queryRequest("alice"),
				}) as Promise<FokosEnvelope<QueryItemsRpcResponse>>,
			),
		);

		const owned = [...sks].sort().filter((sk) => KeyCodec.compare(kb(sk), end!) < 0);
		expect(owned.length, "the leftmost child should own part of the seeded range").toBeGreaterThan(0);
		expect(owned.length, "the leftmost child should NOT own the whole range").toBeLessThan(sks.length);
		expect(fullItems(page.items).map((it) => KeyCodec.decode(it.sk))).toEqual(owned);
		expect(page.meta.forwardCount, "a read-through answer is local; it never fans out").toBe(0);

		// A cursor that sits in a sibling's slice is a routing defect, not an empty page.
		await runInDurableObject(root.stub, async (instance: FokosDBPartitionDO) => {
			await expect(
				instance.fokosRpc("executeLocal", {
					protocol: FOKOS_PROTOCOL_LEVEL,
					op: "apiQueryItems",
					repartitionId,
					caller: { partitionId: caller.ctx.partitionId, doName: caller.doName },
					request: queryRequest("alice", { cursor: { hk: kb("alice"), sk: end! } }),
				}),
			).rejects.toThrow(fokosErrorWith("partition_misrouted"));
		});
	});
});
