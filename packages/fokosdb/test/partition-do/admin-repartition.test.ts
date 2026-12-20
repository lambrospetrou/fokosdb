import { listDurableObjectIds } from "cloudflare:test";
import { env } from "cloudflare:workers";
import { describe, expect, it } from "vitest";
import type { FokosAdminTarget, RepartitionKind } from "../../src/protocol/sharding/control.js";
import type { FokosDBRouteContext } from "../../src/protocol/fokosdb/policy.js";
import type { FokosPartitionRef } from "../../src/protocol/sharding/route-context.js";
import { FOKOS_PROTOCOL_LEVEL } from "../../src/protocol/sharding/level.js";
import { callFokosRpc } from "../../src/sharding/client.js";
import { PartitionIdHelper, resolveDescendantHashPartitionContext, resolveRangePartitionContext } from "../../src/sharding/partition-id.js";
import { refOf } from "../../src/sharding/route-context.js";
import { fokosErrorWith } from "../errors-matchers.js";
import { inspect } from "../inspect.js";
import { testCoordinatorContext, testCoordinatorStubByName } from "../stub-helpers.js";
import { kb } from "./helpers.js";
import { CONTROLLED_NS, makePartition, TestPartition } from "./partition-harness.js";

type Entry = { stub: { fokosRpc: (...args: never) => unknown }; ctx: FokosDBRouteContext };

/** Sends `requestRepartition` with origin `admin` to `entry`. A root entry carries its context. */
async function repartition(entry: Entry, kind: RepartitionKind, at: FokosAdminTarget, opts: { root?: boolean } = {}) {
	return await callFokosRpc(entry.stub, "requestRepartition", {
		protocol: FOKOS_PROTOCOL_LEVEL,
		target: refOf(entry.ctx),
		...(opts.root ? { rootContext: entry.ctx } : {}),
		repartition: kind,
		at,
		origin: "admin",
	});
}

async function status(entry: Entry, at: FokosAdminTarget) {
	return await callFokosRpc(entry.stub, "repartitionStatus", { protocol: FOKOS_PROTOCOL_LEVEL, target: refOf(entry.ctx), at });
}

/** True when a request started the Durable Object of `ctx` in the default partition namespace. */
async function started(ctx: FokosDBRouteContext): Promise<boolean> {
	const id = env.PARTITION_DO.idFromName(ctx.doName);
	return (await listDurableObjectIds(env.PARTITION_DO)).some((each) => each.equals(id));
}

const partitionAt = (ctx: FokosDBRouteContext | FokosPartitionRef): FokosAdminTarget => ({ kind: "partition", ref: refOf(ctx) });

describe("the requestRepartition and repartitionStatus actions", () => {
	it("splits an empty root that has no identity, forwards a partition target down, and answers a retry with the same row", async () => {
		const root = makePartition();
		const first = await repartition(root, "hash_split", partitionAt(root.ctx), { root: true });
		expect(first).toEqual({ queued: true, ref: refOf(root.ctx), repartitionId: expect.any(String), state: "queued" });
		await root.awaitSplitCompleted();
		const repartitionId = (first as { repartitionId: string }).repartitionId;

		expect(await repartition(root, "hash_split", partitionAt(root.ctx))).toEqual({
			queued: false,
			ref: refOf(root.ctx),
			reason: "already_split",
			repartitionId,
			state: expect.stringMatching(/^(completed|cleaned)$/),
		});
		const rootStatus = await status(root, partitionAt(root.ctx));
		expect(rootStatus).toMatchObject({
			ref: refOf(root.ctx),
			interval: { kind: "hash", rootIndex: 0, path: [] },
			depth: 0,
			role: "router",
			destroying: false,
			maxSizeBytes: 100 * 1024 * 1024,
			import: null,
			split: { repartitionId, kind: "hash_split", origin: "admin", queuedAt: expect.any(Number) },
			unfinishedPromotions: 0,
		});
		expect(rootStatus?.databaseSizeBytes).toBeGreaterThan(0);
		expect(rootStatus?.split?.children).toEqual(
			root.hashChildren().map((child, index) => ({ index, ref: refOf(child.ctx), initialization: "initialized", acknowledged: true })),
		);

		// A partition target goes down from an ancestor. A target below a hash leaf does not exist, and the
		// leaf answers for it.
		const [child, sibling] = root.hashChildren();
		expect(await status(root, partitionAt(child.ctx))).toMatchObject({ ref: refOf(child.ctx), depth: 1, role: "owner", split: null });
		const deeper = resolveDescendantHashPartitionContext(child.ctx, [0]);
		expect(await status(root, partitionAt(deeper))).toBeNull();
		expect(await repartition(root, "hash_split", partitionAt(deeper))).toEqual({
			queued: false,
			ref: refOf(deeper),
			reason: "partition_not_found",
		});
		await expect(status(child, partitionAt(sibling.ctx))).rejects.toThrow(fokosErrorWith("partition_misrouted"));
		expect(await started(child.ctx)).toBe(true);
		expect(await started(deeper)).toBe(false);
		// A target with no identity answers for itself.
		expect(await status(TestPartition.at(deeper), partitionAt(deeper))).toBeNull();

		// A key request goes to the hash leaf of the key, so it does not split the root again.
		const leaf = await root.childOwning("k");
		expect(
			await repartition(root, "hash_split", { kind: "hash_leaf", hashKey: kb("k"), expectedPartitionId: root.ctx.partitionId }),
		).toEqual({ queued: false, ref: refOf(leaf.ctx), reason: "expected_partition_mismatch" });

		// The status action and fokosInspect give the origin and the size too.
		const page = (await inspect(root.stub, { what: ["repartition"] })).repartition;
		expect(page?.split.map((e) => e.repartition.origin)).toEqual(["admin", "admin"]);
		expect(page?.databaseSizeBytes).toBeGreaterThan(0);
	});

	it("stores no origin for an automatic split", async () => {
		const p = makePartition({ hashSplitConditions: { maxSizeMb: 1 } });
		await p.triggerHashSplit();
		const page = await callFokosRpc(p.stub, "status", { protocol: FOKOS_PROTOCOL_LEVEL });
		expect(page.split[0].repartition.origin).toBe("auto");
		expect(await status(p, partitionAt(p.ctx))).toMatchObject({ split: { origin: "auto" } });
	});

	it("promotes a key with no items, and refuses each repartition that the promotion blocks", async () => {
		const p = makePartition({ ns: CONTROLLED_NS });
		// No pass runs on its own, so the promotion stays before its cutover until the test drives it.
		await p.controlled.testRuntimeConfig({ fastPathDelayMs: 600_000, fallbackAlarmMs: 600_000 });
		const hot = { kind: "hash_leaf", hashKey: kb("hot") } as const;
		const queued = await repartition(p, "key_promotion", hot, { root: true });
		expect(queued).toMatchObject({ queued: true, ref: refOf(p.ctx), state: "queued" });
		const repartitionId = (queued as { repartitionId: string }).repartitionId;

		const [again, split, rangeSplit] = await Promise.all([
			repartition(p, "key_promotion", hot),
			repartition(p, "hash_split", partitionAt(p.ctx)),
			repartition(p, "range_split", { kind: "item_owner", hashKey: kb("hot"), sortKey: kb("s") }),
		]);
		expect(again).toMatchObject({ queued: false, reason: "already_promoted", repartitionId });
		expect(split).toEqual({ queued: false, ref: refOf(p.ctx), reason: "promotion_in_progress" });
		expect(rangeSplit).toMatchObject({ queued: false, ref: refOf(p.ctx), reason: "promotion_in_progress", repartitionId });
		expect(await repartition(p, "range_split", { kind: "item_owner", hashKey: kb("cold"), sortKey: kb("s") })).toEqual({
			queued: false,
			ref: refOf(p.ctx),
			reason: "not_promoted",
		});

		const rangeRoot = await p.awaitPromoted("hot");
		const leafStatus = await status(p, hot);
		expect(leafStatus).toMatchObject({
			ref: refOf(p.ctx),
			unfinishedPromotions: 0,
			promotion: { repartitionId, state: "cleaned", origin: "admin", rangeRoot: refOf(rangeRoot.ctx) },
		});
		expect(await status(p, { kind: "hash_leaf", hashKey: kb("cold") })).toMatchObject({ promotion: null });
		expect(await status(p, { kind: "item_owner", hashKey: kb("hot"), sortKey: kb("s") })).toMatchObject({
			ref: refOf(rangeRoot.ctx),
			interval: { kind: "range", start: null, end: null },
			depth: 0,
		});
		// A range split needs an item for each child.
		expect(await repartition(p, "range_split", { kind: "item_owner", hashKey: kb("hot"), sortKey: kb("s") })).toEqual({
			queued: false,
			ref: refOf(rangeRoot.ctx),
			reason: "fewer_items",
		});
		// The hash leaf forwards a range target to the range tree of a promotion after its cutover. A range
		// partition below a range leaf does not exist, and the range root of a routingHash with no promotion
		// does not exist.
		expect(await status(p, partitionAt(rangeRoot.ctx))).toMatchObject({ ref: refOf(rangeRoot.ctx) });
		const below = resolveRangePartitionContext(p.ctx, p.routingHashOf("hot"), { hk: kb("hot"), sk: kb("m") }, null);
		expect(await status(p, partitionAt(below))).toBeNull();
		expect(await status(p, partitionAt(resolveRangePartitionContext(p.ctx, p.routingHashOf("cold"), null, null)))).toBeNull();
	});

	it("forwards a range target only to a range partition that holds the whole target", async () => {
		const p = makePartition({ rangeSplitN: 3, rangeSplitConditions: { maxSizeMb: 1 } });
		await repartition(p, "key_promotion", { kind: "hash_leaf", hashKey: kb("alice") }, { root: true });
		const rangeRoot = await p.awaitPromoted("alice");
		const children = await rangeRoot.splitRange("sk");
		const bounds = (ctx: FokosDBRouteContext) => {
			const decoded = PartitionIdHelper.decode(PartitionIdHelper.partitionIdToBytes(ctx.partitionId));
			if (decoded.schema !== PartitionIdHelper.SCHEMA_RANGE_V1) {
				throw new Error(`${ctx.doName}: not a range partition`);
			}
			return decoded;
		};
		const [first, middle, last] = [
			children.find((c) => bounds(c.ctx).startBoundary === null),
			children.find((c) => bounds(c.ctx).startBoundary !== null && bounds(c.ctx).endBoundary !== null),
			children.find((c) => bounds(c.ctx).endBoundary === null),
		];
		if (!first || !middle || !last) {
			throw new Error("the range split did not make three children");
		}
		const range = (start: FokosDBRouteContext | null, end: FokosDBRouteContext | null) =>
			resolveRangePartitionContext(p.ctx, p.routingHashOf("alice"), start && bounds(start).startBoundary, end && bounds(end).endBoundary);
		// The hash leaf forwards each child target through the range root.
		for (const child of [first, middle, last]) {
			expect(await status(p, partitionAt(child.ctx))).toMatchObject({ ref: refOf(child.ctx), depth: 1 });
		}
		// A union of children is not a partition, also when a child below it starts or ends with it.
		expect(await status(p, partitionAt(range(null, middle.ctx)))).toBeNull();
		expect(await status(p, partitionAt(range(middle.ctx, null)))).toBeNull();
		expect(await status(rangeRoot, partitionAt(range(middle.ctx, null)))).toBeNull();
		expect(await started(middle.ctx)).toBe(true);
		expect(await started(range(null, middle.ctx))).toBe(false);
		expect(await started(range(middle.ctx, null))).toBe(false);
	});

	it("refuses a promotion while a split row exists, and answers the status of a child before its import ends", async () => {
		const p = makePartition({ ns: CONTROLLED_NS });
		// No pass runs on its own, so the split stays before its cutover until the test drives it.
		await p.controlled.testRuntimeConfig({ fastPathDelayMs: 600_000, fallbackAlarmMs: 600_000 });
		const split = await repartition(p, "hash_split", { kind: "hash_leaf", hashKey: kb("k") }, { root: true });
		expect(split).toMatchObject({ queued: true });
		expect(await repartition(p, "key_promotion", { kind: "hash_leaf", hashKey: kb("hot") })).toMatchObject({
			queued: false,
			reason: "split_in_progress",
			repartitionId: (split as { repartitionId: string }).repartitionId,
		});
		// A split row holds no routingHash, also when a key named the partition.
		const page = await callFokosRpc(p.stub, "status", { protocol: FOKOS_PROTOCOL_LEVEL });
		expect(page.split[0].repartition).toMatchObject({ kind: "hash_split", routingHash: null, origin: "admin" });
		// Before the cutover, the source owns the keys of its children, so a child is not a target. After
		// the cutover, the source forwards to the child. The child gives its import state, and it refuses a
		// repartition until its import ends.
		const child = resolveDescendantHashPartitionContext(p.ctx, [0]);
		expect(await status(p, partitionAt(child))).toBeNull();
		let childStatus = null;
		for (let pass = 0; childStatus === null && pass < 10; pass++) {
			await p.runDueWork();
			childStatus = await status(p, partitionAt(child));
		}
		expect(childStatus).toMatchObject({ ref: refOf(child), depth: 1, import: { source: refOf(p.ctx) } });
		await expect(repartition(p, "hash_split", partitionAt(child))).rejects.toThrow(fokosErrorWith("partition_migrating"));
		await p.awaitSplitCompleted();
	});

	it("refuses a target that does not match the kind, before it reads the partition", async () => {
		const p = makePartition();
		const item = { kind: "item_owner", hashKey: kb("k"), sortKey: kb("s") } as const;
		await expect(repartition(p, "hash_split", item, { root: true })).rejects.toThrow(fokosErrorWith("admin_repartition_invalid"));
		await expect(repartition(p, "key_promotion", partitionAt(p.ctx), { root: true })).rejects.toThrow(
			fokosErrorWith("admin_repartition_invalid"),
		);
		await expect(repartition(p, "range_split", partitionAt(p.ctx), { root: true })).rejects.toThrow(
			fokosErrorWith("admin_repartition_invalid"),
		);
	});

	it("answers the status behind the destroy fence, and refuses a request there", async () => {
		const p = makePartition();
		await callFokosRpc(p.stub, "prepareDestroy", { protocol: FOKOS_PROTOCOL_LEVEL, rootContext: p.ctx });
		expect(await status(p, partitionAt(p.ctx))).toMatchObject({ destroying: true, split: null });
		await expect(repartition(p, "hash_split", partitionAt(p.ctx))).rejects.toThrow(fokosErrorWith("partition_migrating"));
	});

	it("splits a coordinator root, and refuses a promotion of a coordinator", async () => {
		const ctx = testCoordinatorContext();
		const coordinator = { stub: testCoordinatorStubByName(ctx.doName), ctx };
		for (const origin of ["admin", "auto"] as const) {
			expect(
				await callFokosRpc(coordinator.stub, "requestRepartition", {
					protocol: FOKOS_PROTOCOL_LEVEL,
					target: refOf(ctx),
					rootContext: ctx,
					repartition: "key_promotion",
					at: { kind: "hash_leaf", hashKey: kb("token") },
					origin,
				}),
			).toEqual({ queued: false, ref: refOf(ctx), reason: "not_supported" });
		}
		expect(await status(coordinator, partitionAt(ctx))).toMatchObject({ unfinishedPromotions: 0, split: null });
		expect((await status(coordinator, partitionAt(ctx)))?.maxSizeBytes).toBeGreaterThan(0);
		expect(await repartition(coordinator, "hash_split", partitionAt(ctx))).toMatchObject({ queued: true, ref: refOf(ctx) });
		expect(await status(coordinator, partitionAt(ctx))).toMatchObject({ split: { kind: "hash_split", origin: "admin" } });
	});
});
