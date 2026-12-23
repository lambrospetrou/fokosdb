/**
 * A repartition of a materialization partition by snapshot, on the fake snapshot API: production code runs the
 * source and the targets.
 */
import { runInDurableObject } from "cloudflare:test";
import { env } from "cloudflare:workers";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { FokosCopyChoice, RepartitionKind } from "../../src/protocol/sharding/control.js";
import type { LatestImage } from "../../src/protocol/fokosdb/materialization.js";
import type { FokosDBRouteContext } from "../../src/protocol/fokosdb/policy.js";
import type { FokosPartitionRef } from "../../src/protocol/sharding/route-context.js";
import { MaterializationStore } from "../../src/server/materialization/materialization-store.js";
import type { PushTargetBatch, PushTargetResult } from "../../src/server/materialization/targets.js";
import { baseTableName, materializationTableConfig } from "../../src/shared/partition-context.js";
import { KeyCodec } from "../../src/sharding/key-codec.js";
import { FokosRouter } from "../../src/sharding/router.js";
import { refOf } from "../../src/sharding/route-context.js";
import { fokosOf } from "../fokos-of.js";
import { captureConsoleError, kb, makeStub, repartitionStatus, requestRepartition } from "../partition-do/helpers.js";
import { FINISHED } from "../partition-do/partition-harness.js";
import { testRoutingHashSeedResolver } from "../routing-hash.js";
import { configure, holdSnapshot, snapshotTestSettings } from "./snapshot-controls.js";
import { pushSinks, type SnapshotMaterializationDO } from "./snapshot-materialization-do.js";

const WAIT = { timeout: 10_000, interval: 10 };
const FAR_MS = 4_000_000_000_000;
const HOT = "hot";
/** The producer of the exports of the tests. */
const PRODUCER_ID = "dd".repeat(32);
const GRANDPARENT_ID = "cc".repeat(32);

type Ctx = FokosDBRouteContext;
type Item = { hk: string; sk: string; revision?: number; deleted?: true };

beforeEach(() => {
	vi.spyOn(console, "log").mockImplementation(() => {});
	captureConsoleError();
});

afterEach(() => {
	snapshotTestSettings.clear();
	pushSinks.clear();
});

function stubOf(ctx: Ctx) {
	return env.SNAPSHOT_MATERIALIZATION_DO.getByName(ctx.doName);
}

/** Runs `fn` on the current instance. A restore restarts a target, and that breaks each older stub. */
async function on<T>(ctx: Ctx, fn: (instance: SnapshotMaterializationDO, state: DurableObjectState) => T | Promise<T>): Promise<T> {
	return await runInDurableObject(stubOf(ctx), fn);
}

/** The root of a new materialization group. */
function makeRoot(): Ctx {
	const { ctx: base } = makeStub({ captureChanges: true, nsMat: "SNAPSHOT_MATERIALIZATION_DO" });
	const { topology, rangeConfig, policy, policyVersion } = materializationTableConfig(
		{ topology: base.topology, rangeConfig: base.rangeConfig, policy: base.policy, policyVersion: base.policyVersion },
		base.policy.nsFp,
	);
	return new FokosRouter(topology, rangeConfig, policy, policyVersion, testRoutingHashSeedResolver).rootContext(kb("any"));
}

/** Sends images as an export of a base partition does. Returns the op index of each item that failed. */
async function apply(root: Ctx, items: Item[]): Promise<number[]> {
	const images = items.map(({ hk, sk, revision = 1, deleted }, opIndex): LatestImage => {
		const key = { opIndex, hashKey: kb(hk), sortKey: kb(sk), revision };
		return deleted ? { ...key, deleted } : { ...key, deleted: false, data: `${hk}/${sk}@${revision}`, kind: "text", ttlAt: null };
	});
	const { value } = await stubOf(root).applyLatestImages(root, { producerId: PRODUCER_ID, epoch: 1, ancestorFences: [], items: images });
	return value.failed.flatMap((failure: { opIndexes: number[] }) => failure.opIndexes);
}

async function repartition(source: Ctx, kind: RepartitionKind, copy: FokosCopyChoice): Promise<void> {
	const at =
		kind === "key_promotion" ? ({ kind: "hash_leaf", hashKey: kb(HOT) } as const) : ({ kind: "partition", ref: refOf(source) } as const);
	expect(await requestRepartition(stubOf(source), source, kind, at, copy)).toMatchObject({ queued: true });
}

/** The state of the split of `source`, or of the promotion of `HOT`, with its targets. */
async function statusOf(source: Ctx, kind: RepartitionKind) {
	const at = (ref: FokosPartitionRef): Ctx => ({ ...source, ...ref });
	if (kind === "key_promotion") {
		const { promotion } = (await repartitionStatus(stubOf(source), source, { kind: "hash_leaf", hashKey: kb(HOT) }))!;
		return { state: promotion!.state, copy: promotion!.copy, targets: [at(promotion!.rangeRoot)] };
	}
	const { split } = (await repartitionStatus(stubOf(source), source))!;
	return { state: split!.state, copy: split!.copy, targets: split!.children.map((child) => at(child.ref)) };
}

async function awaitState(source: Ctx, kind: RepartitionKind, states: readonly string[]) {
	return await vi.waitFor(async () => {
		const status = await statusOf(source, kind);
		expect(states).toContain(status.state);
		return status;
	}, WAIT);
}

async function query(ctx: Ctx, sql: string): Promise<Record<string, unknown>[]> {
	return await on(ctx, (_i, { storage }) =>
		storage.sql
			.exec(sql)
			.toArray()
			.map((row) => Object.fromEntries(Object.entries(row).map(([k, v]) => [k, v instanceof ArrayBuffer ? new Uint8Array(v).toHex() : v]))),
	);
}

/** A source for `kind` with items that the target got and items that it did not get, and rows in each other table. */
async function makeSource(kind: RepartitionKind): Promise<{ root: Ctx; source: Ctx }> {
	const root = makeRoot();
	let source = root;
	if (kind === "range_split") {
		await apply(root, [{ hk: HOT, sk: "s00" }]);
		await repartition(root, "key_promotion", "pages");
		source = (await awaitState(root, "key_promotion", ["cleaned"])).targets[0];
	}
	const items = Array.from({ length: 40 }, (_, i) => ({ hk: kind !== "range_split" && i % 2 === 0 ? `k${i}` : HOT, sk: `s${i + 10}` }));
	await apply(root, items.slice(0, 20));
	await vi.waitFor(async () => {
		const [{ cursor_seq, last }] = await query(
			source,
			`SELECT cursor_seq, (SELECT MAX(newest_seq) FROM latest_items) AS last FROM materialization_targets`,
		);
		expect(cursor_seq).toBe(last);
	}, WAIT);
	// The target refuses each later call, so the cursors and the fences do not move.
	pushSinks.set(baseTableName(root.topology), (batch) => batch.items.map(() => ({ outcome: "retry" })));
	await apply(root, items.slice(20));
	await apply(
		root,
		items.slice(12, 28).map((item, i) => ({ ...item, revision: 2, ...(i % 4 === 0 ? { deleted: true as const } : {}) })),
	);
	await on(source, (_i, { storage }) => {
		const store = new MaterializationStore(storage);
		storage.transactionSync(() => {
			for (const { item_id: id } of storage.sql.exec<{ item_id: number }>(`SELECT item_id FROM latest_items ORDER BY item_id`).toArray()) {
				if (id % 3 === 0) {
					store.recordTargetRetry("sink", id, FAR_MS, 1, 1, "down");
				} else if (id % 5 === 0) {
					store.recordTargetViolation("sink", id, "too_large");
				}
				store.addIndexKey("sink", id, { hk: kb(`gsi-${id}`), sk: KeyCodec.encodeOptional(undefined) });
			}
			storage.sql.exec(`INSERT INTO ancestor_fences VALUES ('sink', ?, 3, 1000000)`, GRANDPARENT_ID);
			store.raiseProducerEpoch("other", 9);
		});
	});
	return { root, source };
}

/** The rows of a partition that must not depend on the copy method. */
async function contentOf(ctx: Ctx, sourceId: string) {
	const linked = `(SELECT item_id FROM latest_items)`;
	return {
		items: await query(
			ctx,
			`SELECT item_id, base_hk, base_sk, revision, deleted_at_ms IS NULL AS live, newest_seq, item_bytes, data FROM latest_items`,
		),
		// A position at or below the cursor is done, and only the page copy leaves it out.
		positions: await query(ctx, `SELECT * FROM change_positions WHERE seq > (SELECT MIN(cursor_seq) FROM materialization_targets)`),
		retries: await query(
			ctx,
			`SELECT target_id, item_id, kind, not_before, attempts, last_error, kind = 'retry' AND is_inherited AS i FROM target_retry`,
		),
		indexKeys: await query(ctx, `SELECT item_id, target_id, index_hk FROM target_index_keys`),
		orphans: await query(
			ctx,
			`SELECT item_id FROM change_positions WHERE item_id NOT IN ${linked} UNION ALL SELECT item_id FROM target_retry WHERE item_id NOT IN ${linked}
			 UNION ALL SELECT item_id FROM target_index_keys WHERE item_id NOT IN ${linked}`,
		),
		shared: {
			cursors: await query(ctx, `SELECT target_id, kind, cursor_seq FROM materialization_targets`),
			fences: (await query(ctx, `SELECT ancestor_id FROM ancestor_fences`))
				.map((row) => (row.ancestor_id === sourceId ? "source" : String(row.ancestor_id)))
				.sort(),
			producers: await query(ctx, `SELECT * FROM producer_fences ORDER BY producer_id`),
			storedTargets: await on(ctx, (_i, { storage }) => new MaterializationStore(storage).storedTargets()),
		},
	};
}

/** Runs one repartition to its end. Returns its targets, and all the rows of the targets in one normal form. */
async function run(kind: RepartitionKind, copy: "pages" | "snapshot" | "fallback") {
	const { root, source } = await makeSource(kind);
	if (copy === "fallback") {
		configure(source, {
			snapshot: () => Promise.reject(new Error("This Durable Object's storage back-end does not implement snapshots.")),
		});
	}
	const cursor = async () => (await query(source, `SELECT cursor_seq FROM materialization_targets`))[0].cursor_seq;
	const cursorBefore = await cursor();
	await repartition(source, kind, copy === "pages" ? "pages" : "snapshot");
	const { targets, copy: used } = await awaitState(source, kind, kind === "key_promotion" ? ["cleaned"] : FINISHED);
	expect(used).toBe(copy === "pages" ? "pages" : "snapshot");
	const sourceId = stubOf(source).id.toString();
	const parts: Awaited<ReturnType<typeof contentOf>>[] = [];
	for (const target of targets) {
		await vi.waitFor(async () => expect(await repartitionStatus(stubOf(target), target)).toMatchObject({ import: null, trim: null }), WAIT);
		const part = await contentOf(target, sourceId);
		expect(part.items.length).toBeGreaterThan(0);
		expect(part.orphans).toEqual([]);
		expect(part.shared).toMatchObject({ cursors: [{ cursor_seq: cursorBefore }], fences: [GRANDPARENT_ID, "source"] });
		await on(target, (instance, { storage }) => {
			const owns = fokosOf(instance).ownerCheck();
			const keyOf = (hex: unknown) => Uint8Array.fromHex(hex as string) as never;
			expect(part.items.filter((item) => !owns({ hashKey: keyOf(item.base_hk), sortKey: keyOf(item.base_sk) }))).toEqual([]);
			const isRangeLeaf = () => kind !== "hash_split";
			const store = new MaterializationStore(storage, { promotionFloor: () => null, isRangeLeaf, logParams: () => ({}) });
			expect(store.itemStats.selfCheck()).toEqual([]);
			if (isRangeLeaf()) {
				const [{ n }] = storage.sql.exec<{ n: number }>(`SELECT SUM(item_count) AS n FROM item_stats`).toArray();
				expect(n).toBe(part.items.length);
			}
		});
		parts.push(part);
	}
	const sorted = (rows: Record<string, unknown>[]) => rows.map((row) => JSON.stringify(row)).sort();
	const content = {
		items: sorted(parts.flatMap((part) => part.items)),
		positions: sorted(parts.flatMap((part) => part.positions)),
		retries: sorted(parts.flatMap((part) => part.retries)),
		indexKeys: sorted(parts.flatMap((part) => part.indexKeys)),
		shared: parts.map((part) => part.shared),
	};
	return { root, source, targets, content };
}

describe.each<RepartitionKind>(["hash_split", "range_split", "key_promotion"])("a %s of a materialization partition", (kind) => {
	it("gives the same rows for a page copy, a snapshot, and a snapshot that failed, and then sends the open work", async () => {
		const { content: expected } = await run(kind, "pages");
		expect((await run(kind, "fallback")).content).toEqual(expected);
		const { root, source, targets, content } = await run(kind, "snapshot");
		expect(content).toEqual(expected);

		// Each target sends each item that its source did not send, and then drops the fences.
		const text = (hex: unknown) => String(KeyCodec.decode(Uint8Array.fromHex(hex as string) as never));
		const open = new Map<string, string[]>();
		for (const target of targets) {
			// While the sink refuses each call, the runner tries again, so it finds these rows.
			await on(target, (_i, { storage }) => void storage.sql.exec(`UPDATE target_retry SET not_before = 0`));
			const rows = await query(
				target,
				`SELECT base_hk, base_sk, revision FROM latest_items
				  WHERE newest_seq > (SELECT cursor_seq FROM materialization_targets) OR item_id IN (SELECT item_id FROM target_retry WHERE kind = 'retry')`,
			);
			open.set(
				stubOf(target).id.toString(),
				rows.map((row) => `${text(row.base_hk)}/${text(row.base_sk)}@${String(row.revision)}`),
			);
		}
		const sent = new Map([...open.keys()].map((id) => [id, new Set<string>()]));
		const fences = new Set<string>();
		pushSinks.set(baseTableName(root.topology), (batch) => {
			const items = sent.get(batch.producerId);
			if (items !== undefined) {
				batch.ancestorFences.forEach((fence) => fences.add(fence.ancestorId));
				batch.items.forEach((item) => items.add(`${String(item.baseHashKey)}/${String(item.baseSortKey)}@${item.revision}`));
			}
			return batch.items.map(() => ({ outcome: "applied" }));
		});
		for (const target of targets) {
			const id = stubOf(target).id.toString();
			await vi.waitFor(async () => {
				expect([...sent.get(id)!].sort()).toEqual(open.get(id)!.sort());
				expect(await query(target, `SELECT 1 FROM ancestor_fences`)).toEqual([]);
			}, WAIT);
		}
		expect(fences).toEqual(new Set([GRANDPARENT_ID, stubOf(source).id.toString()]));
	});
});

describe("the write pause of a materialization partition", () => {
	it.each<RepartitionKind>(["hash_split", "key_promotion"])("sends nothing and discards each answer in the pause of a %s", async (kind) => {
		const root = makeRoot();
		const calls: PushTargetBatch[] = [];
		const { promise: gate, resolve: answer } = Promise.withResolvers<void>();
		pushSinks.set(baseTableName(root.topology), async (batch): Promise<PushTargetResult[]> => {
			calls.push(batch);
			if (calls.length === 1) {
				await gate;
			}
			return batch.items.map(() => ({ outcome: "applied" }));
		});
		const cold = Array.from({ length: 8 }, (_, i) => ({ hk: `cold${i}`, sk: "s" }));
		expect(await apply(root, [{ hk: HOT, sk: "s" }, ...cold])).toEqual([]);
		await vi.waitFor(() => expect(calls).toHaveLength(1), WAIT);

		const release = holdSnapshot(root);
		await repartition(root, kind, "snapshot");
		await awaitState(root, kind, ["copying"]);
		expect(await apply(root, [{ hk: HOT, sk: "s", revision: 2 }])).toEqual([0]);
		expect(await apply(root, [{ hk: "cold0", sk: "s", revision: 2 }])).toEqual(kind === "hash_split" ? [0] : []);
		answer();
		// Longer than the wait of each worker and of the alarm.
		await scheduler.wait(200);
		expect(calls).toHaveLength(1);
		expect(await query(root, `SELECT cursor_seq, epoch, is_batch_open FROM materialization_targets`)).toEqual([
			{ cursor_seq: 0, epoch: 2, is_batch_open: 1 },
		]);

		release();
		const { targets } = await awaitState(root, kind, FINISHED);
		const owners = [...targets, ...(kind === "key_promotion" ? [root] : [])].map((ctx) => stubOf(ctx).id.toString());
		await vi.waitFor(() => {
			const sent = calls.slice(1).flatMap((batch) => batch.items.map((item) => String(item.baseHashKey)));
			expect(new Set(sent)).toEqual(new Set([HOT, ...cold.map((item) => item.hk)]));
		}, WAIT);
		// A receiver of a call after the pause rejects the call from before it, which has the epoch 1.
		const rootId = stubOf(root).id.toString();
		for (const batch of calls.slice(1)) {
			expect(owners).toContain(batch.producerId);
			if (batch.producerId === rootId) {
				expect(batch.epoch).toBeGreaterThan(1);
			} else if (batch.items.some((item) => item.revision === 1)) {
				expect(batch.ancestorFences).toEqual([{ ancestorId: rootId, minEpoch: 2 }]);
			}
		}
		// The producer sends the refused image again, and the target of the key takes it.
		expect(await apply(root, [{ hk: HOT, sk: "s", revision: 2 }])).toEqual([]);
	});
});
