/**
 * A repartition by snapshot from end to end, on the fake snapshot API: production code runs the source and
 * the targets. `snapshotTestSettings` injects the faults.
 */
import { afterEach, beforeEach, describe, it, vi, type ExpectStatic } from "vitest";
import { FokosDB } from "../../src/client/db.js";
import type { FokosCopyChoice, FokosCopyMethod, FokosRepartitionStatus, RepartitionKind } from "../../src/protocol/sharding/control.js";
import type { FokosRuntimeConfigOverrides } from "../../src/sharding/runtime-config.js";
import { FOKOS_PROTOCOL_LEVEL } from "../../src/protocol/sharding/level.js";
import { callFokosRpc } from "../../src/sharding/client.js";
import { PartialRangeTopology } from "../../src/sharding/partial-range-topology.js";
import { FokosShardingStore } from "../../src/sharding/sharding-store.js";
import { refOf } from "../../src/sharding/route-context.js";
import { PartitionStore } from "../../src/shared/partition/partition-store.js";
import type { ScriptStep } from "../custom-ops.js";
import { fokosErrorWith } from "../errors-matchers.js";
import { fokosOf } from "../fokos-of.js";
import { selfCheckViolations } from "../inspect.js";
import { testNamespaces } from "../namespaces.js";
import { captureConsoleError, insertLock, kb, repartitionStatus, requestRepartition } from "../partition-do/helpers.js";
import { CUT_OVER, FINISHED, makePartition, TestPartition } from "../partition-do/partition-harness.js";
import { HOT, makeCase, makeSource, put } from "./cases.js";
import { on } from "./fork-harness.js";
import { restart, snapshotStub } from "./helpers.js";
import { configure, holdSnapshot, snapshotTestSettings, type SnapshotTestSettings } from "./snapshot-controls.js";

const WAIT = { timeout: 10_000, interval: 10 };
const PAUSED = { writesPaused: true };
/** A target with these settings deletes each foreign item before the cutover. */
const TRIM_ALL: FokosRuntimeConfigOverrides = { prepareTrimMaxBytes: 1e9, prepareTrimPercent: 100 };

beforeEach(() => {
	vi.spyOn(console, "log").mockImplementation(() => {});
});

afterEach(() => {
	snapshotTestSettings.clear();
	vi.restoreAllMocks();
});

/** The present instance of a partition. A restore restarts a target, and that breaks each older stub. */
function current(part: TestPartition): TestPartition {
	return TestPartition.at(part.ctx, snapshotStub(part.doName), part.rangeHashKey);
}

async function start(source: TestPartition, kind: RepartitionKind, copy?: FokosCopyChoice, hashKey = HOT): Promise<void> {
	const at =
		kind === "key_promotion"
			? ({ kind: "hash_leaf", hashKey: kb(hashKey) } as const)
			: ({ kind: "partition", ref: refOf(source.ctx) } as const);
	const { queued } = await requestRepartition(snapshotStub(source.doName), source.ctx, kind, at, copy);
	if (!queued) {
		throw new Error(`${kind} refused`);
	}
}

type View = { state: string; copy: FokosCopyMethod | null; copyStates: string[] };

/** The state of the split of `source`, or of the promotion of `hashKey`. */
async function view(source: TestPartition, hashKey?: string): Promise<View> {
	return await on(source.doName, (_i, state) => {
		const store = new FokosShardingStore(state.storage);
		const rows =
			hashKey === undefined
				? store.querySplitStatusRows()
				: store.queryPromotionStatusPage(null, 100).filter((r) => r.routingHash!.toHex() === source.routingHashOf(hashKey).toHex());
		return {
			state: rows[0].state,
			copy: rows[0].copy,
			copyStates: rows.map((r) => r.copyState!),
		};
	});
}

async function awaitState(expect: ExpectStatic, source: TestPartition, states: readonly string[], hashKey?: string): Promise<View> {
	return await vi.waitFor(async () => {
		const now = await view(source, hashKey);
		expect(states).toContain(now.state);
		return now;
	}, WAIT);
}

/** A source with some items, and a client of its table that does not send a refused call again. */
async function makeTable(keys = ["a", "b", "c", "d"], opts: { captureChanges?: true } = {}) {
	const tableName = `fork-source.${crypto.randomUUID()}`;
	const source = makeSource({ tableName, ...opts });
	for (const part of [source, ...source.hashChildren()]) {
		configure(part, {});
	}
	const db = new FokosDB({
		table: { name: tableName, rootTreesN: 1, hashSplitN: 2, coordinatorRootsN: 1 },
		namespaces: testNamespaces("SNAPSHOT_PARTITION_DO", undefined, opts.captureChanges && "MATERIALIZATION_DO"),
		rangeSplitN: 2,
		hashSplitConditions: { maxSizeMb: 100 },
		rangeSplitConditions: { maxSizeMb: 500 },
		partitionMigratingRetryDeadlineMs: 1,
		...opts,
	});
	for (const hk of keys) {
		await put(source, hk, "s", hk);
	}
	return { source, db, keys };
}

describe.each<RepartitionKind>(["hash_split", "range_split", "key_promotion"])("a %s by snapshot", (kind) => {
	it("moves each row to its owner, and deletes the copies of the other rows", async ({ expect }) => {
		const { source, keys, hashKey } = await makeCase(kind);
		configure(source, { runtimeConfig: { repartitionCopy: "snapshot" } });
		const before = await on(source.doName, (_i, s) =>
			[...s.storage.sql.exec(`SELECT hex(hk), hex(sk), v, data FROM items ORDER BY hk, sk`).raw<string[]>()].map((r) => r.join("/")),
		);
		const locksBefore = await on(
			source.doName,
			(_i, s) => [...s.storage.sql.exec(`SELECT hex(hk), hex(sk), transaction_id FROM pending_transactions`).raw()].length,
		);
		await start(source, kind);
		const done = await awaitState(expect, source, FINISHED, hashKey);
		expect(done.copy).toBe("snapshot");
		expect(new Set(done.copyStates)).toEqual(new Set(["ready"]));

		const targets =
			kind === "key_promotion" ? [current(source.rangeRoot(HOT))] : (await current(source).children()).map((child) => current(child));
		const moved: string[] = [];
		let locks = 0;
		for (const target of targets) {
			await vi.waitFor(async () => expect((await target.status()).trim).toBeNull(), WAIT);
			expect(await target.status()).toMatchObject({ role: "owner", import: null, split: null });
			expect(await selfCheckViolations(target.stub)).toEqual([]);
			await on(target.doName, (instance, s) => {
				const rows = [...s.storage.sql.exec(`SELECT hex(hk), hex(sk), v, data FROM items ORDER BY hk, sk`).raw<string[]>()];
				moved.push(...rows.map((r) => r.join("/")));
				locks += [...s.storage.sql.exec(`SELECT 1 FROM pending_transactions`)].length;
				const owns = fokosOf(instance).ownerCheck();
				for (const [hk, sk] of rows) {
					expect(owns({ hashKey: Uint8Array.fromHex(hk) as never, sortKey: Uint8Array.fromHex(sk) as never })).toBe(true);
				}
			});
		}
		const slice = kind === "key_promotion" ? before.filter((row) => row.startsWith(kb(HOT).toHex().toUpperCase())) : before;
		expect(moved.sort()).toEqual(slice.sort());
		expect(locks).toBe(kind === "key_promotion" ? 2 * 30 : locksBefore);

		// A read through the source gets to the new owner.
		for (const [hk, sk] of keys.slice(0, 5)) {
			expect(await current(source).get({ hashKey: kb(hk), sortKey: kb(sk) })).toMatchObject({ item: { data: `${hk}/${sk}` } });
		}
	});
});

describe("the tables of a subclass", () => {
	it("deletes the rows that an earlier split left on the source of a second split", async ({ expect }) => {
		const keys = Array.from({ length: 40 }, (_, i) => `k${i}`);
		const { source } = await makeTable(keys);
		await on(source.doName, (_i, { storage }) => {
			storage.sql.exec(`CREATE TABLE audit (hk TEXT PRIMARY KEY)`);
			keys.forEach((hk) => storage.sql.exec(`INSERT INTO audit VALUES (?)`, hk));
		});
		const auditOf = async (part: TestPartition) =>
			await on(part.doName, (_i, s) => [...s.storage.sql.exec(`SELECT hk FROM audit`).raw<string[]>()].map(([hk]) => hk).sort());
		const split = async (part: TestPartition) => {
			await start(part, "hash_split", "snapshot");
			await awaitState(expect, part, FINISHED);
			const children = (await current(part).children()).map(current);
			for (const child of children) {
				await vi.waitFor(async () => expect(await child.status()).toMatchObject({ import: null, trim: null }), WAIT);
			}
			return children;
		};

		// The class has no cleanup yet, so each child keeps all the rows.
		const [child] = await split(source);
		expect(await auditOf(child)).toEqual([...keys].sort());
		for (const grandchild of child.hashChildren()) {
			configure(grandchild, {
				trimStep: ({ owns }, { sql }) => {
					const foreign = [...sql.exec(`SELECT hk FROM audit`).raw<string[]>()].filter(([hk]) => !owns({ hashKey: hk, sortKey: "s" }));
					foreign.forEach(([hk]) => sql.exec(`DELETE FROM audit WHERE hk = ?`, hk));
					return null;
				},
			});
		}
		for (const grandchild of await split(child)) {
			const items = await on(grandchild.doName, (_i, s) => [...s.storage.sql.exec(`SELECT CAST(hk AS TEXT) FROM items`).raw<string[]>()]);
			expect(items.length).toBeGreaterThan(0);
			expect(await auditOf(grandchild)).toEqual(items.map(([hk]) => hk).sort());
		}
	});
});

describe("the write pause", () => {
	it("stops each write of a split, serves each read, and then the children take the writes", async ({ expect }) => {
		const { source, db, keys } = await makeTable();
		const coordinator = { v: 1, doName: "tc", idempotencyToken: "t" } as const;
		const locked = { hashKey: kb("a"), sortKey: kb("s") };
		const tx = { transactionId: crypto.randomUUID(), transactionTimestamp: (Date.now() + 1) * 1000 };
		const locks = [{ ...locked, opIndex: 0, operation: "put" as const, data: "tx", kind: "text" as const }];
		expect(await source.rpc.txPrepare(source.ctx, { ...tx, coordinator, items: locks })).toMatchObject({ outcome: "accepted" });
		const release = holdSnapshot(source);
		await start(source, "hash_split", "snapshot");
		await awaitState(expect, source, ["copying"]);

		const migrating = fokosErrorWith("partition_migrating", PAUSED);
		const update = [{ action: "set" as const, target: { ref: "data" as const, path: "$.v" }, value: { val: "u" } }];
		await expect(db.putItem({ hashKey: "b", sortKey: "s", data: "w" })).rejects.toThrow(migrating);
		await expect(db.updateItem({ hashKey: "b", sortKey: "s", update })).rejects.toThrow(migrating);
		await expect(db.deleteItem({ hashKey: "b", sortKey: "s" })).rejects.toThrow(migrating);
		await expect(db.transactWriteItems({ items: [{ hashKey: "b", sortKey: "s", operation: "put", data: "w" }] })).rejects.toMatchObject({
			code: "transaction_cancelled",
			results: [{ code: "partition_migrating" }],
		});
		const batch = await db.batchWriteItems({ items: [{ operation: "put", hashKey: "b", sortKey: "s", data: "w" }] });
		expect(batch.results).toMatchObject([{ outcome: "unprocessed" }]);
		for (const call of [
			() => source.rpc.txPrepare(source.ctx, { ...tx, transactionId: "other", coordinator, items: [{ ...locks[0], hashKey: kb("b") }] }),
			() => source.rpc.txCommit(source.ctx, { ...tx, items: [locked] }),
			() => source.rpc.txCancel(source.ctx, { ...tx, items: [locked] }),
		]) {
			await expect(call()).rejects.toThrow(migrating);
		}

		expect((await db.getItem({ hashKey: "b", sortKey: "s" })).item?.data).toBe("b");
		expect((await db.queryItems({ queries: [{ hashKey: "b" }] })).items).toHaveLength(1);
		expect((await db.scanItems({})).items).toHaveLength(keys.length);
		expect((await db.batchGetItems({ items: [{ hashKey: "b", sortKey: "s" }] })).items).toMatchObject([{ outcome: "ok" }]);
		const reads = {
			items: [
				{ hashKey: "b", sortKey: "s" },
				{ hashKey: "c", sortKey: "s" },
			],
		};
		expect((await db.transactGetItems(reads)).items.map((i) => i.item?.data)).toEqual(["b", "c"]);
		expect(
			(await source.rpc.txReadForTransaction(source.ctx, { transactionId: "r", items: [{ hashKey: kb("b"), sortKey: kb("s") }] })).items,
		).toHaveLength(1);

		await on(source.doName, (instance) => {
			const fokos = fokosOf(instance);
			expect(fokos.lifecycle()).toMatchObject({ role: "owner", writesPaused: true });
			expect(fokos.owns(locked)).toBe(true);
			expect(fokos.ownerCheck()(locked)).toBe(true);
			expect(fokos.writableCheck()(locked)).toBe(false);
		});
		expect(await current(source).status()).toMatchObject({
			role: "owner",
			split: { state: "copying", copy: "snapshot", children: [{ copyState: "none" }, { copyState: "none" }] },
		});

		release();
		await awaitState(expect, source, FINISHED);
		expect(await source.rpc.txCommit(source.ctx, { ...tx, items: [locked] })).toMatchObject({ outcome: "committed" });
		expect((await db.getItem({ hashKey: "a", sortKey: "s" })).item?.data).toBe("tx");
		await db.putItem({ hashKey: "b", sortKey: "s", data: "after" });
		expect((await db.getItem({ hashKey: "b", sortKey: "s" })).item).toMatchObject({ data: "after", version: 2 });
	});

	it("stops the writes of the promoted keys only, in requests and in the background", async ({ expect }) => {
		const { source, db } = await makeTable(["hot", "hot2", "b"], { captureChanges: true });
		const release = holdSnapshot(source);
		await start(source, "key_promotion", "snapshot", "hot");
		await awaitState(expect, source, ["copying"], "hot");
		// A second promotion can copy at the same time.
		await start(source, "key_promotion", "snapshot", "hot2");
		await awaitState(expect, source, ["copying"], "hot2");

		await db.putItem({ hashKey: "b", sortKey: "s", data: "open" });
		for (const hashKey of ["hot", "hot2"]) {
			await expect(db.putItem({ hashKey, sortKey: "s", data: "w" })).rejects.toThrow(fokosErrorWith("partition_migrating", PAUSED));
		}
		const batch = await db.batchWriteItems({
			items: [
				{ operation: "put", hashKey: "hot", sortKey: "s", data: "w" },
				{ operation: "put", hashKey: "b", sortKey: "s", data: "w" },
			],
		});
		// The two items are one part of the batch, and a part fails as a whole.
		expect(batch.results).toMatchObject([{ outcome: "unprocessed" }, { outcome: "unprocessed" }]);

		// A custom operation of an open key can write the other keys of the partition, but not a paused one.
		const custom = async (op: ScriptStep["op"], args: unknown) =>
			await source.rpc.apiCustom(source.ctx, {
				name: "script",
				route: { kind: "key", hashKey: kb("b"), sortKey: kb("s") },
				req: {
					steps: [
						{ op: "putItem", args: { hashKey: "b", sortKey: "s", data: "rolled back" } },
						{ op, args },
					],
				},
			});
		const hot = { hashKey: "hot", sortKey: "s" };
		const refused = fokosErrorWith("partition_migrating", PAUSED);
		await expect(custom("putItem", { ...hot, data: "w" })).rejects.toThrow(refused);
		await expect(custom("deleteItem", hot)).rejects.toThrow(refused);
		await expect(
			custom("updateItem", { ...hot, update: [{ action: "set", target: { ref: "data", path: "$.v" }, value: { val: 1 } }] }),
		).rejects.toThrow(refused);
		await expect(custom("batchWriteItems", { items: [{ ...hot, operation: "put", data: "w" }] })).rejects.toThrow(refused);
		expect(await custom("getItem", hot)).toMatchObject({ value: { results: [{}, { ok: { item: { data: "hot" } } }] } });
		await db.putItem({ hashKey: "b", sortKey: "s", data: "open" });

		// One transaction with a lock on a paused key and on another key, and no coordinator that knows it.
		await on(source.doName, async (instance, state) => {
			const createdAt = Date.now() - 60_000;
			const store = insertLock(state, "stale", { hashKey: "hot", sortKey: "s", createdAt });
			insertLock(state, "stale", { hashKey: "b", sortKey: "s", createdAt });
			state.storage.sql.exec(`UPDATE pending_tx_info SET next_recovery_at = 0`);
			state.storage.sql.exec(
				`INSERT OR REPLACE INTO materialization_outbox (routing_hash, hk, sk, revision, is_deleted, is_local_only, next_attempt_at)
				 VALUES (?, ?, ?, 1, 0, 1, 0)`,
				source.routingHashOf("hot"),
				kb("hot"),
				kb("s"),
			);
			await instance.alarm({ isRetry: false, retryCount: 0, scheduledTime: Date.now() });
			expect(store.listPendingTxKeys("stale").map((row) => new TextDecoder().decode(row.hk))).toEqual(["hot"]);
			const outbox = () => [...state.storage.sql.exec(`SELECT hk FROM materialization_outbox WHERE hk = ?`, kb("hot"))];
			await vi.waitFor(() => expect(store.dueOutboxRows(Date.now(), 10)).toEqual([]), WAIT);
			expect(outbox()).toHaveLength(1);
		});

		release();
		await awaitState(expect, source, FINISHED, "hot");
		await awaitState(expect, source, FINISHED, "hot2");
		// The new owner has the lock, and its own recovery resolves it.
		const root = current(source.rangeRoot("hot"));
		await on(root.doName, async (instance, state) => {
			state.storage.sql.exec(`UPDATE pending_tx_info SET next_recovery_at = 0`);
			await instance.alarm({ isRetry: false, retryCount: 0, scheduledTime: Date.now() });
			expect(new PartitionStore(state.storage).listPendingTxKeys("stale")).toEqual([]);
		});
		await db.putItem({ hashKey: "hot", sortKey: "s", data: "after" });
	});

	it("lets the background work of the other keys run, and keeps the rows of the promoted key", async ({ expect }) => {
		const { source, db } = await makeTable(["hot", "b"]);
		const items = [
			{ hashKey: kb("hot"), sortKey: kb("s") },
			{ hashKey: kb("b"), sortKey: kb("s") },
		];
		const tx = { transactionId: crypto.randomUUID(), transactionTimestamp: (Date.now() + 1) * 1000 };
		const prepared = await source.rpc.txPrepare(source.ctx, {
			...tx,
			coordinator: { v: 1, doName: "tc", idempotencyToken: "t" },
			items: items.map((key, opIndex) => ({ ...key, opIndex, operation: "put" as const, data: "tx", kind: "text" as const })),
		});
		expect(prepared).toMatchObject({ outcome: "accepted" });
		// Two expired rows, one of the promoted key.
		for (const hk of ["hot", "b"]) {
			await put(source, hk, "old", "old");
		}
		const release = holdSnapshot(source);
		await start(source, "key_promotion", "snapshot", "hot");
		await awaitState(expect, source, ["copying"], "hot");

		await on(source.doName, async (instance, { storage }) => {
			storage.sql.exec(`UPDATE items SET ttl_epoch_utc_seconds = 1 WHERE sk = ?`, kb("old"));
			await instance.alarm({ isRetry: false, retryCount: 0, scheduledTime: Date.now() });
			const old = () => [...storage.sql.exec(`SELECT CAST(hk AS TEXT) FROM items WHERE sk = ?`, kb("old")).raw<string[]>()].flat();
			await vi.waitFor(() => expect(old()).toEqual(["hot"]), WAIT);
		});
		expect(await source.rpc.txCommit(source.ctx, { ...tx, items: [items[1]] })).toMatchObject({ outcome: "committed" });

		release();
		await awaitState(expect, source, FINISHED, "hot");
		for (let i = 0; i < 2; i++) {
			expect(await source.rpc.txCommit(source.ctx, { ...tx, items })).toMatchObject({ outcome: "committed" });
		}
		for (const hashKey of ["hot", "b"]) {
			expect((await db.getItem({ hashKey, sortKey: "s" })).item).toMatchObject({ data: "tx", version: 2 });
		}
	});

	it("reads a key at the source when a Bloom hit names a range root that prepares its data", async ({ expect }) => {
		const { source, db } = await makeTable(["hot", "b"]);
		await on(source.doName, async (_i, state) => {
			// Each delete of a foreign item fails, so the range root stays in staging.
			state.storage.sql.exec(`CREATE TRIGGER hold BEFORE DELETE ON items BEGIN SELECT RAISE(ABORT, 'held'); END`);
			const bloom = PartialRangeTopology.create({ maxSizeBytes: 1024, errorRate: 0.01, initialCapacityN: 10 });
			bloom.learnPromotedRoutingHash(source.routingHashOf("hot"));
			await new FokosShardingStore(state.storage).putPromotionBloomUnconfirmed(bloom.toSnapshot());
		});
		await restart(source.doName);
		const root = source.rangeRoot("hot");
		configure(root, { runtimeConfig: TRIM_ALL });
		await start(source, "key_promotion", "snapshot", "hot");
		await vi.waitFor(async () => expect((await current(root).status()).import?.state).toBe("staging"), WAIT);

		const key = { hashKey: "hot", sortKey: "s" };
		expect((await db.getItem(key)).item?.data).toBe("hot");
		expect((await db.transactGetItems({ items: [key] })).items[0].item?.data).toBe("hot");
		expect((await view(source, "hot")).state).toBe("copying");
	});

	it("stops the copy when the source gets the destroy fence", async ({ expect }) => {
		const { source } = await makeTable();
		const release = holdSnapshot(source);
		await start(source, "hash_split", "snapshot");
		await awaitState(expect, source, ["copying"]);
		await callFokosRpc(snapshotStub(source.doName), "prepareDestroy", { protocol: FOKOS_PROTOCOL_LEVEL });
		release();
		await on(source.doName, async (instance) => await instance.alarm({ isRetry: false, retryCount: 0, scheduledTime: Date.now() }));
		expect(await view(source)).toMatchObject({ state: "copying", copyStates: ["none", "none"] });
	});

	it("continues after a restart of the source", async ({ expect }) => {
		const { source, db } = await makeTable();
		const release = holdSnapshot(source);
		await start(source, "hash_split", "snapshot");
		await awaitState(expect, source, ["copying"]);
		await restart(source.doName);
		await expect(db.putItem({ hashKey: "b", sortKey: "s", data: "w" })).rejects.toThrow(fokosErrorWith("partition_migrating", PAUSED));
		release();
		await awaitState(expect, source, FINISHED);
		await db.putItem({ hashKey: "b", sortKey: "s", data: "after" });
	});

	it("continues at a refused write when a restart of the source left a late alarm", async ({ expect }) => {
		const { source, db } = await makeTable();
		const release = holdSnapshot(source);
		await start(source, "hash_split", "snapshot");
		await awaitState(expect, source, ["copying"]);
		await on(source.doName, async (_i, state) => {
			await state.storage.setAlarm(Date.now() + 60_000);
			await state.storage.sync();
			state.abort("restart");
		}).catch(() => {});
		release();
		await expect(db.putItem({ hashKey: "b", sortKey: "s", data: "w" })).rejects.toThrow(fokosErrorWith("partition_migrating", PAUSED));
		await awaitState(expect, source, FINISHED);
	});
});

describe("the choice of the copy method", () => {
	const SMALL = { snapshotMinShare: 0, snapshotMinPages: 0 };
	it.each<[string, FokosRuntimeConfigOverrides, FokosCopyChoice | undefined, FokosCopyMethod]>([
		["the default setting", {}, undefined, "pages"],
		["the setting snapshot", { repartitionCopy: "snapshot" }, undefined, "snapshot"],
		["a request for pages over the setting snapshot", { repartitionCopy: "snapshot" }, "pages", "pages"],
		["a request for snapshot over the setting pages", { repartitionCopy: "pages" }, "snapshot", "snapshot"],
		["the setting auto and a small slice", { repartitionCopy: "auto" }, undefined, "pages"],
		["the setting auto and a slice above its limits", { repartitionCopy: "auto", ...SMALL }, undefined, "snapshot"],
		["a request for auto and a share below its limit", { ...SMALL, snapshotMinShare: 0.6 }, "auto", "pages"],
	])("%s", async (_name, runtimeConfig, copy, expected) => {
		const { source } = await makeTable(["a"]);
		configure(source, { runtimeConfig });
		await start(source, "hash_split", copy);
		await vi.waitFor(async () => {
			if ((await view(source)).copy !== expected) {
				throw new Error(`the plan has no copy ${expected}`);
			}
		}, WAIT);
	});

	it("compares the size of the promoted key for auto", async ({ expect }) => {
		const { source } = await makeTable(["small"]);
		for (let i = 0; i < 4; i++) {
			await put(source, "large", `s${i}`, "x".repeat(300_000));
		}
		configure(source, { runtimeConfig: { repartitionCopy: "auto", snapshotMinPages: 0, snapshotMinShare: 0.3 } });
		await start(source, "key_promotion", undefined, "small");
		await start(source, "key_promotion", undefined, "large");
		expect((await awaitState(expect, source, CUT_OVER, "small")).copy).toBe("pages");
		expect((await awaitState(expect, source, CUT_OVER, "large")).copy).toBe("snapshot");
	});

	it("moves to pages on a back-end that has the methods, but no snapshots", async ({ expect }) => {
		vi.spyOn(console, "error").mockImplementation(() => {});
		const source = makePartition();
		await put(source, "a", "s");
		const { queued } = await requestRepartition(
			source.stub,
			source.ctx,
			"hash_split",
			{ kind: "partition", ref: refOf(source.ctx) },
			"snapshot",
		);
		expect(queued).toBe(true);
		await source.awaitSplitCompleted();
		expect((await repartitionStatus(source.stub, source.ctx))?.split).toMatchObject({
			copy: "snapshot",
			children: [{ copyState: "pages" }, { copyState: "pages" }],
		});
	});
});

describe("the faults of a copy by snapshot", () => {
	let errors: ReturnType<typeof captureConsoleError>;
	beforeEach(() => {
		errors = captureConsoleError();
	});

	/** Splits a new source with `settings`, and checks the data and the copy states at the end. */
	async function split(
		expect: ExpectStatic,
		copyStates: string[],
		settings: SnapshotTestSettings,
		child: (source: TestPartition, children: TestPartition[]) => void = () => {},
		during: (source: TestPartition) => Promise<void> = async () => {},
	): Promise<FokosRepartitionStatus> {
		const { source, db, keys } = await makeTable();
		configure(source, settings);
		child(source, source.hashChildren());
		await start(source, "hash_split", "snapshot");
		await during(source);
		await awaitState(expect, source, FINISHED);
		for (const hashKey of keys) {
			expect((await db.getItem({ hashKey, sortKey: "s" })).item?.data).toBe(hashKey);
			await db.putItem({ hashKey, sortKey: "s", data: "after" });
		}
		const status = await current(source).status();
		expect(status.split!.children.map((c) => c.copyState)).toEqual(copyStates);
		return status;
	}

	const UNSUPPORTED = "This Durable Object's storage back-end does not implement point-in-time recovery.";

	it("uses pages for one target when its storage back-end has no snapshots", async ({ expect }) => {
		await split(expect, ["ready", "pages"], {}, (_source, [, second]) =>
			configure(second, { restore: () => Promise.reject(new Error(UNSUPPORTED)) }),
		);
	});

	it("commits the earlier writes and serves no other request while it takes the snapshot", async ({ expect }) => {
		const { source, db } = await makeTable(["hot", "b"]);
		const calls: string[] = [];
		const { promise: started, resolve } = Promise.withResolvers<void>();
		configure(source, {
			snapshot: async (take) => {
				calls.push("snapshot");
				resolve();
				await scheduler.wait(100);
				calls.push("end");
				return await take();
			},
		});
		await on(source.doName, (_i, { storage }) => {
			for (const name of ["sync", "getCurrentBookmark"] as const) {
				const original = storage[name].bind(storage) as () => Promise<never>;
				storage[name] = async () => {
					calls.push(name);
					return await original();
				};
			}
		});
		await start(source, "key_promotion", "snapshot", "hot");
		await started;
		await db.putItem({ hashKey: "b", sortKey: "s", data: "after" });
		calls.push("put");
		expect(calls.slice(0, 5)).toEqual(["sync", "getCurrentBookmark", "snapshot", "end", "put"]);
		await awaitState(expect, source, FINISHED, "hot");
	});

	it("does not restart the source when the snapshot fails", async ({ expect }) => {
		const { source } = await makeTable();
		const instance = await on(source.doName, (i) => i.instanceId);
		let calls = 0;
		configure(source, {
			snapshot: async () => {
				calls++;
				throw new Error("Network connection lost.");
			},
		});
		await start(source, "hash_split", "snapshot");
		await vi.waitFor(() => expect(calls).toBeGreaterThan(1), WAIT);
		expect(await on(source.doName, (i) => i.instanceId)).toBe(instance);
	});

	it("takes the snapshot again after an error", async ({ expect }) => {
		let calls = 0;
		await split(expect, ["ready", "ready"], {
			snapshot: async (take) => (++calls <= 2 ? await Promise.reject(new Error("Network connection lost.")) : await take()),
		});
		expect(calls).toBeGreaterThan(2);
	});

	it("starts each target after its restart, and does not wait for a retry", async ({ expect }) => {
		const { source } = await makeTable();
		configure(source, {
			runtimeConfig: { repartitionCopy: "snapshot", sourceRetryBaseMs: 600_000, sourceRetryMaxMs: 600_000 },
		});
		await start(source, "hash_split");
		expect((await awaitState(expect, source, FINISHED)).copyStates).toEqual(["ready", "ready"]);
	});

	it("uses pages after one snapshot call that gives no answer in time", async ({ expect }) => {
		let calls = 0;
		await split(expect, ["pages", "pages"], {
			snapshot: () => {
				calls++;
				return new Promise(() => {});
			},
			runtimeConfig: { forkCallTimeoutMs: 50 },
		});
		expect(calls).toBe(1);
	});

	it("asks for no second snapshot for the targets that the first step does not reach", async ({ expect }) => {
		const source = makeSource({ tableName: `fork-source.${crypto.randomUUID()}`, hashSplitN: 8 });
		[source, ...source.hashChildren()].forEach((part) => configure(part, {}));
		let calls = 0;
		configure(source, {
			snapshot: () => {
				calls++;
				return new Promise(() => {});
			},
			runtimeConfig: { forkCallTimeoutMs: 50 },
		});
		await put(source, "a", "s");
		await start(source, "hash_split", "snapshot");
		expect((await awaitState(expect, source, FINISHED)).copyStates).toEqual(Array(8).fill("pages"));
		expect(calls).toBe(1);
	});

	it("asks each target again soon when the answer at the deadline is lost", async ({ expect }) => {
		let lost = 0;
		const children: TestPartition[] = [];
		await split(
			expect,
			["ready", "ready"],
			{
				fokosRpc: async (action, run) =>
					action === "forkReady" ? await Promise.reject(new Error("Network connection lost.")) : await run(),
				runtimeConfig: { copyDeadlineMs: 1_000, forkCallTimeoutMs: 100, sourceRetryBaseMs: 600_000, sourceRetryMaxMs: 600_000 },
			},
			(source, targets) => {
				children.push(...targets);
				for (const target of targets) {
					configure(target, {
						fokosRpc: async (action, run) => {
							if (action === "fork" && Date.now() >= deadline && lost++ < 2) {
								throw new Error("Network connection lost.");
							}
							return await run();
						},
					});
				}
				const deadline = Date.now() + 1_000;
			},
		);
		expect(lost).toBeGreaterThan(2);
	});

	it("uses pages from the deadline when no snapshot succeeds", async ({ expect }) => {
		await split(expect, ["pages", "pages"], {
			snapshot: () => Promise.reject(new Error("Network connection lost.")),
			runtimeConfig: { copyDeadlineMs: 100 },
		});
	});

	it("schedules the restore again when it did not land", async ({ expect }) => {
		let restores = 0;
		await split(expect, ["ready", "ready"], {}, (_source, [first]) =>
			configure(first, { restore: async (schedule) => (++restores === 1 ? "lost" : await schedule()) }),
		);
		expect(restores).toBeGreaterThan(1);
	});

	it("uses pages from the deadline when no restore lands", async ({ expect }) => {
		await split(
			expect,
			["pages", "ready"],
			{},
			(_source, [first]) => configure(first, { restore: async () => "lost" }),
			async (source) => {
				await vi.waitFor(async () => expect((await view(source)).copyStates[1]).toBe("ready"), WAIT);
				configure(source, { runtimeConfig: { copyDeadlineMs: 0 } });
			},
		);
	});

	it("finds a prepared target when each message of it is lost", async ({ expect }) => {
		const actions: string[] = [];
		await split(expect, ["ready", "ready"], {
			fokosRpc: async (action, run) => {
				actions.push(action);
				return action === "forkReady" ? await Promise.reject(new Error("Network connection lost.")) : await run();
			},
		});
		expect(actions).toContain("migrationAck");
	});

	it("does not wait after the deadline for targets that did not prepare their data", async ({ expect }) => {
		const { source, db } = await makeTable();
		// The snapshot also has the trigger, so each target fails its first delete of a foreign item.
		await on(source.doName, (_i, state) => {
			state.storage.sql.exec(`CREATE TRIGGER hold BEFORE DELETE ON items BEGIN SELECT RAISE(ABORT, 'held'); END`);
		});
		source.hashChildren().forEach((child) => configure(child, { runtimeConfig: TRIM_ALL }));
		await start(source, "hash_split", "snapshot");
		for (const child of source.hashChildren()) {
			await vi.waitFor(async () => expect((await current(child).status()).import?.state).toBe("staging"), WAIT);
		}
		configure(source, { runtimeConfig: { copyDeadlineMs: 0 } });
		const { copyStates } = await awaitState(expect, source, CUT_OVER);
		expect(copyStates).toEqual(["restored", "restored"]);
		expect((await db.getItem({ hashKey: "a", sortKey: "s" })).item?.data).toBe("a");
		for (const { doName } of source.hashChildren()) {
			await on(doName, (_i, state) => void state.storage.sql.exec(`DROP TRIGGER hold`));
		}
		await awaitState(expect, source, FINISHED);
		await db.putItem({ hashKey: "a", sortKey: "s", data: "after" });
	});

	it("cuts over at the maximum time without a target that gives no answer", async ({ expect }) => {
		const { promise, resolve } = Promise.withResolvers<void>();
		const status = await split(
			expect,
			["scheduled", "ready"],
			{ runtimeConfig: { forkCallTimeoutMs: 50 } },
			(source, [first]) => {
				configure(first, {
					fokosRpc: async (action, run) => {
						if (action === "fork") {
							await promise;
						}
						return await run();
					},
				});
				configure(source, {
					fokosRpc: async (action, run) => {
						// The first pull of the target shows that the source cut over.
						if (action === "migrationPull") {
							resolve();
						}
						return await run();
					},
				});
			},
			async (source) => {
				await vi.waitFor(async () => expect((await view(source)).copyStates).toEqual(["scheduled", "ready"]), WAIT);
				configure(source, { runtimeConfig: { copyDeadlineMs: 0, copyHardMaxMs: 0 } });
			},
		);
		expect(status.split!.children[0].acknowledged).toBe(true);
		expect(errors.withMessage("fokos/repartition: the source cuts over with targets that gave no answer.")).toHaveLength(1);
	});
});
