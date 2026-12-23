/**
 * The target side of a repartition by snapshot, on the fake snapshot API: the restore, the prepare steps,
 * the cutover, and the background trim. `fork-harness.ts` takes the place of the source side.
 */
import { afterEach, describe, it, vi } from "vitest";
import type { RepartitionKind } from "../../src/protocol/sharding/control.js";
import { FOKOS_PROTOCOL_LEVEL } from "../../src/protocol/sharding/level.js";
import { PartitionStore, type ItemLinkId, type PendingTxItem } from "../../src/shared/partition/partition-store.js";
import type { FokosRuntimeConfigOverrides } from "../../src/sharding/runtime-config.js";
import { FOKOS_KV_KEYS, FokosShardingStore } from "../../src/sharding/sharding-store.js";
import { refOf } from "../../src/sharding/route-context.js";
import { selfCheckViolations } from "../inspect.js";
import { kb, makeStub, requestRepartition, type PartitionOptions } from "../partition-do/helpers.js";
import { drainUntil, TestPartition } from "../partition-do/partition-harness.js";
import { Fork, on, type ForkTarget } from "./fork-harness.js";
import { errorOf, restart, snapshotStub } from "./helpers.js";
import { fokosOf } from "../fokos-of.js";
import { snapshotTestSettings } from "./snapshot-partition-do.js";

const FAR_MS = 4_000_000_000_000;
const HOT = "hot";

afterEach(() => {
	snapshotTestSettings.clear();
});

function makeSource(opts?: PartitionOptions): TestPartition {
	const { ctx, stub } = makeStub({ ns: "SNAPSHOT_PARTITION_DO", ...opts });
	return TestPartition.at(ctx, stub);
}

function configure(target: ForkTarget, runtimeConfig: FokosRuntimeConfigOverrides): void {
	snapshotTestSettings.set(target.ctx.doName, { ...snapshotTestSettings.get(target.ctx.doName), runtimeConfig });
}

async function put(part: TestPartition, hashKey: string, sortKey: string, data = `${hashKey}/${sortKey}`): Promise<void> {
	await part.put({ hashKey: kb(hashKey), sortKey: kb(sortKey), data, kind: "text" });
}

function lock(part: TestPartition, hashKey: string, sortKey: string, transactionId: string, guarded = false): PendingTxItem {
	return {
		routingHash: part.routingHashOf(hashKey),
		hk: kb(hashKey),
		sk: kb(sortKey),
		transaction_id: transactionId,
		transaction_ts: 5,
		coordinator_json: JSON.stringify({ doName: "tc", idempotencyToken: transactionId }),
		created_at: Date.now(),
		guarded_at: guarded ? Date.now() : null,
		next_recovery_at: FAR_MS,
		operation: "put",
		op_list: [[0, "put"]],
		data: "locked",
		kind: "text",
		ttl_epoch_utc_seconds: null,
	};
}

/** Gives `source` rows in each table that the `fix` phase changes, for `keys`. */
async function addSmallTableRows(source: TestPartition, keys: readonly (readonly [string, string])[]): Promise<void> {
	// The exports of the writes above must not change the outbox during the test.
	await drainUntil(
		[source],
		async () => await on(source.doName, (_i, s) => [...s.storage.sql.exec(`SELECT 1 FROM materialization_outbox`)].length === 0),
		"the outbox to drain",
	);
	await on(source.doName, (_i, state) => {
		const store = new PartitionStore(state.storage);
		state.storage.transactionSync(() => {
			keys.forEach(([hk, sk], i) => {
				store.insertPendingLock(lock(source, hk, sk, `own-${i}`, i % 3 === 0));
				// One transaction that has a lock on each key, so each target keeps a part of it.
				store.insertPendingLock(lock(source, hk, sk, "shared"));
				state.storage.sql.exec(
					`INSERT INTO materialization_outbox (routing_hash, hk, sk, revision, is_deleted, is_local_only, next_attempt_at)
					 VALUES (?, ?, ?, 7, 0, 1, ?)`,
					source.routingHashOf(hk),
					kb(hk),
					kb(sk),
					FAR_MS,
				);
			});
			state.storage.sql.exec(`UPDATE materialization_export_state SET epoch = 5, is_call_open = 1`);
			state.storage.sql.exec(`INSERT INTO ancestor_fences (ancestor_id, min_epoch, until_id) VALUES ('grandparent', 3, 1000000)`);
			store.raiseProducerEpoch("producer", 9);
			store.bumpMaxDeleteTxOrderTs(1234);
		});
	});
}

type Case = { source: TestPartition; keys: [string, string][]; hashKey?: string };

async function makeCase(kind: RepartitionKind): Promise<Case> {
	const root = makeSource({ captureChanges: true });
	const keys: [string, string][] = [];
	const others = Array.from({ length: 24 }, (_, i) => `k${i}`);
	if (kind === "range_split") {
		await put(root, HOT, "s000");
		await root.promote(HOT);
		const range = await root.awaitPromoted(HOT);
		const source = TestPartition.at(range.ctx, snapshotStub(range.doName), HOT);
		for (let i = 0; i < 40; i++) {
			const sk = `s${String(i).padStart(3, "0")}`;
			await put(source, HOT, sk);
			keys.push([HOT, sk]);
		}
		await addSmallTableRows(source, keys);
		return { source, keys };
	}
	for (const hk of others) {
		await put(root, hk, "a");
		await put(root, hk, "b", "x".repeat(5_000));
		keys.push([hk, "a"]);
	}
	for (let i = 0; i < 30; i++) {
		await put(root, HOT, `s${i}`);
		keys.push([HOT, `s${i}`]);
	}
	await addSmallTableRows(root, keys);
	return { source: root, keys, ...(kind === "key_promotion" ? { hashKey: HOT } : {}) };
}

describe.each<RepartitionKind>(["hash_split", "range_split", "key_promotion"])("a target of a %s by snapshot", (kind) => {
	it("has the same rows as after a page copy, and serves its slice after the cutover", async ({ expect }) => {
		const { source, hashKey, keys } = await makeCase(kind);
		const fork = await Fork.start(source, kind, hashKey);
		const snapshot = await fork.snapshot();
		const paged = await Promise.all(fork.targets.map((t) => fork.pageCopyOf(t)));

		for (const [i, target] of fork.targets.entries()) {
			// Small steps, and no headroom, so the background trim deletes each foreign row.
			configure(target, { prepareTrimMaxBytes: 0, prepareStepRows: 7, trimStepRows: 5, fastPathDelayMs: 1 });
			expect(await target.schedule(snapshot)).toBe("restarted");
			expect(await target.status()).toBe("restored");
			await target.awaitPrepared();
			expect(await target.status()).toBe("ready");

			const { items: _items, facts: _facts, ...prepared } = await target.content();
			const { items: _pagedItems, facts: _pagedFacts, ...expected } = paged[i];
			expect(prepared).toEqual(expected);

			// The source did not cut over, so the push of the target does not end the staging.
			await target.part.runDueWork();
			expect((await target.records()).record?.state).toBe("staging");
		}

		await fork.cutover();
		for (const target of fork.targets) {
			const [hashKey, sortKey] = await on(target.ctx.doName, (instance) => {
				return keys.find(([hk, sk]) => fokosOf(instance).owns({ hashKey: kb(hk), sortKey: kb(sk) }))!;
			});
			// In staging, a read goes to the source and a write is refused.
			expect(await target.part.get({ hashKey: kb(hashKey), sortKey: kb(sortKey) })).toMatchObject({
				item: { data: `${hashKey}/${sortKey}` },
			});
			expect(await errorOf(put(target.part, hashKey, sortKey))).toMatch(/split in progress/);
		}
		for (const [i, target] of fork.targets.entries()) {
			// The acknowledgement of an earlier target wakes the source, which can send this action first.
			await target.startImport();
			const { record } = await target.records();
			expect(record).toMatchObject({ copy: "snapshot", prepare: null });
			expect(["imported", "active"]).toContain(record!.state);
			const deletionsBefore = await on(target.ctx.doName, (_n, s) => new PartitionStore(s.storage).getDeletionMetadata());
			await target.awaitTrimmed(async () => {
				expect(await selfCheckViolations(target.part.stub)).toEqual([]);
			});
			const { items, facts } = await target.content();
			expect(items).toEqual(paged[i].items);
			expect(facts).toEqual(paged[i].facts);
			// The trim is not a delete of the user.
			expect(await on(target.ctx.doName, (_n, s) => new PartitionStore(s.storage).getDeletionMetadata())).toEqual(deletionsBefore);
			expect(await target.part.status()).toMatchObject({ split: null, role: "owner", ref: refOf(target.ctx) });
		}
		await source.runDueWork();
		if (kind === "key_promotion") {
			await source.awaitPromotion(HOT, ["completed", "cleaned"], { drive: fork.targets.map((t) => t.part) });
			await put(source, HOT, "new", "after");
			expect(await source.get({ hashKey: kb(HOT), sortKey: kb("new") })).toMatchObject({ item: { data: "after" } });
		} else {
			await drainUntil(
				fork.targets.map((t) => t.part),
				async () => ["completed", "cleaned"].includes((await source.status()).split!.state),
				"the acknowledgements",
			);
		}
	});
});

/** A source with `count` hash keys, and its snapshot split in `copying`. */
async function startHashSplit(count = 12, opts?: PartitionOptions) {
	const source = makeSource(opts);
	for (let i = 0; i < count; i++) {
		await put(source, `k${i}`, "s", "x".repeat(2_000));
	}
	const fork = await Fork.start(source, "hash_split");
	return { source, fork, target: fork.targets[0] };
}

describe("the prepare steps and the trim", () => {
	it("deletes no item before the cutover when the target is far below its size limit", async ({ expect }) => {
		const { fork, target } = await startHashSplit();
		configure(target, { prepareTrimMaxBytes: 1e9, prepareTrimPercent: 20 });
		await target.schedule(await fork.snapshot());
		await target.awaitPrepared();
		expect(await on(target.ctx.doName, (_i, s) => [...s.storage.sql.exec(`SELECT 1 FROM items`)].length)).toBe(12);
	});

	it("stops the headroom at its limit, and does not split or promote before the trim ends", async ({ expect }) => {
		const { source, fork, target } = await startHashSplit(200, { hashSplitConditions: { maxSizeMb: 2 } });
		// The source is above its size limit.
		await on(source.doName, (_i, { storage }) => {
			storage.sql.exec(`CREATE TABLE ballast (data BLOB)`);
			storage.sql.exec(`INSERT INTO ballast VALUES (zeroblob(2100000))`);
		});
		configure(target, { prepareTrimMaxBytes: 20_000, prepareStepRows: 10, trimStepRows: 10 });
		await target.schedule(await fork.snapshot());
		await target.awaitPrepared();
		const { trim } = await target.records();
		const size = await on(target.ctx.doName, (_i, s) => s.storage.sql.databaseSize);
		expect(trim!.startSize - size).toBeGreaterThanOrEqual(20_000);
		// One step deletes about 20 KB, and at most a few pages stay partly filled.
		expect(trim!.startSize - size).toBeLessThan(100_000);
		await on(target.ctx.doName, (_i, s) => void s.storage.sql.exec(`DROP TABLE ballast`));

		await fork.cutover();
		await target.startImport();
		const refused = await requestRepartition(snapshotStub(target.ctx.doName), target.ctx, "hash_split", {
			kind: "partition",
			ref: refOf(target.ctx),
		});
		expect(refused).toMatchObject({ queued: false, reason: "trim_in_progress" });
		await target.awaitTrimmed();
		expect((await target.part.status()).split).toBeNull();
		const after = await requestRepartition(snapshotStub(target.ctx.doName), target.ctx, "hash_split", {
			kind: "partition",
			ref: refOf(target.ctx),
		});
		expect(after.queued).toBe(true);
	});

	it("evaluates the split when the trim ends", async ({ expect }) => {
		const { fork, target } = await startHashSplit(40, { hashSplitConditions: { maxSizeMb: 1 } });
		await target.schedule(await fork.snapshot());
		await target.awaitPrepared();
		await fork.cutover();
		// The limit is now below the size of the slice, so the decision at the end of the trim is a split.
		await on(target.ctx.doName, (_i, state) => {
			const store = new FokosShardingStore(state.storage);
			const policy = store.getPolicy<{ hashSplitConditions: { maxSizeMb: number } }>()!;
			store.putPolicy({
				...policy,
				policyVersion: policy.policyVersion + 1,
				policy: { ...policy.policy, hashSplitConditions: { ...policy.policy.hashSplitConditions, maxSizeMb: 0.01 } },
			});
		});
		await restart(target.ctx.doName);
		await target.startImport();
		await target.awaitTrimmed();
		// The decision follows the end of the trim.
		await vi.waitFor(async () => expect((await target.part.status()).split).not.toBeNull());
	});

	it("keeps the finished promotions of its slice only, and deletes their rows", async ({ expect }) => {
		const source = makeSource();
		const promoted = ["p0", "p1", "p2", "p3", "p4", "p5"];
		for (const hk of promoted) {
			await put(source, hk, "s");
			await source.promote(hk);
			await source.awaitPromoted(hk);
		}
		await put(source, "plain", "s");
		// A completed promotion still has its rows on the source.
		await on(source.doName, (_i, state) => {
			state.storage.sql.exec(`UPDATE fokos_repartitions SET state = 'completed', next_attempt_at = ?`, FAR_MS);
			const store = new PartitionStore(state.storage);
			promoted.forEach((hk, i) =>
				store.insertItemIfAbsent({
					routingHash: source.routingHashOf(hk),
					item_id: (1_000 + i) as ItemLinkId,
					hk: kb(hk),
					sk: kb("s"),
					data: "old",
					kind: "text",
					ttl_epoch_utc_seconds: null,
					v: 1,
					last_read_ts: 0,
					last_write_ts: 0,
				}),
			);
		});
		const fork = await Fork.start(source, "hash_split");
		const snapshot = await fork.snapshot();
		const paged = await Promise.all(fork.targets.map((t) => fork.pageCopyOf(t)));
		const kept: string[] = [];
		for (const target of fork.targets) {
			await target.schedule(snapshot);
			await target.awaitPrepared();
			const rows = await on(target.ctx.doName, (_i, state) => {
				const store = new FokosShardingStore(state.storage);
				return {
					promotions: store.queryPromotionStatusPage(null, 100),
					overrides: promoted.filter((hk) => store.routeOverrideFor(source.routingHashOf(hk)) !== undefined),
				};
			});
			expect(rows.promotions.map((p) => [p.state, p.initialization, p.acknowledged])).toEqual(
				rows.overrides.map(() => ["cleaned", "initialized", true]),
			);
			kept.push(...rows.overrides);
		}
		expect(kept.sort()).toEqual(promoted);
		await fork.cutover();
		for (const [i, target] of fork.targets.entries()) {
			await target.startImport();
			await target.awaitTrimmed();
			expect((await target.content()).items).toEqual(paged[i].items);
		}
	});

	it("drops the other promotions of its source, also an unfinished one", async ({ expect }) => {
		const source = makeSource();
		await put(source, HOT, "s");
		await put(source, "done", "s");
		await put(source, "waiting", "s");
		await source.promote("done");
		await source.awaitPromoted("done");
		const fork = await Fork.start(source, "key_promotion", HOT);
		// The source queues this promotion while the targets of the first one copy.
		await source.promote("waiting");
		const inSource = await on(source.doName, (_i, s) => new FokosShardingStore(s.storage).queryPromotionStatusPage(null, 100));
		expect(inSource).toHaveLength(3);
		const [target] = fork.targets;
		await target.schedule(await fork.snapshot());
		await target.awaitPrepared();
		await fork.cutover();
		await target.startImport();
		await target.awaitTrimmed();
		expect(await on(target.ctx.doName, (_i, s) => new FokosShardingStore(s.storage).queryPromotionStatusPage(null, 100))).toEqual([]);
		expect((await target.content()).items).toHaveLength(1);
		await put(target.part, HOT, "s2");
	});

	it("divides the one bucket of a promoted key while it takes writes, and after the trim", async ({ expect }) => {
		const source = makeSource();
		await put(source, HOT, "a");
		await put(source, "other", "a");
		const count = 13_000;
		await on(source.doName, (_i, state) => {
			const store = new PartitionStore(state.storage);
			const routingHash = source.routingHashOf(HOT);
			state.storage.transactionSync(() => {
				const added = Array.from({ length: count }, (_, i) => {
					const row = { routingHash, hk: kb(HOT), sk: kb(`s${String(i).padStart(6, "0")}`) };
					const facts = store.insertItemIfAbsent({
						...row,
						item_id: (10_000 + i) as ItemLinkId,
						data: "v",
						kind: "text",
						ttl_epoch_utc_seconds: null,
						v: 1,
						last_read_ts: 0,
						last_write_ts: 0,
					})!;
					return { ...row, facts };
				});
				store.itemStats.addRows(added);
			});
		});
		const fork = await Fork.start(source, "key_promotion", HOT);
		const [target] = fork.targets;
		configure(target, { prepareTrimMaxBytes: 0, trimStepRows: 2_048, fastPathDelayMs: 1 });
		await target.schedule(await fork.snapshot());
		await target.awaitPrepared();
		const buckets = async () =>
			await on(target.ctx.doName, (_i, state) =>
				new PartitionStore(state.storage, { isRangeLeaf: () => true }).itemStats
					.buckets(source.routingHashOf(HOT), null)
					.map((b) => b.facts.itemCount),
			);
		expect(await buckets()).toEqual([count + 1]);
		await fork.cutover();
		await target.startImport();
		await put(target.part, HOT, "z");
		await target.awaitTrimmed(async () => expect(await selfCheckViolations(target.part.stub)).toEqual([]));
		const end = await buckets();
		expect(Math.max(...end)).toBeLessThanOrEqual(4_096);
		expect(end.reduce((a, b) => a + b, 0)).toBe(count + 2);
	});
});

describe("a partition that restored no snapshot", () => {
	it("reads no trim record for a write or for a pass", async ({ expect }) => {
		const source = makeSource();
		await put(source, "k", "a");
		await source.runDueWork();
		const keys = await on(source.doName, async (instance, state) => {
			const get = vi.spyOn(state.storage.kv, "get");
			await instance.apiPutItem(source.ctx, { hashKey: kb("k"), sortKey: kb("b"), data: "v", kind: "text" });
			await fokosOf(instance).runDueWork();
			return get.mock.calls.map(([key]) => key);
		});
		expect(keys).toContain(FOKOS_KV_KEYS.JOBS);
		expect(keys).not.toContain(FOKOS_KV_KEYS.TRIM);
		// The deadlines of the import and of its acknowledgement read the import record, one time each.
		expect(keys.filter((key) => key === FOKOS_KV_KEYS.IMPORT).length).toBeLessThanOrEqual(4);
	});
});

describe("the fork action", () => {
	it("completes when the source cuts over first, and when the startImport action is lost", async ({ expect }) => {
		const { fork, target } = await startHashSplit();
		const snapshot = await fork.snapshot();
		const lost = fork.targets[1];
		configure(lost, { notCutOverRetryMs: 1 });
		await lost.schedule(snapshot);
		await lost.awaitPrepared();
		await target.schedule(snapshot);
		await fork.cutover();
		// The target is not prepared, so it does not become an owner. It gets the cutover from its own push.
		await target.startImport();
		expect((await target.records()).record?.state).toBe("staging");
		await drainUntil([target.part], async () => (await target.part.status()).import === null, "the import to end");
		expect((await target.records()).record).toMatchObject({ state: "active", copy: "snapshot" });
		// This target was prepared before the cutover, and nothing told it. Its own push asks again.
		await drainUntil([lost.part], async () => (await lost.part.status()).import === null, "the import to end");
		expect((await lost.records()).record).toMatchObject({ state: "active", copy: "snapshot" });
	});

	it("changes to the page copy for a final status, and never restores after it", async ({ expect }) => {
		const { fork, target } = await startHashSplit();
		const snapshot = await fork.snapshot();
		expect(await target.status()).toBe("not_landed");
		expect(await target.status(true)).toBe("pages");
		expect(await target.schedule(snapshot)).toBe("pages");
		await fork.cutover();
		await target.startImport();
		await drainUntil([target.part], async () => (await target.part.status()).import === null, "the page import");
		expect((await target.records()).record).toMatchObject({ state: "active", copy: "pages" });
		expect(await target.status()).toBe("pages");
	});

	it("restores a target whose DO name is longer than the names that the platform gives to a DO", async ({ expect }) => {
		const hashKey = "h".repeat(1_000);
		const root = makeSource();
		await put(root, hashKey, "s0");
		await root.promote(hashKey);
		const range = await root.awaitPromoted(hashKey);
		const source = TestPartition.at(range.ctx, snapshotStub(range.doName), hashKey);
		for (let i = 1; i < 10; i++) {
			await put(source, hashKey, `s${i}`);
		}
		const fork = await Fork.start(source, "range_split");
		const snapshot = await fork.snapshot();
		for (const target of fork.targets) {
			expect(target.ctx.doName.length).toBeGreaterThan(1_024);
			expect(await target.schedule(snapshot)).toBe("restarted");
			expect(await target.status()).toBe("restored");
		}
	});

	it("does not restore after startImport", async ({ expect }) => {
		const { fork, target } = await startHashSplit();
		const snapshot = await fork.snapshot();
		await fork.cutover();
		await target.startImport();
		expect(await target.schedule(snapshot)).toBe("pages");
	});

	it("uses the page copy when the back-end has no snapshots", async ({ expect }) => {
		const { fork, target } = await startHashSplit();
		snapshotTestSettings.set(target.ctx.doName, {
			restore: () => Promise.reject(new Error("This Durable Object's storage back-end does not implement point-in-time recovery.")),
		});
		expect(await target.schedule(await fork.snapshot())).toBe("pages");
		expect((await target.records()).record).toMatchObject({ state: "awaiting_data", copy: "pages" });
	});

	it("restarts after another error, and then shows whether the restore landed", async ({ expect }) => {
		const { fork, target } = await startHashSplit();
		const snapshot = await fork.snapshot();
		const lost = new Error("Network connection lost.");
		snapshotTestSettings.set(target.ctx.doName, { restore: () => Promise.reject(lost) });
		expect(await target.schedule(snapshot)).toBe("restarted");
		expect(await target.status()).toBe("not_landed");
		snapshotTestSettings.set(target.ctx.doName, {
			restore: async (schedule) => {
				await schedule();
				throw lost;
			},
		});
		expect(await target.schedule(snapshot)).toBe("restarted");
		expect(await target.status()).toBe("restored");
		// The restored target accepts no other restore.
		expect(await target.schedule(snapshot)).toBe("restored");
	});

	it("runs no request between the schedule of the restore and the restart", async ({ expect }) => {
		const { fork, target } = await startHashSplit();
		const snapshot = await fork.snapshot();
		const events: string[] = [];
		snapshotTestSettings.set(target.ctx.doName, {
			restore: async (schedule) => {
				events.push("schedule");
				await scheduler.wait(200);
				const undo = await schedule();
				events.push("scheduled");
				return undo;
			},
		});
		const restarted = target.schedule(snapshot);
		await vi.waitFor(() => expect(events).toEqual(["schedule"]), { interval: 5 });
		const destroy = errorOf(
			snapshotStub(target.ctx.doName).fokosRpc("prepareDestroy", { protocol: FOKOS_PROTOCOL_LEVEL, target: refOf(target.ctx) }),
		);
		expect(await restarted).toBe("restarted");
		// The request waited, so it failed with the restart. A success would be a destroy that the restore undoes.
		expect(await destroy).toMatch(/fork_restart/);
		expect(events).toEqual(["schedule", "scheduled"]);
		expect(await target.status()).toBe("restored");
	});

	it("refuses a request of another source or repartition", async ({ expect }) => {
		const { fork, target } = await startHashSplit();
		fork.repartitionId = "r999";
		expect(await errorOf(target.status())).toMatch(/repartition/);
	});

	it("keeps the copy and refuses its requests when it cannot adopt the snapshot", async ({ expect }) => {
		const { source, fork, target } = await startHashSplit();
		const copying = (state: string) =>
			on(source.doName, (_i, s) => {
				s.storage.sql.exec(`UPDATE fokos_repartitions SET state = ? WHERE id = ?`, state, fork.repartitionId);
			});
		await copying("planned");
		const snapshot = await fork.snapshot();
		await copying("copying");
		expect(await target.schedule(snapshot)).toBe("restarted");
		expect(await errorOf(target.status())).toMatch(/partition_init_failed|initialization/);
		const kv = await on(target.ctx.doName, (_i, s) => ({
			marker: s.storage.kv.get(FOKOS_KV_KEYS.FORK),
			identity: new FokosShardingStore(s.storage).getIdentity(),
		}));
		expect(kv.marker).toMatchObject({ repartitionId: fork.repartitionId });
		expect(kv.identity?.ref.doName).toBe(source.doName);
		// The first alarm is due at once. Its handler arms the alarm that tries the initialization again.
		await vi.waitFor(async () => {
			expect(await on(target.ctx.doName, async (_i, s) => await s.storage.getAlarm())).toBeGreaterThan(Date.now());
		});
	});
});
