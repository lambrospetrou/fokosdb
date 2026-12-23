/**
 * The target side of a repartition by snapshot, on the fake snapshot API: the restore, the prepare steps,
 * the cutover, and the background trim. `fork-harness.ts` takes the place of the source side.
 */
import { afterEach, describe, it, vi } from "vitest";
import type { RepartitionKind } from "../../src/protocol/sharding/control.js";
import { FOKOS_PROTOCOL_LEVEL } from "../../src/protocol/sharding/level.js";
import { PartitionStore, type ItemLinkId } from "../../src/shared/partition/partition-store.js";
import { FOKOS_KV_KEYS, FokosShardingStore } from "../../src/sharding/sharding-store.js";
import { refOf } from "../../src/sharding/route-context.js";
import { selfCheckViolations } from "../inspect.js";
import { kb, requestRepartition, type PartitionOptions } from "../partition-do/helpers.js";
import { drainUntil, TestPartition } from "../partition-do/partition-harness.js";
import { HOT, makeCase, makeSource, put } from "./cases.js";
import { Fork, on, type ForkTarget } from "./fork-harness.js";
import { errorOf, restart, snapshotStub } from "./helpers.js";
import { fokosOf } from "../fokos-of.js";
import { configure, snapshotTestSettings } from "./snapshot-controls.js";

const FAR_MS = 4_000_000_000_000;

afterEach(() => {
	snapshotTestSettings.clear();
});

describe.each<RepartitionKind>(["hash_split", "range_split", "key_promotion"])("a target of a %s by snapshot", (kind) => {
	it("has the same rows as after a page copy, and serves its slice after the cutover", async ({ expect }) => {
		const { source, hashKey, keys } = await makeCase(kind);
		const fork = await Fork.start(source, kind, hashKey);
		const snapshot = await fork.snapshot();
		const paged = await Promise.all(fork.targets.map((t) => fork.pageCopyOf(t)));

		for (const [i, target] of fork.targets.entries()) {
			// Small steps, and no headroom, so the background trim deletes each foreign row.
			configure(target.ctx, { runtimeConfig: { prepareTrimMaxBytes: 0, prepareStepRows: 7, trimStepRows: 5, fastPathDelayMs: 1 } });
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

describe.each<RepartitionKind>(["hash_split", "range_split", "key_promotion"])("the tables of a subclass after a %s", (kind) => {
	type Row = { id: number; hk: string; sk: string };
	const rowsOf = async (doName: string) =>
		await on(doName, (_i, s) => s.storage.sql.exec<Row>(`SELECT id, hk, sk FROM audit ORDER BY id`).toArray());

	it("keeps the rows of the target only, in steps that continue after an error and a restart", async ({ expect }) => {
		const { source, keys, hashKey } = await makeCase(kind);
		await on(source.doName, (_i, { storage }) => {
			storage.sql.exec(`CREATE TABLE audit (id INTEGER PRIMARY KEY, hk TEXT NOT NULL, sk TEXT NOT NULL)`);
			keys.forEach(([hk, sk]) => storage.sql.exec(`INSERT INTO audit (hk, sk) VALUES (?, ?)`, hk, sk));
		});
		const before = await rowsOf(source.doName);
		const fork = await Fork.start(source, kind, hashKey);
		const snapshot = await fork.snapshot();
		const cursorsOf = new Map<ForkTarget, (number | null)[]>();
		for (const target of fork.targets) {
			const cursors: (number | null)[] = [];
			cursorsOf.set(target, cursors);
			// The headroom deletes each foreign item before the cutover.
			configure(target.ctx, {
				runtimeConfig: { prepareTrimMaxBytes: 1e9, prepareTrimPercent: 100, trimStepRows: 5, fastPathDelayMs: 1, fallbackAlarmMs: 1 },
			});
			snapshotTestSettings.get(target.ctx.doName)!.trimStep = ({ cursor, maxRows, owns }, { sql }) => {
				cursors.push(cursor);
				const rows = sql.exec<Row>(`SELECT id, hk, sk FROM audit WHERE id > ? ORDER BY id LIMIT ?`, cursor ?? 0, maxRows).toArray();
				rows
					.filter((row) => !owns({ hashKey: row.hk, sortKey: row.sk }))
					.forEach((row) => sql.exec(`DELETE FROM audit WHERE id = ?`, row.id));
				if (cursors.length === 2) {
					throw new Error("trim step failed");
				}
				const next = rows.length < maxRows ? null : { cursor: rows.at(-1)!.id };
				return cursors.length === 3 ? (Promise.resolve(next) as never) : next;
			};
			await target.schedule(snapshot);
			await target.awaitPrepared();
			expect(cursors).toEqual([]);
		}
		await fork.cutover();
		const kept: Row[] = [];
		for (const [target, cursors] of cursorsOf) {
			await target.startImport();
			await target.awaitTrimmed(async () => {
				if (cursors.length === 4) {
					await restart(target.ctx.doName);
				}
			});
			// The second step ran three times: an error and a promise roll its writes back.
			expect(cursors.slice(0, 5)).toEqual([null, 5, 5, 5, 10]);
			expect(cursors.length).toBe(Math.floor(before.length / 5) + 3);
			const rows = await rowsOf(target.ctx.doName);
			await on(target.ctx.doName, (instance) => {
				const owns = fokosOf(instance).ownerCheck();
				expect(rows.filter((row) => !owns({ hashKey: kb(row.hk), sortKey: kb(row.sk) }))).toEqual([]);
			});
			kept.push(...rows);
		}
		expect(kept.sort((a, b) => a.id - b.id)).toEqual(before.filter((row) => hashKey === undefined || row.hk === hashKey));
		expect(await rowsOf(source.doName)).toEqual(before);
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
		configure(target.ctx, { runtimeConfig: { prepareTrimMaxBytes: 1e9, prepareTrimPercent: 20 } });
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
		configure(target.ctx, { runtimeConfig: { prepareTrimMaxBytes: 20_000, prepareStepRows: 10, trimStepRows: 10, fastPathDelayMs: 50 } });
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
		configure(target.ctx, { runtimeConfig: { prepareTrimMaxBytes: 0, trimStepRows: 2_048, fastPathDelayMs: 1 } });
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
		configure(lost.ctx, { runtimeConfig: { notCutOverRetryMs: 1 } });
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

	it("restarts after another error, and then shows whether the restore landed", async ({ expect }) => {
		const { fork, target } = await startHashSplit();
		const snapshot = await fork.snapshot();
		const lost = new Error("Network connection lost.");
		configure(target.ctx, { restore: () => Promise.reject(lost) });
		expect(await target.schedule(snapshot)).toBe("restarted");
		expect(await target.status()).toBe("not_landed");
		configure(target.ctx, {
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
		configure(target.ctx, {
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
