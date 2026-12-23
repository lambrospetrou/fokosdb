import { runInDurableObject } from "cloudflare:test";
import { describe, expect, it, vi } from "vitest";
import type { FokosDBPartitionDO } from "../server/do-partition.js";
import { testPartitionStub } from "../../test/stub-helpers.js";
import { KeyCodec } from "./key-codec.js";
import { fokosErrorWith, invariantFailure } from "../../test/errors-matchers.js";
import { asRoutingHash } from "./hash-primitives.js";
import { HashTopology } from "./hash-topology.js";
import { PartialRangeTopology } from "./partial-range-topology.js";
import { FOKOS_KV_KEYS, FokosShardingStore, type FokosShardingStoreOptions } from "./sharding-store.js";
import { DEFAULT_RUNTIME_CONFIG } from "./runtime-config.js";

const REFRESH_MS = DEFAULT_RUNTIME_CONFIG.rangeHierarchyRefreshMs;

const kb = (s: string) => KeyCodec.encode(s);
const UNBOUNDED = KeyCodec.encodeOptional(undefined);
const ROUTING_HASH = asRoutingHash(Uint8Array.fromHex("0102030405060708"));
const OTHER_BUCKET = asRoutingHash(Uint8Array.fromHex("0807060504030201"));
/** A boundary of the hash key "h" with the sort key `sk`. */
const c = (sk: string) => ({ hk: kb("h"), sk: kb(sk) });

// Runs `fn` against a FokosShardingStore over REAL Durable Object storage. The FokosDBPartitionDO constructor
// has already run the sharding migrations by the time the callback runs, and they are idempotent.
async function withStore(
	fn: (store: FokosShardingStore, state: DurableObjectState) => void | Promise<void>,
	options?: FokosShardingStoreOptions,
): Promise<void> {
	const stub = testPartitionStub(`sharding-store-test.${crypto.randomUUID()}`);
	await runInDurableObject(stub, async (_instance: FokosDBPartitionDO, state: DurableObjectState) => {
		const store = new FokosShardingStore(state.storage, options);
		store.runMigrations();
		await fn(store, state);
	});
}

describe("FokosShardingStore - migrations", () => {
	it("tracks its schema version under its own key and owns every fokos_ table", async () => {
		await withStore((_store, state) => {
			expect(state.storage.kv.get(FOKOS_KV_KEYS.SCHEMA_VERSION)).toBe(3);
			const tables = state.storage.sql
				.exec<{ name: string }>(`SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'fokos_%' ORDER BY name`)
				.toArray()
				.map((r) => r.name);
			expect(tables).toEqual([
				"fokos_admin_outbox",
				"fokos_range_hierarchy",
				"fokos_repartition_targets",
				"fokos_repartitions",
				"fokos_route_overrides",
			]);
		});
	});
});

describe("FokosShardingStore - learnRangeBoundary", () => {
	// The learned range tree of one routingHash, with boundaries of the hash key "h":
	//   depth 1: [-∞,("h","m")) , [("h","m"),+∞)
	//   depth 2 (within [("h","m"),+∞)): [("h","m"),("h","t")) , [("h","t"),+∞)
	function seedTree(store: FokosShardingStore, hk = ROUTING_HASH) {
		store.learnRangeBoundary(hk, null, c("m"), 1, REFRESH_MS, Date.now());
		store.learnRangeBoundary(hk, c("m"), null, 1, REFRESH_MS, Date.now());
		store.learnRangeBoundary(hk, c("m"), c("t"), 2, REFRESH_MS, Date.now());
		store.learnRangeBoundary(hk, c("t"), null, 2, REFRESH_MS, Date.now());
	}

	it("returns null when nothing is stored", async () => {
		await withStore((store) => {
			expect(store.findDeepestKnownRangeSlice(ROUTING_HASH, c("p"))).toBeNull();
		});
	});

	it("returns the deepest slice containing the key", async () => {
		await withStore((store) => {
			seedTree(store);
			// "p" is in ["m","t") at depth 2, a strict sub-slice of ["m",+∞) at depth 1.
			expect(store.findDeepestKnownRangeSlice(ROUTING_HASH, c("p"))).toEqual({ depth: 2, startBoundary: c("m"), endBoundary: c("t") });
		});
	});

	it("selects an unbounded-end slice via the empty sentinel (decoded to null)", async () => {
		await withStore((store) => {
			seedTree(store);
			// "z" is in ["t",+∞) at depth 2 — only matched because the end sentinel is treated as +∞.
			expect(store.findDeepestKnownRangeSlice(ROUTING_HASH, c("z"))).toEqual({ depth: 2, startBoundary: c("t"), endBoundary: null });
		});
	});

	it("selects an unbounded-start slice (decoded to null)", async () => {
		await withStore((store) => {
			seedTree(store);
			// "a" only falls in [-∞,"m") at depth 1.
			expect(store.findDeepestKnownRangeSlice(ROUTING_HASH, c("a"))).toEqual({ depth: 1, startBoundary: null, endBoundary: c("m") });
		});
	});

	it("falls back to a shallower covering slice when the deeper slice lies to the side of the key", async () => {
		await withStore((store) => {
			const hk = ROUTING_HASH;
			// Only a depth-1 ["m",+∞) and a depth-2 ["t",+∞) are known; nothing at depth 2 covers ["m","t").
			store.learnRangeBoundary(hk, c("m"), null, 1, REFRESH_MS, Date.now());
			store.learnRangeBoundary(hk, c("t"), null, 2, REFRESH_MS, Date.now());
			// "p" is left of "t", so the depth-2 slice does not contain it — fall back to depth 1.
			expect(store.findDeepestKnownRangeSlice(hk, c("p"))).toEqual({ depth: 1, startBoundary: c("m"), endBoundary: null });
		});
	});

	it("goes up one depth at a time when the nearest slice at a depth ends before the key", async () => {
		await withStore((store) => {
			const hk = ROUTING_HASH;
			store.learnRangeBoundary(hk, c("m"), null, 1, REFRESH_MS, Date.now());
			store.learnRangeBoundary(hk, c("m"), c("t"), 2, REFRESH_MS, Date.now());
			store.learnRangeBoundary(hk, c("m"), c("p"), 3, REFRESH_MS, Date.now());
			// The depth-3 slice ["m","p") is the nearest start for "r" but ends before it; depth 2 covers it.
			expect(store.findDeepestKnownRangeSlice(hk, c("r"))).toEqual({ depth: 2, startBoundary: c("m"), endBoundary: c("t") });
			// For "u", neither depth 3 nor depth 2 covers it, so the result is depth 1.
			expect(store.findDeepestKnownRangeSlice(hk, c("u"))).toEqual({ depth: 1, startBoundary: c("m"), endBoundary: null });
		});
	});

	it("returns null when no stored slice covers the key", async () => {
		await withStore((store) => {
			const hk = ROUTING_HASH;
			// Only the right half is known; "a" is left of every stored start.
			store.learnRangeBoundary(hk, c("m"), null, 1, REFRESH_MS, Date.now());
			expect(store.findDeepestKnownRangeSlice(hk, c("a"))).toBeNull();
		});
	});

	it("isolates by routingHash", async () => {
		await withStore((store) => {
			seedTree(store, ROUTING_HASH);
			expect(store.findDeepestKnownRangeSlice(OTHER_BUCKET, c("p"))).toBeNull();
		});
	});

	it("learns a known boundary again without a write, and refreshes its stamp once it is old", async () => {
		await withStore((store, state) => {
			const learnedAt = (start: string) =>
				state.storage.sql.exec<{ learned_at: number }>(`SELECT learned_at FROM fokos_range_hierarchy WHERE start_sk = ?`, kb(start)).one()
					.learned_at;
			store.learnRangeBoundary(ROUTING_HASH, c("m"), null, 1, REFRESH_MS, 1_000);
			// Within the refresh interval the row keeps its stamp: a hot boundary costs one seek and no write.
			store.learnRangeBoundary(ROUTING_HASH, c("m"), null, 1, REFRESH_MS, 30_000);
			expect(learnedAt("m")).toBe(1_000);
			// Past the interval the stamp moves, so eviction order follows use and not first sight.
			store.learnRangeBoundary(ROUTING_HASH, c("m"), null, 1, REFRESH_MS, 100_000);
			expect(learnedAt("m")).toBe(100_000);
			expect(store.countRangeHierarchyRows()).toBe(1);
		});
	});

	it("bounds the table: a learn past the bound evicts the oldest rows, deepest first", async () => {
		await withStore(
			(store, state) => {
				const hk = ROUTING_HASH;
				const rows = () =>
					state.storage.sql
						.exec<{ s: ArrayBuffer }>(`SELECT start_sk AS s FROM fokos_range_hierarchy ORDER BY s`)
						.toArray()
						.map((r) => KeyCodec.decode(KeyCodec.asKeyBytes(new Uint8Array(r.s))));
				// Two rows share the oldest stamp; the deeper one goes first.
				store.learnRangeBoundary(hk, c("a"), c("b"), 1, REFRESH_MS, 1_000);
				store.learnRangeBoundary(hk, c("b"), c("c"), 2, REFRESH_MS, 1_000);
				store.learnRangeBoundary(hk, c("c"), c("d"), 1, REFRESH_MS, 2_000);
				expect(store.countRangeHierarchyRows()).toBe(3);

				store.learnRangeBoundary(hk, c("d"), c("e"), 1, REFRESH_MS, 3_000);
				expect(store.countRangeHierarchyRows()).toBe(3);
				expect(rows()).toEqual(["a", "c", "d"]);

				store.learnRangeBoundary(hk, c("b"), c("c"), 2, REFRESH_MS, 4_000);
				expect(store.countRangeHierarchyRows()).toBe(3);
				expect(rows()).toEqual(["b", "c", "d"]);
			},
			{ rangeHierarchyMaxRows: () => 3 },
		);
	});

	it("evicts down to 90 % of the bound, so the next inserts do not evict", async () => {
		await withStore(
			(store, state) => {
				const hk = ROUTING_HASH;
				const learn = (i: number) => store.learnRangeBoundary(hk, c(`k${String(i).padStart(2, "0")}`), null, 1, REFRESH_MS, i);
				for (let i = 0; i < 20; i++) {
					learn(i);
				}
				expect(store.countRangeHierarchyRows()).toBe(20);

				learn(20);
				expect(store.countRangeHierarchyRows()).toBe(18);
				// The three oldest rows went.
				const oldest = state.storage.sql
					.exec<{ learned_at: number }>(`SELECT MIN(learned_at) AS learned_at FROM fokos_range_hierarchy`)
					.one().learned_at;
				expect(oldest).toBe(3);

				learn(21);
				learn(22);
				expect(store.countRangeHierarchyRows()).toBe(20);
				learn(23);
				expect(store.countRangeHierarchyRows()).toBe(18);
			},
			{ rangeHierarchyMaxRows: () => 20 },
		);
	});

	it("corrects the row count at eviction after rows were deleted", async () => {
		await withStore(
			(store) => {
				const hk = ROUTING_HASH;
				store.learnRangeBoundary(hk, c("a"), c("b"), 1, REFRESH_MS, 1_000);
				store.learnRangeBoundary(hk, c("b"), c("c"), 1, REFRESH_MS, 2_000);
				store.learnRangeBoundary(hk, c("c"), c("d"), 1, REFRESH_MS, 3_000);
				store.deleteLearnedRangeSlice(hk, { depth: 1, startBoundary: c("b"), endBoundary: c("c") });
				// Three rows fit the bound again, so this insert evicts nothing.
				store.learnRangeBoundary(hk, c("d"), c("e"), 1, REFRESH_MS, 4_000);
				expect(store.countRangeHierarchyRows()).toBe(3);
				store.learnRangeBoundary(hk, c("e"), c("f"), 1, REFRESH_MS, 5_000);
				expect(store.countRangeHierarchyRows()).toBe(3);
				expect(store.findDeepestKnownRangeSlice(hk, c("a"))).toBeNull();
			},
			{ rangeHierarchyMaxRows: () => 3 },
		);
	});

	it("reads the bound at each eviction, so a lower bound applies at the next write", async () => {
		let maxRows = 5;
		await withStore(
			(store) => {
				const hk = ROUTING_HASH;
				store.learnRangeBoundary(hk, c("a"), c("b"), 1, REFRESH_MS, 1_000);
				store.learnRangeBoundary(hk, c("b"), c("c"), 1, REFRESH_MS, 2_000);
				store.learnRangeBoundary(hk, c("c"), c("d"), 1, REFRESH_MS, 3_000);
				expect(store.countRangeHierarchyRows()).toBe(3);

				maxRows = 2;
				store.learnRangeBoundary(hk, c("d"), c("e"), 1, REFRESH_MS, 4_000);
				expect(store.countRangeHierarchyRows()).toBe(2);

				maxRows = 0;
				expect(() => store.learnRangeBoundary(hk, c("e"), c("f"), 1, REFRESH_MS, 5_000)).toThrow(
					invariantFailure(/rangeHierarchyMaxRows must be at least 1/),
				);
			},
			{ rangeHierarchyMaxRows: () => maxRows },
		);
	});
});

describe("FokosShardingStore - composite range boundaries", () => {
	it("finds the slice of a key between the boundaries of two hash keys of one routingHash", async () => {
		await withStore((store) => {
			// Two hash keys share the routingHash. A boundary between them has the empty sort key.
			const split = { hk: kb("b"), sk: UNBOUNDED };
			store.learnRangeBoundary(ROUTING_HASH, null, split, 1, REFRESH_MS, Date.now());
			store.learnRangeBoundary(ROUTING_HASH, split, null, 1, REFRESH_MS, Date.now());
			expect(store.findDeepestKnownRangeSlice(ROUTING_HASH, { hk: kb("a"), sk: kb("z") })).toEqual({
				depth: 1,
				startBoundary: null,
				endBoundary: split,
			});
			expect(store.findDeepestKnownRangeSlice(ROUTING_HASH, { hk: kb("b"), sk: UNBOUNDED })).toEqual({
				depth: 1,
				startBoundary: split,
				endBoundary: null,
			});
			expect(store.findDeepestKnownRangeSlice(ROUTING_HASH, { hk: kb("b"), sk: kb("a") })).toEqual({
				depth: 1,
				startBoundary: split,
				endBoundary: null,
			});
			expect(store.listLearnedRangeSlices(ROUTING_HASH)).toEqual([
				{ depth: 1, startBoundary: null, endBoundary: split },
				{ depth: 1, startBoundary: split, endBoundary: null },
			]);
		});
	});
});

describe("FokosShardingStore - KV records", () => {
	it("stores the import record, the plan, and the destroy fence under __fokos/ keys", async () => {
		await withStore((store, state) => {
			expect(store.getImport()).toBeUndefined();
			expect(store.getPlanHead("r1")).toBeUndefined();
			expect(store.isDestroying()).toBe(false);

			const source = { partitionId: "00", doName: "t.h.0" };
			const head = { schema: 1 as const, queue: { policy: { maxSizeMb: 1 }, data: { reason: "test" } }, planned: null, nextKey: null };
			store.putPlanHead("r1", head);
			expect(store.getPlanHead("r1")).toEqual(head);
			expect(state.storage.kv.get(FOKOS_KV_KEYS.planHead("r1"))).toBeDefined();
			// The chain deletes every linked item, so a head that names a second key leaves nothing behind.
			state.storage.kv.put("__fokos/repartition/r1/plan/00000002", { nextKey: null });
			store.putPlanHead("r1", { ...head, nextKey: "__fokos/repartition/r1/plan/00000002" });
			store.deletePlanChain("r1");
			expect(store.getPlanHead("r1")).toBeUndefined();
			expect(state.storage.kv.get("__fokos/repartition/r1/plan/00000002")).toBeUndefined();

			expect(store.getJobs()).toEqual({});
			store.putJobs({ stale_tx_recovery: { nextRunAt: 5 } });
			expect(store.getJobs()).toEqual({ stale_tx_recovery: { nextRunAt: 5 } });
			expect(state.storage.kv.get(FOKOS_KV_KEYS.JOBS)).toEqual({ schema: 1, jobs: { stale_tx_recovery: { nextRunAt: 5 } } });
			store.putJobs({});
			expect(state.storage.kv.get(FOKOS_KV_KEYS.JOBS)).toBeUndefined();

			store.putImport({
				schema: 3,
				state: "awaiting_data",
				copy: "pages",
				prepare: null,
				repartitionId: "r1",
				source,
				slice: { kind: "hash_child", childIndex: 0, depth: 1 },
				cursor: null,
				attempts: 0,
				nextAttemptAt: 1,
				updatedAt: 1,
			});
			expect(store.getImport()?.state).toBe("awaiting_data");
			expect(state.storage.kv.get(FOKOS_KV_KEYS.IMPORT)).toBeDefined();
			// Code that does not know the copy by snapshot can read the record of a page copy.
			const imported = store.getImport()!;
			expect(imported).toMatchObject({ schema: 3, copy: "pages", prepare: null });
			const { copy: _copy, prepare: _prepare, ...schema2 } = imported;
			expect(state.storage.kv.get(FOKOS_KV_KEYS.IMPORT)).toEqual({ ...schema2, schema: 2 });
			store.putImport({ ...imported, copy: "snapshot" });
			expect(state.storage.kv.get(FOKOS_KV_KEYS.IMPORT)).toEqual({ ...imported, copy: "snapshot" });

			store.setDestroying();
			expect(store.isDestroying()).toBe(true);
			expect(state.storage.kv.get(FOKOS_KV_KEYS.DESTROYING)).toBe(true);
		});
	});

	it("refuses each stored record with a schema that it does not know", async () => {
		await withStore((store, state) => {
			const planKey = FOKOS_KV_KEYS.planHead("r1");
			state.storage.kv.put(FOKOS_KV_KEYS.IDENTITY, { schema: 2 });
			state.storage.kv.put(FOKOS_KV_KEYS.IMPORT, { schema: 4 });
			state.storage.kv.put(planKey, { schema: 2, nextKey: null });

			expect(() => store.getIdentity()).toThrow(
				fokosErrorWith("stored_record_schema_unknown", { key: FOKOS_KV_KEYS.IDENTITY, schema: 2, expected: 1 }),
			);
			expect(() => store.getImport()).toThrow(
				fokosErrorWith("stored_record_schema_unknown", { key: FOKOS_KV_KEYS.IMPORT, schema: 4, expected: 3 }),
			);
			expect(() => store.getPlanHead("r1")).toThrow(
				fokosErrorWith("stored_record_schema_unknown", { key: planKey, schema: 2, expected: 1 }),
			);

			store.putPolicy({ rangeConfig: { rangeSplitN: 2, rangeAncestors: { fromRoot: 1, fromLeaf: 1 } }, policy: {}, policyVersion: 1 });
			expect(store.getPolicy()).toMatchObject({ policyVersion: 1 });
			state.storage.kv.put(FOKOS_KV_KEYS.POLICY, { ...state.storage.kv.get<object>(FOKOS_KV_KEYS.POLICY), schema: 2 });
			expect(() => store.getPolicy()).toThrow(
				fokosErrorWith("stored_record_schema_unknown", { key: FOKOS_KV_KEYS.POLICY, schema: 2, expected: 1 }),
			);

			state.storage.kv.put(FOKOS_KV_KEYS.JOBS, { schema: 2, jobs: {} });
			expect(() => store.getJobs()).toThrow(
				fokosErrorWith("stored_record_schema_unknown", { key: FOKOS_KV_KEYS.JOBS, schema: 2, expected: 1 }),
			);
		});
	});

	it("ignores a stored hash arena with a schema that it does not know", async () => {
		await withStore((store, state) => {
			const snapshot = HashTopology.create(1, 2, 0).toSnapshot();
			store.putHashArena(snapshot);
			expect(store.getHashArena()).toEqual({ schema: 1, ...snapshot });
			state.storage.kv.put(FOKOS_KV_KEYS.HASH_ARENA, { ...snapshot, schema: 2 });
			expect(store.getHashArena()).toBeUndefined();
		});
	});

	it("ignores a stored promotion filter with a schema or a filter version that it does not know", async () => {
		await withStore(async (store, state) => {
			const snapshot = PartialRangeTopology.create({ maxSizeBytes: 1024, initialCapacityN: 10 }).toSnapshot();
			await store.putPromotionBloomUnconfirmed(snapshot);
			expect(store.getPromotionBloom()).toEqual(snapshot);
			state.storage.kv.put(FOKOS_KV_KEYS.PROMOTION_BLOOM, { ...snapshot, schema: 2 });
			expect(store.getPromotionBloom()).toBeUndefined();
			state.storage.kv.put(FOKOS_KV_KEYS.PROMOTION_BLOOM, {
				...snapshot,
				promotedKeysBloom: { ...snapshot.promotedKeysBloom, version: 2 },
			});
			expect(store.getPromotionBloom()).toBeUndefined();
		});
	});

	it("keeps the presence of the trim record in memory, and reads it again after a rollback", async () => {
		await withStore((store, state) => {
			const get = vi.spyOn(state.storage.kv, "get");
			expect([store.hasTrim(), store.hasTrim()]).toEqual([false, false]);
			expect(get).toHaveBeenCalledTimes(1);
			expect(() =>
				store.transactionSync(() => {
					store.putTrim({ schema: 1, cursor: null, startSize: 1, nextStepAt: 1 });
					expect(store.hasTrim()).toBe(true);
					throw new Error("rollback");
				}),
			).toThrow("rollback");
			expect(store.hasTrim()).toBe(false);
			store.putTrim({ schema: 1, cursor: null, startSize: 1, nextStepAt: 1 });
			expect(new FokosShardingStore(state.storage).hasTrim()).toBe(true);
			store.deleteTrim();
			expect(store.hasTrim()).toBe(false);
		});
	});

	it("keeps the slices in copying in memory, and reads them again after a rollback", async () => {
		await withStore((store) => {
			store.insertRepartition({ id: "r1", seq: 1, kind: "hash_split", state: "planned", routingHash: null, queuedAt: 1, nextAttemptAt: 1 });
			expect(store.copyingSlices()).toEqual([]);
			expect(() =>
				store.transactionSync(() => {
					store.setRepartitionState("r1", "copying");
					expect(store.copyingSlices()).toEqual([null]);
					throw new Error("rollback");
				}),
			).toThrow("rollback");
			expect(store.copyingSlices()).toEqual([]);
			store.setRepartitionState("r1", "copying");
			expect(store.copyingSlices()).toEqual([null]);
		});
	});

	it("gives every store on one storage the destroy fence of the last write", async () => {
		await withStore((store, state) => {
			const other = new FokosShardingStore(state.storage);
			expect(other.isDestroying()).toBe(false);
			store.setDestroying();
			expect(other.isDestroying()).toBe(true);
		});
	});

	it("reads the destroy fence from storage again after a transaction that rolls back", async () => {
		await withStore((store) => {
			expect(store.isDestroying()).toBe(false);
			expect(() =>
				store.transactionSync(() => {
					store.setDestroying();
					throw new Error("roll back");
				}),
			).toThrow("roll back");
			// A fence that stayed true in memory would refuse every request of a partition that is not fenced.
			expect(store.isDestroying()).toBe(false);
		});
	});
});

describe("FokosShardingStore - firstCutOverRouteOverride", () => {
	const rh = (hex: string) => asRoutingHash(Uint8Array.fromHex(hex));
	/** One promotion of `routingHash` in `state`, with its override. */
	function promotion(
		store: FokosShardingStore,
		routingHash: ReturnType<typeof rh>,
		state: "queued" | "planned" | "cutover" | "completed" | "cleaned",
	) {
		const seq = store.nextRepartitionSeq();
		const id = `r${seq}`;
		store.insertRepartition({ id, seq, kind: "key_promotion", state, routingHash, queuedAt: 0, cutoverAt: null, nextAttemptAt: 0 });
		store.insertRouteOverride(routingHash, id);
	}

	it("gives the first cut-over override in [start, end), and skips an override that has not cut over", async () => {
		await withStore((store) => {
			expect(store.firstCutOverRouteOverride(rh("0000000000000000"), null)).toBeNull();
			promotion(store, rh("1000000000000000"), "planned");
			promotion(store, rh("2000000000000000"), "cutover");
			promotion(store, rh("3000000000000000"), "completed");
			promotion(store, rh("4000000000000000"), "cleaned");
			const first = (start: string, end: string | null) =>
				store.firstCutOverRouteOverride(rh(start), end === null ? null : rh(end))?.toHex() ?? null;
			expect(first("0000000000000000", null)).toBe("2000000000000000");
			expect(first("2000000000000000", null)).toBe("2000000000000000");
			expect(first("2000000000000001", null)).toBe("3000000000000000");
			expect(first("3000000000000001", "4000000000000000")).toBeNull();
			expect(first("3000000000000001", "4000000000000001")).toBe("4000000000000000");
			expect(first("0000000000000000", "2000000000000000")).toBeNull();
		});
	});
});
