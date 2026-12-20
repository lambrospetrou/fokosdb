import { runInDurableObject } from "cloudflare:test";
import { env, exports } from "cloudflare:workers";
import { describe, expect, it, vi } from "vitest";
import { FokosDB, type FokosDBOptions } from "../src/client/db.js";
import type { FokosDBAutoAdminDO } from "../src/server/do-auto-admin.js";
import { KeyCodec } from "../src/sharding/key-codec.js";
import { routingHashOf } from "../src/sharding/hash-primitives.js";
import type { TopologyAdminAddress } from "../src/shared/do-stubs.js";
import { namespaceFingerprint, type AnyDurableObjectNamespace } from "../src/shared/namespaces.js";
import { testNamespaces } from "./namespaces.js";
import {
	createTableConfig,
	gsiTableConfig,
	materializationTableConfig,
	routingHashTopologyAdminName,
	topologyAdminName,
} from "../src/shared/partition-context.js";
import { FokosRouter } from "../src/sharding/router.js";
import { recordedTxCalls } from "./controlled-partition-do.js";
import { topologyCacheFor } from "../src/shared/topology-hooks.js";
import { topologyGetForRangePath, topologyGetPath } from "../src/sharding/topology-cache.js";
import { isPromotedRoutingHash, parseHashBody, parseRangeBody } from "../src/sharding/topology-codec.js";
import { TOPOLOGY_BLOOM_MIN_CAPACITY } from "../src/sharding/topology-encode.js";
import type { FokosTopologyRead } from "../src/protocol/sharding/topology.js";
import { TARGET_WAIT } from "./partition-do/helpers.js";
import { coordinatorRouter } from "./transactions/tx-helpers.js";
import { TEST_TOPOLOGY_REFRESH_MS } from "./sharding/topology-admin.js";
import { makeRangeRoot } from "./partition-do/partition-harness.js";
import { untilAvailable } from "./property-based/harness.js";
import { testRoutingHashSeedResolver } from "./routing-hash.js";
import { systemPlatform } from "../src/shared/platform.js";
import { FOKOS_PROTOCOL_LEVEL } from "../src/protocol/sharding/level.js";

// maxSizeMb 0.25 is 262,144 bytes. The empty schema holds about 100 KB, so a few 50 KB items split a root.
const ITEM_DATA = "x".repeat(50 * 1024);
const WAIT = { timeout: 20_000, interval: 100 };

function options(tableName: string, extra: Partial<FokosDBOptions> = {}): FokosDBOptions {
	return {
		table: { name: tableName, rootTreesN: 1, hashSplitN: 2 },
		namespaces: testNamespaces("PARTITION_DO", "TRANSACTION_COORDINATOR_DO", undefined, true),
		rangeSplitN: 2,
		hashSplitConditions: { maxSizeMb: 0.25 },
		topologyEntrypoint: "FokosDBTopologyCache",
		...extra,
	};
}

/** The admin Durable Object of `shardGroup`, which the namespace `ns` holds. */
function adminOf(shardGroup: string, ns: AnyDurableObjectNamespace = env.PARTITION_DO) {
	return env.FOKOS_ADMIN_DO.getByName(topologyAdminName(shardGroup, namespaceFingerprint(ns, undefined)));
}

async function servedBitCount(shardGroup: string, ns?: AnyDurableObjectNamespace): Promise<number> {
	const read = (await adminOf(shardGroup, ns).getTopology({ protocol: FOKOS_PROTOCOL_LEVEL }, shardGroup)) as FokosTopologyRead;
	return parseHashBody((read as { body: Uint8Array }).body).bitCount;
}

/** Writes small items, splits the root of the table with an admin request, and returns the keys. */
async function splitRoot(db: FokosDB): Promise<string[]> {
	const keys = Array.from({ length: 10 }, (_, i) => `item-${i}`);
	for (const hashKey of keys) {
		await db.putItem({ hashKey, data: "v" });
	}
	expect(await db.admin.repartition({ kind: "hash_split", target: { partitionLogicalName: "h.0" } })).toMatchObject({ queued: true });
	return keys;
}

describe("FokosDB — encoded topology", () => {
	it("reports a split to the admin, and a new client enters at the leaf with no forward", async () => {
		const tableName = `topotest.${crypto.randomUUID().replaceAll("-", "")}`;
		const shardGroup = `fokos.p.${tableName}`;
		const db = new FokosDB(options(tableName));
		const keys = await splitRoot(db);
		await vi.waitFor(async () => expect(await servedBitCount(shardGroup)).toBeGreaterThanOrEqual(1 + 2), WAIT);

		const reader = new FokosDB(options(tableName, { topologyRefreshMs: 0 }));
		// The first read enters at the root and starts the fetch. A later read enters at the leaf.
		await vi.waitFor(async () => {
			const { meta, item } = await reader.getItem({ hashKey: keys[0] });
			expect(item).toBeDefined();
			expect(meta.forwardCount).toBe(0);
			expect(meta.partitions[0].hashDepth).toBeGreaterThanOrEqual(1);
		}, WAIT);
	});

	it("a scan enters each leaf that the cache knows, with no forward", async () => {
		const tableName = `topotest.${crypto.randomUUID().replaceAll("-", "")}`;
		const shardGroup = `fokos.p.${tableName}`;
		const db = new FokosDB(options(tableName));
		const keys = await splitRoot(db);
		await vi.waitFor(async () => expect(await servedBitCount(shardGroup)).toBeGreaterThanOrEqual(1 + 2), WAIT);

		const reader = new FokosDB(options(tableName, { topologyRefreshMs: 0 }));
		// The first scan enters at the root and starts the fetch. A later scan cuts each call at the end of
		// a cached leaf, so each call enters at its leaf, and no root forwards.
		await vi.waitFor(async () => {
			const { meta, count, cursor } = await reader.scanItems({ select: "count" });
			expect(count).toBe(keys.length);
			expect(cursor).toBeUndefined();
			expect(meta.forwardCount).toBe(0);
			expect(meta.partitions.length).toBeGreaterThanOrEqual(2);
			expect(meta.partitions.every((p) => (p.hashDepth ?? 0) >= 1)).toBe(true);
		}, WAIT);
	});

	it("a coordinator sends each participant to its deepest known partition", async () => {
		const tableName = `topotest.${crypto.randomUUID().replaceAll("-", "")}`;
		const shardGroup = `fokos.p.${tableName}`;
		const db = new FokosDB(options(tableName));
		const keys = await splitRoot(db);
		await vi.waitFor(async () => expect(await servedBitCount(shardGroup)).toBeGreaterThanOrEqual(1 + 2), WAIT);

		// The client reads no topology and has no fast path, so the coordinator resolves the participants.
		const writer = new FokosDB(
			options(tableName, {
				namespaces: testNamespaces("PARTITION_DO", "CONTROLLED_TRANSACTION_COORDINATOR_DO", undefined, true),
				useTopologyCache: false,
				singlePartitionFastPath: false,
			}),
		);
		// The topology cache is shared by the isolate, and it can hold the topology from before the split.
		// With a short refresh time, the coordinator soon reads the topology again.
		for (const { doName } of coordinatorRouter(writer).allRoots()) {
			await env.CONTROLLED_TRANSACTION_COORDINATOR_DO.getByName(doName).testConfig({ topologyRefreshMs: TEST_TOPOLOGY_REFRESH_MS });
		}
		const write = (n: number) =>
			writer.transactWriteItems({ items: keys.slice(0, 3).map((hashKey) => ({ hashKey, operation: "put" as const, data: `v${n}` })) });
		// The first transaction starts the topology fetch of the coordinator. A later one goes to the leaves.
		await vi.waitFor(async () => {
			const { meta } = await write(1);
			expect(meta.forwardCount).toBe(0);
			expect(meta.partitions.every((p) => (p.hashDepth ?? 0) >= 1)).toBe(true);
		}, WAIT);
	});

	it("a GSI read enters at the GSI leaf that the cache knows, with no forward", async () => {
		const tableName = `topotest.${crypto.randomUUID().replaceAll("-", "")}`;
		const gsiShardGroup = `fokos.gsiv1.${tableName.length}.${tableName}.byStatus`;
		const gsiOptions = options(tableName, {
			namespaces: testNamespaces("PARTITION_DO", "TRANSACTION_COORDINATOR_DO", "GSI_MATERIALIZATION_DO", true),
			captureChanges: true,
		});
		const db = new FokosDB(gsiOptions);
		// The GSI `byStatus` keeps the full item, so these entries split the GSI root.
		for (let i = 0; i < 10; i++) {
			await untilAvailable(() => db.putItem({ hashKey: `item-${i}`, sortKey: "s", data: { status: `s${i}`, at: "t", pad: ITEM_DATA } }));
		}
		await vi.waitFor(async () => expect(await servedBitCount(gsiShardGroup)).toBeGreaterThanOrEqual(1 + 2), WAIT);

		const reader = new FokosDB({ ...gsiOptions, topologyRefreshMs: 0 });
		// The first read enters at the GSI root and starts the fetch. A later read enters at the leaf.
		await vi.waitFor(async () => {
			const { items, meta } = await reader.gsi("byStatus").queryItems({ queries: [{ hashKey: "s0" }] });
			expect(items).toHaveLength(1);
			expect(meta.forwardCount).toBe(0);
			expect(meta.partitions[0].hashDepth).toBeGreaterThanOrEqual(1);
		}, WAIT);
	});

	it("a GSI write of the materialization enters at the GSI leaf that its cache knows", async () => {
		const tableName = `topotest.${crypto.randomUUID().replaceAll("-", "")}`;
		const gsiShardGroup = `fokos.gsiv1.${tableName.length}.${tableName}.byStatus`;
		const db = new FokosDB(
			options(tableName, {
				namespaces: testNamespaces("CONTROLLED_PARTITION_DO", "TRANSACTION_COORDINATOR_DO", "SHORT_REFRESH_GSI_MATERIALIZATION_DO", true),
				captureChanges: true,
			}),
		);
		// The GSI `byStatus` keeps the full item, so these entries split the GSI root.
		for (let i = 0; i < 10; i++) {
			await untilAvailable(() => db.putItem({ hashKey: `item-${i}`, sortKey: "s", data: { status: `s${i}`, at: "t", pad: ITEM_DATA } }));
		}
		await vi.waitFor(
			async () => expect(await servedBitCount(gsiShardGroup, env.CONTROLLED_PARTITION_DO)).toBeGreaterThanOrEqual(1 + 2),
			WAIT,
		);
		const gsi = gsiTableConfig(createTableConfig(db.options()), "byStatus");
		const router = new FokosRouter(gsi.topology, gsi.rangeConfig, gsi.policy, gsi.policyVersion, testRoutingHashSeedResolver);
		const root = env.CONTROLLED_PARTITION_DO.getByName(router.rootContext(KeyCodec.encode("s0")).doName);

		// The materialization reads the topology again after its short refresh time. A later write enters at
		// the GSI leaf, so the GSI root gets no call.
		let n = 10;
		await vi.waitFor(
			async () => {
				const before = (await recordedTxCalls(root, "gsiWriteEntries")).length;
				const status = `s${n++}`;
				await untilAvailable(() => db.putItem({ hashKey: `item-${status}`, sortKey: "s", data: { status, at: "t" } }));
				await vi.waitFor(
					async () => expect((await db.gsi("byStatus").queryItems({ queries: [{ hashKey: status }] })).items).toHaveLength(1),
					TARGET_WAIT,
				);
				expect((await recordedTxCalls(root, "gsiWriteEntries")).length).toBe(before);
			},
			{ timeout: 40_000, interval: 500 },
		);
	});

	it("reports a materialization split to the admin of the materialization shard group", async () => {
		const tableName = `topotest.${crypto.randomUUID().replaceAll("-", "")}`;
		const matShardGroup = `fokos.m.${tableName}.${namespaceFingerprint(env.PARTITION_DO, undefined)}`;
		const db = new FokosDB(
			options(tableName, {
				namespaces: testNamespaces("PARTITION_DO", "TRANSACTION_COORDINATOR_DO", "GSI_MATERIALIZATION_DO", true),
				captureChanges: true,
			}),
		);
		// The materialization keeps the full image of each item, so these items split its root.
		for (let i = 0; i < 10; i++) {
			await untilAvailable(() => db.putItem({ hashKey: `item-${i}`, sortKey: "s", data: { status: `s${i}`, at: "t", pad: ITEM_DATA } }));
		}
		await vi.waitFor(
			async () => expect(await servedBitCount(matShardGroup, env.GSI_MATERIALIZATION_DO)).toBeGreaterThanOrEqual(1 + 2),
			WAIT,
		);
	});

	it("an export enters at the materialization leaf that the cache of the source partition knows", async () => {
		const tableName = `topotest.${crypto.randomUUID().replaceAll("-", "")}`;
		const matShardGroup = `fokos.m.${tableName}.${namespaceFingerprint(env.SHORT_REFRESH_PARTITION_DO, undefined)}`;
		const db = new FokosDB(
			options(tableName, {
				namespaces: testNamespaces("SHORT_REFRESH_PARTITION_DO", "TRANSACTION_COORDINATOR_DO", "GSI_MATERIALIZATION_DO", true),
				captureChanges: true,
			}),
		);
		// The materialization keeps the full image of each item, so these items split its root.
		for (let i = 0; i < 10; i++) {
			await untilAvailable(() => db.putItem({ hashKey: `item-${i}`, sortKey: "s", data: { status: `s${i}`, at: "t", pad: ITEM_DATA } }));
		}
		await vi.waitFor(
			async () => expect(await servedBitCount(matShardGroup, env.GSI_MATERIALIZATION_DO)).toBeGreaterThanOrEqual(1 + 2),
			WAIT,
		);
		const table = createTableConfig(db.options());
		const mat = materializationTableConfig(table, table.policy.nsFp);
		const router = new FokosRouter(mat.topology, mat.rangeConfig, mat.policy, mat.policyVersion, testRoutingHashSeedResolver);
		const root = env.GSI_MATERIALIZATION_DO.getByName(router.rootContext(KeyCodec.encode("item-0")).doName);

		// The source partition reads the topology again after its short refresh time. A later export enters at
		// the materialization leaf, so the materialization root gets no call.
		let n = 10;
		await vi.waitFor(
			async () => {
				const before = await root.applyLatestImagesCalls();
				const status = `s${n++}`;
				await untilAvailable(() => db.putItem({ hashKey: `item-${status}`, sortKey: "s", data: { status, at: "t" } }));
				await vi.waitFor(
					async () => expect((await db.gsi("byStatus").queryItems({ queries: [{ hashKey: status }] })).items).toHaveLength(1),
					TARGET_WAIT,
				);
				expect(await root.applyLatestImagesCalls()).toBe(before);
			},
			{ timeout: 40_000, interval: 500 },
		);
	});

	it("with useTopologyCache false, a request enters at the root", async () => {
		const tableName = `topotest.${crypto.randomUUID().replaceAll("-", "")}`;
		const shardGroup = `fokos.p.${tableName}`;
		const db = new FokosDB(options(tableName));
		const keys = await splitRoot(db);
		await vi.waitFor(async () => expect(await servedBitCount(shardGroup)).toBeGreaterThanOrEqual(1 + 2), WAIT);

		const reader = new FokosDB(options(tableName, { useTopologyCache: false, topologyRefreshMs: 0 }));
		for (let i = 0; i < 3; i++) {
			const { meta } = await reader.getItem({ hashKey: keys[0] });
			expect(meta.forwardCount).toBeGreaterThanOrEqual(1);
			await scheduler.wait(100);
		}
	});

	it("destroy resets the topology of the table", async () => {
		const tableName = `topotest.${crypto.randomUUID().replaceAll("-", "")}`;
		const shardGroup = `fokos.p.${tableName}`;
		const db = new FokosDB(options(tableName));
		await splitRoot(db);
		await vi.waitFor(async () => expect(await servedBitCount(shardGroup)).toBeGreaterThanOrEqual(1 + 2), WAIT);
		await db.destroy();
		expect(await servedBitCount(shardGroup)).toBe(0);
	});

	it("a Bloom false positive does not cancel a transaction that a coordinator drives", async () => {
		const tableName = `topotest.${crypto.randomUUID().replaceAll("-", "")}`;
		const shardGroup = `fokos.p.${tableName}`;
		// Fill the promoted-key Bloom filter to its capacity, as a table with 16,384 promoted keys has it.
		// The test writes the range roots into the keeper tables, because 16,384 reports take too long.
		const admin = adminOf(shardGroup);
		await runInDurableObject(admin, async (instance: FokosDBAutoAdminDO, state) => {
			state.storage.transactionSync(() => {
				for (let i = 0; i < TOPOLOGY_BLOOM_MIN_CAPACITY; i++) {
					state.storage.sql.exec(
						`INSERT INTO fokos_topo_range_intervals (shard_group, routing_hash, start_hk, start_sk, end_is_max, end_hk, end_sk, seq)
							 VALUES (?1, ?2, x'', x'', 1, x'', x'', 1)`,
						shardGroup,
						routingHashOf(KeyCodec.encode(`promoted-${i}`), shardGroup, testRoutingHashSeedResolver),
					);
				}
				state.storage.sql.exec(
					`INSERT INTO fokos_topo_groups (shard_group, root_trees_n, hash_split_n, version, hash_version, build_due_at, promoted_n)
					 VALUES (?1, 1, 2, 1, 1, 0, ?2)`,
					shardGroup,
					TOPOLOGY_BLOOM_MIN_CAPACITY,
				);
			});
			await instance.alarm();
		});
		const read = (await admin.getTopology({ protocol: FOKOS_PROTOCOL_LEVEL }, shardGroup)) as FokosTopologyRead;
		const view = parseHashBody((read as { body: Uint8Array }).body);
		// A key that no repartition promoted, and that the Bloom filter holds: a false positive.
		const candidates = Array.from({ length: 5_000 }, (_, i) => `fp-${i}`);
		const falsePositive = candidates.find((key) =>
			isPromotedRoutingHash(view, routingHashOf(KeyCodec.encode(key), shardGroup, testRoutingHashSeedResolver)),
		);
		expect(falsePositive).toBeDefined();
		const plain = candidates.find(
			(key) => !isPromotedRoutingHash(view, routingHashOf(KeyCodec.encode(key), shardGroup, testRoutingHashSeedResolver)),
		)!;

		// The client reads no topology, so only the coordinator and the partitions read it.
		const db = new FokosDB(options(tableName, { useTopologyCache: false, singlePartitionFastPath: false }));
		// The first transaction starts the topology fetch of the coordinator.
		await db.transactWriteItems({
			items: [
				{ hashKey: plain, operation: "put", data: "a" },
				{ hashKey: `${plain}-2`, operation: "put", data: "b" },
			],
		});
		await scheduler.wait(500);
		// The coordinator sees the false positive for the first time, before it has the range entry of the key.
		await db.transactWriteItems({
			items: [
				{ hashKey: falsePositive!, operation: "put", data: "c" },
				{ hashKey: plain, operation: "put", data: "d" },
			],
		});
		expect((await db.getItem({ hashKey: falsePositive! })).item).toBeDefined();
	});

	it("destroy resets the topology of the coordinator, materialization, and GSI shard groups", async () => {
		const tableName = `topotest.${crypto.randomUUID().replaceAll("-", "")}`;
		const db = new FokosDB(
			options(tableName, {
				namespaces: testNamespaces("PARTITION_DO", "TRANSACTION_COORDINATOR_DO", "GSI_MATERIALIZATION_DO", true),
				captureChanges: true,
			}),
		);
		await db.putItem({ hashKey: "o1", sortKey: "s", data: { status: "OPEN", at: "t1", owner: "u" } });
		await vi.waitFor(
			async () => expect((await db.gsi("byStatus").queryItems({ queries: [{ hashKey: "OPEN" }] })).items).toHaveLength(1),
			TARGET_WAIT,
		);
		await db.destroy();

		const fp = namespaceFingerprint(env.PARTITION_DO, undefined);
		const shardGroups: Array<[string, AnyDurableObjectNamespace]> = [
			[`fokos.p.${tableName}`, env.PARTITION_DO],
			[`fokos.tc.${tableName}.${fp}`, env.TRANSACTION_COORDINATOR_DO],
			[`fokos.m.${tableName}.${fp}`, env.GSI_MATERIALIZATION_DO],
			[`fokos.gsiv1.${tableName.length}.${tableName}.byStatus`, env.PARTITION_DO],
		];
		for (const [shardGroup, binding] of shardGroups) {
			const epoch = await runInDurableObject(
				adminOf(shardGroup, binding),
				(_: FokosDBAutoAdminDO, state) =>
					state.storage.sql.exec<{ epoch: number }>(`SELECT epoch FROM fokos_topo_groups WHERE shard_group = ?1`, shardGroup).one().epoch,
			);
			expect(epoch, shardGroup).toBe(1);
		}
	});

	it("refuses topologyEntrypoint without the admin namespace", () => {
		expect(() => new FokosDB(options("topotest.x", { namespaces: testNamespaces() }))).toThrow(/topologyEntrypoint needs namespaces.admin/);
	});
});

describe("FokosDB — two tables with the same name on two partition namespaces", () => {
	// Both tables share the coordinator, materialization, and admin namespaces. Only the partition namespace is different.
	function sameNameTables() {
		const tableName = `topotest.${crypto.randomUUID().replaceAll("-", "")}`;
		const make = (ns: "PARTITION_DO" | "CUSTOM_PARTITION_DO") =>
			new FokosDB(
				options(tableName, {
					namespaces: testNamespaces(ns, "TRANSACTION_COORDINATOR_DO", "GSI_MATERIALIZATION_DO", true),
					captureChanges: true,
				}),
			);
		return { tableName, a: make("PARTITION_DO"), b: make("CUSTOM_PARTITION_DO") };
	}

	it("each table reports its splits to its own admin Durable Object", async () => {
		const { tableName, a } = sameNameTables();
		const shardGroup = `fokos.p.${tableName}`;
		await splitRoot(a);
		await vi.waitFor(async () => expect(await servedBitCount(shardGroup)).toBeGreaterThanOrEqual(1 + 2), WAIT);
		const read = (await adminOf(shardGroup, env.CUSTOM_PARTITION_DO).getTopology(
			{ protocol: FOKOS_PROTOCOL_LEVEL },
			shardGroup,
		)) as FokosTopologyRead;
		expect(parseHashBody((read as { body: Uint8Array }).body).bitCount).toBe(0);
	});

	it("one idempotency token with the same items applies the writes of each table", async () => {
		const { a, b } = sameNameTables();
		const items = [{ hashKey: "k1", operation: "put" as const, data: "v" }];
		await a.transactWriteItems({ items, clientRequestToken: "same-token" });
		await b.transactWriteItems({ items, clientRequestToken: "same-token" });
		expect((await a.getItem({ hashKey: "k1" })).item).toBeDefined();
		expect((await b.getItem({ hashKey: "k1" })).item).toBeDefined();
	});

	it("the GSI entries of each table stay in its own ns namespace", async () => {
		const { a, b } = sameNameTables();
		await a.putItem({ hashKey: "oa", sortKey: "s", data: { status: "OPEN", at: "t1", owner: "a" } });
		await b.putItem({ hashKey: "ob", sortKey: "s", data: { status: "OPEN", at: "t1", owner: "b" } });
		for (const [db, baseHashKey] of [
			[a, "oa"],
			[b, "ob"],
		] as const) {
			await vi.waitFor(async () => {
				const { items } = await db.gsi("byStatus").queryItems({ queries: [{ hashKey: "OPEN" }] });
				expect(items.map((item) => item.baseHashKey)).toEqual([baseHashKey]);
			}, TARGET_WAIT);
		}
	});
});

describe("FokosDB — the admin of a promoted routingHash", () => {
	/** The kinds of the reports that the admin `name` holds for `shardGroup`. */
	const reportKinds = async (name: string, shardGroup: string) =>
		await runInDurableObject(env.FOKOS_ADMIN_DO.getByName(name), (_: FokosDBAutoAdminDO, state) =>
			state.storage.sql
				.exec<{ kind: string }>(`SELECT kind FROM fokos_topo_repartitions WHERE shard_group = ?1 ORDER BY kind`, shardGroup)
				.toArray()
				.map((r) => r.kind),
		);
	const groupRow = async (name: string, shardGroup: string) =>
		await runInDurableObject(env.FOKOS_ADMIN_DO.getByName(name), (_: FokosDBAutoAdminDO, state) =>
			state.storage.sql
				.exec<{ epoch: number; reset_at: number }>(`SELECT epoch, reset_at FROM fokos_topo_groups WHERE shard_group = ?1`, shardGroup)
				.one(),
		);
	type Entrypoint = (opts: { props: TopologyAdminAddress }) => Fetcher;
	const entrypointRead = async (props: TopologyAdminAddress, path: string) => {
		const error = console.error;
		console.error = () => {};
		try {
			return await (exports as unknown as { FokosDBTopologyCache: Entrypoint })
				.FokosDBTopologyCache({ props })
				.fetch(`http://topology${path}`);
		} finally {
			console.error = error;
		}
	};

	it("a promotion reaches both admins, a range split only the admin of its routingHash, and destroy resets both", async () => {
		const tableName = `topotest.${crypto.randomUUID().replaceAll("-", "")}`;
		const shardGroup = `fokos.p.${tableName}`;
		const { root, hashPartition } = await makeRangeRoot(2, {
			tableName,
			namespaces: testNamespaces("PARTITION_DO", "TRANSACTION_COORDINATOR_DO", undefined, true),
			topologyEntrypoint: "FokosDBTopologyCache",
		});
		await root.splitRange("a");
		const routingHash = hashPartition.routingHashOf("alice");
		const fp = namespaceFingerprint(env.PARTITION_DO, undefined);
		const groupAdmin = topologyAdminName(shardGroup, fp);
		const routingHashAdmin = routingHashTopologyAdminName(shardGroup, fp, routingHash);

		await vi.waitFor(async () => {
			for (const partition of [hashPartition, root, ...(await root.children())]) {
				await partition.runDueWork();
			}
			expect(await reportKinds(routingHashAdmin, shardGroup)).toEqual(["key_promotion", "range_split"]);
			expect(await reportKinds(groupAdmin, shardGroup)).toEqual(["key_promotion"]);
		}, WAIT);

		// A caller reads the range topology from the admin of the routingHash, after its build.
		await vi.waitFor(async () => {
			const read = (await env.FOKOS_ADMIN_DO.getByName(routingHashAdmin).getRangeTopology(
				{ protocol: FOKOS_PROTOCOL_LEVEL },
				shardGroup,
				routingHash,
			)) as FokosTopologyRead;
			expect(parseRangeBody((read as { body: Uint8Array }).body).n).toBeGreaterThan(0);
		}, WAIT);
		const cache = topologyCacheFor(hashPartition.ctx, "nsFp", () => {}, systemPlatform);
		const response = await cache!.fetch(topologyGetForRangePath(shardGroup, routingHash), AbortSignal.timeout(5_000), routingHash);
		expect(response.status).toBe(200);
		expect(parseRangeBody(new Uint8Array(await response.arrayBuffer())).n).toBeGreaterThan(0);
		// The entrypoint answers a read only from the admin that holds it.
		const nsAdminFp = namespaceFingerprint(env.FOKOS_ADMIN_DO, undefined);
		const groupProps = { nsAdminFp, name: groupAdmin };
		const routingHashProps = { nsAdminFp, name: routingHashAdmin };
		expect((await entrypointRead(groupProps, topologyGetForRangePath(shardGroup, routingHash))).status).toBe(503);
		expect((await entrypointRead(routingHashProps, topologyGetPath(shardGroup))).status).toBe(503);

		await new FokosDB(options(tableName)).destroy();
		expect(await reportKinds(routingHashAdmin, shardGroup)).toEqual([]);
		expect(await reportKinds(groupAdmin, shardGroup)).toEqual([]);
		const routingHashReset = await groupRow(routingHashAdmin, shardGroup);
		const groupReset = await groupRow(groupAdmin, shardGroup);
		expect([routingHashReset.epoch, groupReset.epoch]).toEqual([1, 1]);
		// The admin of the routingHash is reset during the traversal, and the admin of the shard group after it.
		expect(routingHashReset.reset_at).toBeLessThanOrEqual(groupReset.reset_at);
	});
});
