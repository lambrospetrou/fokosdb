/**
 * The test harness for the repartition flow: several partitions, each with its own real
 * `FokosShardingStore` and `PartitionStore` and its own source and target halves, driven step by
 * step from one test.
 *
 * Each node is a real Durable Object, so every store call runs against real SQLite and real KV. A
 * node is entered through `runInDurableObject`, which is also what makes a peer call work: the peer
 * adapter enters the destination node and invokes the method on a half built over ITS storage, so a
 * control call lands on the real receiving flow with no Durable Object RPC and no serialization in
 * between. The Workers runtime forbids touching one DO's storage from another's context, so a
 * callback only ever touches the node it is inside.
 *
 * Both halves are rebuilt on every entry. That costs nothing — the only in-memory state either holds
 * is the source's split cache — and it means every test runs against a cold cache, which is what the
 * RFC requires of it: eviction must not change behaviour.
 */
import { runInDurableObject } from "cloudflare:test";
import type { FokosDBPartitionDO } from "../../src/server/do-partition.js";
import { testPartitionStub } from "../stub-helpers.js";
import { KeyCodec } from "../../src/sharding/key-codec.js";
import type { FokosCompositeKey, KeyBytes, RoutingHash } from "../../src/protocol/sharding/keys.js";
import { ALL_ROWS, routingHashFor, testRoutingHashSeedResolver } from "../routing-hash.js";
import { createTableConfig } from "../../src/shared/partition-context.js";
import type { FokosDBRouteContext } from "../../src/protocol/fokosdb/policy.js";
import {
	isRangePartition,
	partitionIdentityFrom,
	PartitionIdHelper,
	resolveRangePartitionContext,
} from "../../src/sharding/partition-id.js";
import { FokosRouter } from "../../src/sharding/router.js";
import type { FokosPartitionIdentity } from "../../src/sharding/route-context.js";
import { PartitionStore, type PendingTxItem } from "../../src/shared/partition/partition-store.js";
import { FokosShardingStore } from "../../src/sharding/sharding-store.js";
import { resolveRuntimeConfig, type FokosRuntimeConfigOverrides } from "../../src/sharding/runtime-config.js";
import { FokosMigrationHost } from "../../src/shared/partition/fokos-migration-host.js";
import { SplitPlanner } from "../../src/shared/partition/split-planner.js";
import { ITEMS_MODEL, maxItemEstimate } from "../../src/shared/partition/item-size.js";
import {
	RepartitionSource,
	RepartitionTarget,
	type RepartitionSourceDeps,
	type RepartitionTargetDeps,
} from "../../src/sharding/repartition-flow.js";
import type { FokosRepartitionPeer } from "../../src/sharding/repartition-types.js";
import type { FokosPartitionRef } from "../../src/protocol/sharding/route-context.js";
import type {
	FokosInitRequest,
	FokosMigrationAckRequest,
	FokosMigrationPage,
	FokosMigrationPullRequest,
	FokosStartImportRequest,
} from "../../src/protocol/sharding/control.js";
import { routingHashOf } from "../../src/sharding/hash-primitives.js";
import { promotedRoutingHashOf, rangeStorageInterval } from "../../src/sharding/repartition-slice.js";
import { systemPlatform } from "../../src/shared/platform.js";
import { testNamespaces } from "../namespaces.js";

export const kb = (s: string) => KeyCodec.encode(s);

/**
 * The clock every test drives from. Steps take `now` explicitly, so a test asserts exact deadlines
 * rather than tolerances. It sits far in the future on purpose: anything a test writes without
 * naming a time carries the real clock, and a row whose deadline is in 2026 must still be due at T0.
 */
export const T0 = 4_000_000_000_000;

/**
 * What a test sees once it is inside a node. One partition is both halves: a hash child is a target
 * first and a source later, and the two share the store but never call each other.
 */
export type NodeEnv = {
	source: RepartitionSource;
	target: RepartitionTarget;
	/** The `fokos_` tables and `__fokos/` keys the flow reads and writes. */
	sharding: FokosShardingStore;
	/** The FokosDB data tables the migration host moves. */
	store: PartitionStore;
	storage: DurableObjectStorage;
	ctx: FokosDBRouteContext;
};

export type Node = {
	ctx: FokosDBRouteContext;
	ref: FokosPartitionRef;
	doName: string;
	/** Runs `fn` inside this node, against its own real storage. */
	enter<T>(fn: (e: NodeEnv) => T | Promise<T>): Promise<T>;
	/** Calls this node's peer surface, exactly as a remote source or target would. */
	peer: FokosRepartitionPeer;
};

export type Cluster = {
	/** The root context of the one-root table every node of the cluster belongs to. */
	base: FokosDBRouteContext;
	/** The node for a context, created on first use so a target exists before it is initialized. */
	node(ctx: FokosDBRouteContext): Node;
	hashNode(idxs: number[]): Node;
	/** The range node of the routingHash of `hashKey`, with the composite interval `[start, end)`. */
	rangeNode(from: FokosDBRouteContext, hashKey: KeyBytes, start: FokosCompositeKey | null, end: FokosCompositeKey | null): Node;
	/** Per-node counts of the side effects the flow asks its DO for. */
	scheduled(doName: string): number;
	alarms(doName: string): number[];
	/** Makes the next `init` action this node serves fail, once. */
	failNextInit(doName: string, message?: string): void;
	/** Makes the next `migrationPull` action this node serves answer with `page`, once. */
	nextPullPage(doName: string, page: FokosMigrationPage): void;
	/** Each `onRepartitionCutover` call of a node, with the stored state of the repartition during the call. */
	cutovers(doName: string): Array<{ id: string; kind: string; state: string | undefined }>;
};

/**
 * The table of every cluster. A cluster keeps its storage apart with the suffix of its stub names, so
 * two clusters can share the table, and `P` gives the routingHash of each node.
 */
const CLUSTER_TABLE = "repartition";

/** The routingHash of a hash key in the shard group of every cluster, as a node of the cluster stores it. */
export const P = (hk: KeyBytes): RoutingHash => routingHashFor(hk, `fokos.p.${CLUSTER_TABLE}`);

export type ClusterOptions = {
	hashSplitN?: number;
	rangeSplitN?: number;
	/** Runtime settings over the defaults, for example a smaller migration page. */
	runtimeConfig?: FokosRuntimeConfigOverrides;
};

export function makeCluster(opts: ClusterOptions = {}): Cluster {
	const cfg = createTableConfig({
		table: {
			name: CLUSTER_TABLE,
			rootTreesN: 1,
			hashSplitN: opts.hashSplitN ?? 2,
		},
		namespaces: testNamespaces(),
		rangeSplitN: opts.rangeSplitN ?? 2,
		hashSplitConditions: { maxSizeMb: 100 },
		rangeSplitConditions: { maxSizeMb: 500 },
	});
	const base = new FokosRouter(cfg.topology, cfg.rangeConfig, cfg.policy, undefined, testRoutingHashSeedResolver).allRoots()[0];
	const runtimeConfig = resolveRuntimeConfig(opts.runtimeConfig);

	const nodes = new Map<string, Node>();
	const scheduled = new Map<string, number>();
	const alarms = new Map<string, number[]>();
	const initFailures = new Map<string, string>();
	const cannedPages = new Map<string, FokosMigrationPage>();
	const cutovers = new Map<string, Array<{ id: string; kind: string; state: string | undefined }>>();
	const suffix = crypto.randomUUID();

	const cluster: Cluster = {
		base,
		node(ctx) {
			const existing = nodes.get(ctx.doName);
			if (existing) {
				return existing;
			}
			const node = makeNode(ctx);
			nodes.set(ctx.doName, node);
			return node;
		},
		hashNode(idxs) {
			const { opaque, doName } = PartitionIdHelper.fromHashIdxs(base.topology.shardGroup, idxs).encode(true);
			return cluster.node({ ...base, doName: doName!, partitionId: opaque });
		},
		rangeNode(from, hashKey, start, end) {
			return cluster.node(
				resolveRangePartitionContext(from, routingHashOf(hashKey, from.topology.shardGroup, testRoutingHashSeedResolver), start, end),
			);
		},
		scheduled: (doName) => scheduled.get(doName) ?? 0,
		alarms: (doName) => alarms.get(doName) ?? [],
		failNextInit: (doName, message = "simulated init failure") => initFailures.set(doName, message),
		nextPullPage: (doName, page) => cannedPages.set(doName, page),
		cutovers: (doName) => cutovers.get(doName) ?? [],
	};

	function makeNode(ctx: FokosDBRouteContext): Node {
		// The DO name carries a per-cluster suffix so two clusters in one test file never share storage.
		const stubName = `rf.${suffix}.${ctx.doName}`;

		// The stub is resolved on every entry, never cached. A Durable Object stub is an I/O object
		// bound to the context that made it, and a peer call is made from INSIDE another node's context
		// — a cached stub would fail there with "cannot perform I/O on behalf of a different Durable
		// Object", which is exactly the hop this harness exists to exercise.
		const enter = async <T>(fn: (e: NodeEnv) => T | Promise<T>): Promise<T> =>
			await runInDurableObject(testPartitionStub(stubName), async (_i: FokosDBPartitionDO, state: DurableObjectState) => {
				const storage = state.storage;
				const sharding = new FokosShardingStore(storage);
				// The floor gives the bucket threshold m = 1, so each routingHash with an item has a bucket.
				const store = new PartitionStore(storage, {
					isRangeLeaf: () => isRangePartition(ctx),
					promotionFloor: () => maxItemEstimate(ITEMS_MODEL),
				});
				sharding.runMigrations();
				store.runMigrations();
				// The stored identity is what the flow reads back, so a target has none until the init action. A
				// node that has none yet answers with the identity its context decodes to, as a root does.
				const deps = makeDeps(ctx.doName, sharding, store, ctx);
				const source = new RepartitionSource(sharding, deps);
				const target = new RepartitionTarget(sharding, deps);
				return await fn({ source, target, sharding, store, storage, ctx });
			});

		return {
			ctx,
			ref: { partitionId: ctx.partitionId, doName: ctx.doName },
			doName: ctx.doName,
			enter,
			// The peer surface of a real flow over a real store — the same four actions a remote
			// participant would reach over Workers RPC, with the transport taken out.
			peer: {
				async fokosRpc(action: string, req: unknown): Promise<unknown> {
					switch (action) {
						case "init": {
							const failure = initFailures.get(ctx.doName);
							if (failure !== undefined) {
								initFailures.delete(ctx.doName);
								throw new Error(failure);
							}
							return await enter((e) => e.target.initAsTarget(req as FokosInitRequest));
						}
						case "startImport":
							return await enter((e) => e.target.startImport(req as FokosStartImportRequest));
						case "migrationPull": {
							const canned = cannedPages.get(ctx.doName);
							if (canned !== undefined) {
								cannedPages.delete(ctx.doName);
								return canned;
							}
							return await enter((e) => e.source.servePage(req as FokosMigrationPullRequest));
						}
						case "migrationAck":
							return await enter((e) => e.source.acceptAck(req as FokosMigrationAckRequest));
						default:
							throw new Error(`the repartition flow does not send the action ${action}`);
					}
				},
			} as FokosRepartitionPeer,
		};
	}

	function makeDeps(
		doName: string,
		sharding: FokosShardingStore,
		store: PartitionStore,
		ctx: FokosDBRouteContext,
	): RepartitionSourceDeps & RepartitionTargetDeps {
		const identity = (): FokosPartitionIdentity =>
			sharding.getIdentity() ??
			partitionIdentityFrom(ctx, testRoutingHashSeedResolver, isRangePartition(ctx) ? { depth: 0, ancestors: [] } : undefined);
		return {
			platform: systemPlatform,
			snapshots: {
				canSnapshot: () => false,
				snapshot: () => Promise.reject(new Error("unused")),
				scheduleRestore: () => Promise.reject(new Error("unused")),
			},
			databaseSize: () => store.databaseSize,
			blockConcurrencyWhile: (fn) => fn(),
			fork: {
				actorId: "unused",
				actorIdOf: () => "unused",
				restart: () => {},
				maxSizeBytes: () => 0,
			},
			// A target exists as soon as its source names it, exactly as a real DO does: a Durable Object
			// is created by the first call that reaches it, not registered in advance.
			getPeer: (ref) => cluster.node({ ...base, doName: ref.doName, partitionId: ref.partitionId }).peer,
			hooks: {
				evaluateSplit: () => false,
				migration: new FokosMigrationHost({
					store,
					logParams: () => ({ doName, partitionId: ctx.partitionId }),
					captureChanges: () => false,
					selfId: () => doName,
					routingHashForKey: (hashKey) => routingHashOf(hashKey, ctx.topology.shardGroup, testRoutingHashSeedResolver),
					trimSubclassStep: () => null,
				}),
				computeRangeBoundaries: ({ routingHash, start, end, childCount }) =>
					new SplitPlanner({
						itemStats: store.itemStats,
						source: {
							probeRoutingHashes: () => store.probeRoutingHashes("items"),
							compositeKeyFacts: (rh, from, to, order) => store.compositeKeyFacts(rh, from, to, order),
							countItems: (rh, from, to, limit) => store.countItems(rh, from, to, limit),
						},
						databaseSize: () => store.databaseSize,
						promotionFraction: () => 0.5,
						rangeSplitN: () => childCount,
						logName: "fokos/partition",
						logParams: () => ({ doName }),
					}).rangeBoundaries(routingHash, start, end, childCount),
				onRepartitionCutover: (plan) => {
					const calls = cutovers.get(doName) ?? [];
					calls.push({ id: plan.id, kind: plan.kind, state: sharding.getRepartition(plan.id)?.state });
					cutovers.set(doName, calls);
				},
				cleanupSourceStep: (plan) => {
					if (plan.kind !== "key_promotion") {
						return store.deletePendingTxCopiesBatch(null, CLEANUP_BATCH);
					}
					const routingHash = promotedRoutingHashOf(plan);
					if (!store.deletePendingTxCopiesBatch(routingHash, CLEANUP_BATCH)) {
						return false;
					}
					if (!store.deleteForeignItems(rangeStorageInterval(routingHash, null, null), CLEANUP_BATCH, Infinity).done) {
						return false;
					}
					store.itemStats.remove(routingHash);
					return true;
				},
			},
			identity: () => ({ ctx, identity: identity() }),
			hasIdentity: () => sharding.getIdentity() !== undefined,
			applyTargetIdentity: (req: FokosInitRequest) => {
				const target = req.target as FokosDBRouteContext;
				const range = isRangePartition(target) ? { depth: req.rangeDepth ?? 0, ancestors: req.rangeAncestors ?? [] } : undefined;
				sharding.putIdentity(partitionIdentityFrom(target, testRoutingHashSeedResolver, range));
				sharding.putPolicy({ rangeConfig: target.rangeConfig, policy: target.policy, policyVersion: target.policyVersion });
				// This harness keeps its identity in the store only, so it has no in-memory step to take.
				return () => {};
			},
			scheduleWork: () => scheduled.set(doName, (scheduled.get(doName) ?? 0) + 1),
			config: () => runtimeConfig,
			routingHashSeedResolver: testRoutingHashSeedResolver,
			ensureAlarmSet: async (targetMs) => {
				alarms.set(doName, [...(alarms.get(doName) ?? []), targetMs]);
			},
			logParams: () => ({ test: "repartition-flow", doName }),
		};
	}

	return cluster;
}

/** Small enough that a promotion with a handful of rows needs more than one cleanup step. */
export const CLEANUP_BATCH = 2;

/** Writes one committed item straight into a node's store, as a user write would leave it. */
export function putItem(store: PartitionStore, hk: string, sk: string, data = `d-${hk}-${sk}`): void {
	store.upsertItem({ routingHash: P(kb(hk)), hk: kb(hk), sk: kb(sk), data, kind: "text", ttlAt: null, txOrderTs: 1 });
}

/** Writes one pending lock. The lock moves with its key to the target that owns the key. */
export function putLock(store: PartitionStore, hk: string, sk: string, transactionId = "tx-1"): void {
	store.insertPendingLock(lockRow(hk, sk, transactionId));
}

/** One unguarded lock row, for a test that writes it itself or compares an imported copy with it. */
export function lockRow(hk: string, sk: string, transactionId = "tx-1"): PendingTxItem {
	return {
		routingHash: P(kb(hk)),
		hk: kb(hk),
		sk: kb(sk),
		transaction_id: transactionId,
		transaction_ts: 1,
		operation: "put",
		op_list: [[0, "put"] as [number, "put"]],
		data: "pending",
		kind: "text",
		ttl_epoch_utc_seconds: null,
		coordinator_json: '{"doName":"tc-1"}',
		created_at: 1,
		guarded_at: null,
		next_recovery_at: 1,
	};
}

/** The number of lock rows under one hash key in a node's store. */
export function lockCount(store: PartitionStore, hk: string): number {
	return [...store.queryPendingTxPage(null, 1_000_000, ALL_ROWS)].filter((row) => KeyCodec.compare(row.hk, kb(hk)) === 0).length;
}

/** The `item_bytes` sum of the bucket of the routingHash of one hash key, which the import maintains page by page. */
export function keySizeEstimate(storage: DurableObjectStorage, hk: string): number | undefined {
	return storage.sql
		.exec<{
			item_bytes: number;
		}>(`SELECT item_bytes FROM item_stats WHERE routing_hash = (SELECT routing_hash FROM items WHERE hk = ? LIMIT 1)`, kb(hk))
		.toArray()[0]?.item_bytes;
}

/** The bytes SQLite actually stored for one hash key, which the estimate must match exactly. */
export function storedBytes(storage: DurableObjectStorage, hk: string): number {
	return storage.sql.exec<{ n: number }>(`SELECT COALESCE(SUM(item_bytes), 0) AS n FROM items WHERE hk = ?`, kb(hk)).one().n;
}
