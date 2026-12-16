/**
 * The route of every FokosDB operation through a small partition tree, with a topology cache that
 * knows the whole tree, and with one that knows only the first split.
 *
 * The tree: the root `h.0` split into `h.0.0` and `h.0.1`, and one of them split again. The hash key
 * `alice` is promoted, and its range tree split once. The test records each Durable Object stub that
 * the request makes, in order: the first one is the entry of the client, and the others are the
 * forwards between partitions and the coordinator calls.
 */
import { runDurableObjectAlarm } from "cloudflare:test";
import { env } from "cloudflare:workers";
import { describe, expect, it, vi } from "vitest";
import { FokosDB, type FokosDBOptions } from "../../src/client/db.js";
import type { FokosMeta } from "../../src/protocol/fokosdb/meta.js";
import { KeyCodec } from "../../src/sharding/key-codec.js";
import { namespaceFingerprint } from "../../src/shared/namespaces.js";
import { testNamespaces } from "../namespaces.js";
import { topologyAdminName } from "../../src/shared/partition-context.js";
import { parseHashBody } from "../../src/sharding/topology-codec.js";
import type { FokosTopologyRead } from "../../src/protocol/sharding/topology.js";
import { kb } from "../partition-do/helpers.js";
import { CONTROLLED_NS, makePartition, rangeOf, type TestPartition } from "../partition-do/partition-harness.js";
import type { ControlledPartitionDO } from "../controlled-partition-do.js";
import { controlledCoordinator } from "../transactions/tx-helpers.js";
import { FOKOS_PROTOCOL_LEVEL } from "../../src/protocol/sharding/level.js";

/** `FOKOS_ROUTING_TRACE=1` in the shell prints the trace (vitest.config.ts). */
declare const __FOKOS_ROUTING_TRACE__: string;
const TRACE_MARK = "ROUTING_TRACE ";
const WAIT = { timeout: 40_000, interval: 200 };

type Namespace = { getByName: (name: string, ...rest: unknown[]) => unknown };

/** Each stub that a call makes, as `binding:name after the shard group`. */
function recordStubs(): { calls: string[]; stop: () => void } {
	const calls: string[] = [];
	const restore: Array<() => void> = [];
	for (const binding of ["CONTROLLED_PARTITION_DO", "CONTROLLED_TRANSACTION_COORDINATOR_DO"] as const) {
		const ns = env[binding] as unknown as Namespace;
		const original = ns.getByName;
		ns.getByName = (name: string, ...rest: unknown[]) => {
			calls.push(`${binding === "CONTROLLED_PARTITION_DO" ? "p" : "tc"}:${name.slice(name.indexOf("~") + 1)}`);
			return original.call(ns, name, ...rest);
		};
		restore.push(() => {
			ns.getByName = original;
		});
	}
	return { calls, stop: () => restore.forEach((r) => r()) };
}

/** The number of hash partitions that the admin of the shard group knows. */
async function servedBitCount(shardGroup: string): Promise<number> {
	const admin = env.FOKOS_ADMIN_DO.getByName(topologyAdminName(shardGroup, namespaceFingerprint(env.CONTROLLED_PARTITION_DO, undefined)));
	const read = (await admin.getTopology({ protocol: FOKOS_PROTOCOL_LEVEL }, shardGroup)) as FokosTopologyRead;
	return "body" in read ? parseHashBody((read as { body: Uint8Array }).body).bitCount : 0;
}

type TraceRow = { scenario: string; op: string; calls: string[]; forwardCount: number; executed: string[] };

function nameOf(doName: string | undefined): string {
	return doName === undefined ? "?" : doName.slice(doName.indexOf("~") + 1);
}

async function trace<T extends { meta: FokosMeta }>(
	rows: TraceRow[],
	scenario: string,
	op: string,
	run: () => Promise<T>,
): Promise<TraceRow> {
	const recorder = recordStubs();
	let result: T;
	try {
		result = await run();
	} finally {
		recorder.stop();
	}
	const row = {
		scenario,
		op,
		calls: recorder.calls,
		forwardCount: result.meta.forwardCount,
		executed: result.meta.partitions.map((p) => nameOf(p.servedByActorName)),
	};
	rows.push(row);
	return row;
}

describe("the route of each operation through a partition tree", () => {
	it("enters at the deepest known partition, with a warm cache and with a stale one", { timeout: 240_000 }, async () => {
		const tableName = `trace.${crypto.randomUUID().replaceAll("-", "")}`;
		const shared = {
			rangeSplitN: 2,
			hashSplitConditions: { maxSizeMb: 1 },
			rangeSplitConditions: { maxSizeMb: 1 },
			namespaces: testNamespaces("CONTROLLED_PARTITION_DO", "CONTROLLED_TRANSACTION_COORDINATOR_DO", undefined, true),
			topologyEntrypoint: "FokosDBTopologyCache",
		};
		const options = (extra: Partial<FokosDBOptions>): FokosDBOptions => ({
			table: { name: tableName, rootTreesN: 1, hashSplitN: 2, coordinatorRootsN: 1 },
			...shared,
			...extra,
		});
		const root = makePartition({ tableName, rootTreesN: 1, hashSplitN: 2, ns: CONTROLLED_NS, ...shared });
		const rows: TraceRow[] = [];

		// The clients, the partitions, and the coordinator of this isolate share one entry of the topology
		// cache. A refresh by a partition or by the coordinator would give the stale client the later
		// splits, so they do not refresh it. Only the fresh client does.
		const NO_REFRESH = { topologyRefreshMs: 3_600_000 };
		const noRefresh = async (...partitions: TestPartition[]) => {
			for (const p of partitions) {
				await (p.stub as unknown as DurableObjectStub<ControlledPartitionDO>).testConfig(NO_REFRESH);
			}
		};
		await noRefresh(root);

		// Every partition of the tree reports its splits and promotions to the admin.
		const nodes: TestPartition[] = [root];
		const report = async () => {
			for (const node of nodes) {
				await node.runDueWork();
				await runDurableObjectAlarm(node.stub);
			}
		};

		// ── The first split, and a client that learns only it ──
		const [c0, c1] = await root.splitHash();
		nodes.push(c0, c1);
		await noRefresh(c0, c1);
		// The admin knows the root and its two children before the stale client reads the topology once.
		await vi.waitFor(async () => {
			await report();
			expect(await servedBitCount(`fokos.p.${tableName}`)).toBe(3);
		}, WAIT);
		const stale = new FokosDB(options({ topologyRefreshMs: 3_600_000 }));
		await controlledCoordinator(stale).testConfig(NO_REFRESH);
		await stale.putItem({ hashKey: "warm", data: "w" });
		await vi.waitFor(async () => {
			expect((await stale.getItem({ hashKey: "warm" })).meta.forwardCount).toBe(0);
		}, WAIT);

		// ── The second split, the promotion of `alice`, and the split of its range tree ──
		const [g0, g1] = await c0.splitHash();
		nodes.push(g0, g1);
		await noRefresh(g0, g1);
		const aliceLeaf = await root.leafOwning("alice");
		for (const sk of ["a1", "a2", "z1", "z2"]) {
			await aliceLeaf.put({ hashKey: kb("alice"), sortKey: kb(sk), data: sk, kind: "text" });
		}
		await aliceLeaf.rpc.debugForcePromoteKey(aliceLeaf.ctx, { hashKey: kb("alice") });
		const rangeRoot = await aliceLeaf.awaitPromoted("alice");
		const [r0, r1] = await rangeRoot.splitRange("m");
		nodes.push(rangeRoot, r0, r1);
		await noRefresh(rangeRoot, r0, r1);
		const r0End = rangeOf(r0.ctx).endBoundary!;

		// One hash key in each hash leaf, and two sort keys of `alice` in each range leaf.
		const leaves = new Map<string, string>();
		for (let i = 0; leaves.size < 3 && i < 200; i++) {
			const key = `k${i}`;
			const leaf = await root.leafOwning(key);
			if (!leaves.has(leaf.doName)) {
				leaves.set(leaf.doName, key);
				await leaf.put({ hashKey: kb(key), sortKey: kb("s"), data: key, kind: "text" });
			}
		}
		const [kDeep, kOther, kShallow] = [leaves.get(g0.doName)!, leaves.get(g1.doName)!, leaves.get(c1.doName)!];
		const inR0 = "a1";
		const inR1 = "z1";
		expect(KeyCodec.compare(kb(inR0), r0End) < 0 && KeyCodec.compare(kb(inR1), r0End) >= 0).toBe(true);

		const operations = (db: FokosDB): Array<[string, () => Promise<{ meta: FokosMeta }>]> => [
			[`getItem ${kDeep} (depth 2)`, () => db.getItem({ hashKey: kDeep, sortKey: "s" })],
			[`getItem ${kShallow} (depth 1)`, () => db.getItem({ hashKey: kShallow, sortKey: "s" })],
			[`getItem alice/${inR0} (range leaf)`, () => db.getItem({ hashKey: "alice", sortKey: inR0 })],
			[`getItem alice/${inR1} (range leaf)`, () => db.getItem({ hashKey: "alice", sortKey: inR1 })],
			[`putItem ${kDeep}`, () => db.putItem({ hashKey: kDeep, sortKey: "p", data: "p" })],
			[`putItem alice/${inR1}`, () => db.putItem({ hashKey: "alice", sortKey: "z9", data: "p" })],
			[`deleteItem ${kShallow}`, () => db.deleteItem({ hashKey: kShallow, sortKey: "p" })],
			[`queryItems ${kDeep}`, () => db.queryItems({ queries: [{ hashKey: kDeep }] })],
			[`queryItems alice, whole range tree`, () => db.queryItems({ queries: [{ hashKey: "alice" }] })],
			[
				`queryItems alice, inside one range leaf`,
				() => db.queryItems({ queries: [{ hashKey: "alice", sortKeyCondition: { op: "begins_with", prefix: "a" } }] }),
			],
			[`scanItems the table (count)`, () => db.scanItems({ select: "count" })],
			[
				`batchGetItems one key in each leaf`,
				() =>
					db.batchGetItems({
						items: [
							{ hashKey: kDeep, sortKey: "s" },
							{ hashKey: kOther, sortKey: "s" },
							{ hashKey: kShallow, sortKey: "s" },
							{ hashKey: "alice", sortKey: inR0 },
							{ hashKey: "alice", sortKey: inR1 },
						],
					}),
			],
			[
				`batchWriteItems one key in each leaf`,
				() =>
					db.batchWriteItems({
						items: [
							{ operation: "put", hashKey: kDeep, sortKey: "b", data: "b" },
							{ operation: "put", hashKey: kShallow, sortKey: "b", data: "b" },
							{ operation: "put", hashKey: "alice", sortKey: "a9", data: "b" },
						],
					}),
			],
			[
				`transactWriteItems one partition (fast path)`,
				() => db.transactWriteItems({ items: [{ operation: "put", hashKey: kDeep, sortKey: "t", data: "t" }] }),
			],
			[
				`transactWriteItems three partitions (coordinator)`,
				() =>
					db.transactWriteItems({
						items: [
							{ operation: "put", hashKey: kDeep, sortKey: "t2", data: "t" },
							{ operation: "put", hashKey: kShallow, sortKey: "t2", data: "t" },
							{ operation: "put", hashKey: "alice", sortKey: "z8", data: "t" },
						],
					}),
			],
			[
				`transactGetItems three partitions`,
				() =>
					db.transactGetItems({
						items: [
							{ hashKey: kDeep, sortKey: "s" },
							{ hashKey: kShallow, sortKey: "s" },
							{ hashKey: "alice", sortKey: inR1 },
						],
					}),
			],
		];

		// ── The stale client: it knows the first split only ──
		for (const [op, run] of operations(stale)) {
			await trace(rows, "stale", op, run);
		}

		// ── A client whose cache knows the whole tree ──
		// The coordinator reads the same cache entry, and the refresh of this client also updates it.
		const fresh = new FokosDB(options({ topologyRefreshMs: 0 }));
		const warmUp = operations(fresh).filter(([op]) => op.startsWith("getItem") || op.includes("coordinator"));
		await vi.waitFor(async () => {
			await report();
			for (const [, run] of warmUp) {
				expect((await run()).meta.forwardCount).toBe(0);
			}
		}, WAIT);
		for (const [op, run] of operations(fresh)) {
			await trace(rows, "fresh", op, run);
		}

		if (__FOKOS_ROUTING_TRACE__ !== "") {
			console.log(TRACE_MARK + JSON.stringify({ tree: nodes.map((n) => nameOf(n.doName)), rows }));
		}

		// No request enters at the root or goes through it: each one enters at the deepest partition that
		// the cache of its sender knows.
		const rootName = `p:${nameOf(root.doName)}`;
		for (const row of rows) {
			expect(row.calls, `${row.scenario}: ${row.op}`).not.toContain(rootName);
		}
		const fwd = (scenario: string) => Object.fromEntries(rows.filter((r) => r.scenario === scenario).map((r) => [r.op, r.forwardCount]));
		const name = (p: TestPartition) => `p:${nameOf(p.doName)}`;
		const freshRows = rows.filter((r) => r.scenario === "fresh");
		// With a cache that knows the whole tree, a request makes no forward. Two requests need a router:
		// a query of the whole range tree enters at its root, which forwards to each range leaf, and a scan
		// enters at the hash leaf of `alice`, which reads the range tree.
		const SCAN = "scanItems the table (count)";
		const WHOLE_RANGE_TREE = "queryItems alice, whole range tree";
		const { [SCAN]: _scanForwards, ...freshForwards } = fwd("fresh");
		expect(freshForwards).toEqual(
			Object.fromEntries(freshRows.filter((r) => r.op !== SCAN).map((r) => [r.op, r.op === WHOLE_RANGE_TREE ? 2 : 0])),
		);
		// The scan forwards only into the range tree, never through a hash router. The hash leaf goes to a
		// range leaf directly when it learned the slice of that leaf before, else through the range root. So
		// the scan makes 2 forwards, or 3 with the range root.
		const scan = freshRows.find((r) => r.op === SCAN)!;
		const intoRangeTree = scan.calls.filter((c) => c.startsWith("p:r."));
		expect(intoRangeTree.length, scan.calls.join(" > ")).toBe(scan.forwardCount);
		expect([2, 3], scan.calls.join(" > ")).toContain(scan.forwardCount);
		for (const row of freshRows.filter((r) => r.forwardCount === 0)) {
			expect(
				row.calls.filter((c) => c.startsWith("p:")).every((c) => row.executed.includes(c.slice(2))),
				row.op,
			).toBe(true);
		}
		// With a cache that knows only the first split, a request for a key below `h.0.0` enters at `h.0.0`,
		// the deepest partition that it knows, and not at the root.
		for (const row of rows.filter((r) => r.scenario === "stale" && r.calls[0]?.startsWith("p:"))) {
			expect([name(c0), name(c1)], row.op).toContain(row.calls[0]);
		}
	});
});
