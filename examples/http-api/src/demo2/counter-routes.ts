import { Hono } from "hono";
import { FokosShardingClient, KeyCodec, itemSpan, type RouteKey } from "fokosdb/sharding/client";
import type { CounterOps, CounterPolicy, CounterStats } from "./counter-host.js";
import { collectTree, jsonBody, retryWhileMigrating, topologyOf, traceOf, type ActionTrace, type TreeNode } from "./shared.js";

/** Demo 1 routes: counter writes, the kill of a splitting partition, and the reconciliation of the writes. */

const MAX_REQUESTS = 5;

function client(env: Env) {
	return new FokosShardingClient<CounterPolicy, CounterOps>({
		topology: { shardGroup: "counter_demo", rootTreesN: 1, hashSplitN: 4 },
		rangeConfig: { rangeSplitN: 4, rangeAncestors: { fromRoot: 0, fromLeaf: 3 } },
		policy: { maxRequests: MAX_REQUESTS },
		stub: (_ctx, doName) => stub(env, doName),
	});
}

/** A counter key has no sort key. */
function counterKey(key: string): RouteKey {
	return { hashKey: KeyCodec.encode(key), sortKey: KeyCodec.encodeOptional(undefined) };
}

/** The table has one root, so every key resolves to it. */
function rootOf(env: Env) {
	return client(env).entryOf(itemSpan(counterKey("root")));
}

/**
 * A write goes to a random key of 32 keys, so the writes spread over the partitions. The hash of a
 * fixed key set always selects the same children, and then only one branch of the tree grows.
 */
const KEY_COUNT = 32;
const randomKey = () => `counter-${Math.floor(Math.random() * KEY_COUNT)}`;

function stub(env: Env, doName: string) {
	return env.COUNTER_PARTITION_DO.getByName(doName);
}

function collectCounterTree(env: Env): Promise<TreeNode<CounterStats>[]> {
	return collectTree(client(env), rootOf(env), (doName) => stub(env, doName).getCounterStats());
}

/**
 * Compares the writes that the Worker saw succeed with the sum of the rows in the tree. A router
 * keeps an old copy of its rows until every child has acknowledged its import. A child comes after
 * its parent in the list, so the last value for a key is the current value.
 */
async function reconcile(env: Env, nodes: TreeNode<CounterStats>[]) {
	const acknowledgedWrites = await stub(env, rootOf(env).doName).getAcknowledged();
	const values = new Map<string, number>();
	for (const node of nodes) for (const r of node.stats.rows) values.set(r.key, r.val);
	const presentWrites = [...values.values()].reduce((a, b) => a + b, 0);
	return { acknowledgedWrites, presentWrites, reconciled: acknowledgedWrites === presentWrites };
}

async function increment(env: Env, key: string, amount: number) {
	const routeKey = counterKey(key);
	const counters = client(env);
	const { value, routing } = await counters.call(
		"increment",
		itemSpan(routeKey),
		{ hashKey: routeKey.hashKey, amount },
		{ retry: retryWhileMigrating() },
	);
	await stub(env, rootOf(env).doName).recordAcknowledged(amount);
	return { value, trace: traceOf(counters.entryOf(itemSpan(routeKey)), routing) };
}

export const counterRoutes = new Hono<{ Bindings: Env }>();

counterRoutes.get("/topology", async (c) => {
	const nodes = await collectCounterTree(c.env);
	const topology = topologyOf("demo1", nodes, ({ stats }) => ({
		role: stats.role === "router" ? "router" : "leaf",
		kind: "hash",
		status: stats.repartitionState ?? "active",
		importState: stats.importState,
		// A hash split cannot divide one key, so the host keeps a partition with one hot key as it is.
		label: stats.role === "owner" && stats.rows.length === 1 && stats.requestCount >= MAX_REQUESTS ? "1 key: no split" : null,
		itemCount: stats.rows.length,
		requestCount: stats.requestCount,
	}));
	return c.json({ ...topology, reconciliation: await reconcile(c.env, nodes) });
});

counterRoutes.post("/increment", async (c) => {
	const { key = randomKey(), amount = 1 } = await jsonBody<{ key: string; amount: number }>(c);
	const { value, trace } = await increment(c.env, key, amount);
	return c.json({ success: true, result: value, trace });
});

counterRoutes.post("/batch-increment", async (c) => {
	const { count = 5 } = await jsonBody<{ count: number }>(c);
	let trace: ActionTrace | undefined;
	for (let i = 0; i < count; i++) ({ trace } = await increment(c.env, randomKey(), 1));
	return c.json({ success: true, result: { count }, trace });
});

counterRoutes.post("/kill", async (c) => {
	// The source of a split holds the pages that its children still pull, so the demo crashes the source.
	const victim = (await collectCounterTree(c.env)).find((n) => n.stats.repartitionState !== null);
	if (!victim) return c.json({ success: false, error: "no partition is splitting now" });
	// `ctx.abort()` ends the call with an error, so the error means success.
	await stub(c.env, victim.ref.doName)
		.debugAbort()
		.catch(() => {});
	return c.json({ success: true, result: { killed: victim.ref.doName } });
});

counterRoutes.post("/reset", async (c) => {
	await client(c.env).destroy();
	return c.json({ success: true });
});
