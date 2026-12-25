import { runInDurableObject } from "cloudflare:test";
import { describe, expect, it } from "vitest";
import { FokosError, FokosShardingStore, HashTopology, KeyCodec, SHARDING_UNAVAILABLE_CODES } from "../../src/sharding/index-server.js";
import type { FokosEnvelope } from "../../src/protocol/sharding/envelope.js";
import { PartitionIdHelper } from "../../src/sharding/partition-id.js";
import { routingHashOf } from "../../src/sharding/hash-primitives.js";
import { counterKey, makeCounterTable, stub } from "./counter-table.js";
import { testRoutingHashSeedResolver } from "../routing-hash.js";
import { callFokosRpc } from "../../src/sharding/client.js";
import { itemSpan, nextRoutingHash } from "../../src/sharding/storage-position.js";
import { FOKOS_PROTOCOL_LEVEL } from "../../src/protocol/sharding/level.js";

describe.concurrent("Sharding runtime — counter host", () => {
	it("splits the root on request volume and routes the next write through it", async () => {
		const table = makeCounterTable();
		const first = await table.increment("k-1", 2);
		expect(first.value).toEqual({ key: "k-1", val: 2 });
		expect(first.routing.forwardCount).toBe(0);

		// Five writes to more than one key get to the split threshold of the root.
		for (let i = 0; i < 4; i++) {
			await table.increment(`k-${i}`);
		}
		const nodes = await table.settle((n) => n[0].stats.role === "router");
		expect(table.childrenOf(nodes, nodes[0])).toHaveLength(4);
		expect(nodes).toHaveLength(5);

		const routed = await table.increment("k-1");
		expect(routed.value).toEqual({ key: "k-1", val: 4 });
		expect(routed.routing.forwardCount).toBe(1);
		expect(routed.routing.servedBy).toHaveLength(1);
		expect(routed.routing.servedBy[0].role).toBe("executed");
		expect(routed.routing.servedBy[0].hashDepth).toBe(1);
		expect(table.childrenOf(nodes, nodes[0]).map((c) => c.ref.doName)).toContain(routed.routing.servedBy[0].ref.doName);
		await table.settle();
	});

	it("routes a position to the owner of a key with the same routingHash, admits it with no keys, and ends its slice at the owner", async () => {
		const table = makeCounterTable();
		for (let i = 0; i < 5; i++) {
			await table.increment(`k-${i}`);
		}
		await table.settle((n) => n[0].stats.role === "router");
		const shardGroup = table.root.topology.shardGroup;
		for (let i = 0; i < 5; i++) {
			const owner = await table.increment(`k-${i}`);
			const routingHash = routingHashOf(KeyCodec.encode(`k-${i}`), shardGroup, testRoutingHashSeedResolver);
			const located = await table.client.send("locate", table.root, { routingHash });
			expect(located.routing.forwardCount).toBe(1);
			expect(located.routing.servedBy.map((n) => n.ref.doName)).toEqual(owner.routing.servedBy.map((n) => n.ref.doName));
			const { end } = PartitionIdHelper.routingHashInterval(owner.routing.servedBy[0].ref.partitionId, table.root.topology);
			expect(located.value).toEqual(end && { routingHash: end });
		}
		await table.settle();
	});

	it("answers call.owns in the scope of the call: on an owner, and on the source of a read-through", async () => {
		const table = makeCounterTable();
		const keys = Array.from({ length: 8 }, (_, i) => `own-${i}`);
		const encoded = keys.map((key) => KeyCodec.encode(key));
		const ownsFrom = async (key: string) =>
			await table.client.call("ownsKeys", itemSpan(counterKey(key)), { hashKey: KeyCodec.encode(key), keys: encoded });

		// One partition owns each key. `beforeForward` serves no scope, so `owns` throws there.
		const single = await ownsFrom(keys[0]);
		expect(single.value).toEqual({ owns: keys.map(() => true), beforeForwardThrew: true });

		for (const key of keys) {
			await table.increment(key);
		}
		await table.settle((n) => n[0].stats.role === "router");

		// Each owner answers true for its own keys only.
		const ownerOf = new Map<string, string>();
		const answers = new Map<string, boolean[]>();
		for (const key of keys) {
			const result = await ownsFrom(key);
			ownerOf.set(key, result.routing.servedBy[0].ref.doName);
			answers.set(key, result.value.owns);
		}
		expect(new Set(ownerOf.values()).size).toBeGreaterThan(1);
		for (const key of keys) {
			expect(answers.get(key)).toEqual(keys.map((other) => ownerOf.get(other) === ownerOf.get(key)));
		}

		// The root is a router and owns no key. A read-through for one child answers in the slice of that child.
		const nodes = await table.tree();
		const child = nodes.find((n) => n.ref.doName === ownerOf.get(keys[0]))!.ref;
		const repartitionId = await runInDurableObject(
			stub(table.root.doName),
			(_instance, state) => new FokosShardingStore(state.storage).getSplitRepartition()!.id,
		);
		const readThrough = (await callFokosRpc(stub(table.root.doName), "executeLocal", {
			protocol: FOKOS_PROTOCOL_LEVEL,
			op: "ownsKeys",
			repartitionId,
			caller: child,
			request: { hashKey: encoded[0], keys: encoded },
		})) as FokosEnvelope<{ owns: boolean[] }>;
		expect(readThrough.value.owns).toEqual(keys.map((key) => ownerOf.get(key) === child.doName));
		await table.settle();
	});

	it("keeps every write when the children split again", async () => {
		const table = makeCounterTable();
		for (let i = 0; i < 5; i++) {
			await table.increment(`user-${i % 8}`);
		}
		// The root serves writes until its split cuts over. Wait for the cutover, so the children get
		// enough writes to split again however long the first split takes.
		await table.settle((n) => n[0].stats.role === "router");
		for (let i = 5; i < 40; i++) {
			await table.increment(`user-${i % 8}`);
		}
		const nodes = await table.settle((n) => n.length > 5);
		expect(nodes.some((n) => n.ref.doName !== table.root.doName && n.stats.role === "router")).toBe(true);
	});

	it("keeps every write when the source of a split is killed", async () => {
		const table = makeCounterTable();
		for (let i = 0; i < 5; i++) {
			await table.increment(`k-${i}`);
		}

		// The fifth write queued the split, so the root is now the source of a split.
		const victim = (await table.tree()).find((n) => n.stats.repartitionState !== null);
		expect(victim).toBeDefined();
		// `ctx.abort()` ends the call with an error.
		await stub(victim!.ref.doName)
			.debugAbort()
			.catch(() => {});

		for (let i = 0; i < 10; i++) {
			await table.increment(`after-${i}`);
		}
		await table.settle((n) => n[0].stats.role === "router");
	});

	it("does not split a partition that holds one hot key", async () => {
		const table = makeCounterTable();
		for (let i = 0; i < 10; i++) {
			await table.increment("hot");
		}
		const [root, ...rest] = await table.settle();
		expect(rest).toEqual([]);
		expect(root.stats.role).toBe("owner");
		expect(root.stats.requestCount).toBe(10);
	});

	it("walks a table that no request used, and creates no identity", async () => {
		const table = makeCounterTable();
		const nodes = [];
		for await (const node of table.client.walk()) {
			nodes.push(node);
		}

		expect(nodes).toEqual([]);
		expect(await callFokosRpc(stub(table.root.doName), "status", { protocol: FOKOS_PROTOCOL_LEVEL })).toMatchObject({
			initialized: false,
			role: null,
		});
	});

	it("walks only the owners of a split root with scope owners", async () => {
		const table = makeCounterTable();
		for (let i = 0; i < 5; i++) {
			await table.increment(`k-${i}`);
		}
		const nodes = await table.settle((n) => n[0].stats.role === "router");

		const owners = [];
		for await (const node of table.client.walk({ scope: "owners" })) {
			owners.push(node);
		}

		expect(owners.map((n) => n.ctx.doName).sort()).toEqual(
			table
				.childrenOf(nodes, nodes[0])
				.map((n) => n.ref.doName)
				.sort(),
		);
		expect(owners.every((n) => n.role === "owner" && n.kind === "hash" && n.parent?.via === "hash_split")).toBe(true);
	});

	it("retries by a policy that reads the code of an error that crossed an RPC hop", async () => {
		const table = makeCounterTable();
		await table.increment("k");
		// The destroy fence refuses every operation with `partition_migrating`.
		await callFokosRpc(stub(table.root.doName), "prepareDestroy", { protocol: FOKOS_PROTOCOL_LEVEL });
		const seen: boolean[] = [];

		const err = await table.client
			.call(
				"increment",
				itemSpan(counterKey("k")),
				{ hashKey: KeyCodec.encode("k"), amount: 1 },
				{
					retry: {
						shouldRetry: (e, nextAttempt) => {
							seen.push(FokosError.isCode(e, SHARDING_UNAVAILABLE_CODES.partition_migrating));
							return nextAttempt <= 2;
						},
						baseDelayMs: 1,
						maxDelayMs: 2,
					},
				},
			)
			.catch((e: unknown) => e);

		expect(seen).toEqual([true, true]);
		expect(err).toMatchObject({ code: "partition_migrating", clientRpcs: 2 });
	});

	it("counts a forward to a hinted child without an identity, after the fallback succeeds", async () => {
		const table = makeCounterTable();
		for (let i = 0; i < 5; i++) {
			await table.increment(`k-${i}`);
		}
		await table.settle((n) => n[0].stats.role === "router");

		// The root learns a hint to a grandchild of `k-1` that no split created.
		const key = KeyCodec.encode("k-1");
		await runInDurableObject(stub(table.root.doName), (_instance, state) => {
			const arena = HashTopology.create(1, 4, 0);
			arena.updateFromHint(routingHashOf(key, table.root.topology.shardGroup, testRoutingHashSeedResolver), 2);
			new FokosShardingStore(state.storage).putHashArena(arena.toSnapshot());
		});
		// The next instance reads the hint from storage.
		await stub(table.root.doName)
			.debugAbort()
			.catch(() => {});

		const routed = await table.increment("k-1");

		// One forward to the grandchild, which refused without routing, and one to the child.
		expect(routed.routing.forwardCount).toBe(2);
		expect(routed.routing.servedBy.map((n) => n.hashDepth)).toEqual([1]);
		await table.settle();
	});
});

describe.concurrent("Sharding runtime — a walk that writes", () => {
	const KEYS = ["k-0", "k-1", "k-2", "k-3", "k-4"];

	it("writes on every owner of the interval, one time for each row", async () => {
		const table = makeCounterTable();
		for (const key of KEYS) {
			await table.increment(key);
		}
		await table.settle((n) => n[0].stats.role === "router");

		const first = await table.clear();
		expect(first.value.cleared.sort()).toEqual(KEYS);
		expect(first.routing.forwardCount).toBe(4);
		await table.settle();
		// Each visit is safe to repeat.
		expect((await table.clear()).value.cleared).toEqual([]);
	});

	it("sends the write to the new owners when a cutover comes between the plan and the local visit", async () => {
		const table = makeCounterTable();
		for (const key of KEYS.slice(0, 4)) {
			await table.increment(key);
		}
		// The plan of this walk has one local visit. The next write splits the root before the walk runs it.
		const clearing = table.clear({ afterSplit: true });
		await table.increment(KEYS[4]);

		const result = await clearing;
		expect(result.value.cleared.sort()).toEqual(KEYS);
		expect(result.routing.servedBy.filter((n) => n.role === "executed").every((n) => n.hashDepth === 1)).toBe(true);
		// A stale visit deletes only old copies on the root, and the children keep the rows. `settle` finds them.
		await table.settle((n) => n[0].stats.role === "router");
	});

	it("falls back after a hint to a partition without an identity", async () => {
		const table = makeCounterTable();
		for (const key of KEYS) {
			await table.increment(key);
		}
		await table.settle((n) => n[0].stats.role === "router");
		const routingHash = routingHashOf(KeyCodec.encode("k-1"), table.root.topology.shardGroup, testRoutingHashSeedResolver);
		await runInDurableObject(stub(table.root.doName), (_instance, state) => {
			const arena = HashTopology.create(1, 4, 0);
			arena.updateFromHint(routingHash, 2);
			new FokosShardingStore(state.storage).putHashArena(arena.toSnapshot());
		});
		await stub(table.root.doName)
			.debugAbort()
			.catch(() => {});

		const end = nextRoutingHash(routingHash);
		const result = await table.clear({ interval: { start: { routingHash }, end: end && { routingHash: end } } });

		expect(result.value.cleared).toEqual(["k-1"]);
		// One forward to the grandchild, which refused, and one to the child.
		expect(result.routing.forwardCount).toBe(2);
		await table.settle();
	});
});

describe.concurrent("Sharding runtime — the collect failure policy", () => {
	it("answers every part when no part fails", async () => {
		const table = makeCounterTable();
		const result = await table.incrementMany(["a", "b", "c"]);

		expect(result.value.failed).toEqual([]);
		expect(result.value.applied.map((r) => r.key).sort()).toEqual(["a", "b", "c"]);
		expect(result.routing.forwardCount).toBe(0);
		await table.settle();
	});

	it("answers with a failed local part when admission refuses it", async () => {
		const table = makeCounterTable();
		const result = await table.incrementMany(["refuse-1", "ok-1"]);

		// The root owns both keys, so both are in the one local part, and admission refused that part.
		expect(result.value).toEqual({
			applied: [],
			failed: [{ target: "local", keys: ["refuse-1", "ok-1"], message: "counter host: admission refuses the part", raiser: null }],
		});
		expect(result.routing.servedBy.map((n) => n.ref.doName)).toEqual([table.root.doName]);
		await table.settle();
	});

	it("answers with a failed local part when the local handler throws", async () => {
		const table = makeCounterTable();
		const result = await table.incrementMany(["throw-1", "ok-1"]);

		expect(result.value).toEqual({
			applied: [],
			failed: [{ target: "local", keys: ["throw-1", "ok-1"], message: "counter host: the local handler throws", raiser: null }],
		});
		await table.settle();
	});

	it("answers with a failed remote part after the cache-miss fallback, and applies the other parts", async () => {
		const table = makeCounterTable();
		for (let i = 0; i < 5; i++) {
			await table.increment(`k-${i}`);
		}
		await table.settle((n) => n[0].stats.role === "router");
		const owner = (await table.increment("k-1")).routing.servedBy[0].ref.doName;

		// The root learns a hint to a grandchild of `k-1` that no split created, so the forward of the
		// part of `k-1` falls back to the child. The child is behind the destroy fence and refuses it.
		await runInDurableObject(stub(table.root.doName), (_instance, state) => {
			const arena = HashTopology.create(1, 4, 0);
			arena.updateFromHint(routingHashOf(KeyCodec.encode("k-1"), table.root.topology.shardGroup, testRoutingHashSeedResolver), 2);
			new FokosShardingStore(state.storage).putHashArena(arena.toSnapshot());
		});
		await stub(table.root.doName)
			.debugAbort()
			.catch(() => {});
		await callFokosRpc(stub(owner), "prepareDestroy", { protocol: FOKOS_PROTOCOL_LEVEL });

		const keys = ["k-0", "k-1", "k-2", "k-3", "k-4", "m-0", "m-1", "m-2"];
		const result = await table.incrementMany(keys);

		// The part of `k-1` went through the hint. Another key of the fenced child can be in a part of
		// its own, because only `k-1` has the hint.
		const { failed, applied } = result.value;
		expect(failed.length).toBeGreaterThan(0);
		for (const part of failed) {
			expect(part).toMatchObject({ target: owner, raiser: owner });
			expect(part.message).toContain("partition_migrating");
		}
		const failedKeys = failed.flatMap((part) => part.keys);
		expect(failedKeys).toContain("k-1");
		expect(applied.length).toBeGreaterThan(0);
		expect([...applied.map((r) => r.key), ...failedKeys].sort()).toEqual([...keys].sort());
		// The answer is a value, so the partition that raised the error is not the head of its routing.
		expect(result.routing.servedBy[0].ref.doName).toBe(table.root.doName);
	});
});
