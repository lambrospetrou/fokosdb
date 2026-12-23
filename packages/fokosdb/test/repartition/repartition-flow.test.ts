/**
 * `RepartitionSource` and `RepartitionTarget` driven step by step, over real `FokosShardingStore` instances.
 *
 * Every test drives the source and the target by hand and inspects the rows between steps, so a
 * failure names the transition that broke rather than the split that did not finish. The suite needs
 * no Durable Object of its own beyond storage: the peer adapter in the harness lands each control
 * call on the receiving half directly.
 */
import { describe, expect, it, vi } from "vitest";
import { KeyCodec } from "../../src/sharding/key-codec.js";
import type { KeyBytes, RoutingHash } from "../../src/protocol/sharding/keys.js";
import { fokosErrorWith } from "../errors-matchers.js";
import { childDigit, type DigitTopology } from "../hash-digits.js";
import {
	kb,
	keySizeEstimate,
	lockCount,
	lockRow,
	makeCluster,
	P,
	putItem,
	putLock,
	storedBytes,
	T0,
	type Node,
	type NodeEnv,
} from "./repartition-harness.js";
import { ALL_ROWS } from "../routing-hash.js";
import invariant from "../../src/shared/invariant.js";
import { compositeInInterval, rangeStorageInterval } from "../../src/sharding/repartition-slice.js";
import { partitionRefOf } from "../../src/sharding/partition-id.js";
import { TransactionParticipant } from "../../src/shared/partition/transaction-participant.js";
import { DEFAULT_STALE_TRANSACTION_MS } from "../../src/shared/transaction-limits.js";
import { FOKOS_KV_KEYS, type FokosShardingStore } from "../../src/sharding/sharding-store.js";
import type { RepartitionKind } from "../../src/protocol/sharding/control.js";
import type { FokosStoredPartitionIdentity } from "../../src/sharding/route-context.js";
import type { FokosImportRecord } from "../../src/sharding/repartition-types.js";
import { FOKOS_PROTOCOL_LEVEL } from "../../src/protocol/sharding/level.js";

/**
 * Asserts a jittered retry deadline. `jitterBackoff` picks uniformly from [0, 2^attempt * base) and
 * caps the result at `max`. A test can therefore assert the window only, which is the part that
 * matters: the delay grows with the attempt and never passes the cap.
 */
function expectBackoffWindow(actual: number, now: number, attempt: number, base = 5_000, max = 300_000): void {
	const upper = Math.min(2 ** attempt * base, max);
	expect(actual).toBeGreaterThanOrEqual(now);
	expect(actual).toBeLessThan(now + upper);
}

/** A hash key each test can point at a known child of the root. */
function keyForChild(childIndex: number, topology: DigitTopology, prefix = "k"): string {
	for (let i = 0; i < 100_000; i++) {
		const key = `${prefix}-${i}`;
		if (childDigit(topology, kb(key), 0) === childIndex) {
			return key;
		}
	}
	throw new Error("no key found for child");
}

describe("Repartition — arbitration", () => {
	it("queues a hash split, and refuses a second one", async () => {
		const c = makeCluster();
		const root = c.hashNode([0]);
		await root.enter(({ source, sharding }) => {
			expect(source.queue({ kind: "hash_split" })).toMatchObject({ id: "r1", kind: "hash_split", state: "queued" });
			expect(source.queue({ kind: "hash_split" })).toBeUndefined();
			expect(sharding.getSplitRepartition()?.id).toBe("r1");
		});
	});

	it("lets an unfinished promotion block a hash split, and a finished one through", async () => {
		const c = makeCluster();
		const root = c.hashNode([0]);
		await root.enter(({ source, sharding }) => {
			expect(source.queue({ kind: "key_promotion", routingHash: P(kb("hot")) })).toMatchObject({ id: "r1" });
			// queued, planned and cutover all still own the key's move.
			expect(source.queue({ kind: "hash_split" })).toBeUndefined();
			sharding.setRepartitionState("r1", "cutover");
			expect(source.queue({ kind: "hash_split" })).toBeUndefined();

			sharding.setRepartitionState("r1", "completed");
			expect(source.queue({ kind: "hash_split" })).toMatchObject({ id: "r2", kind: "hash_split" });
		});
	});

	it("lets a split row in any state block every later promotion", async () => {
		const c = makeCluster();
		const root = c.hashNode([0]);
		await root.enter(({ source, sharding }) => {
			expect(source.queue({ kind: "hash_split" })).toMatchObject({ id: "r1" });
			for (const state of ["queued", "planned", "cutover", "completed", "cleaned"] as const) {
				sharding.setRepartitionState("r1", state);
				expect(source.queue({ kind: "key_promotion", routingHash: P(kb("hot")) }), `blocked at ${state}`).toBeUndefined();
			}
		});
	});

	it("refuses a second promotion of one key, and allows two keys at once", async () => {
		const c = makeCluster();
		const root = c.hashNode([0]);
		await root.enter(({ source, sharding }) => {
			expect(source.queue({ kind: "key_promotion", routingHash: P(kb("alice")) })).toMatchObject({ id: "r1" });
			expect(source.queue({ kind: "key_promotion", routingHash: P(kb("alice")) })).toBeUndefined();
			// A different key is unrelated: two promotions progress at the same time.
			expect(source.queue({ kind: "key_promotion", routingHash: P(kb("bob")) })).toMatchObject({ id: "r2" });
			expect(sharding.routeOverrideFor(P(kb("alice")))).toEqual({ repartitionId: "r1", state: "queued" });
			expect(sharding.routeOverrideFor(P(kb("bob")))).toEqual({ repartitionId: "r2", state: "queued" });
		});
	});

	it("refuses a range split on a hash partition and a promotion on a range partition", async () => {
		const c = makeCluster();
		const root = c.hashNode([0]);
		const rangeRoot = c.rangeNode(root.ctx, kb("alice"), null, null);
		await root.enter(({ source }) => expect(source.queue({ kind: "range_split" })).toBeUndefined());
		// The range node has no stored context yet, so it answers from the context the harness gave it.
		await rangeRoot.enter(({ source }) => {
			expect(source.queue({ kind: "key_promotion", routingHash: P(kb("alice")) })).toBeUndefined();
			expect(source.queue({ kind: "range_split" })).toMatchObject({ kind: "range_split", state: "queued" });
		});
	});
});

describe("Repartition — planning", () => {
	it("writes the plan, every target and planned, in target_index order", async () => {
		const c = makeCluster({ hashSplitN: 3 });
		const root = c.hashNode([0]);
		await root.enter(({ source }) => source.queue({ kind: "hash_split" }));
		await root.enter(async ({ source, sharding }) => {
			expect(await source.sourceStep()).toBe("progressed");

			const row = sharding.getRepartition("r1")!;
			expect(row.state).toBe("planned");
			const targets = sharding.listRepartitionTargets("r1", "hash_split");
			expect(targets.map((t) => t.targetIndex)).toEqual([0, 1, 2]);
			expect(targets.map((t) => t.slice)).toEqual([
				{ kind: "hash_child", childIndex: 0 },
				{ kind: "hash_child", childIndex: 1 },
				{ kind: "hash_child", childIndex: 2 },
			]);
			expect(targets.every((t) => t.initialization === "pending")).toBe(true);

			// The head holds the policy of queue time and what planning added. The boundaries ARE the
			// target slices, so the head does not repeat them, and a hash split has no range fields.
			const head = sharding.getPlanHead("r1")!;
			expect(head.queue).toEqual({ policy: root.ctx.policy });
			expect(head.planned).toEqual({ copy: "pages" });
			expect(head.nextKey).toBeNull();
		});
	});

	it("plans the page copy for a snapshot request when the storage has no snapshots", async () => {
		const root = makeCluster().hashNode([0]);
		await root.enter(async ({ source, sharding }) => {
			const { id } = source.queue({ kind: "hash_split", copy: "snapshot" })!;
			await source.sourceStep();
			expect(sharding.getPlanHead(id)).toMatchObject({ queue: { copy: "snapshot" }, planned: { copy: "pages" } });
		});
	});

	it("keeps a range split queued and backs off when the interval cannot yield N children", async () => {
		const c = makeCluster({ rangeSplitN: 4 });
		const root = c.hashNode([0]);
		const rangeRoot = c.rangeNode(root.ctx, kb("alice"), null, null);
		await rangeRoot.enter(({ source, store }) => {
			putItem(store, "alice", "s1");
			source.queue({ kind: "range_split" }, T0);
		});
		await rangeRoot.enter(async ({ source, sharding }) => {
			expect(await source.sourceStep(T0)).toBe("progressed");
			// Only a new write can change the answer, so the row waits rather than failing.
			const row = sharding.getRepartition("r1")!;
			expect(row.state).toBe("queued");
			expect(row.attempts).toBe(1);
			expectBackoffWindow(row.nextAttemptAt, T0, 0);
			expect(sharding.listRepartitionTargets("r1", "range_split")).toEqual([]);
		});
		// The window doubles while the answer stays the same, and it stops at 5 minutes.
		await rangeRoot.enter(async ({ source, sharding }) => {
			sharding.setRepartitionAttempt("r1", 1, 0);
			await source.sourceStep(T0 + 5_000);
			expectBackoffWindow(sharding.getRepartition("r1")!.nextAttemptAt, T0 + 5_000, 1);

			sharding.setRepartitionAttempt("r1", 20, 0);
			await source.sourceStep(T0 + 20_000);
			expectBackoffWindow(sharding.getRepartition("r1")!.nextAttemptAt, T0 + 20_000, 20);
		});
	});

	it("plans a range split with boundaries, child slices that tile the interval, and its ancestors", async () => {
		const c = makeCluster({ rangeSplitN: 2 });
		const root = c.hashNode([0]);
		const rangeRoot = c.rangeNode(root.ctx, kb("alice"), null, null);
		await rangeRoot.enter(async ({ source, store, sharding }) => {
			for (const sk of ["s1", "s2", "s3", "s4"]) {
				putItem(store, "alice", sk, "x".repeat(200));
			}
			source.queue({ kind: "range_split" });
			expect(await source.sourceStep()).toBe("progressed");

			const targets = sharding.listRepartitionTargets("r1", "range_split");
			expect(targets).toHaveLength(2);
			const [first, second] = targets.map((t) => t.slice);
			invariant(first.kind === "range" && second.kind === "range", "a range split has range slices");
			// The children tile [start, end) with no gap: the first ends exactly where the second begins.
			expect(first.start).toBeNull();
			expect(second.end).toBeNull();
			expect(KeyCodec.compareComposite(first.end!, second.start!)).toBe(0);
		});
	});
});

describe("Repartition — initialization and cutover", () => {
	it("marks a target initializing before its call and initialized after it", async () => {
		const c = makeCluster();
		const root = c.hashNode([0]);
		await plan(root, { kind: "hash_split" });
		await root.enter(async ({ source, sharding }) => {
			expect(await source.sourceStep(T0)).toBe("progressed");
			const targets = sharding.listRepartitionTargets("r1", "hash_split");
			expect(targets.map((t) => t.initialization)).toEqual(["initialized", "initialized"]);
			// Every target is initialized, so the next step is the cutover.
			expect(sharding.getRepartition("r1")!.state).toBe("planned");
			expect(await source.sourceStep(T0)).toBe("progressed");
			expect(sharding.getRepartition("r1")!.state).toBe("cutover");
		});
	});

	it("keeps going for the other targets when one init fails, and retries only that one", async () => {
		const c = makeCluster({ hashSplitN: 3 });
		const root = c.hashNode([0]);
		await plan(root, { kind: "hash_split" });
		const failing = await root.enter(({ sharding }) =>
			partitionRefOf(c.base.topology.shardGroup, sharding.listRepartitionTargets("r1", "hash_split")[1].partitionId),
		);
		c.failNextInit(failing.doName);
		let failedDeadline = 0;

		await root.enter(async ({ source, sharding }) => {
			expect(await source.sourceStep(T0)).toBe("progressed");
			const byId = new Map(sharding.listRepartitionTargets("r1", "hash_split").map((t) => [t.partitionId, t]));
			for (const [id, t] of byId) {
				if (id === failing.partitionId) {
					// It stays `initializing`: the call may have arrived and lost its reply, so the retry
					// repeats the same idempotent the init action rather than treating it as never started.
					expect(t.initialization).toBe("initializing");
					expect(t.attempts).toBe(1);
					expectBackoffWindow(t.nextAttemptAt, T0, 1);
					failedDeadline = t.nextAttemptAt;
				} else {
					expect(t.initialization, id).toBe("initialized");
				}
			}
			// The repartition's own deadline follows the one target that still needs a call.
			expect(sharding.getRepartition("r1")!.nextAttemptAt).toBe(failedDeadline);
		});

		await root.enter(async ({ source, sharding }) => {
			expect(await source.sourceStep(failedDeadline)).toBe("progressed");
			expect(sharding.listRepartitionTargets("r1", "hash_split").every((t) => t.initialization === "initialized")).toBe(true);
		});
	});

	it("waits the non-retryable interval when an init answers a context conflict", async () => {
		const c = makeCluster({ runtimeConfig: { nonRetryableRetryMs: 123_000 } });
		const root = c.hashNode([0]);
		await plan(root, { kind: "hash_split" });
		const child = await firstChild(c, root);
		const req = await initRequestFor(root, child);
		// The child holds the import of a different repartition, so the init of r1 conflicts with it.
		await child.peer.fokosRpc("init", { protocol: FOKOS_PROTOCOL_LEVEL, ...req, repartitionId: "conflict" });

		await root.enter(async ({ source, sharding }) => {
			expect(await source.sourceStep(T0)).toBe("progressed");
			const targets = sharding.listRepartitionTargets("r1", "hash_split");
			const conflicted = targets.find((t) => t.partitionId === child.ref.partitionId)!;
			expect(conflicted.initialization).toBe("initializing");
			expect(conflicted.attempts).toBe(1);
			// A context conflict answers the same on every retry, so the wait is the long one.
			expect(conflicted.nextAttemptAt).toBe(T0 + 123_000);
			expect(targets.find((t) => t.partitionId !== child.ref.partitionId)!.initialization).toBe("initialized");

			// The repartition keeps its rows and follows the conflicted target's deadline.
			expect(sharding.getRepartition("r1")!.state).toBe("planned");
			expect(sharding.getRepartition("r1")!.nextAttemptAt).toBe(T0 + 123_000);
		});
	});

	it("cuts a locked key over with no hold, and keeps the lock as a copy", async () => {
		const c = makeCluster();
		const root = c.hashNode([0]);
		await root.enter(({ source, store }) => {
			putItem(store, "alice", "s1");
			putLock(store, "alice", "s1");
			source.queue({ kind: "key_promotion", routingHash: P(kb("alice")) }, T0);
		});
		await root.enter(async ({ source }) => void (await source.sourceStep(T0)));

		await root.enter(async ({ source, sharding }) => {
			// The lock no longer decides when the key moves: the target is created at the first pass.
			expect(await source.sourceStep(T0)).toBe("progressed");
			expect(sharding.listRepartitionTargets("r1", "key_promotion")[0].initialization).toBe("initialized");
		});

		await root.enter(async ({ source, store, sharding }) => {
			// A lock that arrives between initialization and cutover also holds nothing back.
			putLock(store, "alice", "s2", "tx-late");
			expect(await source.sourceStep(T0)).toBe("progressed");
			expect(sharding.getRepartition("r1")!.state).toBe("cutover");
			// Both rows stay as copies for the import of the target.
			expect(lockCount(store, "alice")).toBe(2);
		});

		// The range root imports the lock that arrived during its initialization, and commits it.
		const rangeRoot = c.rangeNode(root.ctx, kb("alice"), null, null);
		await root.enter(async ({ source }) => void (await source.sourceStep(T0)));
		await drainImport(rangeRoot);
		await rangeRoot.enter(({ store }) => {
			expect([...store.queryPendingTxPage(null, 10, ALL_ROWS)]).toEqual([lockRow("alice", "s1"), lockRow("alice", "s2", "tx-late")]);
			const participant = new TransactionParticipant({
				store,
				routingHashForKey: P,
				now: () => Date.now(),
				maxClockSkewMs: () => 0,
				staleTransactionMs: () => DEFAULT_STALE_TRANSACTION_MS,
				// The range root owns every key of the promoted hash key.
				ownerCheck: () => () => true,
			});
			// lockRow writes the transaction timestamp 1.
			participant.commitLocal({ transactionId: "tx-late", transactionTimestamp: 1, items: [{ hashKey: kb("alice"), sortKey: kb("s2") }] });
			expect(store.getItem(P(kb("alice")), kb("alice"), kb("s2")).row).toMatchObject({ data: "pending", v: 1 });
			expect([...store.queryPendingTxPage(null, 10, ALL_ROWS)]).toEqual([lockRow("alice", "s1")]);
		});

		// The completion keeps the copies, and the cleanup deletes them.
		await sendAck(rangeRoot);
		await root.enter(({ store, sharding }) => {
			expect(sharding.getRepartition("r1")!.state).toBe("completed");
			expect(lockCount(store, "alice")).toBe(2);
		});
		await cleanUpSource(root);
		await root.enter(({ store }) => expect(lockCount(store, "alice")).toBe(0));
	});

	it("calls onRepartitionCutover one time, inside the cutover transaction, before the state moves to cutover", async () => {
		const c = makeCluster();
		const root = c.hashNode([0]);
		await root.enter(({ source, store }) => {
			putItem(store, "alice", "s1");
			source.queue({ kind: "key_promotion", routingHash: P(kb("alice")) }, T0);
		});
		// Plan, initialize the target, and cut over.
		for (let step = 0; step < 3; step++) {
			await root.enter(async ({ source }) => void (await source.sourceStep(T0)));
		}
		await root.enter(({ sharding }) => expect(sharding.getRepartition("r1")!.state).toBe("cutover"));
		expect(c.cutovers(root.doName)).toEqual([{ id: "r1", kind: "key_promotion", state: "planned" }]);

		// The import, the completion, and the cleanup do not call it again.
		const rangeRoot = c.rangeNode(root.ctx, kb("alice"), null, null);
		await root.enter(async ({ source }) => void (await source.sourceStep(T0)));
		await drainImport(rangeRoot);
		await sendAck(rangeRoot);
		await cleanUpSource(root);
		expect(c.cutovers(root.doName)).toHaveLength(1);
	});

	it("retains the plan head through cutover and reuses it after a partial initialization", async () => {
		const c = makeCluster({ hashSplitN: 3 });
		const root = c.hashNode([0]);
		await plan(root, { kind: "hash_split" });
		const failing = await root.enter(({ sharding }) =>
			partitionRefOf(c.base.topology.shardGroup, sharding.listRepartitionTargets("r1", "hash_split")[2].partitionId),
		);
		c.failNextInit(failing.doName);

		await root.enter(async ({ source, sharding }) => {
			await source.sourceStep(T0);
			// The plan survives a partial fan-out; the retry initializes against exactly the same one.
			expect(sharding.getPlanHead("r1")).toBeDefined();
		});
		await root.enter(async ({ source }) => void (await source.sourceStep(T0 + 300_000)));
		await root.enter(async ({ source, sharding }) => {
			await source.sourceStep(T0 + 300_000);
			expect(sharding.getRepartition("r1")!.state).toBe("cutover");
			// Retained: the completion and cleanup hooks read the policy of queue time from it.
			expect(sharding.getPlanHead("r1")?.queue).toEqual({ policy: root.ctx.policy });
		});
	});
});

describe("Repartition — the migration protocol", () => {
	it("resumes each stream after its last row when the slice needs more than one page", async () => {
		const c = makeCluster({ runtimeConfig: { migrationPageRows: 1_000 } });
		const root = c.hashNode([0]);
		const { hashSplitN } = c.base.topology;
		// More than one page of rows and of locks (a page holds 1000 rows here) for each child. Three sort
		// keys per hash key, the first of them empty, so that a page can end inside one hash key.
		await root.enter(({ source, store }) => {
			for (let i = 0; i < 1_500; i++) {
				store.upsertItem({
					routingHash: P(kb(`k${i}`)),
					hk: kb(`k${i}`),
					sk: KeyCodec.encodeOptional(undefined),
					data: `d-${i}`,
					kind: "text",
					ttlAt: null,
					txOrderTs: 1,
				});
				putItem(store, `k${i}`, "a");
				putItem(store, `k${i}`, "b");
				putLock(store, `l${i}`, "s", `tx-${i}`);
				putLock(store, `m${i}`, "s", `tx-m${i}`);
			}
			source.queue({ kind: "hash_split" });
		});
		await cutOver(root);

		const rows = ({ store }: NodeEnv) => ({
			items: [...store.queryItemsPage(null, 1_000_000, ALL_ROWS)].map(({ hk, sk, data }) => ({ hk, sk, data })),
			locks: [...store.queryPendingTxPage(null, 1_000_000, ALL_ROWS)].map(({ hk, sk, transaction_id }) => ({ hk, sk, transaction_id })),
		});
		const source = await root.enter(rows);

		for (let childIndex = 0; childIndex < hashSplitN; childIndex++) {
			const child = await targetNode(c, root, childIndex);
			// The target's own record names the stream of its next pull.
			const pulls = { overrides: 0, items: 0, pending_tx: 0 };
			for (let i = 0; (await child.enter(({ target }) => target.importState())) !== "imported"; i++) {
				expect(i, `${child.doName}: the import did not finish`).toBeLessThan(50);
				const cursor = await child.enter(({ target }) => target.importRecord()!.cursor);
				const stream = cursor?.phase !== "host" ? "overrides" : ((cursor.inner as { stream?: "pending_tx" } | null)?.stream ?? "items");
				pulls[stream]++;
				// A step uses a time that is not before the last step, for the reason that `drainImport` gives.
				const outcome = await child.enter(async ({ target }) => {
					const now = Math.max(Date.now(), target.importRecord()?.nextAttemptAt ?? 0);
					return await target.importOnePage(now);
				});
				expect(outcome).toBe("progressed");
			}
			expect(pulls.items, `${child.doName}: the items stream took one page`).toBeGreaterThan(1);
			expect(pulls.pending_tx, `${child.doName}: the lock stream took one page`).toBeGreaterThan(1);

			// Each row and each lock that the child owns arrived exactly once, and nothing else arrived.
			const owned = ({ hk }: { hk: KeyBytes }) => childDigit(c.base.topology, hk, 0) === childIndex;
			const imported = await child.enter(rows);
			expect(imported.items).toEqual(source.items.filter(owned));
			expect(imported.locks).toEqual(source.locks.filter(owned));
		}
	});

	it("runs a hash split end to end: pages, imported, ack, completed, cleaned", async () => {
		const c = makeCluster();
		const root = c.hashNode([0]);
		const keyA = keyForChild(0, c.base.topology, "a");
		const keyB = keyForChild(1, c.base.topology, "b");

		await root.enter(({ source, store }) => {
			putItem(store, keyA, "s1");
			putItem(store, keyA, "s2");
			putItem(store, keyB, "s1");
			putLock(store, keyB, "s2", "tx-b");
			source.queue({ kind: "hash_split" });
		});
		await cutOver(root);

		const targets = await root.enter(({ sharding }) => sharding.listRepartitionTargets("r1", "hash_split"));
		const childA = c.node({ ...c.base, ...partitionRefOf(c.base.topology.shardGroup, targets[0].partitionId) });
		const childB = c.node({ ...c.base, ...partitionRefOf(c.base.topology.shardGroup, targets[1].partitionId) });

		// Each child pulls one page at a time until its own record says imported.
		for (const child of [childA, childB]) {
			await drainImport(child);
		}

		await childA.enter(({ store, target }) => {
			expect(target.importState()).toBe("imported");
			expect([...store.queryItemsPage(null, 100, ALL_ROWS)].map((r) => KeyCodec.decode(r.sk))).toEqual(["s1", "s2"]);
		});
		await childA.enter(({ storage }) => {
			// The estimate is maintained page by page, from the sizes SQLite measured on each insert, so
			// no whole-table rebuild closes the import.
			expect(keySizeEstimate(storage, keyA)).toBe(storedBytes(storage, keyA));
		});
		await childB.enter(({ store }) => {
			expect([...store.queryItemsPage(null, 100, ALL_ROWS)]).toHaveLength(1);
			// A lock inside the slice follows its key, so commit or cancel can still find it.
			expect([...store.queryPendingTxPage(null, 10, ALL_ROWS)].map((r) => r.transaction_id)).toEqual(["tx-b"]);
		});

		// The acknowledgements complete the source. The source keeps its lock copies until the cleanup.
		for (const child of [childA, childB]) {
			await sendAck(child);
		}
		await childA.enter(({ target }) => expect(target.importState()).toBe("active"));
		await root.enter(({ store, sharding }) => {
			expect(sharding.getRepartition("r1")!.state).toBe("completed");
			expect([...store.queryPendingTxPage(null, 10, ALL_ROWS)].map((r) => r.transaction_id)).toEqual(["tx-b"]);
			// A split keeps its item rows: only a promotion gives them back.
			expect([...store.queryItemsPage(null, 100, ALL_ROWS)]).toHaveLength(3);
			expect(sharding.getPlanHead("r1")).toBeDefined();
		});

		await root.enter(({ source, store, sharding }) => {
			expect(source.sourceCleanupStep()).toBe("progressed");
			expect(sharding.getRepartition("r1")!.state).toBe("cleaned");
			// The cleanup deletes the lock copies, and a split keeps its item rows.
			expect([...store.queryPendingTxPage(null, 10, ALL_ROWS)]).toEqual([]);
			expect([...store.queryItemsPage(null, 100, ALL_ROWS)]).toHaveLength(3);
			// The final cleanup deletes the plan chain.
			expect(sharding.getPlanHead("r1")).toBeUndefined();
			expect(source.sourceCleanupStep()).toBe("idle");
		});
	});

	it("refuses a pull before cutover and after completion", async () => {
		const c = makeCluster();
		const root = c.hashNode([0]);
		await plan(root, { kind: "hash_split" });
		const target = await root.enter(({ sharding }) => sharding.listRepartitionTargets("r1", "hash_split")[0]);
		const ref = partitionRefOf(c.base.topology.shardGroup, target.partitionId);

		await root.enter(({ source }) => {
			expect(() => source.servePage({ repartitionId: "r1", target: ref, cursor: null })).toThrow(
				fokosErrorWith("repartition_not_cut_over"),
			);
		});
		await root.enter(({ source, sharding }) => {
			sharding.setRepartitionState("r1", "completed");
			// The rows may already have gone back, so the source stops answering rather than serving a
			// page that is short of what the target asked for.
			expect(() => source.servePage({ repartitionId: "r1", target: ref, cursor: null })).toThrow(fokosErrorWith("partition_migrating"));
		});
	});

	it("resolves a read-through slice after a split completes, but not after a promotion reclaimed its rows", async () => {
		const split = makeCluster().hashNode([0]);
		await plan(split, { kind: "hash_split" });
		const splitTarget = await split.enter(({ sharding }) =>
			partitionRefOf(split.ctx.topology.shardGroup, sharding.listRepartitionTargets("r1", "hash_split")[0].partitionId),
		);

		await split.enter(({ source, sharding }) => {
			sharding.setRepartitionState("r1", "completed");
			// A split source keeps its item rows for life, so a read-through caller still gets its slice.
			expect(source.resolveCallerSlice("r1", splitTarget)).toMatchObject({ kind: "hash_child" });
		});

		const promo = makeCluster().hashNode([0]);
		const key = kb("alice");
		await plan(promo, { kind: "key_promotion", routingHash: P(key) });
		const promoTarget = await promo.enter(({ sharding }) =>
			partitionRefOf(promo.ctx.topology.shardGroup, sharding.listRepartitionTargets("r1", "key_promotion")[0].partitionId),
		);

		await promo.enter(({ source, sharding }) => {
			sharding.setRepartitionState("r1", "cleaned");
			// The rows of the key went back to the range tree, so nothing here is left to read. No correct
			// target can ask, because it reaches `imported` before its acknowledgement completes the
			// promotion. This is a protocol defect, and not a condition that a retry can clear.
			expect(() => source.resolveCallerSlice("r1", promoTarget)).toThrow(fokosErrorWith("repartition_slice_reclaimed"));
		});
	});

	it("refuses an unknown repartition and an unknown target on both pull and ack", async () => {
		const c = makeCluster();
		const root = c.hashNode([0]);
		await cutOver(root, { kind: "hash_split" });
		const targetRow = await root.enter(({ sharding }) =>
			partitionRefOf(c.base.topology.shardGroup, sharding.listRepartitionTargets("r1", "hash_split")[0].partitionId),
		);

		await root.enter(async ({ source }) => {
			expect(() => source.servePage({ repartitionId: "nope", target: targetRow, cursor: null })).toThrow(
				fokosErrorWith("repartition_unknown"),
			);
			await expect(source.acceptAck({ repartitionId: "nope", target: targetRow })).rejects.toThrow(fokosErrorWith("repartition_unknown"));

			// Both halves of the identity must match: a name alone is a value the caller chose.
			const wrongId = { partitionId: "00ff", doName: targetRow.doName };
			const wrongName = { partitionId: targetRow.partitionId, doName: "someone-else" };
			expect(() => source.servePage({ repartitionId: "r1", target: wrongId, cursor: null })).toThrow(
				fokosErrorWith("repartition_target_unknown"),
			);
			await expect(source.acceptAck({ repartitionId: "r1", target: wrongName })).rejects.toThrow(
				fokosErrorWith("repartition_target_unknown"),
			);
		});
	});

	it("does no more work once the import is complete", async () => {
		const c = makeCluster();
		const root = c.hashNode([0]);
		await root.enter(({ source, store }) => {
			putItem(store, keyForChild(0, c.base.topology, "a"), "s1");
			source.queue({ kind: "hash_split" });
		});
		await cutOver(root);
		const child = await firstChild(c, root);
		await drainImport(child);

		await child.enter(async ({ target, store }) => {
			expect(target.importState()).toBe("imported");
			// A user delete lands on the finished copy.
			store.deleteItem({
				routingHash: P(kb(keyForChild(0, c.base.topology, "a"))),
				hk: kb(keyForChild(0, c.base.topology, "a")),
				sk: kb("s1"),
				txOrderTs: 99,
			});
			// A page that arrives now must not put the row back: the record says the import is over, and
			// the ingest inserts an absent row rather than failing on it.
			expect(await target.importOnePage()).toBe("idle");
			expect([...store.queryItemsPage(null, 10, ALL_ROWS)]).toHaveLength(0);
		});
	});

	it("stores no DO name in the identity or the import record of a target", async () => {
		const c = makeCluster();
		const root = c.hashNode([0]);
		await cutOver(root, { kind: "hash_split" });
		const child = await firstChild(c, root);

		await child.enter(({ target, storage }) => {
			expect(storage.kv.get<FokosStoredPartitionIdentity>(FOKOS_KV_KEYS.IDENTITY)!.ref).toEqual({ partitionId: child.ref.partitionId });
			const rec = storage.kv.get<FokosImportRecord>(FOKOS_KV_KEYS.IMPORT)!;
			expect(rec.source).toEqual({ partitionId: root.ref.partitionId });
			// The target makes the DO name of its source from its own shard group.
			expect(target.sourceRef(rec)).toEqual(root.ref);
		});
	});

	it("rejects a page of the wrong phase and applies nothing", async () => {
		const c = makeCluster();
		const root = c.hashNode([0]);
		await root.enter(({ source, store }) => {
			putItem(store, keyForChild(0, c.base.topology, "a"), "s1");
			source.queue({ kind: "hash_split" });
		});
		await cutOver(root);
		const child = await firstChild(c, root);

		// The record is at the overrides phase, so a host page answers a question it did not ask.
		c.nextPullPage(root.doName, { phase: "host", page: { stream: "items", items: [] }, nextCursor: null });
		await child.enter(async ({ target, store }) => {
			expect(await target.importOnePage(T0)).toBe("stopped");
			const rec = target.importRecord()!;
			expect(rec.state).toBe("awaiting_data");
			expect(rec.cursor).toBeNull();
			expect([...store.queryItemsPage(null, 10, ALL_ROWS)]).toHaveLength(0);
		});

		// A page whose cursor walks back to an earlier phase is refused for the same reason.
		c.nextPullPage(root.doName, { phase: "overrides", overrides: [], nextCursor: { phase: "overrides", inner: null } });
		await child.enter(async ({ target, sharding }) => {
			const rec = target.importRecord()!;
			sharding.putImport({ ...rec, cursor: { phase: "host", inner: null }, nextAttemptAt: 0 });
			expect(await target.importOnePage(T0)).toBe("stopped");
			expect(target.importRecord()!.cursor).toEqual({ phase: "host", inner: null });
		});
	});

	it("rejects a host page of the wrong stream and applies nothing", async () => {
		const c = makeCluster();
		const root = c.hashNode([0]);
		await root.enter(({ source, store }) => {
			putItem(store, keyForChild(0, c.base.topology, "a"), "s1");
			source.queue({ kind: "hash_split" });
		});
		await cutOver(root);
		const child = await firstChild(c, root);

		c.nextPullPage(root.doName, {
			phase: "host",
			page: { stream: "pending_tx", pendingTransactions: [], deletionMetadata: { maxDeleteTxOrderTs: 0, maxDeletedV: 0 } },
			nextCursor: null,
		});
		await child.enter(async ({ target, sharding }) => {
			const rec = target.importRecord()!;
			sharding.putImport({
				...rec,
				cursor: { phase: "host", inner: { stream: "items", cursor: null } },
				nextAttemptAt: 0,
			});
			expect(await target.importOnePage(T0)).toBe("stopped");
			expect(target.importRecord()!.cursor).toEqual({ phase: "host", inner: { stream: "items", cursor: null } });
			expect(target.importState()).not.toBe("imported");
		});
	});

	// A cursor key that is not bytes makes the next seek match no row, and the stream would end with no
	// error. The check stops the page, so the child keeps its cursor and does not lose the rest of its rows.
	it("rejects a page whose next cursor has no key, and applies nothing", async () => {
		const c = makeCluster();
		const root = c.hashNode([0]);
		await root.enter(({ source, store }) => {
			putItem(store, keyForChild(0, c.base.topology, "a"), "s1");
			source.queue({ kind: "hash_split" });
		});
		await cutOver(root);
		const child = await firstChild(c, root);

		for (const bad of [
			{ routingHash: P(kb("a")), hk: null, sk: kb("s1") },
			{ routingHash: P(kb("a")), hk: kb("a"), sk: undefined },
			{ hk: kb("a"), sk: kb("s1") },
		]) {
			c.nextPullPage(root.doName, {
				phase: "host",
				page: { stream: "items", items: [] },
				nextCursor: { phase: "host", inner: { stream: "items", cursor: bad } },
			});
			await child.enter(async ({ target, sharding }) => {
				const rec = target.importRecord()!;
				sharding.putImport({ ...rec, cursor: { phase: "host", inner: { stream: "items", cursor: null } }, nextAttemptAt: 0 });
				expect(await target.importOnePage(T0)).toBe("stopped");
				expect(target.importRecord()!.cursor).toEqual({ phase: "host", inner: { stream: "items", cursor: null } });
			});
		}
	});

	it("retries a pull before cutover at a flat interval and backs off on anything else", async () => {
		const c = makeCluster();
		const root = c.hashNode([0]);
		await plan(root, { kind: "hash_split" });
		await root.enter(async ({ source }) => void (await source.sourceStep(T0)));
		const child = await firstChild(c, root);

		await child.enter(async ({ target }) => {
			// The source is still `planned`, so it owns the slice and will serve later.
			expect(await target.importOnePage(T0)).toBe("stopped");
			const rec = target.importRecord()!;
			expect(rec.attempts).toBe(1);
			expect(rec.nextAttemptAt).toBe(T0 + 10_000);
		});
		await child.enter(async ({ target, sharding }) => {
			// A second attempt keeps the same flat interval rather than doubling it.
			const rec = target.importRecord()!;
			sharding.putImport({ ...rec, nextAttemptAt: 0 });
			expect(await target.importOnePage(T0 + 20_000)).toBe("stopped");
			expect(target.importRecord()!.nextAttemptAt).toBe(T0 + 20_000 + 10_000);
		});
	});
});

describe("Repartition — the init action and the startImport action", () => {
	it("is idempotent and restores the fallback alarm on every call", async () => {
		const c = makeCluster();
		const root = c.hashNode([0]);
		await cutOver(root, { kind: "hash_split" });
		const child = await firstChild(c, root);

		const before = c.alarms(child.doName).length;
		expect(before).toBeGreaterThan(0);
		const req = await initRequestFor(root, child);
		await child.peer.fokosRpc("init", { protocol: FOKOS_PROTOCOL_LEVEL, ...req });
		// A lost reply leaves the source believing the target is initialized; without a restored alarm
		// the target would have nothing to start itself with.
		expect(c.alarms(child.doName).length).toBe(before + 1);
	});

	it("refuses an init that conflicts with the import it already holds", async () => {
		const c = makeCluster();
		const root = c.hashNode([0]);
		await cutOver(root, { kind: "hash_split" });
		const child = await firstChild(c, root);
		const req = await initRequestFor(root, child);

		await expect(child.peer.fokosRpc("init", { protocol: FOKOS_PROTOCOL_LEVEL, ...req, repartitionId: "r99" })).rejects.toThrow(
			fokosErrorWith("partition_context_mismatch"),
		);
		await expect(
			child.peer.fokosRpc("init", { protocol: FOKOS_PROTOCOL_LEVEL, ...req, source: { ...req.source, doName: "impostor" } }),
		).rejects.toThrow(fokosErrorWith("partition_context_mismatch"));
		await expect(
			child.peer.fokosRpc("init", { protocol: FOKOS_PROTOCOL_LEVEL, ...req, slice: { kind: "hash_child", childIndex: 9, depth: 1 } }),
		).rejects.toThrow(fokosErrorWith("partition_context_mismatch"));
	});

	it("refuses a start-import for a repartition or a source it does not hold", async () => {
		const c = makeCluster();
		const root = c.hashNode([0]);
		await cutOver(root, { kind: "hash_split" });
		const child = await firstChild(c, root);

		await expect(
			child.peer.fokosRpc("startImport", { protocol: FOKOS_PROTOCOL_LEVEL, repartitionId: "r99", source: root.ref }),
		).rejects.toThrow(fokosErrorWith("repartition_unknown"));
		await expect(
			child.peer.fokosRpc("startImport", {
				protocol: FOKOS_PROTOCOL_LEVEL,
				repartitionId: "r1",
				source: { partitionId: root.ctx.partitionId, doName: "impostor" },
			}),
		).rejects.toThrow(fokosErrorWith("partition_context_mismatch"));
	});
});

describe("Repartition — promotions", () => {
	it("moves one key to its range root, then reclaims the source rows in batches", async () => {
		const c = makeCluster();
		const root = c.hashNode([0]);
		await root.enter(({ source, store }) => {
			for (const sk of ["s1", "s2", "s3"]) {
				putItem(store, "alice", sk);
			}
			putItem(store, "bob", "s1");
			source.queue({ kind: "key_promotion", routingHash: P(kb("alice")) });
		});
		await cutOver(root);
		const rangeRoot = c.rangeNode(root.ctx, kb("alice"), null, null);
		await drainImport(rangeRoot);

		await rangeRoot.enter(({ store }) => {
			expect([...store.queryItemsPage(null, 10, ALL_ROWS)].map((r) => KeyCodec.decode(r.sk))).toEqual(["s1", "s2", "s3"]);
		});
		await sendAck(rangeRoot);

		await root.enter(({ source, store, sharding }) => {
			expect(sharding.getRepartition("r1")!.state).toBe("completed");
			// The batch is smaller than the key, so cleanup takes more than one step. An unfinished step
			// puts the row five seconds out rather than spinning on the rows it has not reached yet.
			expect(source.sourceCleanupStep(T0)).toBe("progressed");
			expect(sharding.getRepartition("r1")!.state).toBe("completed");
			expect(sharding.getRepartition("r1")!.nextAttemptAt).toBe(T0 + 5_000);
			expect(source.sourceCleanupStep(T0)).toBe("idle");

			expect(source.sourceCleanupStep(T0 + 5_000)).toBe("progressed");
			expect(sharding.getRepartition("r1")!.state).toBe("cleaned");
			// Only the promoted key went back; every other key this partition owns stayed.
			expect([...store.queryItemsPage(null, 10, ALL_ROWS)].map((r) => KeyCodec.decode(r.hk))).toEqual(["bob"]);
		});
	});

	it("carries the locks of the promoted key, and deletes the source copies in the cleanup only", async () => {
		const c = makeCluster();
		const root = c.hashNode([0]);
		await root.enter(({ source, store }) => {
			for (const sk of ["s1", "s2", "s3"]) {
				putItem(store, "alice", sk);
			}
			putItem(store, "bob", "s1");
			source.queue({ kind: "key_promotion", routingHash: P(kb("alice")) });
		});
		await cutOver(root);
		// Rows as the source keeps them after the cutover: one transaction with WIDE_TX_KEYS keys under
		// the moved key, one quarantined transaction, and one lock of a key that stays here.
		const WIDE_TX_KEYS = 100;
		const wide = Array.from({ length: WIDE_TX_KEYS }, (_, i) => lockRow("alice", `m${String(i).padStart(3, "0")}`, "tx-a"));
		const guarded = { ...lockRow("alice", "s2", "tx-g"), guarded_at: 77 };
		await root.enter(({ store }) => {
			for (const row of [...wide, guarded]) {
				store.insertPendingLock(row);
			}
			putLock(store, "bob", "s1", "tx-b");
		});

		const rangeRoot = c.rangeNode(root.ctx, kb("alice"), null, null);
		await drainImport(rangeRoot);
		await rangeRoot.enter(({ store }) => {
			// The payload, the coordinator reference, the timestamps, and the quarantine came across.
			expect([...store.queryPendingTxPage(null, 1_000, ALL_ROWS)]).toEqual([...wide, guarded]);
		});
		await root.enter(({ store }) => expect(lockCount(store, "alice")).toBe(WIDE_TX_KEYS + 1));

		const ack = { repartitionId: "r1", target: rangeRoot.ref };
		const alarmsBefore = c.alarms(root.doName).length;
		await sendAck(rangeRoot);
		const cleanupAt = await root.enter(({ store, sharding }) => {
			expect(sharding.getRepartition("r1")!.state).toBe("completed");
			// The completion deletes no lock row, so the acknowledgement stays small.
			expect(lockCount(store, "alice")).toBe(WIDE_TX_KEYS + 1);
			expect(lockCount(store, "bob")).toBe(1);
			return sharding.getRepartition("r1")!.nextAttemptAt;
		});
		// The completion arms the alarm at the deadline of the cleanup, so the cleanup does not depend on
		// the fast path of this instance.
		expect(c.alarms(root.doName).slice(alarmsBefore)).toEqual([cleanupAt]);

		// A repeat of the last acknowledgement deletes nothing and changes no state. It arms the alarm
		// again, because the alarm write of the first acknowledgement can have failed.
		await root.peer.fokosRpc("migrationAck", { protocol: FOKOS_PROTOCOL_LEVEL, ...ack });
		await root.enter(({ store, sharding }) => {
			expect(sharding.getRepartition("r1")!.state).toBe("completed");
			expect(lockCount(store, "alice")).toBe(WIDE_TX_KEYS + 1);
		});
		expect(c.alarms(root.doName).slice(alarmsBefore)).toEqual([cleanupAt, cleanupAt]);

		// The cleanup deletes the lock copies first, then the items. Each step has a budget of
		// CLEANUP_BATCH rows, but it deletes all copies of a transaction that it starts, so no call can
		// send on only a part of one transaction. The lock of the other key stays.
		await root.enter(({ source, store, sharding }) => {
			expect(source.sourceCleanupStep(T0)).toBe("progressed");
			expect(sharding.getRepartition("r1")!.state).toBe("completed");
			expect(store.listPendingTxKeys("tx-a")).toEqual([]);
			expect(lockCount(store, "alice")).toBe(1);
			expect([...store.queryItemsPage(null, 10, ALL_ROWS)]).toHaveLength(4);

			expect(source.sourceCleanupStep(T0 + 5_000)).toBe("progressed");
			expect(sharding.getRepartition("r1")!.state).toBe("completed");
			expect(lockCount(store, "alice")).toBe(0);
			expect([...store.queryItemsPage(null, 10, ALL_ROWS)]).toHaveLength(2);

			expect(source.sourceCleanupStep(T0 + 10_000)).toBe("progressed");
			expect(sharding.getRepartition("r1")!.state).toBe("cleaned");
			expect([...store.queryItemsPage(null, 10, ALL_ROWS)].map((r) => KeyCodec.decode(r.hk))).toEqual(["bob"]);
			expect(lockCount(store, "bob")).toBe(1);
		});
		// The target keeps its locks.
		await rangeRoot.enter(({ store }) => expect([...store.queryPendingTxPage(null, 1_000, ALL_ROWS)]).toHaveLength(WIDE_TX_KEYS + 1));
	});

	// A promotion reads only the rows of its key. The other keys hold ten times the scan cap, so a read
	// of the whole table needs more than one pull for each stream.
	it("reads only the rows of the promoted key, in one pull for each stream", async () => {
		const c = makeCluster({ runtimeConfig: { migrationScanRows: 5 } });
		const root = c.hashNode([0]);
		await root.enter(({ source, store }) => {
			for (const sk of ["s1", "s2", "s3"]) {
				putItem(store, "alice", sk);
			}
			for (let i = 0; i < 50; i++) {
				putItem(store, "aaron", `s${i}`);
				putItem(store, "bob", `s${i}`);
			}
			source.queue({ kind: "key_promotion", routingHash: P(kb("alice")) });
		});
		await cutOver(root);
		await root.enter(({ store }) => {
			putLock(store, "alice", "s1", "tx-a");
			for (let i = 0; i < 50; i++) {
				putLock(store, "aaron", `s${i}`, `tx-aaron-${i}`);
				putLock(store, "bob", `s${i}`, `tx-bob-${i}`);
			}
		});

		const rangeRoot = c.rangeNode(root.ctx, kb("alice"), null, null);
		const pulls = await pullsByStream(rangeRoot);
		expect(pulls.items).toBe(1);
		expect(pulls.pending_tx).toBe(1);
		await rangeRoot.enter(({ store }) => {
			expect([...store.queryItemsPage(null, 100, ALL_ROWS)].map((r) => KeyCodec.decode(r.sk))).toEqual(["s1", "s2", "s3"]);
			expect([...store.queryPendingTxPage(null, 100, ALL_ROWS)]).toEqual([lockRow("alice", "s1", "tx-a")]);
		});
	});

	it("reads only the interval of a hash child, so no row of a sibling costs a scanned entry, in both streams", async () => {
		// Each page scans at most 5 rows. The interval of the child holds no row of the sibling.
		const c = makeCluster({ runtimeConfig: { migrationScanRows: 5 } });
		const root = c.hashNode([0]);
		const own = ["a", "b", "c"].map((prefix) => keyForChild(0, c.base.topology, prefix));
		const sibling = Array.from({ length: 10 }, (_, i) => keyForChild(1, c.base.topology, `p${i}`));
		await root.enter(({ source, store }) => {
			for (const key of own) {
				putItem(store, key, "s1");
				putItem(store, key, "s2");
				putLock(store, key, "s1", `tx-${key}-1`);
				putLock(store, key, "s1", `tx-${key}-2`);
			}
			for (const key of sibling) {
				for (let i = 0; i < 100; i++) {
					putItem(store, key, `s${i}`);
					putLock(store, key, `s${i}`, `tx-${key}-${i}`);
				}
			}
			source.queue({ kind: "hash_split" });
		});
		await cutOver(root);
		const owned = ({ hk }: { hk: KeyBytes }) => childDigit(c.base.topology, hk, 0) === 0;
		const rows = ({ store }: NodeEnv) => ({
			items: [...store.queryItemsPage(null, 10_000, ALL_ROWS)].map(({ hk, sk }) => ({ hk, sk })),
			locks: [...store.queryPendingTxPage(null, 10_000, ALL_ROWS)].map(({ hk, sk, transaction_id }) => ({ hk, sk, transaction_id })),
		});
		const source = await root.enter(rows);
		const expected = { items: source.items.filter(owned), locks: source.locks.filter(owned) };
		expect(expected.items).toHaveLength(6);
		expect(expected.locks).toHaveLength(6);

		const child = await firstChild(c, root);
		const pulls = await pullsByStream(child);
		// In each stream, the 6 rows of the child are 1 full page and 1 last page. A read of the whole
		// table scans 1,006 rows, which takes 202 pages.
		expect(pulls.items).toBe(2);
		expect(pulls.pending_tx).toBe(2);
		expect(await child.enter(rows)).toEqual(expected);
	});

	it("names each quarantined lock it imports", async () => {
		const c = makeCluster();
		const root = c.hashNode([0]);
		await root.enter(({ source, store }) => {
			putItem(store, "alice", "s1");
			source.queue({ kind: "key_promotion", routingHash: P(kb("alice")) });
		});
		await cutOver(root);
		await root.enter(({ store }) => {
			store.insertPendingLock({ ...lockRow("alice", "s1", "tx-g"), guarded_at: 77 });
			store.insertPendingLock({ ...lockRow("alice", "s2", "tx-g"), guarded_at: 88 });
			putLock(store, "alice", "s3", "tx-open");
			store.insertPendingLock({ ...lockRow("alice", "s4", "tx-bad"), coordinator_json: "not-json", guarded_at: 99 });
		});

		const rangeRoot = c.rangeNode(root.ctx, kb("alice"), null, null);
		const lines = await captureErrorLines(async () => await drainImport(rangeRoot));

		const quarantines = lines.filter((line) => line.message === "fokos/partition: imported a quarantined lock");
		// One line for each transaction, not for each row. The line names the partition that holds the
		// lock now, and a coordinator reference that it cannot read stays raw text.
		expect(quarantines).toEqual([
			expect.objectContaining({
				transactionId: "tx-g",
				coordinatorDoName: "tc-1",
				lockCreatedAt: 1,
				guardedAt: 77,
				doName: rangeRoot.doName,
				keys: [KeyCodec.pairForLog(kb("alice"), kb("s1")), KeyCodec.pairForLog(kb("alice"), kb("s2"))],
			}),
			expect.objectContaining({ transactionId: "tx-bad", coordinatorRef: "not-json", doName: rangeRoot.doName }),
		]);
		// The open lock came across with the guarded ones.
		await rangeRoot.enter(({ store }) => expect([...store.queryPendingTxPage(null, 10, ALL_ROWS)]).toHaveLength(4));
	});

	it("writes one line for each page of a quarantined transaction that spans pages", async () => {
		const c = makeCluster({ runtimeConfig: { migrationPageRows: 1 } });
		const root = c.hashNode([0]);
		await root.enter(({ source, store }) => {
			putItem(store, "alice", "s1");
			source.queue({ kind: "key_promotion", routingHash: P(kb("alice")) });
		});
		await cutOver(root);
		await root.enter(({ store }) => {
			store.insertPendingLock({ ...lockRow("alice", "s1", "tx-g"), guarded_at: 77 });
			store.insertPendingLock({ ...lockRow("alice", "s2", "tx-g"), guarded_at: 77 });
		});

		const rangeRoot = c.rangeNode(root.ctx, kb("alice"), null, null);
		const lines = await captureErrorLines(async () => await drainImport(rangeRoot));

		const quarantines = lines.filter((line) => line.message === "fokos/partition: imported a quarantined lock");
		expect(quarantines.map((line) => line.keys)).toEqual([
			[KeyCodec.pairForLog(kb("alice"), kb("s1"))],
			[KeyCodec.pairForLog(kb("alice"), kb("s2"))],
		]);
	});

	it("names each quarantined lock that a hash child imports, with the name of the child", async () => {
		const c = makeCluster();
		const root = c.hashNode([0]);
		const key = keyForChild(1, c.base.topology, "q");
		await root.enter(({ source, store }) => {
			putItem(store, key, "s1");
			store.insertPendingLock({ ...lockRow(key, "s1", "tx-g"), guarded_at: 77 });
			source.queue({ kind: "hash_split" });
		});
		await cutOver(root);

		const child = await targetNode(c, root, 1);
		const lines = await captureErrorLines(async () => await drainImport(child));

		expect(lines.filter((line) => line.message === "fokos/partition: imported a quarantined lock")).toEqual([
			expect.objectContaining({
				transactionId: "tx-g",
				guardedAt: 77,
				doName: child.doName,
				keys: [KeyCodec.pairForLog(kb(key), kb("s1"))],
			}),
		]);
	});

	it("imports a page of locks even when the log of its quarantines throws", async () => {
		const c = makeCluster();
		const root = c.hashNode([0]);
		await root.enter(({ source, store }) => {
			putItem(store, "alice", "s1");
			source.queue({ kind: "key_promotion", routingHash: P(kb("alice")) });
		});
		await cutOver(root);
		await root.enter(({ store }) => store.insertPendingLock({ ...lockRow("alice", "s1", "tx-g"), guarded_at: 77 }));

		const rangeRoot = c.rangeNode(root.ctx, kb("alice"), null, null);
		// A log that throws would roll the page back on every retry and stop the import for good.
		const logged = vi.spyOn(console, "error").mockImplementation(() => {
			throw new Error("log sink is down");
		});
		try {
			await drainImport(rangeRoot);
		} finally {
			logged.mockRestore();
		}
		await rangeRoot.enter(({ store }) => expect([...store.queryPendingTxPage(null, 10, ALL_ROWS)]).toHaveLength(1));
	});

	it("stops each page of large rows at the byte budget and resumes after its last row", async () => {
		// One row is about 200 KB, so a page of 1 MiB holds at most 5 rows of either stream.
		const c = makeCluster({ runtimeConfig: { migrationPageBytes: 1024 * 1024 } });
		const root = c.hashNode([0]);
		const { hashSplitN } = c.base.topology;
		const large = (i: number) => `${i}-`.padEnd(100_000, "x");
		await root.enter(({ source, store }) => {
			for (let i = 0; i < 12; i++) {
				putItem(store, `k${i % 4}`, `s${i}`, large(i));
				store.insertPendingLock({ ...lockRow(`l${i % 4}`, `s${i}`, `tx-${i}`), data: large(i) });
			}
			source.queue({ kind: "hash_split" });
		});
		await cutOver(root);

		const rows = ({ store }: NodeEnv) => ({
			items: [...store.queryItemsPage(null, 1_000_000, ALL_ROWS)].map(({ hk, sk, data }) => ({ hk, sk, data })),
			locks: [...store.queryPendingTxPage(null, 1_000_000, ALL_ROWS)].map(({ hk, sk, transaction_id, data }) => ({
				hk,
				sk,
				transaction_id,
				data,
			})),
		});
		const source = await root.enter(rows);

		for (let childIndex = 0; childIndex < hashSplitN; childIndex++) {
			const child = await targetNode(c, root, childIndex);
			const pages = { items: 0, locks: 0 };
			for (let i = 0; (await child.enter(({ target }) => target.importState())) !== "imported"; i++) {
				expect(i, `${child.doName}: the import did not finish`).toBeLessThan(50);
				const before = await child.enter(rows);
				// A step uses a time that is not before the last step, for the reason that `drainImport` gives.
				const outcome = await child.enter(async ({ target }) => {
					const now = Math.max(Date.now(), target.importRecord()?.nextAttemptAt ?? 0);
					return await target.importOnePage(now);
				});
				expect(outcome).toBe("progressed");
				const after = await child.enter(rows);
				const added = { items: after.items.length - before.items.length, locks: after.locks.length - before.locks.length };
				expect(added.items).toBeLessThanOrEqual(5);
				expect(added.locks).toBeLessThanOrEqual(5);
				pages.items += added.items > 0 ? 1 : 0;
				pages.locks += added.locks > 0 ? 1 : 0;
			}

			const owned = ({ hk }: { hk: KeyBytes }) => childDigit(c.base.topology, hk, 0) === childIndex;
			const imported = await child.enter(rows);
			expect(imported.items).toEqual(source.items.filter(owned));
			expect(imported.locks).toEqual(source.locks.filter(owned));
			// Only the byte budget can split these rows into pages: the row cap is 1000.
			expect(pages.items).toBe(Math.ceil(imported.items.length / 5));
			expect(pages.locks).toBe(Math.ceil(imported.locks.length / 5));
		}
	});

	it("hands a finished promotion to the hash child that inherits the key, with no item copy", async () => {
		const c = makeCluster();
		const root = c.hashNode([0]);
		const promoted = keyForChild(0, c.base.topology, "p");
		const plain = keyForChild(0, c.base.topology, "q");

		await root.enter(({ source, store, sharding }) => {
			putItem(store, promoted, "s1");
			putItem(store, plain, "s1");
			// A promotion that finished long ago, with its source rows already reclaimed.
			source.queue({ kind: "key_promotion", routingHash: P(kb(promoted)) });
			sharding.setRepartitionState("r1", "cleaned", { cutoverAt: 1, completedAt: 2 });
			store.deleteForeignItems(rangeStorageInterval(P(kb(promoted)), null, null), 100, Infinity);
			source.queue({ kind: "hash_split" });
		});
		await cutOver(root);
		const child = await firstChild(c, root);
		await drainImport(child);

		await child.enter(({ store, sharding }) => {
			// The forward pointer came across as a finished promotion with an initialized, acknowledged
			// target, so routing, status and destroy traversal all see the link.
			const override = sharding.routeOverrideFor(P(kb(promoted)))!;
			expect(override.state).toBe("cleaned");
			const inherited = sharding.getRepartition(override.repartitionId)!;
			expect(inherited).toMatchObject({ kind: "key_promotion", state: "cleaned" });
			expect(sharding.listRepartitionTargets(inherited.id, "key_promotion")[0]).toMatchObject({
				initialization: "initialized",
				startNotified: true,
				acknowledged: true,
				targetIndex: 0,
			});
			// The data lives in a range tree that neither partition owns, so no item copy came with it.
			expect([...store.queryItemsPage(null, 10, ALL_ROWS)].map((r) => KeyCodec.decode(r.hk))).toEqual([plain]);
		});
	});

	it("gives a hash child only the overrides inside its own slice", async () => {
		const c = makeCluster();
		const root = c.hashNode([0]);
		const mine = keyForChild(0, c.base.topology, "m");
		const sibling = keyForChild(1, c.base.topology, "s");

		await root.enter(({ source, sharding }) => {
			source.queue({ kind: "key_promotion", routingHash: P(kb(mine)) });
			sharding.setRepartitionState("r1", "cleaned");
			source.queue({ kind: "key_promotion", routingHash: P(kb(sibling)) });
			sharding.setRepartitionState("r2", "cleaned");
			source.queue({ kind: "hash_split" });
		});
		await cutOver(root);
		const child = await firstChild(c, root);
		await drainImport(child);

		await child.enter(({ sharding }) => {
			expect(sharding.hasRouteOverride(P(kb(mine)))).toBe(true);
			expect(sharding.hasRouteOverride(P(kb(sibling)))).toBe(false);
		});
	});

	// The overrides of the sibling are more than the scan cap. A read of the whole table needs more
	// than one pull to pass them. A read of the interval of the child does not see them.
	it("reads only the overrides in the interval of the child, so other overrides cost no pull", async () => {
		const c = makeCluster({ runtimeConfig: { migrationScanRows: 5 } });
		const root = c.hashNode([0]);
		const mine = keyForChild(0, c.base.topology, "m");
		const siblings = Array.from({ length: 12 }, (_, i) => keyForChild(1, c.base.topology, `s${i}`));

		await root.enter(({ source, sharding }) => {
			[mine, ...siblings].forEach((key, i) => {
				source.queue({ kind: "key_promotion", routingHash: P(kb(key)) });
				sharding.setRepartitionState(`r${i + 1}`, "cleaned");
			});
			source.queue({ kind: "hash_split" });
		});
		await cutOver(root);
		const child = await firstChild(c, root);

		expect((await pullsByStream(child)).overrides).toBe(1);
		await child.enter(({ sharding }) => {
			expect(sharding.hasRouteOverride(P(kb(mine)))).toBe(true);
			expect(siblings.some((key) => sharding.hasRouteOverride(P(kb(key))))).toBe(false);
		});
	});
});

describe("Repartition — range splits", () => {
	// Each child reads only its own interval. Each child holds fewer rows than the scan cap, so it needs
	// one pull for each stream. A read from the first row of the key needs more than one pull for the
	// second child.
	it("gives each child exactly the rows and locks of its interval, in one pull for each stream", async () => {
		const c = makeCluster({ rangeSplitN: 2, runtimeConfig: { migrationScanRows: 5 } });
		const root = c.hashNode([0]);
		const rangeRoot = c.rangeNode(root.ctx, kb("alice"), null, null);
		const sks = ["s1", "s2", "s3", "s4", "s5", "s6"];
		await rangeRoot.enter(({ source, store }) => {
			store.upsertItem({
				routingHash: P(kb("alice")),
				hk: kb("alice"),
				sk: KeyCodec.encodeOptional(undefined),
				data: "d",
				kind: "text",
				ttlAt: null,
				txOrderTs: 1,
			});
			for (const sk of sks) {
				putItem(store, "alice", sk, "x".repeat(200));
			}
			source.queue({ kind: "range_split" });
		});
		await cutOver(rangeRoot);
		await rangeRoot.enter(({ store }) => {
			for (const sk of sks) {
				putLock(store, "alice", sk, `tx-${sk}`);
			}
		});

		const rows = ({ store }: NodeEnv) => ({
			items: [...store.queryItemsPage(null, 1_000, ALL_ROWS)].map(({ hk, sk, data }) => ({ hk, sk, data })),
			locks: [...store.queryPendingTxPage(null, 1_000, ALL_ROWS)].map(({ hk, sk, transaction_id }) => ({ hk, sk, transaction_id })),
		});
		const source = await rangeRoot.enter(rows);
		const targets = await rangeRoot.enter(({ sharding }) => sharding.listRepartitionTargets("r1", "range_split"));
		expect(targets).toHaveLength(2);
		let received = 0;
		for (const t of targets) {
			const slice = t.slice;
			invariant(slice.kind === "range", "a range split has range slices");
			const child = c.rangeNode(rangeRoot.ctx, kb("alice"), slice.start, slice.end);
			expect(child.doName).toBe(partitionRefOf(rangeRoot.ctx.topology.shardGroup, t.partitionId).doName);
			const pulls = await pullsByStream(child);
			expect(pulls.items, `${child.doName}: items`).toBe(1);
			expect(pulls.pending_tx, `${child.doName}: locks`).toBe(1);

			const inSlice = ({ hk, sk }: { hk: KeyBytes; sk: KeyBytes }) => compositeInInterval({ hk, sk }, slice.start, slice.end);
			const imported = await child.enter(rows);
			expect(imported.items).toEqual(source.items.filter(inSlice));
			expect(imported.locks).toEqual(source.locks.filter(inSlice));
			received += imported.items.length;
		}
		expect(received).toBe(source.items.length);
	});
});

describe("Repartition — the status view", () => {
	it("lists the split with every target in target_index order", async () => {
		const c = makeCluster({ hashSplitN: 3 });
		const root = c.hashNode([0]);
		await plan(root, { kind: "hash_split" });

		const split = await root.enter(({ source }) => source.splitEntries());
		expect(split.map((e) => [e.repartition.kind, e.repartition.state, e.target?.index])).toEqual([
			["hash_split", "planned", 0],
			["hash_split", "planned", 1],
			["hash_split", "planned", 2],
		]);
		expect(await root.enter(({ source }) => source.promotionEntries(null, 1_000))).toEqual({ entries: [], nextCursor: null });
	});

	it("lists a queued split as one entry with no target", async () => {
		const c = makeCluster({ hashSplitN: 3 });
		const root = c.hashNode([0]);
		await root.enter(({ source }) => void source.queue({ kind: "hash_split" }));

		const split = await root.enter(({ source }) => source.splitEntries());
		expect(split.map((e) => [e.repartition.kind, e.repartition.state, e.target])).toEqual([["hash_split", "queued", null]]);
	});

	it("lists the promotions in seq order, with no target for a promotion that is still queued", async () => {
		const c = makeCluster({ hashSplitN: 3 });
		const root = c.hashNode([0]);
		await root.enter(({ source }) => {
			source.queue({ kind: "key_promotion", routingHash: P(kb("hot")) });
			// Still queued after the step below, so it has no target row. It is one entry with no target.
			source.queue({ kind: "key_promotion", routingHash: P(kb("warm")) });
		});
		await plan(root);

		const page = await root.enter(({ source }) => source.promotionEntries(null, 1_000));
		expect(page.nextCursor).toBeNull();
		expect(
			page.entries.map((e) => [
				e.repartition.seq,
				e.repartition.state,
				e.repartition.routingHash,
				e.target?.index,
				e.target?.initialization,
			]),
		).toEqual([
			[1, "planned", P(kb("hot")), 0, "pending"],
			[2, "queued", P(kb("warm")), undefined, undefined],
		]);
		expect(await root.enter(({ source }) => source.splitEntries())).toEqual([]);
	});

	it("stops a promotions page on the entry budget and on the byte budget, and resumes strictly after it", async () => {
		const c = makeCluster({ hashSplitN: 3 });
		const root = c.hashNode([0]);
		await root.enter(({ source }) => {
			for (const hk of ["a", "b", "c"]) {
				source.queue({ kind: "key_promotion", routingHash: P(kb(hk)) });
			}
		});

		// Two entries per page by count, then one per page by size. A budget below one entry still
		// emits one entry, or the listing never drains.
		const byCount = await root.enter(({ source }) => source.promotionEntries(null, 2));
		expect(byCount.entries.map((e) => e.repartition.seq)).toEqual([1, 2]);
		expect(byCount.nextCursor).toEqual({ seq: 2 });

		const rest = await root.enter(({ source }) => source.promotionEntries(byCount.nextCursor, 2));
		expect(rest.entries.map((e) => e.repartition.seq)).toEqual([3]);
		expect(rest.nextCursor).toBeNull();

		const byBytes = await root.enter(({ source }) => source.promotionEntries(null, 1_000, 1));
		expect(byBytes.entries.map((e) => e.repartition.seq)).toEqual([1]);
		expect(byBytes.nextCursor).toEqual({ seq: 1 });

		const after = await root.enter(({ source }) => source.promotionEntries(byBytes.nextCursor, 1_000, 1));
		expect(after.entries.map((e) => e.repartition.seq)).toEqual([2]);
	});
});

// ─── helpers ──────────────────────────────────────────────────────────────────

type QueueRequest = { kind: RepartitionKind; routingHash?: RoutingHash };

/** Queues if needed, then plans, leaving every target `pending`. */
async function plan(node: Node, request?: QueueRequest, now = T0): Promise<void> {
	if (request) {
		await node.enter(({ source }) => void source.queue(request, now));
	}
	await node.enter(async ({ source }) => void (await source.sourceStep(now)));
}

/**
 * Drives a source until routing has moved and every target has been told to start.
 *
 * It drives to a STATE, not for a fixed number of steps, and it advances the clock on each pass. A
 * step that fails leaves its target behind a retry deadline, and a fixed-step driver would then stop
 * short and let the test assert against a source that never cut over.
 */
async function cutOver(node: Node, request?: QueueRequest, now = T0): Promise<void> {
	if (request) {
		await node.enter(({ source }) => void source.queue(request, now));
	}
	for (let i = 0; i < 20; i++) {
		const at = now + i * 30_000;
		const state = await node.enter(({ sharding }) => {
			const id = activeRepartitionId(sharding);
			if (!id) {
				return "none";
			}
			const row = sharding.getRepartition(id)!;
			const counts = sharding.countRepartitionTargets(id);
			return row.state === "cutover" && counts.total > 0 && counts.startNotified === counts.total ? "done" : "pending";
		});
		if (state === "done") {
			return;
		}
		await node.enter(async ({ source }) => void (await source.sourceStep(at)));
	}
	const row = await node.enter(({ sharding }) => sharding.firstActiveRepartition());
	throw new Error(`${node.doName}: the source did not reach cutover; ${JSON.stringify(row)}`);
}

/** The one repartition this source is still working on, if any. */
function activeRepartitionId(sharding: FokosShardingStore): string | undefined {
	return sharding.firstActiveRepartition()?.id;
}

/**
 * Pulls and applies pages until the target's own record says the import is complete.
 *
 * "idle" is not success on its own: it also means "no import record" and "not due yet", so the final
 * state is asserted rather than assumed. Without that, a target the source never initialized reads as
 * a finished import and every assertion after it fails somewhere else.
 */
async function drainImport(node: Node): Promise<void> {
	for (let i = 0; i < 40; i++) {
		const outcome = await node.enter(async ({ target }) => {
			// Under load, the clock of one entry can be behind the clock of an earlier entry. A step that
			// applies a page sets `nextAttemptAt` to the clock of that step. Thus the next step uses a
			// time that is not before it, and does not stop as "not due yet".
			const now = Math.max(Date.now(), target.importRecord()?.nextAttemptAt ?? 0);
			return await target.importOnePage(now);
		});
		if (outcome === "stopped") {
			throw new Error(`${node.doName}: the import stopped before it completed`);
		}
		if (outcome === "idle") {
			break;
		}
	}
	const state = await node.enter(({ target }) => target.importState());
	if (state !== "imported" && state !== "active") {
		throw new Error(`${node.doName}: the import did not complete; state is ${state ?? "absent"}`);
	}
}

/** Runs the source cleanup steps of "r1" until the repartition is `cleaned`. */
async function cleanUpSource(node: Node): Promise<void> {
	await node.enter(({ source, sharding }) => {
		for (let i = 0; sharding.getRepartition("r1")!.state !== "cleaned"; i++) {
			expect(i, "cleanup steps").toBeLessThan(100);
			expect(source.sourceCleanupStep(T0 + i * 60_000)).toBe("progressed");
		}
	});
}

/** Sends the acknowledgement of a target that has imported, at a time that is not before its last step. */
async function sendAck(node: Node): Promise<void> {
	await node.enter(async ({ target }) => {
		const now = Math.max(Date.now(), target.importRecord()?.nextAttemptAt ?? 0);
		expect(await target.sendAck(now)).toBe("progressed");
	});
}

/** The `console.error` lines that `fn` writes. The lines do not reach the console. */
async function captureErrorLines(fn: () => Promise<void>): Promise<Record<string, unknown>[]> {
	const lines: Record<string, unknown>[] = [];
	const logged = vi.spyOn(console, "error").mockImplementation((line: unknown) => void lines.push(line as Record<string, unknown>));
	try {
		await fn();
	} finally {
		logged.mockRestore();
	}
	return lines;
}

/** Imports until the target is imported, and counts the pulls of each stream. The cursor of the target names the stream of its next pull. */
async function pullsByStream(node: Node): Promise<{ overrides: number; items: number; pending_tx: number }> {
	const pulls = { overrides: 0, items: 0, pending_tx: 0 };
	for (let i = 0; (await node.enter(({ target }) => target.importState())) !== "imported"; i++) {
		expect(i, `${node.doName}: the import did not finish`).toBeLessThan(50);
		const cursor = await node.enter(({ target }) => target.importRecord()!.cursor);
		const stream = cursor?.phase !== "host" ? "overrides" : ((cursor.inner as { stream?: "pending_tx" } | null)?.stream ?? "items");
		pulls[stream]++;
		const outcome = await node.enter(async ({ target }) => {
			const now = Math.max(Date.now(), target.importRecord()?.nextAttemptAt ?? 0);
			return await target.importOnePage(now);
		});
		expect(outcome).toBe("progressed");
	}
	return pulls;
}

/** The first target of this source's split, as a node. */
async function firstChild(c: ReturnType<typeof makeCluster>, source: Node): Promise<Node> {
	return await targetNode(c, source, 0);
}

/** The target at `index` of this source's split, as a node. */
async function targetNode(c: ReturnType<typeof makeCluster>, source: Node, index: number): Promise<Node> {
	const row = await source.enter(({ sharding }) => {
		const split = sharding.getSplitRepartition()!;
		return sharding.listRepartitionTargets(split.id, split.kind)[index];
	});
	return c.node({ ...c.base, ...partitionRefOf(c.base.topology.shardGroup, row.partitionId) });
}

/** The request the source would send, rebuilt from its own rows. */
async function initRequestFor(source: Node, target: Node) {
	return await source.enter(({ source: src, ctx, sharding }) => {
		const split = sharding.getSplitRepartition()!;
		const row = sharding.listRepartitionTargets(split.id, split.kind).find((t) => t.partitionId === target.ref.partitionId)!;
		return { repartitionId: split.id, source: ctx, target: target.ctx, slice: src.materializeSlice(row.slice) };
	});
}
