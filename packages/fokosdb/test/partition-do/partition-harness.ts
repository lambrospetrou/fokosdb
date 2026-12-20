/** FokosDBPartitionDO lifecycle helpers for splits, migration, and promotion. */
import { runDurableObjectAlarm, runInDurableObject } from "cloudflare:test";
import { expect, vi } from "vitest";
import type { FokosDBPartitionDO } from "../../src/server/do-partition.js";
import { testControlledPartitionStub, testPartitionStubOf } from "../stub-helpers.js";
import { env } from "cloudflare:workers";
import { namespaceFingerprint } from "../../src/shared/namespaces.js";
import type { ControlledPartitionDO } from "../controlled-partition-do.js";
import type { GetItemRpcRequest, PutItemRpcRequest } from "../../src/protocol/fokosdb/items.js";
import { DEFAULT_PARTITION_CONFIG } from "../../src/server/host-config.js";
import invariant from "../../src/shared/invariant.js";
import { FokosError, UNAVAILABLE_CODES } from "../../src/shared/errors.js";
import type { FokosDBRouteContext } from "../../src/protocol/fokosdb/policy.js";
import { KeyCodec } from "../../src/sharding/key-codec.js";
import {
	PartitionIdHelper,
	isHashPartition,
	isRangePartition,
	resolveHashChildPartitionContexts,
	resolveDescendantHashPartitionContext,
	resolveRangePartitionContext,
} from "../../src/sharding/partition-id.js";
import { FokosRouter } from "../../src/sharding/router.js";
import { childDigit, hashDigits } from "../hash-digits.js";
import { routingHashOf } from "../../src/sharding/hash-primitives.js";
import type { RoutingHash } from "../../src/protocol/sharding/keys.js";
import { PartialRangeTopology } from "../../src/sharding/partial-range-topology.js";
import { FOKOS_KV_KEYS, FokosShardingStore } from "../../src/sharding/sharding-store.js";
import type { FokosRepartitionStatus, RepartitionState } from "../../src/protocol/sharding/control.js";
import { refOf } from "../../src/sharding/route-context.js";
import { MAX_ITEM_BYTES, validateItemKeys } from "../../src/shared/transaction-limits.js";
import {
	type OpenedPartitionRpc,
	type PartitionOptions,
	kb,
	makeStub,
	openedRpc,
	repartitionStatus,
	requestRepartition,
} from "./helpers.js";
import { testRoutingHashSeedResolver } from "../routing-hash.js";
import { fokosOf } from "../fokos-of.js";
import { itemCount } from "../inspect.js";

type PartitionWriter = {
	put(req: PutItemRpcRequest): Promise<{ meta: { partitions: [{ databaseSize: number }] } }>;
	status(): Promise<FokosRepartitionStatus>;
};

/** The states of a repartition after its cutover. */
export const CUT_OVER: readonly RepartitionState[] = ["cutover", "completed", "cleaned"];
/** The states of a repartition after each target acknowledged. */
export const FINISHED: readonly RepartitionState[] = ["completed", "cleaned"];

/** True when the partition imports no data, or its import has all the data. */
export function imported(status: FokosRepartitionStatus): boolean {
	return status.import === null || status.import.state === "imported";
}

// Each hash filler is below the promotion threshold (a quarter of the cap), and the write that
// crosses the cap leaves the stored size below the 1.1 write-reject band, so a test can still land
// a write while the split waits for its alarm.
const FILLER_CHUNK_FRACTION = 0.35;
// ~0.09 of the split budget per filler write, so ~12 writes cross the threshold; 200 is headroom.
const MAX_FILLER_WRITES = 200;

function fillerChunk(maxSizeMb: number): string {
	const chunkBytes = Math.min(
		MAX_ITEM_BYTES - 4096,
		Math.floor(DEFAULT_PARTITION_CONFIG.promotionFraction * maxSizeMb * 1024 * 1024 * FILLER_CHUNK_FRACTION),
	);
	invariant(chunkBytes > 0, "split threshold is too small for filler items");
	expect(chunkBytes, "filler chunk exceeds MAX_ITEM_BYTES; lower maxSizeMb or FILLER_CHUNK_FRACTION").toBeLessThanOrEqual(MAX_ITEM_BYTES);
	return "x".repeat(chunkBytes);
}

export const PROMOTION_TEST_MAX_SIZE_MB = 1;
export const PROMOTION_BIG_DATA = "x".repeat(300 * 1024);
const RANGE_SPLIT_MAX_SIZE_MB = 1;
const RANGE_ITEM_DATA = "x".repeat(50 * 1024);
const RANGE_FILL_ITEMS = 13;

/**
 * The namespace of `ControlledPartitionDO`. A test that holds, counts, answers, or fails a call creates its
 * partitions here. Each child of a split inherits the namespace from its parent.
 */
export const CONTROLLED_NS = "CONTROLLED_PARTITION_DO";

/** Creates a root hash partition over a table name no other suite uses. */
export function makePartition(opts?: PartitionOptions): TestPartition {
	const { ctx, stub } = makeStub(opts);
	return TestPartition.at(ctx, stub);
}

export class TestPartition {
	readonly ctx: FokosDBRouteContext;
	/** The raw stub: every call answers an envelope. `runInDurableObject` needs it. */
	readonly stub: DurableObjectStub<FokosDBPartitionDO>;
	/** The same stub with every envelope opened, as a test reads a response. */
	readonly rpc: OpenedPartitionRpc;
	/** The one hash key of a range tree that a test promoted, or null for a hash partition. */
	readonly rangeHashKey: string | null;

	private constructor(ctx: FokosDBRouteContext, stub?: DurableObjectStub<FokosDBPartitionDO>, rangeHashKey: string | null = null) {
		this.ctx = ctx;
		this.stub = stub ?? testPartitionStubOf(ctx);
		this.rpc = openedRpc(this.stub);
		this.rangeHashKey = rangeHashKey;
	}

	/** Wraps a context that another partition (or a pure resolver) produced. */
	static at(ctx: FokosDBRouteContext, stub?: DurableObjectStub<FokosDBPartitionDO>, rangeHashKey: string | null = null): TestPartition {
		return new TestPartition(ctx, stub, rangeHashKey);
	}

	get doName(): string {
		return this.ctx.doName;
	}

	/** The test controls of this partition. The partition must be in the `CONTROLLED_NS` namespace. */
	get controlled(): DurableObjectStub<ControlledPartitionDO> {
		if (this.ctx.policy.nsFp !== namespaceFingerprint(env[CONTROLLED_NS], undefined)) {
			throw new Error(
				`${this.doName}: a test control needs a partition in ${CONTROLLED_NS}; create the partition with { ns: CONTROLLED_NS }`,
			);
		}
		return testControlledPartitionStub(this.doName);
	}

	async put(req: PutItemRpcRequest) {
		return await this.rpc.apiPutItem(this.ctx, req);
	}

	async get(req: GetItemRpcRequest) {
		return await this.rpc.apiGetItem(this.ctx, req);
	}

	/** The repartition state of this partition. A root with no identity takes `ctx` as its identity. */
	async status(): Promise<FokosRepartitionStatus> {
		const status = await repartitionStatus(this.stub, this.ctx);
		invariant(status, `${this.doName}: the partition has no identity`);
		return status;
	}

	/** The id of the split repartition of this partition, which a read-through caller must name. */
	async splitRepartitionId(): Promise<string> {
		return await runInDurableObject(this.stub, (_instance: FokosDBPartitionDO, state: DurableObjectState) => {
			const rows = state.storage.sql
				.exec<{ id: string }>(`SELECT id FROM fokos_repartitions WHERE kind IN ('hash_split', 'range_split') LIMIT 1`)
				.toArray();
			invariant(rows[0], `${this.doName}: no split repartition`);
			return rows[0].id;
		});
	}

	/** Queues the promotion of `hashKey` on its hash leaf, as an admin request to this partition. A promotion that exists is not an error. */
	async promote(hashKey: string) {
		const result = await requestRepartition(this.stub, this.ctx, "key_promotion", { kind: "hash_leaf", hashKey: kb(hashKey) });
		invariant(
			result.queued || result.reason === "already_promoted",
			() => `${this.doName}: promotion of "${hashKey}" refused: ${JSON.stringify(result)}`,
		);
		return result;
	}

	/** The state of the promotion of `hashKey` on its hash leaf, or null when the key has no promotion. */
	async promotionState(hashKey: string): Promise<RepartitionState | null> {
		const status = await repartitionStatus(this.stub, this.ctx, { kind: "hash_leaf", hashKey: kb(hashKey) });
		invariant(status?.promotion !== undefined, `${this.doName}: no hash leaf status for "${hashKey}"`);
		return status.promotion?.state ?? null;
	}

	/** Queues a split of this partition with an admin request. A refusal is an error. */
	async requestSplit(): Promise<void> {
		const kind = isHashPartition(this.ctx) ? "hash_split" : "range_split";
		const result = await requestRepartition(this.stub, this.ctx, kind, { kind: "partition", ref: refOf(this.ctx) });
		invariant(result.queued, () => `${this.doName}: ${kind} refused: ${JSON.stringify(result)}`);
	}

	/** Returns deterministic hash children, including before the split starts. */
	hashChildren(): TestPartition[] {
		invariant(isHashPartition(this.ctx), `${this.doName}: not a hash partition`);
		return resolveHashChildPartitionContexts(this.ctx).map((ctx) => TestPartition.at(ctx));
	}

	/** The children of the split of this partition, hash or range. The split must be past its cutover. */
	async children(): Promise<TestPartition[]> {
		const { split } = await this.status();
		invariant(split && CUT_OVER.includes(split.state), `${this.doName}: no split past its cutover, got ${split?.state ?? "none"}`);
		return split.children.map((child) => TestPartition.at({ ...this.ctx, ...child.ref }, undefined, this.rangeHashKey));
	}

	/** The hash child that owns `hashKey`, one level down. */
	async childOwning(hashKey: string): Promise<TestPartition> {
		const children = await this.children();
		const idBytes = Uint8Array.fromHex(this.ctx.partitionId);
		const idx = childDigit(this.ctx.topology, kb(hashKey), PartitionIdHelper.depth(idBytes));
		const expected = this.hashChildren()[idx];
		const owner = children.find((c) => c.doName === expected?.doName);
		invariant(owner, `${this.doName}: no child owns "${hashKey}"`);
		return owner;
	}

	/** Walks down the hash tree to the leaf that owns `hashKey` — this partition when it has not split. */
	async leafOwning(hashKey: string): Promise<TestPartition> {
		const findLeaf = async (node: TestPartition): Promise<TestPartition> => {
			while ((await node.status()).split !== null) {
				node = await node.childOwning(hashKey);
			}
			return node;
		};
		return await findLeaf(this);
	}

	/**
	 * Counts this partition's OWN item rows for `hashKey`, as stored.
	 *
	 * Reads through the public API answer for whoever owns the key now — a split child, or a range
	 * tree after a promotion. A test that asks whether the rows are still on THIS partition (promotion
	 * GC, or hash-child migration excluding a promoted key) has to look at the storage instead.
	 */
	async localItemCount(hashKey: string): Promise<number> {
		return await itemCount(this.stub, kb(hashKey));
	}

	/** The routingHash of `hashKey` in the shard group of this partition. */
	routingHashOf(hashKey: string): RoutingHash {
		return routingHashOf(kb(hashKey), this.ctx.topology.shardGroup, testRoutingHashSeedResolver);
	}

	/** The range root of `hashKey`: the partition a promotion of that key creates. */
	rangeRoot(hashKey: string): TestPartition {
		return TestPartition.at(resolveRangePartitionContext(this.ctx, this.routingHashOf(hashKey), null, null), undefined, hashKey);
	}

	/** Runs the partition's scheduled alarm once, through the runtime test API. A no-op if none is set. */
	async runAlarm(): Promise<void> {
		await runDurableObjectAlarm(this.stub);
	}

	/**
	 * Runs one scheduler pass on this partition. The pass is the same work that the alarm runs. The
	 * result tells if the pass changed the lifecycle or the job record, and when the next work is due.
	 */
	async runDueWork(): Promise<DrivePass> {
		return await runInDurableObject(this.stub, async (instance: FokosDBPartitionDO, state: DurableObjectState) => {
			const snapshot = () =>
				JSON.stringify({ lifecycle: fokosOf(instance).lifecycle(), jobs: state.storage.kv.get(FOKOS_KV_KEYS.JOBS) ?? null });
			const before = snapshot();
			await fokosOf(instance).runDueWork();
			const after = snapshot();
			return { doName: this.doName, changed: after !== before, alarmAt: await state.storage.getAlarm(), snapshot: after };
		});
	}

	/** This partition and each node below it that the split created. */
	private async splitTree(): Promise<TestPartition[]> {
		if ((await this.status()).role === "owner") {
			return [this];
		}
		const nodes: TestPartition[] = [this];
		for (const child of await this.children()) {
			nodes.push(...(await child.splitTree()));
		}
		return nodes;
	}

	/** Writes distributed filler items until this partition starts a hash split. */
	async triggerHashSplit(writer: PartitionWriter = this): Promise<PutItemRpcRequest[]> {
		invariant(isHashPartition(this.ctx), `${this.doName}: not a hash partition`);
		invariant(!(await writer.status()).split, `${this.doName}: already splitting`);
		const data = fillerChunk(this.maxSizeMb());
		const capBytes = this.maxSizeMb() * 1024 * 1024;
		const keys = this.fillerHashKeys();
		const items: PutItemRpcRequest[] = [];
		for (let i = 0; i < MAX_FILLER_WRITES; i++) {
			const item: PutItemRpcRequest = { hashKey: kb(keys.next().value!), sortKey: kb("sk"), data, kind: "text" };
			try {
				const res = await writer.put(item);
				items.push(item);
				// The split queues inside the write that carries the stored size past the cap, so only
				// that write needs the status read below.
				if (res.meta.partitions[0].databaseSize <= capBytes) {
					continue;
				}
			} catch (e) {
				// A size rejection is usual when a split is already in the queue: a write before this one went
				// past the threshold. A different error is a failure. A rejection with no split in the queue
				// is also a failure, for example when a promotion in the queue prevents the split. The
				// writes after it get the same rejection. Thus the loop reports the cause now, and not
				// after all of its attempts.
				if (!FokosError.isCode(e, UNAVAILABLE_CODES.partition_over_size)) {
					throw e;
				}
				if (!(await writer.status()).split) {
					throw e;
				}
			}
			// Stop on the exact write that queues the split: the stored size at that moment decides
			// which further writes a test can still land under the overage band.
			const { split } = await writer.status();
			if (split) {
				invariant(split.kind === "hash_split", `${this.doName}: expected a hash split`);
				return items;
			}
		}
		throw new Error(`${this.doName}: no hash split after ${MAX_FILLER_WRITES} writes; ${JSON.stringify(await writer.status())}`);
	}

	/**
	 * Yields hash keys that this partition owns, spread evenly across its future children.
	 *
	 * Both properties are required for a realistic split. Ownership: a leaf DO accepts any key for
	 * its own context — routing is the caller's contract, not enforced on write — so filler keys
	 * must be owned or the test stores items that production routing could never deliver here.
	 * Reads routed through the tree would then look in a different leaf and miss them. Each
	 * candidate is resolved through the full path (root → this node) by the digits of its
	 * routingHash, and kept only when it lands here. Spread: the `emitted % hashSplitN` check
	 * admits keys in round-robin order over this partition's children, so the split leaves every
	 * child with a roughly equal share and none of them immediately crosses the threshold again.
	 */
	private *fillerHashKeys(): Generator<string> {
		const prefix = `_split_${crypto.randomUUID()}`;
		const depth = PartitionIdHelper.depth(Uint8Array.fromHex(this.ctx.partitionId));
		const { hashSplitN } = this.ctx.topology;
		const router = new FokosRouter(this.ctx.topology, this.ctx.rangeConfig, this.ctx.policy, undefined, testRoutingHashSeedResolver);
		let emitted = 0;
		for (let i = 0; i < 1_000_000; i++) {
			const key = `${prefix}_${i}`;
			const root = router.rootContext(kb(key));
			const { path } = hashDigits(this.ctx.topology, kb(key), depth + 1);
			const owner = resolveDescendantHashPartitionContext(root, path.slice(0, depth));
			if (owner.partitionId !== this.ctx.partitionId || path[depth] !== emitted % hashSplitN) {
				continue;
			}
			emitted++;
			yield key;
		}
		throw new Error(`${this.doName}: could not generate enough owned hash keys`);
	}

	/** Splits this hash partition with an admin request, and waits until the split completes. It writes no items. */
	async splitHash(): Promise<TestPartition[]> {
		await this.requestSplit();
		await this.awaitSplitCompleted();
		return await this.children();
	}

	/** Writes an item of the range hash key at `sortKey`. The key must be in the range of this partition. */
	private async putRangeItem(sortKey: string, data: string): Promise<void> {
		invariant(isRangePartition(this.ctx), `${this.doName}: not a range partition`);
		invariant(this.rangeHashKey !== null, `${this.doName}: the range hash key is not known`);
		validateItemKeys(this.rangeHashKey, sortKey);
		const { startBoundary, endBoundary } = rangeOf(this.ctx);
		invariant(
			(startBoundary === null || KeyCodec.compare(kb(sortKey), startBoundary) >= 0) &&
				(endBoundary === null || KeyCodec.compare(kb(sortKey), endBoundary) < 0),
			`${this.doName}: sort key "${sortKey}" is outside the range`,
		);
		await this.put({ hashKey: kb(this.rangeHashKey), sortKey: kb(sortKey), data, kind: "text" });
	}

	/**
	 * Writes `RANGE_FILL_ITEMS` items of `RANGE_ITEM_DATA` at the sort keys `${keyPrefix}000-<uuid>`,
	 * `${keyPrefix}001-<uuid>`, and so on, and returns the sort keys. Their size stays below the range size cap
	 * of `makeRangeRoot`. A split boundary is the shortest key between two items, so with the suffix no
	 * boundary is a stored key.
	 */
	async fillRange(keyPrefix: string): Promise<string[]> {
		const sks: string[] = [];
		for (let i = 0; i < RANGE_FILL_ITEMS; i++) {
			const sk = `${keyPrefix}${String(i).padStart(3, "0")}-${crypto.randomUUID()}`;
			await this.putRangeItem(sk, RANGE_ITEM_DATA);
			sks.push(sk);
		}
		return sks;
	}

	/**
	 * Writes `rangeSplitN` small items at the sort keys `${keyPrefix}0000`, `${keyPrefix}0001`, and so on,
	 * then splits this range partition with an admin request and waits until the split completes.
	 */
	async splitRange(keyPrefix: string): Promise<TestPartition[]> {
		for (let i = 0; i < this.ctx.rangeConfig.rangeSplitN; i++) {
			await this.putRangeItem(`${keyPrefix}${String(i).padStart(4, "0")}`, "x");
		}
		await this.requestSplit();
		await this.awaitSplitCompleted();
		return await this.children();
	}

	/** Drives this partition's own split to completion, driving the whole subtree on each attempt. */
	async awaitSplitCompleted(): Promise<void> {
		await driveUntil(
			() => this.splitTree(),
			async () => (await this.status()).split !== null && (await isSplitTreeComplete(this)),
			`${this.doName} split completion`,
		);
	}

	/** Grows the database past its configured hash-split size. */
	async growPastSplitThreshold(): Promise<number> {
		const maxSizeMb = this.maxSizeMb();
		const target = maxSizeMb * 1024 * 1024;
		const chunk = fillerChunk(maxSizeMb);
		const keys = this.fillerHashKeys();
		for (let i = 0; i < MAX_FILLER_WRITES; i++) {
			const r = await this.put({ hashKey: kb(keys.next().value!), sortKey: kb("sk"), data: chunk, kind: "text" });
			if (r.meta.partitions[0].databaseSize > target) {
				return r.meta.partitions[0].databaseSize;
			}
		}
		throw new Error(`${this.doName}: database never passed ${target} bytes`);
	}

	/** Waits for the promotion of `hashKey` to reach one of `states`, and drives the partitions that own the next step. */
	async awaitPromotion(hashKey: string, states: readonly RepartitionState[], opts?: { drive?: TestPartition[] }): Promise<void> {
		await drainUntil(
			opts?.drive ?? [this],
			async () => {
				const state = await this.promotionState(hashKey);
				return state !== null && states.includes(state);
			},
			`"${hashKey}" to reach ${states.join(" or ")}`,
		);
	}

	/** Waits for promotion and returns the serving range root. */
	async awaitPromoted(hashKey: string): Promise<TestPartition> {
		const root = this.rangeRoot(hashKey);
		await this.awaitPromotion(hashKey, CUT_OVER);
		await this.awaitPromotion(hashKey, FINISHED, { drive: [root] });
		await root.awaitMigrationCompleted();
		return root;
	}

	async triggerPromotion(hashKey: string, sortKeyAt?: (i: number) => string): Promise<PutItemRpcRequest[]> {
		invariant(isHashPartition(this.ctx), `${this.doName}: not a hash partition`);
		invariant(!(await this.status()).split, `${this.doName}: already splitting`);
		invariant(!(await this.promotionState(hashKey)), `${this.doName}: key already queued for promotion`);
		const prefix = `_promotion_${crypto.randomUUID()}`;
		const data = "x".repeat(Math.min(RANGE_ITEM_DATA.length, fillerChunk(this.maxSizeMb()).length));
		const items: PutItemRpcRequest[] = [];
		for (let i = 0; i < MAX_FILLER_WRITES; i++) {
			const sortKey = sortKeyAt?.(i) ?? `${prefix}_${i}`;
			validateItemKeys(hashKey, sortKey);
			invariant(!items.some((item) => KeyCodec.compare(item.sortKey!, kb(sortKey)) === 0), `${this.doName}: duplicate promotion sort key`);
			const item: PutItemRpcRequest = { hashKey: kb(hashKey), sortKey: kb(sortKey), data, kind: "text" };
			await this.put(item);
			items.push(item);
			if (await this.promotionState(hashKey)) {
				return items;
			}
		}
		throw new Error(`${this.doName}: no promotion after ${MAX_FILLER_WRITES} writes; ${JSON.stringify(await this.status())}`);
	}

	async awaitMigrationCompleted(): Promise<void> {
		await drainUntil([this], async () => imported(await this.status()), `${this.doName} migration`);
	}

	/** Waits until no split or migration is in flight anywhere in the tree rooted here. */
	async awaitTreeSettled(): Promise<void> {
		await driveUntil(
			() => this.splitTree(),
			async () => await isSplitTreeComplete(this),
			`${this.doName} tree to settle`,
		);
	}

	async awaitSplitStarted(): Promise<void> {
		await drainUntil([this], async () => (await this.status()).role === "router", `${this.doName} split start`);
	}

	private maxSizeMb(): number {
		const { maxSizeMb } = this.ctx.policy.hashSplitConditions;
		invariant(maxSizeMb, `${this.doName}: no hash maxSizeMb configured`);
		return maxSizeMb;
	}
}

/**
 * The immutable range a range partition owns, decoded from its partition ID. A test range tree holds
 * the rows of one hash key, so each boundary is a sort key of that hash key, and this gives the sort keys.
 */
export function rangeOf(ctx: FokosDBRouteContext) {
	const decoded = PartitionIdHelper.decode(PartitionIdHelper.partitionIdToBytes(ctx.partitionId));
	invariant(decoded.schema === PartitionIdHelper.SCHEMA_RANGE_V1, `${ctx.doName}: not a range partition`);
	const { startBoundary: start, endBoundary: end } = decoded;
	invariant(start === null || end === null || KeyCodec.compare(start.hk, end.hk) === 0, `${ctx.doName}: the range has two hash keys`);
	return { ...decoded, startBoundary: start?.sk ?? null, endBoundary: end?.sk ?? null };
}

/** What one scheduler pass on one partition left behind. */
type DrivePass = { doName: string; changed: boolean; alarmAt: number | null; snapshot: string };

// A round is idle when no pass changed a node and no node has an alarm. The runtime keeps an alarm
// at the earliest deadline of its jobs, thus a node with no alarm has no work that the loop can wait
// for. The idle rounds give an in-memory timer, such as the TTL sweep, the time to operate.
const IDLE_ROUNDS_BEFORE_FAILURE = 200;
const IDLE_PAUSE_MS = 10;
// A retry or a cleanup can be due some seconds later. The loop waits for it in steps, and it
// examines the condition after each step.
const MAX_PENDING_PAUSE_MS = 1000;

/**
 * Drives the scheduler of each node until `check` passes. The loop fails when the nodes make no
 * progress, and not when a period of time ends: a slow machine needs more time for a split, but it
 * does not need more passes. The test timeout stops a run that hangs.
 *
 * The runtime also drives the same nodes with its alarm and its fast path. The scheduler runs one
 * pass at a time, thus the two drivers cannot interleave.
 */
async function driveUntil(nodes: () => Promise<TestPartition[]>, check: () => Promise<boolean>, label: string): Promise<void> {
	let last: DrivePass[] = [];
	for (let idle = 0; idle < IDLE_ROUNDS_BEFORE_FAILURE; ) {
		if (await check()) {
			return;
		}
		last = [];
		for (const node of await nodes()) {
			last.push(await node.runDueWork());
		}
		const now = Date.now();
		const alarms = last.flatMap((pass) => (pass.alarmAt === null ? [] : [pass.alarmAt]));
		if (last.some((pass) => pass.changed) || alarms.some((at) => at <= now)) {
			idle = 0;
		} else if (alarms.length > 0) {
			idle = 0;
			await scheduler.wait(Math.min(Math.min(...alarms) - now, MAX_PENDING_PAUSE_MS));
		} else {
			idle++;
			await scheduler.wait(IDLE_PAUSE_MS);
		}
	}
	if (await check()) {
		return;
	}
	const report = last.map((pass) => `${pass.doName}: ${pass.snapshot}`).join("; ");
	throw new Error(`${label}: no progress in ${IDLE_ROUNDS_BEFORE_FAILURE} rounds; ${report}`);
}

/** Drives each partition in `drive` until `check` passes. */
export async function drainUntil(drive: TestPartition[], check: () => Promise<boolean>, label: string): Promise<void> {
	await driveUntil(async () => drive, check, label);
}

/**
 * Stops the stale job of each partition in `holders` from cancelling a test lock. The coordinator of a
 * test prepare holds no record of the transaction. When a lock is older than `staleTransactionMs`, the
 * stale job asks the coordinator, and the answer `not_found` cancels the lock. Under load, a repartition
 * can take longer than that limit. An import keeps the creation time of the lock, thus each partition
 * that will hold the lock needs the long limit. The limit applies only to these instances. Each
 * partition must be in the `CONTROLLED_NS` namespace.
 */
export async function keepTestLocks(...holders: TestPartition[]): Promise<void> {
	for (const holder of holders) {
		await holder.controlled.testConfig({ staleTransactionMs: 10 * 60_000 });
	}
}

/**
 * Gives each hash partition in `partitions` a promotion Bloom filter that holds only one key at its
 * false positive rate. After the partition learns one promoted key, many other hash keys are false
 * positives of the filter, and `findKey` finds them in a small number of tries. The partition reads
 * the setting when it creates its filter, thus call this before it learns its first promotion. The
 * setting applies only to these instances, and a stored filter keeps its size after a restart. The
 * partition also writes its filter in the request that learns a key, so `storedBloom` reads it at once.
 * Each partition must be in the `CONTROLLED_NS` namespace.
 */
export async function useSmallBloom(...partitions: TestPartition[]): Promise<void> {
	for (const partition of partitions) {
		await partition.controlled.testRuntimeConfig({ promotionBloomExpectedKeys: 1, promotionBloomFlushMs: 0 });
	}
}

/** The promotion Bloom filter that `partition` stored. Fails when the partition has none. */
export async function storedBloom(partition: TestPartition): Promise<PartialRangeTopology> {
	const snapshot = await runInDurableObject(partition.stub, (_instance: FokosDBPartitionDO, state: DurableObjectState) =>
		new FokosShardingStore(state.storage).getPromotionBloom(),
	);
	invariant(snapshot, `${partition.doName}: no promotion Bloom filter; the partition learns one from a read of a promoted key`);
	return PartialRangeTopology.fromSnapshot(snapshot);
}

/** The first hash key `${prefix}-${i}` for which `accept` is true. */
export function findKey(prefix: string, accept: (hashKey: string) => boolean): string {
	for (let i = 0; i < 100_000; i++) {
		if (accept(`${prefix}-${i}`)) {
			return `${prefix}-${i}`;
		}
	}
	throw new Error(`no hash key with the prefix ${prefix} passed the check`);
}

/** True when each node of the split tree completed its split and its migration. */
async function isSplitTreeComplete(node: TestPartition): Promise<boolean> {
	const state = await node.status();
	if (!imported(state)) {
		return false;
	}
	if (!state.split) {
		return true;
	}
	if (!FINISHED.includes(state.split.state)) {
		return false;
	}
	for (const child of await node.children()) {
		if (!(await isSplitTreeComplete(child))) {
			return false;
		}
	}
	return true;
}

/** Asserts that a split tree is complete and returns its number of split nodes. */
export async function assertSplitTreeComplete(node: TestPartition): Promise<number> {
	const state = await node.status();
	expect(imported(state), `${node.doName}: migration incomplete`).toBe(true);
	if (!state.split) {
		return 0;
	}
	expect(FINISHED, `DO ${node.doName} should have a completed split`).toContain(state.split.state);
	let count = 1;
	for (const child of await node.children()) {
		count += await assertSplitTreeComplete(child);
	}
	return count;
}

/**
 * Gives the reason that a child did not ask for its migration data.
 *
 * A child starts its import when its alarm occurs. There are two possible causes: the child did not
 * change its state, or the alarm did not occur. The deadline of `withMigrationHeld` must show which
 * cause applies.
 *
 * This probe can stop before it gets an answer. A child that does its import now waits in the held
 * RPC, and it does not reply. The probe reports this condition also.
 */
async function migrationProbe(child: TestPartition): Promise<string> {
	const probe = async () => {
		const migration = (await child.status()).import?.state ?? "none";
		const inner = await runInDurableObject(child.stub, async (instance: FokosDBPartitionDO, state: DurableObjectState) => {
			const alarmAt = await state.storage.getAlarm();
			return { import: fokosOf(instance).lifecycle().import, alarmInMs: alarmAt === null ? null : alarmAt - Date.now() };
		});
		return `${child.doName}: migration=${migration} import=${JSON.stringify(inner.import)} alarmInMs=${inner.alarmInMs}`;
	};
	// guard: allow-timer. A limit on a diagnostic probe, and not a wait for the system.
	const blocked = new Promise<string>((resolve) => setTimeout(() => resolve(`${child.doName}: probe blocked, the child is busy`), 2000));
	return await Promise.race([probe(), blocked]);
}

/** Holds every child transaction-metadata request, then releases and completes the split. */
export async function withMigrationHeld<T>(
	parent: TestPartition,
	run: (waitForAllRequests: () => Promise<void>) => Promise<T>,
): Promise<T> {
	const source = parent.controlled;
	// Held in the pending-transaction stream, which is the last stream an import runs. Every target
	// has pulled its items by then, so the whole tree migrates when the wait returns.
	await source.testHoldPulls({ stream: "pending_tx" });
	try {
		return await run(async () => {
			// The probe reads the children. A read can also start a child that waits for its alarm. This
			// changes the condition that the probe must measure. Thus the probe operates only near the end
			// of the deadline. At that time its result is a failure report, and not a poll.
			const probeAfter = Date.now() + 25_000;
			await vi.waitFor(
				async () => {
					const { heldTargets } = await source.testPullStats();
					const missing = (await parent.children()).filter((child) => !heldTargets.includes(child.doName));
					if (missing.length === 0) {
						return;
					}
					const names = missing.map((child) => child.doName).join(", ");
					if (Date.now() < probeAfter) {
						throw new Error(`migration RPC not received from ${names}`);
					}
					throw new Error(`migration RPC not received from ${(await Promise.all(missing.map(migrationProbe))).join("; ")}`);
				},
				{ timeout: 30_000, interval: 10 },
			);
		});
	} finally {
		await source.testReleasePulls();
		if ((await parent.status()).split) {
			await parent.awaitSplitCompleted();
		}
	}
}

/**
 * An empty range root, promoted with an admin request, so range tests do not also test promotion detection.
 * `hashPartition` is the hash partition that promoted the key, and it is the partition a client reaches
 * first: a test that must route into the range tree from outside sends its request there rather than to the root.
 */
export async function makeRangeRoot(
	rangeSplitN: number,
	overrides?: PartitionOptions,
): Promise<{ root: TestPartition; hashPartition: TestPartition }> {
	const hashPartition = makePartition({
		tableName: `rangesplit.${crypto.randomUUID()}`,
		rangeSplitN,
		rangeSplitConditions: { maxSizeMb: RANGE_SPLIT_MAX_SIZE_MB },
		...overrides,
	});
	await hashPartition.promote("alice");
	return { root: await hashPartition.awaitPromoted("alice"), hashPartition };
}

/**
 * A promoted range root that holds the items of `fillRange` at the sort keys `sks`, and that split into
 * `rangeSplitN` children with an admin request. The split is complete.
 */
export async function makeSplitRangeRoot(
	rangeSplitN: number,
	overrides?: PartitionOptions,
): Promise<{ root: TestPartition; sks: string[]; hashPartition: TestPartition }> {
	const { root, hashPartition } = await makeRangeRoot(rangeSplitN, overrides);
	const sks = await root.fillRange("sk");
	await root.requestSplit();
	await root.awaitSplitCompleted();
	return { root, sks, hashPartition };
}
