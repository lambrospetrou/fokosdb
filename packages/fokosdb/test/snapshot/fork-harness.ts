/**
 * Drives one repartition by snapshot on real partitions. The test takes the place of the source side: it
 * plans the repartition with the production `RepartitionSource`, puts the source in `copying`, takes the
 * snapshot, and sends the `fork` action. The targets run production code only.
 */
import { runInDurableObject } from "cloudflare:test";
import invariant from "../../src/shared/invariant.js";
import { isForkRestart } from "../../src/shared/cf-utils.js";
import { systemPlatform } from "../../src/shared/platform.js";
import { FokosMigrationHost } from "../../src/shared/partition/fokos-migration-host.js";
import { PartitionStore } from "../../src/shared/partition/partition-store.js";
import { FOKOS_PROTOCOL_LEVEL } from "../../src/protocol/sharding/level.js";
import type {
	FokosForkResult,
	FokosMigrationCursor,
	FokosMigrationPage,
	RepartitionKind,
	RepartitionState,
} from "../../src/protocol/sharding/control.js";
import type { FokosDBRouteContext } from "../../src/protocol/fokosdb/policy.js";
import { RepartitionSource } from "../../src/sharding/repartition-flow.js";
import type { FokosImportRecord, FokosRepartitionPeer, FokosTrimRecord } from "../../src/sharding/repartition-types.js";
import { routingHashOf } from "../../src/sharding/hash-primitives.js";
import { isRangePartition, partitionRefOf } from "../../src/sharding/partition-id.js";
import { refOf } from "../../src/sharding/route-context.js";
import { DEFAULT_RUNTIME_CONFIG } from "../../src/sharding/runtime-config.js";
import type { FokosShardingHooks } from "../../src/sharding/runtime-types.js";
import { FokosShardingStore } from "../../src/sharding/sharding-store.js";
import { makeSnapshotStorage } from "../../src/sharding/snapshot-storage.js";
import { fokosOf } from "../fokos-of.js";
import { makeStub } from "../partition-do/helpers.js";
import { TestPartition } from "../partition-do/partition-harness.js";
import { testRoutingHashSeedResolver } from "../routing-hash.js";
import type { FakeSnapshotHandle } from "./fake-snapshots.js";
import { snapshotStub } from "./helpers.js";
import type { SnapshotPartitionDO } from "./snapshot-partition-do.js";

export type ForkOutcome = FokosForkResult["outcome"] | "restarted";

/** The rows that a target must have, whatever its copy method. A value is a SQL result, in key order. */
export type Content = Record<string, unknown>;

/** Runs `fn` on the current instance of a partition. An aborted instance leaves each older stub broken. */
export async function on<T>(doName: string, fn: (instance: SnapshotPartitionDO, state: DurableObjectState) => T | Promise<T>): Promise<T> {
	return await runInDurableObject(snapshotStub(doName), fn);
}

export class ForkTarget {
	constructor(
		readonly ctx: FokosDBRouteContext,
		private readonly fork: Fork,
	) {}

	get part(): TestPartition {
		return TestPartition.at(this.ctx, snapshotStub(this.ctx.doName));
	}

	async schedule(snapshot: FakeSnapshotHandle): Promise<ForkOutcome> {
		return await this.#send({ kind: "schedule", snapshot });
	}

	async status(final = false): Promise<ForkOutcome> {
		return await this.#send({ kind: "status", final });
	}

	async #send(req: { kind: "schedule"; snapshot: FakeSnapshotHandle } | { kind: "status"; final: boolean }): Promise<ForkOutcome> {
		const result = snapshotStub(this.ctx.doName).fokosRpc("fork", {
			protocol: FOKOS_PROTOCOL_LEVEL,
			repartitionId: this.fork.repartitionId,
			source: refOf(this.fork.source.ctx),
			...req,
		}) as Promise<FokosForkResult>;
		return await result.then(
			(r) => r.outcome,
			(e: unknown) => {
				if (isForkRestart(e)) {
					return "restarted";
				}
				throw e;
			},
		);
	}

	async startImport(): Promise<void> {
		await snapshotStub(this.ctx.doName).fokosRpc("startImport", {
			protocol: FOKOS_PROTOCOL_LEVEL,
			repartitionId: this.fork.repartitionId,
			source: refOf(this.fork.source.ctx),
		});
	}

	async records(): Promise<{ record: FokosImportRecord | undefined; trim: FokosTrimRecord | undefined }> {
		return await on(this.ctx.doName, (_i, state) => {
			const store = new FokosShardingStore(state.storage);
			return { record: store.getImport(), trim: store.getTrim() };
		});
	}

	/** Runs passes until the target is prepared. The source did not cut over, so the target stays in `staging`. */
	async awaitPrepared(): Promise<void> {
		for (let i = 0; i < 100; i++) {
			const { record } = await this.records();
			invariant(record?.state === "staging", () => `${this.ctx.doName}: expected staging, got ${record?.state}`);
			if (record.prepare === null) {
				return;
			}
			await this.part.runDueWork();
		}
		throw new Error(`${this.ctx.doName}: the target did not become prepared`);
	}

	/** Runs passes until the trim is complete, and calls `eachStep` after each one. */
	async awaitTrimmed(eachStep: () => Promise<void> = async () => {}): Promise<void> {
		for (let i = 0; i < 500; i++) {
			if ((await this.records()).trim === undefined) {
				return;
			}
			await this.part.runDueWork();
			await eachStep();
		}
		throw new Error(`${this.ctx.doName}: the trim did not end`);
	}

	async content(): Promise<Content> {
		return await on(this.ctx.doName, (_i, state) => contentOf(state));
	}
}

export class Fork {
	repartitionId = "";
	targets: ForkTarget[] = [];

	private constructor(readonly source: TestPartition) {}

	/** Plans the repartition, creates its targets with the copy method `snapshot`, and puts the source in `copying`. */
	static async start(source: TestPartition, kind: RepartitionKind, hashKey?: string): Promise<Fork> {
		const fork = new Fork(source);
		await fork.#onSource(async (flow, state) => {
			const row = flow.queue({ kind, ...(hashKey === undefined ? {} : { routingHash: source.routingHashOf(hashKey) }) });
			invariant(row, "the queue refused the repartition");
			fork.repartitionId = row.id;
			await flow.sourceStep();
			await flow.sourceStep();
			const store = new FokosShardingStore(state.storage);
			invariant(store.countRepartitionTargets(row.id).initialized > 0, "no target is initialized");
			fork.#setState(state, "copying");
			fork.targets = store
				.listRepartitionTargets(row.id, row.kind)
				.map((t) => new ForkTarget({ ...source.ctx, ...partitionRefOf(source.ctx.topology.shardGroup, t.partitionId) }, fork));
		});
		return fork;
	}

	async snapshot(): Promise<FakeSnapshotHandle> {
		return await snapshotStub(this.source.doName).debugSnapshot();
	}

	/** Moves the ownership, as the source does after its targets are ready. */
	async cutover(): Promise<void> {
		await this.#onSource(async (flow, state) => {
			this.#setState(state, "planned");
			await flow.sourceStep();
			invariant(flow.splitRepartition() === undefined || flow.routerRole(), "the source did not cut over");
		});
	}

	/** What a page copy gives to `target` at this moment. The pages come from the production source and host. */
	async pageCopyOf(target: ForkTarget): Promise<Content> {
		const pages = await this.#onSource((flow, state) => {
			// The source serves pages only after its cutover. The block is synchronous, so nothing else sees it.
			this.#setState(state, "cutover");
			const result: FokosMigrationPage[] = [];
			let cursor: FokosMigrationCursor | null = null;
			do {
				const page: FokosMigrationPage = flow.servePage({ repartitionId: this.repartitionId, target: refOf(target.ctx), cursor });
				result.push(page);
				cursor = page.nextCursor;
			} while (cursor !== null);
			this.#setState(state, "copying");
			return result;
		});
		const { stub } = makeStub();
		return await runInDurableObject(stub, (_i, state: DurableObjectState) => {
			const store = new PartitionStore(state.storage, { isRangeLeaf: () => isRangePartition(target.ctx) });
			const host = new FokosMigrationHost({
				store,
				logParams: () => ({}),
				captureChanges: () => true,
				selfId: () => "unused",
				routingHashForKey: (hashKey) => routingHashOf(hashKey, target.ctx.topology.shardGroup, testRoutingHashSeedResolver),
				trimSubclassStep: () => null,
			});
			for (const page of pages) {
				if (page.phase === "host") {
					host.applyPage(page.page, { kind: "hash_child", childIndex: 0, depth: 1 });
				}
			}
			return contentOf(state);
		});
	}

	/** In `copying`, the test takes the place of the source, so the source must have no due step. */
	#setState(state: DurableObjectState, value: RepartitionState): void {
		const store = new FokosShardingStore(state.storage);
		store.setRepartitionState(this.repartitionId, value);
		store.setRepartitionAttempt(this.repartitionId, 0, value === "copying" ? Number.MAX_SAFE_INTEGER : 0);
	}

	async #onSource<T>(fn: (flow: RepartitionSource, state: DurableObjectState) => T | Promise<T>): Promise<T> {
		return await on(this.source.doName, async (instance, state) => {
			const fokos = fokosOf(instance);
			const flow = new RepartitionSource(new FokosShardingStore(state.storage), {
				platform: systemPlatform,
				hooks: (instance as unknown as { hooks(): FokosShardingHooks<unknown> }).hooks(),
				identity: () => ({ ctx: fokos.routeContext(), identity: fokos.identity() }),
				getPeer: (ref) =>
					({
						fokosRpc: (action: "init", req: object) =>
							snapshotStub(ref.doName).fokosRpc(action, { ...req, ...(action === "init" ? { copy: "snapshot" } : {}) } as never),
					}) as unknown as FokosRepartitionPeer,
				scheduleWork: () => {},
				logParams: () => ({}),
				config: () => DEFAULT_RUNTIME_CONFIG,
				routingHashSeedResolver: testRoutingHashSeedResolver,
				ensureAlarmSet: async () => {},
				snapshots: makeSnapshotStorage(state.storage),
				blockConcurrencyWhile: (fn) => state.blockConcurrencyWhile(fn),
				databaseSize: () => state.storage.sql.databaseSize,
			});
			return await fn(flow, state);
		});
	}
}

/** Every row that must be the same after a page copy and after a trimmed snapshot. */
function contentOf(state: DurableObjectState): Content {
	const rows = (sql: string) => [...state.storage.sql.exec(sql).raw()];
	return {
		items: rows(`SELECT * FROM items ORDER BY routing_hash, hk, sk`),
		locks: rows(`SELECT * FROM pending_transactions ORDER BY routing_hash, hk, sk, transaction_id`),
		transactions: rows(`SELECT * FROM pending_tx_info ORDER BY transaction_id`),
		outbox: rows(
			`SELECT routing_hash, hk, sk, revision, is_deleted, is_local_only, next_attempt_at FROM materialization_outbox ORDER BY routing_hash, hk, sk`,
		),
		exportState: rows(`SELECT * FROM materialization_export_state`),
		exportFences: rows(`SELECT ancestor_id, min_epoch FROM ancestor_fences ORDER BY ancestor_id`),
		producerFences: rows(`SELECT * FROM producer_fences ORDER BY 1`),
		deletionMetadata: rows(`SELECT * FROM deletion_metadata`),
		facts: rows(`SELECT routing_hash, SUM(item_count), SUM(item_bytes), SUM(key_bytes), SUM(indexed_item_count), SUM(indexed_key_bytes),
		                    SUM(overflow_bytes) FROM item_stats GROUP BY routing_hash ORDER BY routing_hash`),
	};
}
