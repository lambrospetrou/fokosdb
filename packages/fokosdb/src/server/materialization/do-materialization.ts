import { DurableObject } from "cloudflare:workers";
import type { RoutingHashSeedResolver } from "../../sharding/hash-primitives.js";
import { baseTableName, fokosDBRoutingHashSeedResolverOf } from "../../shared/partition-context.js";
import type { FokosDBPolicy, FokosDBRouteContext } from "../../protocol/fokosdb/policy.js";
import { FokosShardingRuntime } from "../../sharding/runtime.js";
import { checkProtocolLevel } from "../../sharding/protocol-level.js";
import type { FokosProtocolField } from "../../protocol/sharding/level.js";
import { systemPlatform, type FokosPlatform } from "../../shared/platform.js";
import { INIT_RETRY_ALARM_MS } from "../../sharding/scheduler.js";
import type { FokosRuntimeConfigOverrides } from "../../sharding/runtime-config.js";
import type { FokosLifecycle, FokosLocalCall, FokosOperations, FokosShardingHooks } from "../../sharding/runtime-types.js";
import type { FokosEnvelope } from "../../protocol/sharding/envelope.js";
import type { FokosShardingRpc } from "../../sharding/repartition-types.js";
import type { FokosShardingAction, FokosShardingActions } from "../../protocol/sharding/control.js";
import { promotedRoutingHashOf, rangeStorageInterval } from "../../sharding/repartition-slice.js";
import { identityDepth } from "../../sharding/partition-id.js";
import { materializationStubByName, partitionStubByName } from "../../shared/do-stubs.js";
import type { AnyDurableObjectNamespace, FokosNamespaceRequest, FokosNamespaceResolver } from "../../shared/namespaces.js";
import { hostNamespaceResolver } from "../host-namespaces.js";
import { topologyCacheFor, type TopologyRefreshSettings } from "../../shared/topology-hooks.js";
import { adminOutboxFor } from "../admin-outbox.js";
import { TopologyCacheMemo } from "../topology-cache-memo.js";
import { resolveLimits } from "../../shared/transaction-limits.js";
import { GsiWriter } from "./gsi-writer.js";
import { checkGsiPlans, desiredGsiEntry, type GsiPlans } from "./gsi-target.js";
import {
	CONFLICT_CODES,
	FokosConflictError,
	FokosError,
	FokosInternalError,
	FokosUnavailableError,
	UNAVAILABLE_CODES,
} from "../../shared/errors.js";
import { SHARDING_INTERNAL_CODES } from "../../sharding/errors.js";
import { classifyBatchFailure } from "../../shared/batch-failure.js";
import { mergeBatchParts, withOffset } from "../../shared/batch-merge.js";
import { ADMISSION_MARGIN } from "../../shared/transaction-limits.js";
import type { WirePartitionMeta } from "../../protocol/fokosdb/meta.js";
import type { KeyBytes } from "../../protocol/sharding/keys.js";
import { resolveMaterializationConfig, type MaterializationDOConfig, type MaterializationDOConfigOverrides } from "../host-config.js";
import { MaterializationStore, type TargetPositions } from "./materialization-store.js";
import { MaterializationCleanup } from "./materialization-cleanup.js";
import { MaterializationMigrationHost } from "./materialization-migration-host.js";
import { maxSplitBytes, promotionFloor, SplitPlanner } from "../../shared/partition/split-planner.js";
import { TargetRunner } from "./target-runner.js";
import {
	pushTargetBinding,
	pushTargetStub,
	validateTargets,
	type FokosTargetDefinition,
	type PushSinkTargetDefinition,
} from "./targets.js";
import type { ApplyLatestImagesRequest, ApplyLatestImagesResponse } from "../../protocol/fokosdb/materialization.js";
import type { MaterializationMethods, MaterializationOps } from "../../protocol/fokosdb/operations.js";

export type {
	FokosTargetDefinition,
	GsiTargetDefinition,
	PushSinkTargetDefinition,
	PushTargetBatch,
	PushTargetItem,
	PushTargetResult,
} from "./targets.js";

/** The host job that starts the target runner again after a restart, an eviction, a backoff, or a probe time. */
const JOB_TARGET_PUSH = "target_push";

type MaterializationRpc = FokosShardingRpc &
	MaterializationMethods & {
		[K in keyof MaterializationOps]: (
			ctx: FokosDBRouteContext,
			req: MaterializationOps[K]["req"],
		) => Promise<FokosEnvelope<MaterializationOps[K]["res"]>>;
	};

/**
 * The latest image of each changed base item of a table, in the shard group `fokos.m.<tableName>.<fp(ns)>`. It
 * routes by the base key `(hashKey, sortKey)`, so a split of the base table does not change the owner
 * of an item here. Each base partition exports its changes with `applyLatestImages`.
 *
 * Each accepted image gets a change position, and the target runner sends the latest image of each
 * changed item to each target of `fokosTargets()`.
 *
 * It splits with the rules of `FokosDBPartitionDO`: a hash split, a promotion of a large base hash key, and a
 * range split of a promoted key. The migration moves the items with their positions and their
 * `target_retry` rows, and the split fences of each target.
 */
export class FokosDBMaterializationDO extends DurableObject<Env> implements MaterializationRpc {
	/** The sharding runtime: identity, routing, and the alarm. */
	protected readonly fokos: FokosShardingRuntime<FokosDBPolicy, MaterializationOps>;
	#store: MaterializationStore;
	#runner: TargetRunner;
	#cleanup: MaterializationCleanup;
	#splitPlanner: SplitPlanner;
	#gsiWriter: GsiWriter;
	/**
	 * The checked plans of each GSI target, by `targetId`. A target whose check failed has no entry, so
	 * the next step checks it again.
	 */
	readonly #gsiPlans = new Map<string, GsiPlans>();
	/**
	 * The object of the binding of each push target, by `targetId`, from `fokosPushTargetBinding()`. The
	 * stored target list does not change, so the instance asks one time for each target. When the answer
	 * is undefined, the next call asks again.
	 */
	readonly #pushBindings = new Map<string, unknown>();
	/** The stored target list, read one time for each instance. */
	#targetList: readonly FokosTargetDefinition[] | undefined;
	/**
	 * The error of the migrations or of a config read of this host. While it stands, the dispatch
	 * entries answer `partition_init_failed` and `alarm` re-arms at `INIT_RETRY_ALARM_MS`.
	 */
	#initError?: unknown;
	readonly #platform: FokosPlatform;
	/** Finds the namespaces of the table by their fingerprints. */
	readonly #namespaces: FokosNamespaceResolver;

	/**
	 * The routingHash seed resolver of this class, from `routingHashBaseSeed` of `fokosConfig()`. It
	 * reads the setting when it computes a seed, so a subclass can read it from `this.env`.
	 */
	readonly #seedResolver: RoutingHashSeedResolver = (shardGroup) =>
		fokosDBRoutingHashSeedResolverOf(this.config().routingHashBaseSeed)(shardGroup);

	constructor(ctx: DurableObjectState, env: Env) {
		super(ctx, env);
		this.#platform = this.fokosPlatform(ctx);
		this.#namespaces = hostNamespaceResolver(env, ctx.exports, (req) => this.fokosNamespace(req));
		this.#store = new MaterializationStore(ctx.storage, {
			promotionFloor: () => promotionFloor(this.fokos.identity(), this.fokos.policy(), this.config()),
			isRangeLeaf: () => this.fokos.identity().kind === "range",
			logParams: () => this.logParams(),
		});
		this.#splitPlanner = new SplitPlanner({
			itemStats: this.#store.itemStats,
			source: {
				probeRoutingHashes: () => this.#store.probeRoutingHashes(),
				compositeKeyFacts: (routingHash, start, end, order) => this.#store.compositeKeyFacts(routingHash, start, end, order),
				countItems: (routingHash, start, end, limit) => this.#store.countItems(routingHash, start, end, limit),
			},
			databaseSize: () => this.#store.databaseSize,
			promotionFraction: () => this.config().promotionFraction,
			rangeSplitN: () => this.fokos.routeContext().rangeConfig.rangeSplitN,
			logName: "fokos/mat",
			logParams: () => this.logParams(),
		});
		this.#cleanup = new MaterializationCleanup({
			store: this.#store,
			config: () => this.config().cleanup,
		});
		this.#gsiWriter = new GsiWriter({
			table: () => {
				const { topology, rangeConfig, policy, policyVersion } = this.fokos.routeContext();
				return { topology, rangeConfig, policy, policyVersion };
			},
			stub: (routeCtx, doName) => partitionStubByName(this.#namespaces, routeCtx, doName),
			routingHashSeedResolver: this.#seedResolver,
			platform: this.#platform,
			// The GSI partitions report their splits to the admin of the GSI shard group.
			topologyCache: (table) =>
				topologyCacheFor(table, "nsFp", (promise) => ctx.waitUntil(promise), this.#platform, this.#topologyRefresh()),
		});
		this.#runner = new TargetRunner({
			store: this.#store,
			cleanup: this.#cleanup,
			targets: () => this.#targets(),
			canRun: () => this.#canRunLocally(this.fokos.lifecycle()),
			ownerCheck: () => {
				const owns = this.fokos.ownerCheck();
				return (row) => owns({ hashKey: row.hk, sortKey: row.sk });
			},
			tableName: () => baseTableName(this.fokos.identity().topology),
			jurisdiction: () => this.fokos.identity().topology.jurisdiction,
			locationHint: () => this.fokos.policy().locationHint,
			producerId: () => this.ctx.id.toString(),
			checkPushTarget: (target) => {
				pushTargetStub(this.#pushBinding(target), target);
			},
			push: async (target, batch) => await pushTargetStub(this.#pushBinding(target), target)[target.method](batch),
			config: () => this.config().targetRunner,
			scheduleRetry: (runAt) => {
				this.fokos.scheduleJob(JOB_TARGET_PUSH, runAt).catch((error: unknown) => {
					console.error({ ...this.logParams(), message: "fokos/mat: failed to schedule the target runner", error: String(error) });
				});
			},
			writeGsi: (target, request) => this.#gsiWriter.write(target, request),
			gsiEvaluator: (target) => {
				const plans = this.#gsiPlans.get(target.targetId) ?? checkGsiPlans(this.#store, target);
				this.#gsiPlans.set(target.targetId, plans);
				const limits = resolveLimits(this.fokos.policy().limits);
				return (image) => desiredGsiEntry(this.#store, plans, image, limits);
			},
			now: () => this.#platform.now(),
			logParams: () => this.logParams(),
			platform: this.#platform,
		});
		const topologyCache = new TopologyCacheMemo((promise) => ctx.waitUntil(promise), "nsMatFp", this.#platform);
		// The runtime runs the sharding migrations in its own blockConcurrencyWhile, before the host's.
		this.fokos = new FokosShardingRuntime<FokosDBPolicy, MaterializationOps>({
			ctx,
			stub: (routeCtx, doName) => materializationStubByName(this.#namespaces, routeCtx, doName),
			routingHashSeedResolver: this.#seedResolver,
			hooks: this.hooks(),
			operations: this.operations(),
			config: () => this.fokosRuntimeConfig(),
			hostInitError: () => this.#initError,
			platform: this.#platform,
			// The table options select both. The runtime asks only after this partition has its identity.
			adminOutbox: () => adminOutboxFor(this.fokos.routeContext(), "nsMatFp", this.#namespaces),
			topologyCache: () => topologyCache.get(this.fokos.routeContext(), this.#topologyRefresh()),
		});
		void ctx.blockConcurrencyWhile(async () => {
			try {
				this.#store.runMigrations();
				this.#checkStoredTargets();
			} catch (error) {
				this.#initError = error;
				console.error({
					actorId: ctx.id.toString(),
					actorName: ctx.id.name,
					message: "fokos/mat: the migrations of the host failed.",
					error: String(error),
					errorProps: error,
				});
			}
		});
	}

	/**
	 * Validates the stored target list one time for each instance, checks the plans of each GSI
	 * target, and checks that the Worker env has the binding of each push target. A failure logs one
	 * error for each target, and changes nothing: the partition keeps the stored list, and the target
	 * runner stops only a GSI target whose plans fail. It never throws, because a throw in
	 * `blockConcurrencyWhile` resets the Durable Object.
	 */
	#checkStoredTargets(): void {
		try {
			const stored = this.#store.storedTargets() ?? [];
			let valid = true;
			for (const target of stored) {
				try {
					validateTargets([target]);
					if (target.kind === "gsi") {
						this.#gsiPlans.set(target.targetId, checkGsiPlans(this.#store, target));
					} else {
						pushTargetStub(this.#pushBinding(target), target);
					}
				} catch (error) {
					valid = false;
					console.error({
						...this.logParams(),
						message: "fokos/mat: a stored target is not valid",
						targetId: target.targetId,
						kind: target.kind,
						...errorFields(error),
					});
				}
			}
			if (valid) {
				validateTargets(stored);
			}
		} catch (error) {
			console.error({ ...this.logParams(), message: "fokos/mat: the stored target list is not valid", ...errorFields(error) });
		}
	}

	// ═══ the RPC surface: one dispatch per method ════════════════════════════

	/** The gate of every host entry that reads the schema: a failed initialization answers typed. */
	#checkInit(operation: string): void {
		if (this.#initError !== undefined) {
			throw new FokosInternalError(SHARDING_INTERNAL_CODES.partition_init_failed, {
				message: "the initialization of the materialization partition failed",
				attributes: { operation },
			});
		}
	}

	applyLatestImages(ctx: FokosDBRouteContext, req: ApplyLatestImagesRequest): Promise<FokosEnvelope<ApplyLatestImagesResponse>> {
		checkProtocolLevel(ctx);
		this.#checkInit("applyLatestImages");
		return this.fokos.dispatch("applyLatestImages", ctx, req);
	}

	async fokosRpc<A extends FokosShardingAction>(action: A, req: FokosShardingActions[A]["req"]): Promise<FokosShardingActions[A]["res"]> {
		const result = await this.fokos.fokosRpc(action, req);
		if (action === "prepareDestroy") {
			// The fence stops the target runner. No call of this instance to a target stays in flight after it.
			await this.#runner.settled();
		}
		return result;
	}
	/** The `targetId` of each GSI target of the stored target list, or null when this partition has no list. */
	fokosGsiTargetIds(args: FokosProtocolField): string[] | null {
		checkProtocolLevel(args);
		this.#checkInit("fokosGsiTargetIds");
		return this.#store.storedTargets()?.flatMap((target) => (target.kind === "gsi" ? [target.targetId] : [])) ?? null;
	}

	async alarm(info: AlarmInvocationInfo): Promise<void> {
		if (this.#initError !== undefined) {
			console.error({
				actorId: this.ctx.id.toString(),
				actorName: this.ctx.id.name,
				message: "fokos/mat: the initialization failed; the alarm retries it at the init interval.",
				error: String(this.#initError as Error),
				errorProps: this.#initError,
			});
			try {
				await this.ctx.storage.setAlarm(this.#platform.now() + INIT_RETRY_ALARM_MS);
			} catch {}
			return;
		}
		await this.fokos.alarm(info);
	}

	// ═══ operations and hooks ════════════════════════════════════════════════

	private operations(): FokosOperations<MaterializationOps> {
		return {
			applyLatestImages: {
				footprint: (req) => req.items.map((item) => ({ kind: "item", key: { hashKey: item.hashKey, sortKey: item.sortKey } })),
				execution: {
					kind: "fan_out",
					failurePolicy: "collect",
					split: (req, _spans, footprintIndexes) => ({ ...req, items: footprintIndexes.map((i) => req.items[i]) }),
					merge: (parts) =>
						mergeBatchParts(
							parts,
							{ write: true, self: () => this.selfPartition() },
							{ acknowledged: [], failed: [], partitions: [] },
							(out, result, offset) => {
								out.acknowledged.push(...result.acknowledged.map((entry) => withOffset(entry, offset)));
							},
						),
				},
				whileMigrating: "throw",
				admissionTag: "batch_write",
				local: (req, call) => this.applyLatestImagesLocal(req, call),
			},
		};
	}

	private hooks(): FokosShardingHooks<FokosDBPolicy> {
		return {
			evaluateSplit: (input) => this.#splitPlanner.evaluateSplit(input),
			computeRangeBoundaries: ({ routingHash, start, end, childCount }) =>
				this.#splitPlanner.rangeBoundaries(routingHash, start, end, childCount),
			canRepartition: (input) => this.#splitPlanner.canRepartition(input),
			maxSizeBytes: ({ identity, policy }) => maxSplitBytes(identity, policy),
			migration: new MaterializationMigrationHost({
				store: this.#store,
				selfId: () => this.ctx.id.toString(),
				routingHashForKey: (hashKey) => this.fokos.routingHashForKey(hashKey),
			}),
			// The snapshot of the children then holds an epoch above the epoch of each call in flight, so each
			// receiver that gets a call of a child rejects those calls.
			onRepartitionPause: () => this.#store.raiseAllTargetEpochs(),
			// Each call of a target from before the cutover then has an epoch below the epoch that the
			// child gets with its inherited work, so each receiver rejects a late call. A promotion
			// source keeps its other keys and its runner continues, so its cursors move past the moved
			// items. The snapshot keeps the cursors of the cutover for the child.
			onRepartitionCutover: (plan) => {
				this.#store.raiseAllTargetEpochs();
				if (plan.kind === "key_promotion") {
					this.#store.storeCursorSnapshot(promotedRoutingHashOf(plan));
				}
			},
			// The child has each row of the promoted routingHash now. Each new write of it goes to the
			// child, so its buckets are not necessary, and the cleanup can delete the rows above the
			// snapshot. The cleanup deletes the copies with no fact change, because the routingHash then
			// has no bucket.
			beforeComplete: (plan) => {
				if (plan.kind === "key_promotion") {
					const routingHash = promotedRoutingHashOf(plan);
					this.#store.itemStats.remove(routingHash);
					this.#store.deleteCursorSnapshot(routingHash);
				}
			},
			// A split keeps its rows, as `FokosDBPartitionDO` does. A promotion deletes the items of its
			// routingHash in steps of a limited size, because one large delete holds each request of
			// this partition until its write is durable.
			cleanupSourceStep: (plan) => {
				if (plan.kind !== "key_promotion") {
					return true;
				}
				const routingHash = promotedRoutingHashOf(plan);
				const { deleteRows } = this.config().cleanup;
				const range = rangeStorageInterval(routingHash, null, null);
				if (!this.#store.transactionSync(() => this.#store.deleteForeignItems(range, deleteRows, Infinity)).done) {
					return false;
				}
				this.#store.itemStats.remove(routingHash);
				return true;
			},
			jobs: [
				{
					name: JOB_TARGET_PUSH,
					canRun: (lifecycle) => this.#canRunLocally(lifecycle),
					deadline: () => this.#runner.deadline(),
					runStep: () => {
						this.#runner.wake();
						return { nextRunAt: null };
					},
				},
			],
		};
	}

	/**
	 * The target runner needs complete local state. An uninitialized partition has none. An importing
	 * target does not hold it yet. A split router no longer holds it. A fenced partition is on its way
	 * out and must make no transition. While a child copies a snapshot, the runner also stops for a
	 * promotion: the fence of the child has the epoch of the snapshot, so it does not reject a promoted item
	 * that this partition sends after the snapshot with the same epoch.
	 */
	#canRunLocally(lifecycle: FokosLifecycle): boolean {
		if (!this.fokos.initialized()) {
			return false;
		}
		if (lifecycle.destroying || lifecycle.snapshotCopyActive || lifecycle.role === "router") {
			return false;
		}
		return lifecycle.import === null || lifecycle.import.state === "imported" || lifecycle.import.state === "active";
	}

	/**
	 * The stored target list. The first call of a partition with no stored list validates
	 * `this.fokosTargets()`, checks the plans of each GSI target, and stores the list with a state row for
	 * each target. A failed check stores nothing, so the next call checks the list again. Each later call
	 * uses only the stored list, and never refuses it. When `this.fokosTargets()` is different from it,
	 * the partition logs one error for each instance and continues with the stored list.
	 */
	#targets(): readonly FokosTargetDefinition[] {
		if (this.#targetList !== undefined) {
			return this.#targetList;
		}
		const declared = this.fokosTargets();
		const stored = this.#store.storedTargets();
		if (stored === undefined) {
			validateTargets(declared);
			for (const target of declared) {
				if (target.kind === "gsi") {
					checkGsiPlans(this.#store, target);
				}
			}
			const list = structuredClone(declared);
			this.#store.storeTargets(list);
			this.#targetList = list;
			return list;
		}
		if (JSON.stringify(stored) !== JSON.stringify(declared)) {
			console.error({
				...this.logParams(),
				message: "fokos/mat: fokosTargets() is different from the stored target list, and the partition uses the stored list",
				storedTargetIds: stored.map((t) => t.targetId),
				declaredTargetIds: declared.map((t) => t.targetId),
			});
		}
		this.#targetList = stored;
		return stored;
	}

	/**
	 * Applies each image of the local part in its own transaction, so one failed item does not stop
	 * the others. For each item, the receiver rules run first:
	 *
	 * 1. Each ancestor fence raises the stored epoch of its ancestor to at least `minEpoch`.
	 * 2. An epoch below the stored epoch of the producer applies nothing, and the item is `unprocessed`
	 *    with `producer_epoch_fenced`. The answer is definite.
	 * 3. A higher epoch is stored.
	 *
	 * Then an image applies only when its revision is above the stored revision. An equal or lower
	 * revision is acknowledged with no write: this partition holds that revision or a newer one.
	 *
	 * Above its size limit the partition refuses each newer live image with `partition_over_size`, and
	 * asks for a split. The receiver rules still apply first, so the fences and the epochs of the call
	 * are stored. It still applies each delete, because a delete makes the partition smaller.
	 */
	private applyLatestImagesLocal(req: ApplyLatestImagesRequest, call: FokosLocalCall): ApplyLatestImagesResponse {
		const out: ApplyLatestImagesResponse = { acknowledged: [], failed: [], partitions: [this.selfPartition()] };
		this.#targets();
		// The handler is synchronous, so no cursor and no batch in flight changes while it runs.
		const targets: TargetPositions[] = this.#store.targetRows().map((row) => ({
			cursor: row.cursorSeq,
			read: Math.max(row.cursorSeq, this.#runner.readPosition(row.targetId) ?? row.cursorSeq),
		}));
		let accepted = false;
		const grown: Array<{ hashKey: KeyBytes; keyEstBytes: number }> = [];
		const overSize = req.items.some((item) => !item.deleted) ? this.sizeRefusal() : undefined;
		const fail = (error: unknown, opIndex: number) =>
			out.failed.push({ ...classifyBatchFailure(error, { write: true, local: true }), opIndexes: [opIndex], partitionIndex: 0 });
		for (const item of req.items) {
			let result: "applied" | "fenced" | "over_size";
			try {
				result = this.#store.transactionSync(() => {
					for (const fence of req.ancestorFences) {
						this.#store.raiseProducerEpoch(fence.ancestorId, fence.minEpoch);
					}
					const stored = this.#store.producerEpoch(req.producerId);
					if (req.epoch < stored) {
						return "fenced";
					}
					if (req.epoch > stored) {
						this.#store.raiseProducerEpoch(req.producerId, req.epoch);
					}
					const routingHash = this.fokos.routingHashForKey(item.hashKey);
					const current = this.#store.storedImage(routingHash, item.hashKey, item.sortKey);
					if (current !== undefined && item.revision <= current.revision) {
						return "applied";
					}
					if (overSize && !item.deleted) {
						return "over_size";
					}
					const keyEstBytes = this.#store.putLatestImage(routingHash, item, this.#platform.now(), current, targets);
					if (keyEstBytes !== undefined && !item.deleted) {
						grown.push({ hashKey: item.hashKey, keyEstBytes });
					}
					if (item.deleted && targets.length === 0) {
						// No target reads the tombstone, so the cleanup can delete it now.
						this.#cleanup.tombstoneUnblocked();
					}
					accepted = true;
					return "applied";
				});
			} catch (e) {
				fail(e, item.opIndex);
				continue;
			}
			if (result === "fenced") {
				fail(producerEpochFenced(req.epoch), item.opIndex);
			} else if (result === "over_size") {
				fail(overSize, item.opIndex);
			} else {
				out.acknowledged.push({ opIndex: item.opIndex, partitionIndex: 0 });
			}
		}
		out.partitions = [{ ...this.selfPartition(), databaseSize: this.#store.databaseSize }];
		if (accepted) {
			this.#runner.wake();
		}
		// A key that grew past its share of the size limit gets its own range tree. Promotions are
		// signaled first, because an unfinished promotion blocks the split behind it.
		const promotionCandidates = this.#splitPlanner.promotionCandidates(this.fokos.identity(), this.fokos.policy(), grown);
		if (promotionCandidates.length > 0) {
			call.signal({ promotionCandidates });
		}
		if (accepted || overSize) {
			call.signal({ evaluateSplit: true });
		}
		return out;
	}

	/** The refusal of a live image above the admission limit of this partition, or undefined below it. */
	private sizeRefusal(): FokosUnavailableError | undefined {
		const maxSizeBytes = maxSplitBytes(this.fokos.identity(), this.fokos.policy());
		if (maxSizeBytes > 0 && this.#store.databaseSize > maxSizeBytes * ADMISSION_MARGIN) {
			return new FokosUnavailableError(UNAVAILABLE_CODES.partition_over_size, {
				message: "the materialization partition exceeded its limits, please retry later",
				attributes: { operation: "applyLatestImages" },
			});
		}
		return undefined;
	}

	/**
	 * The active settings: the overrides of `fokosConfig()` over the defaults, validated. The cache
	 * holds the route context that it was resolved for. The runtime replaces that object each time it
	 * stores a new identity or policy, so the first read after that resolves the settings again. Before
	 * the initialization the key is `undefined`, and the constructor can read this before `this.fokos`
	 * is assigned.
	 */
	private __cachedConfig?: { key: object | undefined; config: MaterializationDOConfig };
	private config(): MaterializationDOConfig {
		const key = this.fokos?.initialized() ? this.fokos.routeContext() : undefined;
		const cached = this.__cachedConfig;
		if (cached !== undefined && cached.key === key) {
			return cached.config;
		}
		try {
			const config = resolveMaterializationConfig(this.fokosConfig());
			this.__cachedConfig = { key, config };
			return config;
		} catch (error) {
			// A config that cannot resolve behaves as a failed initialization: the dispatch entries
			// answer it and the alarm retries it, so a fixed deploy heals the object.
			this.#initError = error;
			throw error;
		}
	}

	/** The refresh settings of the topology caches of this object: its own and those of the GSI tables. */
	#topologyRefresh(): TopologyRefreshSettings {
		const config = this.config();
		return { refreshMs: config.topologyRefreshMs, refreshTimeoutMs: config.topologyRefreshTimeoutMs };
	}

	private logParams(): Record<string, unknown> {
		// Cloudflare Workers can truncate this to 1024 bytes. The runtime logs the full doName with its own lines.
		return { actorId: this.ctx.id.toString(), actorName: this.ctx.id.name };
	}

	/** The entry of this partition in the `partitions` of an answer, with the depth that it has. */
	private selfPartition(): WirePartitionMeta {
		const identity = this.fokos.identity();
		const depth = identityDepth(identity);
		return { actorId: this.ctx.id.toString(), ...(identity.kind === "hash" ? { hashDepth: depth } : { rangeDepth: depth }) };
	}

	/** The object of the binding of `target`, from `#pushBindings`, or from `fokosPushTargetBinding()` the first time. */
	#pushBinding(target: PushSinkTargetDefinition): unknown {
		let bound = this.#pushBindings.get(target.targetId);
		if (bound === undefined) {
			bound = this.fokosPushTargetBinding(target);
			this.#pushBindings.set(target.targetId, bound);
		}
		return bound;
	}

	//////////////////////////////
	// User overridable methods.
	//////////////////////////////

	/**
	 * Override to declare the targets of this table. A partition stores the first valid result, and then
	 * uses only the stored list, so the list cannot change after the first request. Each `targetId` is
	 * not empty, has no `~`, and is unique.
	 */
	protected fokosTargets(): readonly FokosTargetDefinition[] {
		return [];
	}

	/**
	 * Override to give the object of the binding of a push target, for example a service binding with
	 * another name. The default reads `this.env[target.binding]` first, and then
	 * `this.ctx.exports[target.binding]`. When both have the name, the default uses the one of
	 * `this.env` and logs a warning. The instance calls it one time for each push target, and keeps the
	 * answer for its life.
	 */
	protected fokosPushTargetBinding(target: PushSinkTargetDefinition): unknown {
		return pushTargetBinding(this.env, this.ctx.exports, target.binding);
	}

	/**
	 * Override to give the namespace of a request directly. The rules of
	 * `FokosDBPartitionDO.fokosNamespace` apply.
	 */
	protected fokosNamespace(_req: FokosNamespaceRequest): AnyDurableObjectNamespace | undefined {
		return undefined;
	}

	/**
	 * Override to change the settings of this class. The rules of `FokosDBPartitionDO.fokosConfig` apply.
	 */
	protected fokosConfig(): MaterializationDOConfigOverrides {
		return {};
	}

	/**
	 * Override to change the settings of the sharding runtime of this class. The rules of
	 * `FokosDBPartitionDO.fokosRuntimeConfig` apply.
	 */
	protected fokosRuntimeConfig(): FokosRuntimeConfigOverrides {
		return {};
	}

	/**
	 * The clock, the timers, and the random values of this Durable Object. The constructor reads it
	 * once, before the fields of a subclass exist.
	 */
	protected fokosPlatform(_ctx: DurableObjectState): FokosPlatform {
		return systemPlatform;
	}
}

/** The log fields of an error. The detail of an `invariant` failure is in the attributes, not in the message. */
function errorFields(error: unknown): { error: string; attributes?: Record<string, unknown> } {
	return { error: String(error), ...(FokosError.is(error) ? { attributes: error.attributes } : {}) };
}

function producerEpochFenced(epoch: number): FokosConflictError {
	return new FokosConflictError(CONFLICT_CODES.producer_epoch_fenced, {
		message: "the producer sent this call with an epoch below the epoch that the receiver stored",
		attributes: { epoch },
	});
}
