/**
 * A `FokosDBPartitionDO` with test controls: RPCs that a test calls to hold, count, answer, or fail one
 * call on one instance.
 *
 * The RPC dispatcher finds an operation on the class, thus a test cannot put a mock on one DO
 * instance. A mock on the `FokosDBPartitionDO` prototype reaches every partition of every test in the
 * isolate, and `vi.restoreAllMocks()` of a different test can remove it. Each test control of this class is
 * a field of one instance, and nothing else can reach it.
 *
 * The class adds no behavior of its own: `FokosDBPartitionDO` does all the work, and each override only
 * holds, counts, answers, or fails one call, or replaces one tuning value.
 */
import { systemPlatform, type FokosPlatform } from "../src/shared/platform.js";
import { FokosDBPartitionDO } from "../src/server/do-partition.js";
import { testCustomOperations } from "./custom-ops.js";
import { FokosUnavailableError } from "../src/shared/errors.js";
import { SHARDING_UNAVAILABLE_CODES } from "../src/sharding/errors.js";
import { checkProtocolLevel } from "../src/sharding/protocol-level.js";
import { FOKOS_PROTOCOL_LEVEL } from "../src/protocol/sharding/level.js";
import type { FokosDBRouteContext } from "../src/protocol/fokosdb/policy.js";
import type { FokosRuntimeConfigOverrides } from "../src/sharding/runtime-config.js";
import type { PartitionDOConfigOverrides } from "../src/server/host-config.js";
import type {
	FokosMigrationPage,
	FokosMigrationPullRequest,
	FokosShardingAction,
	FokosShardingActions,
} from "../src/protocol/sharding/control.js";

/** The refusal of a receiver whose window does not hold the level of this release. */
function levelRefusal(): unknown {
	try {
		checkProtocolLevel({ protocol: FOKOS_PROTOCOL_LEVEL + 2 });
	} catch (error) {
		return error;
	}
	throw new Error("the level was not refused");
}

export type MigrationStream = "overrides" | "items" | "pending_tx";

/**
 * The pulls that a gate holds. `target` limits the gate to the pulls of one target. With
 * `afterRead`, the source builds the page before the hold, thus the page carries the state of that
 * moment. Without it, the source builds the page after the release.
 */
export type PullGateSpec = { stream: MigrationStream; target?: string; afterRead?: boolean };

/** One served pull: its target, its stream, when the source received and answered it, and the rows of its page. */
export type PullRecord = { target: string; stream: MigrationStream; receivedAt: number; answeredAt: number; rows: number };

export type PullStats = { calls: number; heldTargets: string[]; pulls: PullRecord[] };

type Gate = { held: Promise<void>; release: () => void };

function gate(): Gate {
	let release!: () => void;
	const held = new Promise<void>((resolve) => {
		release = resolve;
	});
	return { held, release };
}

/** The stream a pull asks for, read from the opaque cursor of the flow. */
export function streamOf(req: FokosMigrationPullRequest): MigrationStream {
	if (req.cursor === null || req.cursor.phase === "overrides") {
		return "overrides";
	}
	return (req.cursor.inner as { stream?: string } | null)?.stream === "pending_tx" ? "pending_tx" : "items";
}

/** The rows of one host page: its items or its locks. */
function pageRows(page: unknown): number {
	const p = page as { items?: unknown[]; pendingTransactions?: unknown[] };
	return (p.items ?? p.pendingTransactions ?? []).length;
}

/** The transaction, batch, single-item, query, scan, and GSI write operations that this class logs, and that a test can make answer or fail. */
export type TxOp =
	| "txReadSnapshot"
	| "txReadForTransaction"
	| "txExecuteSingleShot"
	| "txPrepare"
	| "txCommit"
	| "txCancel"
	| "apiBatchGetItems"
	| "apiBatchWriteItems"
	| "apiPutItem"
	| "apiDeleteItem"
	| "apiUpdateItem"
	| "apiGetItem"
	| "apiQueryItems"
	| "apiDeleteItemsByQuery"
	| "apiScanItems"
	| "gsiWriteEntries";
export type TxRequest<Op extends TxOp> = Parameters<FokosDBPartitionDO[Op]>[1];
type TxResponse<Op extends TxOp> = Awaited<ReturnType<FokosDBPartitionDO[Op]>>;

/**
 * What an operation does in place of its work, for `times` calls. `error` fails the call with that
 * message, and `value` answers the call with that value. With `afterWork`, a failing call first does
 * its work, as when the partition applies a request and its answer is lost. `fault` gives the error
 * its own properties, as the runtime marks a fault, for example `{ retryable: true }`. `migrating`
 * refuses the call with `partition_migrating` before the work, as a partition does during an import.
 * `refuseLevel` refuses the call with `protocol_version_unsupported` before the work, as a partition of
 * a release that does not read the level of the sender does.
 */
export type TxResponseRule<Op extends TxOp> = (
	| { error: string; afterWork?: boolean; fault?: Record<string, unknown> }
	| { value: TxResponse<Op> }
	| { migrating: true }
	| { refuseLevel: true }
) & { times?: number };

export class ControlledPartitionDO extends FokosDBPartitionDO {
	/** The custom operations of the tests, so that a test can hold the import of a custom operation. */
	protected fokosCustomOperations() {
		return testCustomOperations();
	}

	#pullGate: (Gate & { spec: PullGateSpec }) | null = null;
	#pullStats: PullStats = { calls: 0, heldTargets: [], pulls: [] };
	#initGate: Gate | null = null;
	#initCalls = 0;
	#refuseAcks = false;
	#txCalls: { [Op in TxOp]: TxRequest<Op>[] } = {
		txReadSnapshot: [],
		txReadForTransaction: [],
		txExecuteSingleShot: [],
		txPrepare: [],
		txCommit: [],
		txCancel: [],
		apiBatchGetItems: [],
		apiBatchWriteItems: [],
		apiPutItem: [],
		apiDeleteItem: [],
		apiUpdateItem: [],
		apiGetItem: [],
		apiQueryItems: [],
		apiDeleteItemsByQuery: [],
		apiScanItems: [],
		gsiWriteEntries: [],
	};
	/** The `protocol` of the route context of each call of `#txCalls`, at the same index, or null when it is not a number. */
	#txLevels: Partial<Record<TxOp, Array<number | null>>> = {};
	#txRules: { [Op in TxOp]?: TxResponseRule<Op> } = {};
	#readGate: (Gate & { parked: boolean }) | null = null;
	#prepareGate: (Gate & { parked: boolean }) | null = null;
	#config: PartitionDOConfigOverrides = {};
	#runtimeConfig: FokosRuntimeConfigOverrides = {};
	#scanOrder: "asc" | "desc" = "asc";

	/**
	 * Logs the call, and applies the rule of `op` when one exists. Else it returns the promise of
	 * `FokosDBPartitionDO` itself, so a call with no rule has the same timing as on `FokosDBPartitionDO`.
	 */
	#tx<Op extends TxOp>(op: Op, ctx: FokosDBRouteContext, req: TxRequest<Op>, work: () => Promise<TxResponse<Op>>): Promise<TxResponse<Op>> {
		(this.#txCalls[op] as TxRequest<Op>[]).push(req);
		const level: unknown = (ctx as { protocol?: unknown } | null)?.protocol;
		(this.#txLevels[op as TxOp] ??= []).push(typeof level === "number" ? level : null);
		const rule = this.#txRules[op] as TxResponseRule<Op> | undefined;
		if (!rule) {
			return work();
		}
		if (rule.times !== undefined && --rule.times <= 0) {
			delete this.#txRules[op];
		}
		if ("value" in rule) {
			return Promise.resolve(rule.value);
		}
		if ("migrating" in rule) {
			return Promise.reject(
				new FokosUnavailableError(SHARDING_UNAVAILABLE_CODES.partition_migrating, {
					message: "partition split in progress, please retry later",
					attributes: { operation: op },
				}),
			);
		}
		if ("refuseLevel" in rule) {
			return Promise.reject(levelRefusal());
		}
		return (rule.afterWork ? work() : Promise.resolve()).then(() => Promise.reject(Object.assign(new Error(rule.error), rule.fault)));
	}

	override txReadSnapshot(ctx: FokosDBRouteContext, req: TxRequest<"txReadSnapshot">) {
		return this.#tx("txReadSnapshot", ctx, req, () => super.txReadSnapshot(ctx, req));
	}

	override txReadForTransaction(ctx: FokosDBRouteContext, req: TxRequest<"txReadForTransaction">) {
		return this.#tx("txReadForTransaction", ctx, req, async () => {
			const response = await super.txReadForTransaction(ctx, req);
			const readGate = this.#readGate;
			if (readGate && !readGate.parked) {
				readGate.parked = true;
				await readGate.held;
			}
			return response;
		});
	}

	override txExecuteSingleShot(ctx: FokosDBRouteContext, req: TxRequest<"txExecuteSingleShot">) {
		return this.#tx("txExecuteSingleShot", ctx, req, () => super.txExecuteSingleShot(ctx, req));
	}

	override txPrepare(ctx: FokosDBRouteContext, req: TxRequest<"txPrepare">) {
		return this.#tx("txPrepare", ctx, req, async () => {
			const response = await super.txPrepare(ctx, req);
			const prepareGate = this.#prepareGate;
			if (prepareGate && !prepareGate.parked) {
				prepareGate.parked = true;
				await prepareGate.held;
			}
			return response;
		});
	}

	override txCommit(ctx: FokosDBRouteContext, req: TxRequest<"txCommit">) {
		return this.#tx("txCommit", ctx, req, () => super.txCommit(ctx, req));
	}

	override txCancel(ctx: FokosDBRouteContext, req: TxRequest<"txCancel">) {
		return this.#tx("txCancel", ctx, req, () => super.txCancel(ctx, req));
	}

	override apiBatchGetItems(ctx: FokosDBRouteContext, req: TxRequest<"apiBatchGetItems">) {
		return this.#tx("apiBatchGetItems", ctx, req, () => super.apiBatchGetItems(ctx, req));
	}

	override apiBatchWriteItems(ctx: FokosDBRouteContext, req: TxRequest<"apiBatchWriteItems">) {
		return this.#tx("apiBatchWriteItems", ctx, req, () => super.apiBatchWriteItems(ctx, req));
	}

	override apiPutItem(ctx: FokosDBRouteContext, req: TxRequest<"apiPutItem">) {
		return this.#tx("apiPutItem", ctx, req, () => super.apiPutItem(ctx, req));
	}

	override apiDeleteItem(ctx: FokosDBRouteContext, req: TxRequest<"apiDeleteItem">) {
		return this.#tx("apiDeleteItem", ctx, req, () => super.apiDeleteItem(ctx, req));
	}

	override apiUpdateItem(ctx: FokosDBRouteContext, req: TxRequest<"apiUpdateItem">) {
		return this.#tx("apiUpdateItem", ctx, req, () => super.apiUpdateItem(ctx, req));
	}

	override apiGetItem(ctx: FokosDBRouteContext, req: TxRequest<"apiGetItem">) {
		return this.#tx("apiGetItem", ctx, req, () => super.apiGetItem(ctx, req));
	}

	override apiDeleteItemsByQuery(ctx: FokosDBRouteContext, req: TxRequest<"apiDeleteItemsByQuery">) {
		return this.#tx("apiDeleteItemsByQuery", ctx, req, () => super.apiDeleteItemsByQuery(ctx, req));
	}

	override apiQueryItems(ctx: FokosDBRouteContext, req: TxRequest<"apiQueryItems">) {
		return this.#tx("apiQueryItems", ctx, req, () => super.apiQueryItems(ctx, req));
	}

	override apiScanItems(ctx: FokosDBRouteContext, req: TxRequest<"apiScanItems">) {
		return this.#tx("apiScanItems", ctx, req, () => super.apiScanItems(ctx, req));
	}

	override gsiWriteEntries(ctx: FokosDBRouteContext, req: TxRequest<"gsiWriteEntries">) {
		return this.#tx("gsiWriteEntries", ctx, req, () => super.gsiWriteEntries(ctx, req));
	}

	// The constructor of FokosDBPartitionDO reads both methods below, before the fields of this class exist.
	/** The clock of this instance. A test replaces it with `vi.spyOn(instance, "testNow")`. */
	testNow(): number {
		return Date.now();
	}

	// The constructor of the base class reads it before the fields of this class exist. The clock reads
	// `testNow` at each call, so a spy on one instance changes only that instance.
	protected override fokosPlatform(): FokosPlatform {
		return { ...systemPlatform, now: () => this.testNow() };
	}

	protected override fokosConfig(): PartitionDOConfigOverrides {
		return #config in this ? this.#config : super.fokosConfig();
	}

	protected override fokosRuntimeConfig(): FokosRuntimeConfigOverrides {
		return #runtimeConfig in this ? this.#runtimeConfig : super.fokosRuntimeConfig();
	}

	override async fokosRpc<A extends FokosShardingAction>(
		action: A,
		req: FokosShardingActions[A]["req"],
	): Promise<FokosShardingActions[A]["res"]> {
		if (action === "migrationPull") {
			return (await this.#migrationPull(req as FokosShardingActions["migrationPull"]["req"])) as FokosShardingActions[A]["res"];
		}
		if (action === "migrationAck" && this.#refuseAcks) {
			throw new Error("the test refuses the acknowledgement");
		}
		const result = await super.fokosRpc(action, req);
		if (action === "init") {
			this.#initCalls++;
			if (this.#initGate) {
				await this.#initGate.held;
			}
		}
		return result;
	}

	async #migrationPull(req: FokosShardingActions["migrationPull"]["req"]): Promise<FokosMigrationPage> {
		this.#pullStats.calls++;
		const pullGate = this.#pullGate;
		const matches =
			pullGate !== null && streamOf(req) === pullGate.spec.stream && (pullGate.spec.target ?? req.target.doName) === req.target.doName;
		let page: FokosMigrationPage | undefined;
		if (matches) {
			if (pullGate.spec.afterRead) {
				page = await super.fokosRpc("migrationPull", req);
			}
			if (!this.#pullStats.heldTargets.includes(req.target.doName)) {
				this.#pullStats.heldTargets.push(req.target.doName);
			}
			await pullGate.held;
		}
		const receivedAt = Date.now();
		page ??= await super.fokosRpc("migrationPull", req);
		const rows = page.phase === "overrides" ? page.overrides.length : pageRows(page.page);
		this.#pullStats.pulls.push({ target: req.target.doName, stream: streamOf(req), receivedAt, answeredAt: Date.now(), rows });
		return page;
	}

	/** Holds each pull that matches `spec` until `testReleasePulls`. */
	async testHoldPulls(spec: PullGateSpec): Promise<void> {
		this.#pullGate = { ...gate(), spec };
	}

	/** Releases the held pulls, and removes the gate. */
	async testReleasePulls(): Promise<void> {
		this.#pullGate?.release();
		this.#pullGate = null;
	}

	async testPullStats(): Promise<PullStats> {
		return this.#pullStats;
	}

	/**
	 * Refuses each acknowledgement that a target sends to this source while `refuse` is true. A
	 * target then stays imported, and the repartition stays in `cutover`.
	 */
	async testRefuseAcks(refuse: boolean): Promise<void> {
		this.#refuseAcks = refuse;
	}

	/** Holds each `init` action on this partition after it applies, until `testReleaseInit`. */
	async testHoldInit(): Promise<void> {
		this.#initGate = gate();
	}

	async testReleaseInit(): Promise<void> {
		this.#initGate?.release();
		this.#initGate = null;
	}

	async testInitCalls(): Promise<number> {
		return this.#initCalls;
	}

	/** The requests of `op` that this partition received, in order of arrival. */
	async testTxCalls<Op extends TxOp>(op: Op): Promise<TxRequest<Op>[]> {
		return this.#txCalls[op];
	}

	/** The `protocol` of the route context of each request of `op`, in order of arrival, or null when it is not a number. */
	async testTxLevels(op: TxOp): Promise<Array<number | null>> {
		return this.#txLevels[op] ?? [];
	}

	/** Makes `op` answer or fail as `rule` says, until `testClearTxResponse` or until `rule.times` calls. */
	async testTxResponse<Op extends TxOp>(op: Op, rule: TxResponseRule<Op>): Promise<void> {
		(this.#txRules as Record<Op, TxResponseRule<Op>>)[op] = { ...rule };
	}

	async testClearTxResponse(op: TxOp): Promise<void> {
		delete this.#txRules[op];
	}

	/**
	 * Holds the next `txReadForTransaction` after it reads, until `testReleaseReadPhase`. The read of a
	 * two-phase transaction is then complete, and its answer has not returned.
	 */
	async testHoldReadPhase(): Promise<void> {
		this.#readGate = { ...gate(), parked: false };
	}

	async testReadPhaseParked(): Promise<boolean> {
		return this.#readGate?.parked ?? false;
	}

	async testReleaseReadPhase(): Promise<void> {
		this.#readGate?.release();
		this.#readGate = null;
	}

	/**
	 * Holds the answer of the next `txPrepare` after the prepare applies, until `testReleasePrepare`.
	 * The lock is then written, and the coordinator still waits for the answer.
	 */
	async testHoldPrepare(): Promise<void> {
		this.#prepareGate = { ...gate(), parked: false };
	}

	async testPrepareParked(): Promise<boolean> {
		return this.#prepareGate?.parked ?? false;
	}

	async testReleasePrepare(): Promise<void> {
		this.#prepareGate?.release();
		this.#prepareGate = null;
	}

	/** Sets the order of the walk of a scan on this partition. "asc" restores the default. */
	async testScanOrder(order: "asc" | "desc"): Promise<void> {
		this.#scanOrder = order;
	}

	protected override scanOrder(): "asc" | "desc" {
		return this.#scanOrder;
	}

	/** Replaces the runtime setting overrides of this partition. `{}` restores the defaults. */
	async testRuntimeConfig(overrides: FokosRuntimeConfigOverrides): Promise<void> {
		this.#runtimeConfig = overrides;
	}

	/** Replaces the setting overrides of this partition. `{}` restores the defaults. */
	async testConfig(overrides: PartitionDOConfigOverrides): Promise<void> {
		this.#config = overrides;
		// `FokosDBPartitionDO` caches its settings, and its constructor fills the cache before this class has
		// its fields. The next read resolves the settings again, with these overrides.
		(this as unknown as { __cachedConfig?: unknown }).__cachedConfig = undefined;
	}
}

/**
 * The requests of `op` that `partition` received, in order of arrival. The RPC stub type cannot map
 * the recursive JSON type of an expression tree in a request. Thus the call uses a plain method type,
 * and the cast restores the request type.
 */
export function recordedTxCalls<Op extends TxOp>(partition: DurableObjectStub<ControlledPartitionDO>, op: Op): Promise<TxRequest<Op>[]> {
	return (partition as unknown as { testTxCalls(op: TxOp): Promise<unknown[]> }).testTxCalls(op) as Promise<TxRequest<Op>[]>;
}
