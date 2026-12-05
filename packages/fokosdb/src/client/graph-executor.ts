/**
 * The Worker side of `graphGetItems`. The executor keeps the `GraphState` of the graph, and sends each
 * read as soon as it is ready: one `apiGraphGetStep` to each partition, and each `transactGet` on the
 * path of `transactGetItems`. A partition can continue the graph below the reads of its step. The
 * executor then applies the answers of the step in their order, and the state gives the rest of the
 * reads. The partitions compute the values of the dependents. The executor evaluates no expression.
 */
import type { FokosDBPolicy } from "../shared/partition-context.js";
import type { GetItemRpcItem, PartitionOps } from "../server/do-partition.js";
import type { FokosCallResult, FokosShardingClient } from "../sharding/client.js";
import { itemSpan } from "../sharding/storage-position.js";
import { KeyCodec } from "../sharding/key-codec.js";
import { FokosError } from "../shared/errors.js";
import { withExpressionErrors } from "../shared/errors-operations.js";
import { validateProjectionExpression } from "../shared/expression/semantic.js";
import type { ProjectedWireRow } from "../shared/expression/projection.js";
import { planGraph } from "../shared/graph/plan.js";
import {
	GraphState,
	opFingerprint,
	rejectedOf,
	type GraphGivenState,
	type GraphInstance,
	type GraphReadAnswer,
	type GraphReadyRead,
	type GraphReadyTransact,
} from "../shared/graph/state.js";
import type {
	GraphFailure,
	GraphGetItemsOptions,
	GraphGetItemsResult,
	GraphGetResult,
	GraphGiven,
	GraphNotRun,
	GraphQueryResult,
	GraphResult,
} from "../shared/graph/types.js";
import { classifyBatchFailure } from "../shared/batch-failure.js";
import { FokosValidationError, VALIDATION_CODES } from "../shared/errors.js";
import type {
	GraphComputedRow,
	GraphContinuation,
	GraphKnownOp,
	GraphStepRead,
	GraphStepRequest,
	GraphStepResponse,
} from "../shared/graph/wire.js";
import { stepQueryScan } from "../shared/graph/wire.js";
import { answerMeta, PartitionMetaJoin } from "../shared/partition-meta.js";
import type { StoredItem } from "../shared/partition/partition-store.js";
import { MAX_EVALUATED_BYTES_PER_PAGE, MAX_PARTITION_VISITS_PER_PAGE, MAX_RESPONSE_BYTES_PER_PAGE } from "../shared/query/page-budget.js";
import { sortKeyStorageInterval } from "../shared/query/sort-key-interval.js";
import { MAX_PAYLOAD_BYTES_PER_BATCH, type FokosDBLimits } from "../shared/transaction-limits.js";
import type { TransactGetItemKey, TransactGetItemsResult } from "../shared/transaction-api-types.js";
import type { FokosMeta, HashKey, PartitionMeta, ReadResultItem, SortKey } from "../shared/types.js";
import invariant from "../shared/invariant.js";

type PartitionClient = FokosShardingClient<FokosDBPolicy, PartitionOps>;

/** What the executor needs from `FokosDB`. */
export type GraphExecutorContext = {
	partitions: PartitionClient;
	gsi(indexName: string): PartitionClient;
	limits: FokosDBLimits;
	transactGet(items: TransactGetItemKey[]): Promise<TransactGetItemsResult>;
	/** The public item of a get, with its keys. */
	decodeItem(item: GetItemRpcItem, names: readonly string[] | undefined, keys: { hashKey: HashKey; sortKey?: SortKey }): ReadResultItem;
	/** The public items of a query. */
	decodeQueryItems(items: ReadonlyArray<StoredItem | ProjectedWireRow>, names: readonly string[] | null, gsi: boolean): ReadResultItem[];
	/** Raises `e` as a public error with the `meta` so far. */
	withMetaSoFar(e: unknown, soFar: FokosMeta): FokosError;
};

/**
 * The options of the executor that are not public. `localContinuation: false` turns the continuation
 * in the partitions off: every read then comes back to the Worker.
 */
export type GraphInternalOptions = { localContinuation?: boolean };

type Cursor = NonNullable<PartitionOps["apiQueryItems"]["req"]["cursor"]>;
type StepQuery = Extract<GraphStepRead, { kind: "query" }>;

function sameCursor(a: Cursor, b: Cursor): boolean {
	return KeyCodec.compare(a.hk, b.hk) === 0 && KeyCodec.compare(a.sk, b.sk) === 0 && (a.inclusive ?? false) === (b.inclusive ?? false);
}

const NO_SORT_KEY = KeyCodec.encodeOptional(undefined);
const TOO_LARGE = { outcome: "unprocessed", code: "response_too_large" } as const;

/** The object behind \`GraphGiven\`: the state of the operation, and the partitions that its indexes name. */
type GivenValue = GraphGiven & { state: GraphGivenState; partitions: readonly PartitionMeta[] };

function isGivenValue(value: unknown): value is GivenValue {
	const v = value as Partial<GivenValue> | null;
	return typeof v === "object" && v !== null && v.graphGiven === "opaque" && v.state?.kind === "fokos.graphGiven.v1" && Array.isArray(v.partitions);
}

/** The outcome of a read that an error stopped, with \`onFailure: "collect"\`. A read is never \`unknown\`. */
function failureOf(error: unknown): GraphNotRun {
	const c = classifyBatchFailure(error, { write: false, local: false });
	if (c.outcome === "rejected") {
		return { ...rejectedOf(error), code: c.code as Extract<GraphNotRun, { outcome: "rejected" }>["code"], error_id: c.error_id };
	}
	return { outcome: "unprocessed", code: c.code, error_id: c.error_id };
}

function invalidGiven(name: string, message: string): FokosValidationError {
	return new FokosValidationError(VALIDATION_CODES.graph_invalid, { message: `given.${name}: ${message}`, attributes: { graphGet: { op: name } } });
}

export class GraphExecutor {
	readonly #ctx: GraphExecutorContext;
	readonly #ops: GraphGetItemsOptions["ops"];
	readonly #state: GraphState;
	readonly #continuation: boolean;
	readonly #collect: boolean;
	readonly #onFailure: GraphGetItemsOptions["onFailure"];
	/** The operations in \`given\`: the call reads none of them, and they add nothing to the stats. */
	readonly #given = new Set<string>();
	readonly #join = new PartitionMetaJoin();
	#forwardCount = 0;
	#stepRpcs = 0;
	#localReads = 0;
	/** The output names of the projection of each operation. */
	readonly #names = new Map<string, readonly string[] | undefined>();

	constructor(ctx: GraphExecutorContext, opts: GraphGetItemsOptions, internal: GraphInternalOptions = {}) {
		this.#ctx = ctx;
		this.#ops = opts.ops;
		const plan = planGraph(opts);
		if (opts.onFailure !== undefined && opts.onFailure !== "throw" && opts.onFailure !== "collect") {
			throw new FokosValidationError(VALIDATION_CODES.graph_invalid, { message: 'onFailure must be "throw" or "collect"' });
		}
		this.#onFailure = opts.onFailure;
		this.#collect = opts.onFailure === "collect";
		this.#state = new GraphState(plan, ctx.limits, undefined, this.#collect);
		this.#continuation = internal.localContinuation !== false;
		for (const { name, op } of plan.order) {
			if (op.op !== "transactGet" && op.projection !== undefined) {
				const { projection } = op;
				this.#names.set(name, withExpressionErrors(() => validateProjectionExpression(projection)).names);
			}
		}
		this.#seedGiven(opts.given);
	}

	/**
	 * Gives the state of each operation in \`given\` to the graph. The partition indexes of the earlier
	 * call become indexes of this call: its \`meta\` lists those partitions, with no counts.
	 */
	#seedGiven(given: GraphGetItemsOptions["given"]): void {
		if (given === undefined) {
			return;
		}
		if (typeof given !== "object" || given === null || Array.isArray(given)) {
			throw new FokosValidationError(VALIDATION_CODES.graph_invalid, { message: "given must be an object of named results" });
		}
		for (const [name, value] of Object.entries(given)) {
			const op = Object.hasOwn(this.#ops, name) ? this.#ops[name] : undefined;
			if (op === undefined) {
				throw invalidGiven(name, "names no operation");
			}
			if (!isGivenValue(value)) {
				throw invalidGiven(name, "must come from retry.given of an earlier result");
			}
			if (value.state.fingerprint !== opFingerprint(op)) {
				throw invalidGiven(name, "is the result of another operation");
			}
			const indexes = new Map<number, number>();
			const remap = (index: number): number => {
				if (index < 0 || index >= value.partitions.length) {
					return index;
				}
				let mapped = indexes.get(index);
				if (mapped === undefined) {
					const { rowsRead: _r, rowsWritten: _w, ...entry } = value.partitions[index];
					mapped = this.#join.add(entry);
					indexes.set(index, mapped);
				}
				return mapped;
			};
			const { state } = value;
			this.#state.seedGiven(name, {
				...state,
				...(state.instances === undefined
					? {}
					: {
							instances: state.instances.map((i) =>
								i.state === "answered" ? { ...i, answer: { ...i.answer, partitionIndex: remap(i.answer.partitionIndex) } as GraphReadAnswer } : i,
							),
						}),
				...(state.transact === undefined
					? {}
					: {
							transact: {
								result: (state.transact.result as TransactGetItemsResult["items"]).map((item) => ({
									...item,
									partitionIndex: remap(item.partitionIndex),
								})),
							},
						}),
			});
			this.#given.add(name);
		}
	}

	#meta(): FokosMeta {
		return { forwardCount: this.#forwardCount, partitions: [...this.#join.partitions] };
	}

	/** Raises `e` with the `meta` so far, and names the instance when the error does not. */
	#fail(e: unknown, op?: string, index?: number | null): FokosError {
		const err = this.#ctx.withMetaSoFar(e, this.#meta());
		if (err.attributes.graphGet === undefined && op !== undefined) {
			(err.attributes as Record<string, unknown>).graphGet = { op, ...(index === null || index === undefined ? {} : { index }) };
		}
		return err;
	}

	/**
	 * Sends each read as soon as it is ready. Answers that arrive together share one round of RPCs,
	 * because the next round starts one microtask after an answer. The first failure fails the graph,
	 * and the answers that arrive after it are ignored.
	 */
	async run(): Promise<GraphGetItemsResult> {
		return await new Promise<GraphGetItemsResult>((resolve, reject) => {
			let inFlight = 0;
			let failed = false;
			let scheduled = false;
			const fail = (e: unknown) => {
				if (!failed) {
					failed = true;
					reject(e);
				}
			};
			const schedule = () => {
				if (!scheduled && !failed) {
					scheduled = true;
					queueMicrotask(pump);
				}
			};
			const track = (work: Promise<void>) => {
				inFlight++;
				work.then(
					() => {
						inFlight--;
						schedule();
					},
					(e: unknown) => {
						inFlight--;
						fail(e);
					},
				);
			};
			const pump = () => {
				scheduled = false;
				if (failed) {
					return;
				}
				try {
					const { reads, transacts } = this.#state.ready();
					if (reads.length > 0) {
						this.#send(reads, track);
					}
					for (const transact of transacts) {
						track(this.#runTransact(transact));
					}
					if (inFlight === 0) {
						resolve(this.#results());
					}
				} catch (e) {
					fail(this.#fail(e));
				}
			};
			schedule();
		});
	}

	/** Groups the reads by shard group and by partition, and sends one step to each partition. */
	#send(reads: GraphReadyRead[], track: (work: Promise<void>) => void): void {
		const groups = new Map<string | undefined, GraphReadyRead[]>();
		for (const read of reads) {
			const group = groups.get(read.index) ?? [];
			group.push(read);
			groups.set(read.index, group);
		}
		for (const [index, group] of groups) {
			const client = index === undefined ? this.#ctx.partitions : this.#ctx.gsi(index);
			const spans = group.map(({ read }) =>
				itemSpan({ hashKey: read.hashKey, sortKey: read.kind === "get" ? read.sortKey : (read.interval.lower?.value ?? NO_SORT_KEY) }),
			);
			for (const entry of client.plan(spans)) {
				const items = entry.footprintIndexes.map(
					(i, opIndex) => ({ ...group[i].read, opIndex, op: group[i].op, element: group[i].element }) as GraphStepRead,
				);
				const chain = Math.max(...entry.footprintIndexes.map((i) => group[i].chain));
				const continuation = this.#continuation ? this.#continuationOf(items) : undefined;
				const request: GraphStepRequest = {
					items,
					maxResponseBytes: MAX_PAYLOAD_BYTES_PER_BATCH,
					...(continuation === undefined ? {} : { continuation }),
				};
				this.#stepRpcs++;
				track(
					(async () => {
						let answer: FokosCallResult<GraphStepResponse>;
						try {
							answer = await client.send("apiGraphGetStep", entry.ctx, request);
						} catch (e) {
							if (!this.#collect) {
								throw this.#fail(e, items[0].op, items[0].element);
							}
							const result = failureOf(e);
							for (const item of items) {
								this.#state.notRun(item.op, item.element, result);
							}
							return;
						}
						this.#apply(answer, items, client, chain, track);
					})(),
				);
			}
		}
	}

	/**
	 * The continuation of a step: the graph, the number of instances of each operation of the step,
	 * and the state of each operation outside the step that an operation below the step depends on.
	 * Undefined when no operation depends on an operation of the step.
	 */
	#continuationOf(items: readonly GraphStepRead[]): GraphContinuation | undefined {
		const counts: Record<string, number> = {};
		for (const { op } of items) {
			counts[op] ??= this.#state.op(op).instances!.length;
		}
		if (Object.keys(counts).every((name) => this.#state.plan.byName.get(name)!.dependents.length === 0)) {
			return undefined;
		}
		const below = new Set<string>();
		const pending = Object.keys(counts);
		while (pending.length > 0) {
			const name = pending.pop()!;
			// An operation in `given` is complete: the partition must not run it again.
			if (!below.has(name) && !this.#given.has(name)) {
				below.add(name);
				pending.push(...this.#state.plan.byName.get(name)!.dependents);
			}
		}
		// The partition gets the instances of an operation of the step from `counts`, so only an
		// operation below the step needs the state of its parents.
		const known: Record<string, GraphKnownOp> = {};
		for (const name of below) {
			if (name in counts) {
				continue;
			}
			for (const dep of this.#state.plan.byName.get(name)!.deps) {
				if (below.has(dep) || dep in known) {
					continue;
				}
				const run = this.#state.op(dep);
				if (run.planned.each !== undefined) {
					continue;
				}
				const instance = run.notRun === undefined ? run.instances?.[0] : { state: "not_run" as const, result: run.notRun };
				if (instance?.state === "not_run") {
					known[dep] = instance;
				} else if (instance?.state === "answered") {
					const { answer } = instance;
					known[dep] = { state: "answered", found: answer.kind !== "get" || answer.found, computed: answer.computed ?? [] };
				}
			}
		}
		return { ops: this.#ops, limits: this.#ctx.limits, counts, known };
	}

	/**
	 * Applies the answer of one step, in its order. A read that the partition ran to continue the graph
	 * becomes an instance of the state as the reads before it. A failure of a read fails the graph.
	 */
	#apply(
		res: FokosCallResult<GraphStepResponse>,
		items: readonly GraphStepRead[],
		client: PartitionClient,
		chain: number,
		track: (work: Promise<void>) => void,
	): void {
		const { value, routing } = res;
		const meta = answerMeta(value.partitions, routing);
		this.#forwardCount += meta.forwardCount;
		const indexes = meta.partitions.map((entry) => this.#join.add(entry));
		for (const failure of value.failed) {
			const first = items[failure.opIndexes[0]];
			if (failure.code === "response_too_large" && failure.error === undefined) {
				for (const opIndex of failure.opIndexes) {
					this.#state.notRun(items[opIndex].op, items[opIndex].element, TOO_LARGE);
				}
				continue;
			}
			invariant(failure.error !== undefined, "fokos/graph: a step failure has no error");
			const error = FokosError.fromWire(failure.error);
			if (!this.#collect) {
				throw this.#fail(error, first.op, first.element);
			}
			const result = failureOf(error);
			for (const opIndex of failure.opIndexes) {
				this.#state.notRun(items[opIndex].op, items[opIndex].element, result);
			}
		}
		for (const entry of value.answers) {
			if (entry.kind === "deferred") {
				const read = items[entry.opIndex];
				invariant(read.kind === "query", "fokos/graph: only a query is deferred");
				track(this.#runDeferredQuery(read, client, chain + 1));
				continue;
			}
			if (entry.opIndex === -1) {
				this.#localReads++;
			}
			try {
				this.#state.answer(entry.op, entry.element, { ...entry, partitionIndex: indexes[entry.partitionIndex] }, chain);
			} catch (e) {
				throw this.#fail(e, entry.op, entry.element);
			}
		}
	}

	/**
	 * A query that the partition did not own as a whole. The Worker reads it with `apiQueryItems`, which
	 * walks the range tree, page by page, until the limit or the end of the interval. A query that does
	 * not fit in `MAX_PAYLOAD_BYTES_PER_BATCH` is `unprocessed` with `response_too_large`.
	 */
	async #runDeferredQuery(read: StepQuery, client: PartitionClient, chain: number): Promise<void> {
		const { select, plan } = stepQueryScan(read);
		const span = {
			kind: "interval" as const,
			interval: sortKeyStorageInterval(client.routingHashOf(read.hashKey), read.hashKey, read.interval),
		};
		const items: Array<StoredItem | ProjectedWireRow> = [];
		const rows: GraphComputedRow[][] = (read.computes ?? []).map(() => []);
		let count = 0;
		let scannedCount = 0;
		let bytes = 0;
		let cursor: Cursor | null = null;
		for (;;) {
			let answer: FokosCallResult<PartitionOps["apiQueryItems"]["res"]>;
			try {
				answer = await client.call("apiQueryItems", span, {
					hashKey: read.hashKey,
					interval: read.interval,
					direction: read.direction,
					remainingEvaluatedItems: read.limit - scannedCount,
					remainingEvaluatedBytes: MAX_EVALUATED_BYTES_PER_PAGE,
					remainingResponseBytes: Math.min(MAX_RESPONSE_BYTES_PER_PAGE, MAX_PAYLOAD_BYTES_PER_BATCH - bytes),
					remainingPartitionVisits: MAX_PARTITION_VISITS_PER_PAGE,
					allowOversizedFirstItem: false,
					cursor,
					select,
					plan,
					...(read.computes === undefined ? {} : { graphComputes: read.computes }),
				});
			} catch (e) {
				if (!this.#collect) {
					throw this.#fail(e, read.op, read.element);
				}
				this.#state.notRun(read.op, read.element, failureOf(e));
				return;
			}
			this.#stepRpcs++;
			this.#addMeta(answerMeta(answer.value.partitions, answer.routing));
			const { value } = answer;
			items.push(...value.items);
			value.graphComputed?.forEach((r, k) => rows[k].push(...r));
			count += value.count;
			scannedCount += value.scannedCount;
			bytes += value.responseBytes;
			if (value.nextCursor === null || scannedCount >= read.limit) {
				break;
			}
			// A page that stops at its own cursor holds an item larger than the bytes that remain.
			if (bytes >= MAX_PAYLOAD_BYTES_PER_BATCH || (cursor !== null && sameCursor(cursor, value.nextCursor))) {
				this.#state.notRun(read.op, read.element, TOO_LARGE);
				return;
			}
			cursor = value.nextCursor;
		}
		const { op, element, opIndex } = read;
		const computed = rows.map((r) => ({ rows: r }));
		try {
			this.#state.answer(op, element, { op, element, opIndex, partitionIndex: -1, bytes, kind: "query", items, count, scannedCount, computed }, chain);
		} catch (e) {
			throw this.#fail(e, op, element);
		}
	}

	async #runTransact(transact: GraphReadyTransact): Promise<void> {
		let res: TransactGetItemsResult;
		try {
			res = await this.#ctx.transactGet(transact.items);
		} catch (e) {
			const err = FokosError.wrap(e);
			// The error of `transactGetItems` has the `meta` of its own answers: the graph adds them.
			const own = (err as { meta?: FokosMeta }).meta;
			if (own !== undefined) {
				this.#addMeta(own);
				delete (err as { meta?: FokosMeta }).meta;
			}
			if (!this.#collect) {
				throw this.#fail(err, transact.op, null);
			}
			this.#state.transactFailed(transact.op, failureOf(err));
			return;
		}
		const indexes = this.#addMeta(res.meta);
		const items = res.items.map((item) => ({ ...item, partitionIndex: indexes[item.partitionIndex] }));
		this.#state.transactDone(transact.op, items, transact.chain);
	}

	#addMeta(meta: FokosMeta): number[] {
		this.#forwardCount += meta.forwardCount;
		return meta.partitions.map((entry) => this.#join.add(entry));
	}

	/**
	 * The result of each operation, the failures, the retry, and the stats, from the state of a graph
	 * that is done. An operation in \`given\` adds nothing to the stats.
	 */
	#results(): GraphGetItemsResult {
		invariant(this.#state.done(), "fokos/graph: no read is ready, and the graph is not done");
		const results: Record<string, GraphResult> = {};
		const failures: GraphFailure[] = [];
		const stats = { waves: 0, stepRpcs: this.#stepRpcs, itemsRead: 0, bytesRead: 0, localReads: this.#localReads };
		/** The operations whose result failed to decode. They are not complete. */
		const undecoded = new Set<string>();
		const fail = (op: string, index: number | null, result: GraphResult) => {
			if (result.outcome === "unprocessed" || result.outcome === "rejected") {
				failures.push({ op, ...(index === null ? {} : { index }), outcome: result.outcome, code: result.code });
			}
		};
		for (const name of this.#state.plan.byName.keys()) {
			const run = this.#state.op(name);
			const { planned } = run;
			const counted = !this.#given.has(name);
			if (run.notRun !== undefined) {
				results[name] = run.notRun;
				fail(name, null, run.notRun);
				continue;
			}
			if (planned.op.op === "transactGet") {
				const done = run.transact as { result: TransactGetItemsResult["items"]; chain: number };
				const count = done.result.filter((item) => item.item !== undefined).length;
				if (counted) {
					stats.itemsRead += count;
					stats.waves = Math.max(stats.waves, done.chain);
				}
				results[name] = planned.includeInResult ? { outcome: "ok", count, items: done.result } : { outcome: "ok", count };
				continue;
			}
			const index = (i: number) => (planned.each === undefined ? null : i);
			const elements = run.instances!.map((instance, i) => {
				invariant(instance !== undefined, `fokos/graph: element ${i} of operation "${name}" has no outcome`);
				if (instance.state === "answered" && counted) {
					stats.waves = Math.max(stats.waves, instance.chain);
					stats.bytesRead += instance.answer.bytes;
				}
				let result: GraphGetResult | GraphQueryResult;
				try {
					result = this.#resultOf(name, index(i), instance, planned.includeInResult);
				} catch (e) {
					if (!this.#collect) {
						throw e;
					}
					undecoded.add(name);
					result = rejectedOf(e);
				}
				if (result.outcome === "ok" && counted) {
					stats.itemsRead += result.count;
				}
				fail(name, index(i), result);
				return result;
			});
			if (planned.each === undefined) {
				results[name] = elements[0];
				continue;
			}
			const count = elements.reduce((sum, element) => sum + (element.outcome === "ok" ? element.count : 0), 0);
			results[name] = (planned.includeInResult ? { outcome: "ok", count, elements } : { outcome: "ok", count }) as GraphResult;
		}
		const complete = failures.length === 0;
		return {
			results,
			complete,
			failures,
			...(complete ? {} : { retry: this.#retry(undecoded) }),
			stats,
			meta: this.#meta(),
		} as GraphGetItemsResult;
	}

	/** The same options, with \`given\` set to each operation that completed. */
	#retry(undecoded: ReadonlySet<string>): GraphGetItemsOptions {
		const partitions = [...this.#join.partitions];
		const given: Record<string, GraphGiven> = {};
		for (const [name, op] of Object.entries(this.#ops)) {
			const state = undecoded.has(name) ? undefined : this.#state.givenState(name, opFingerprint(op));
			if (state !== undefined) {
				const value: GivenValue = { graphGiven: "opaque", state, partitions };
				given[name] = value;
			}
		}
		return { ops: this.#ops, ...(this.#onFailure === undefined ? {} : { onFailure: this.#onFailure }), given };
	}

	/** The public result of one instance. */
	#resultOf(name: string, index: number | null, instance: GraphInstance, include: boolean): GraphGetResult | GraphQueryResult {
		if (instance.state === "not_run") {
			return instance.result;
		}
		invariant(instance.state === "answered", `fokos/graph: an instance of operation "${name}" has no outcome`);
		const { answer, keys } = instance;
		try {
			if (answer.kind === "get") {
				const count = answer.found ? 1 : 0;
				if (!include) {
					return { outcome: "ok", count } as GraphGetResult;
				}
				const item = answer.item === undefined ? undefined : this.#ctx.decodeItem(answer.item, this.#names.get(name), keys);
				return { outcome: "ok", count, partitionIndex: answer.partitionIndex, ...(item === undefined ? {} : { item }) };
			}
			if (!include) {
				return { outcome: "ok", count: answer.count } as GraphQueryResult;
			}
			const op = this.#state.plan.byName.get(name)!.op;
			const gsi = op.op === "query" && op.index !== undefined;
			const items = this.#ctx.decodeQueryItems(answer.items, this.#names.get(name) ?? null, gsi);
			return { outcome: "ok", count: answer.count, scannedCount: answer.scannedCount, items };
		} catch (e) {
			throw this.#fail(e, name, index);
		}
	}
}

/** Runs a graph. */
export async function runGraph(
	ctx: GraphExecutorContext,
	opts: GraphGetItemsOptions,
	internal?: GraphInternalOptions,
): Promise<GraphGetItemsResult> {
	return await new GraphExecutor(ctx, opts, internal).run();
}
