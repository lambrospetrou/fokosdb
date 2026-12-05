/**
 * The Worker side of `graphGetItems`. The executor runs the plan of `shared/graph/plan.ts` in waves.
 * Each wave sends the ready reads of the graph, one `apiGraphGetStep` to each partition, and each
 * ready `transactGet` on the path of `transactGetItems`. The partitions compute the values of the
 * dependents. The executor only binds the computed cells as keys. It evaluates no expression.
 */
import type { FokosDBPolicy } from "../shared/partition-context.js";
import type { GetItemRpcItem, PartitionOps } from "../server/do-partition.js";
import type { FokosCallResult, FokosShardingClient, FokosFanOutPart } from "../sharding/client.js";
import { itemSpan } from "../sharding/storage-position.js";
import { KeyCodec } from "../sharding/key-codec.js";
import { FokosError, FokosValidationError, VALIDATION_CODES } from "../shared/errors.js";
import { withExpressionErrors } from "../shared/errors-operations.js";
import { validateProjectionExpression } from "../shared/expression/semantic.js";
import type { ProjectedWireCell, ProjectedWireRow } from "../shared/expression/projection.js";
import type { ProjectionExpression } from "../shared/expression/types.js";
import { gsiSkInterval } from "../shared/gsi/query.js";
import {
	bindSortKeyCondition,
	bindValue,
	planGraph,
	type BoundValue,
	type GraphPlan,
	type GraphSourceRef,
	type PlannedOp,
} from "../shared/graph/plan.js";
import type {
	GraphGetItemsOptions,
	GraphGetItemsResult,
	GraphGetResult,
	GraphNotRun,
	GraphQueryResult,
	GraphResult,
	GraphSkipReason,
} from "../shared/graph/types.js";
import type {
	GraphComputed,
	GraphComputedRow,
	GraphStepAnswer,
	GraphStepGet,
	GraphStepQuery,
	GraphStepRead,
	GraphStepRequest,
	GraphStepResponse,
} from "../shared/graph/wire.js";
import { stepQueryScan } from "../shared/graph/wire.js";
import { answerMeta, PartitionMetaJoin } from "../shared/partition-meta.js";
import type { StoredItem } from "../shared/partition/partition-store.js";
import {
	DEFAULT_EVALUATED_ITEMS_PER_PAGE,
	MAX_EVALUATED_BYTES_PER_PAGE,
	MAX_EVALUATED_ITEMS_PER_PAGE,
	MAX_PARTITION_VISITS_PER_PAGE,
	MAX_RESPONSE_BYTES_PER_PAGE,
} from "../shared/query/page-budget.js";
import type { SkInterval } from "../shared/query/sk-interval.js";
import { normalizeSkInterval, sortKeyStorageInterval } from "../shared/query/sort-key-interval.js";
import {
	encodeHashKey,
	encodeSortBound,
	encodeSortKey,
	MAX_PAYLOAD_BYTES_PER_BATCH,
	validateItemKeys,
	type FokosDBLimits,
} from "../shared/transaction-limits.js";
import type { TransactGetItemKey, TransactGetItemsResult } from "../shared/transaction-api-types.js";
import type { FokosMeta, HashKey, ReadResultItem, SortKey } from "../shared/types.js";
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
 * One read of an operation: the operation itself, or one element of an `each` operation. `computed`
 * holds one answer for each compute of the operation. A get that found no item has none.
 */
type Instance =
	| { ran: true; found: boolean; computed: readonly GraphComputed[]; result: GraphGetResult | GraphQueryResult }
	| { ran: false; result: GraphNotRun };

/** The state of an operation that completed. `instances` is null when the whole operation did not run. */
type OpState = { result: GraphResult; instances: Instance[] | null };

/** A read without its position in the step. */
type ReadBody = Omit<GraphStepGet, "opIndex"> | Omit<GraphStepQuery, "opIndex">;

/** A read that waits for its answer in a wave. */
type PendingRead = {
	op: PlannedOp;
	/** The position of the element, or null for an operation without `each`. */
	element: number | null;
	read: GraphStepRead;
	client: PartitionClient;
	gsi: boolean;
	keys: { hashKey: HashKey; sortKey?: SortKey };
};

/** An operation that started in a wave: one slot for each instance. */
type Building = { op: PlannedOp; instances: Array<Instance | undefined> };

/** The result of the binding of the keys of one instance. */
type Bound<T> = { ok: T } | { notRun: GraphNotRun };

const NO_SORT_KEY = KeyCodec.encodeOptional(undefined);

function skipped(reason: GraphSkipReason): GraphNotRun {
	return { outcome: "skipped", reason };
}

function graphError(
	code: keyof typeof VALIDATION_CODES & `graph_${string}`,
	op: string,
	index: number | null,
	message: string,
	attributes: Record<string, unknown> = {},
) {
	return new FokosValidationError(VALIDATION_CODES[code], {
		message: `operation "${op}"${index === null ? "" : `, element ${index}`}: ${message}`,
		attributes: { graphGet: { op, ...(index === null ? {} : { index }) }, ...attributes },
	});
}

/** The cell `ref` of `row`. */
function cellOf(row: GraphComputedRow, ref: GraphSourceRef): ProjectedWireCell {
	return row.cells[ref.index];
}

/** The rows of a compute, for a compute that has rows. */
function rowsOf(computed: GraphComputed): readonly GraphComputedRow[] {
	invariant("rows" in computed, "fokos/graph: a compute of items has no rows");
	return computed.rows;
}

type Cursor = NonNullable<PartitionOps["apiQueryItems"]["req"]["cursor"]>;

function sameCursor(a: Cursor, b: Cursor): boolean {
	return KeyCodec.compare(a.hk, b.hk) === 0 && KeyCodec.compare(a.sk, b.sk) === 0 && (a.inclusive ?? false) === (b.inclusive ?? false);
}

export class GraphExecutor {
	readonly #ctx: GraphExecutorContext;
	readonly #plan: GraphPlan;
	readonly #states = new Map<string, OpState>();
	readonly #join = new PartitionMetaJoin();
	#forwardCount = 0;
	readonly #stats = { waves: 0, stepRpcs: 0, itemsRead: 0, bytesRead: 0 };
	/** The output names of the projection of each operation, and of each item of a `transactGet`. */
	readonly #names = new Map<string, readonly string[] | undefined>();

	constructor(ctx: GraphExecutorContext, opts: GraphGetItemsOptions) {
		this.#ctx = ctx;
		this.#plan = planGraph(opts);
		const namesOf = (projection: readonly ProjectionExpression[] | undefined) =>
			projection === undefined ? undefined : withExpressionErrors(() => validateProjectionExpression(projection)).names;
		for (const planned of this.#plan.order) {
			const { op } = planned;
			if (op.op === "transactGet") {
				op.items.forEach((item, i) => this.#names.set(`${planned.name}\u0000${i}`, namesOf(item.projection)));
			} else {
				this.#names.set(planned.name, namesOf(op.projection));
			}
		}
	}

	#meta(): FokosMeta {
		return { forwardCount: this.#forwardCount, partitions: [...this.#join.partitions] };
	}

	/** Raises `e` for the instance `index` of `op`, with the `meta` so far. */
	#fail(e: unknown, op: string, index: number | null): FokosError {
		const err = this.#ctx.withMetaSoFar(e, this.#meta());
		if (err.attributes.graphGet === undefined) {
			(err.attributes as Record<string, unknown>).graphGet = { op, ...(index === null ? {} : { index }) };
		}
		return err;
	}

	async run(): Promise<GraphGetItemsResult> {
		const started = new Set<string>();
		while (this.#states.size < this.#plan.order.length) {
			const pending: PendingRead[] = [];
			const building: Building[] = [];
			const transacts: Array<{ op: PlannedOp; items: TransactGetItemKey[] }> = [];
			// An operation that needs no I/O completes at once, so its dependents can join the same wave.
			let progressed = true;
			while (progressed) {
				progressed = false;
				for (const planned of this.#plan.order) {
					if (started.has(planned.name) || !planned.deps.every((dep) => this.#states.has(dep))) {
						continue;
					}
					started.add(planned.name);
					progressed = true;
					if (planned.op.op === "transactGet") {
						const prepared = this.#prepareTransact(planned);
						if ("notRun" in prepared) {
							this.#states.set(planned.name, { result: prepared.notRun, instances: null });
						} else {
							transacts.push({ op: planned, items: prepared.ok });
						}
						continue;
					}
					const b = this.#prepare(planned, pending);
					if (b !== null) {
						if (b.instances.every((instance) => instance !== undefined)) {
							this.#complete(b);
						} else {
							building.push(b);
						}
					}
				}
			}
			invariant(
				pending.length > 0 || transacts.length > 0 || this.#states.size === this.#plan.order.length,
				"fokos/graph: a wave has no read",
			);
			if (pending.length === 0 && transacts.length === 0) {
				break;
			}
			this.#stats.waves++;
			await Promise.all([this.#runSteps(pending, building), ...transacts.map((t) => this.#runTransact(t.op, t.items))]);
			for (const b of building) {
				this.#complete(b);
			}
		}
		const results: Record<string, GraphResult> = {};
		for (const name of this.#plan.byName.keys()) {
			results[name] = this.#states.get(name)!.result;
		}
		return { results, stats: { ...this.#stats }, meta: this.#meta() } as GraphGetItemsResult;
	}

	/** The `notRun` of a dependent of an operation that did not run, or null. `unprocessed` comes first. */
	#fromParents(planned: PlannedOp): GraphNotRun | null {
		let first: GraphNotRun | null = null;
		for (const dep of planned.deps) {
			const state = this.#states.get(dep)!;
			if (state.instances === null) {
				if (state.result.outcome === "unprocessed") {
					return { outcome: "unprocessed", code: "dependency_unprocessed" };
				}
				first ??= skipped("from_skipped");
				continue;
			}
			const parent = this.#plan.byName.get(dep)!;
			if (parent.op.op === "get" && parent.each === undefined) {
				const instance = state.instances[0];
				if (!instance.ran) {
					if (instance.result.outcome === "unprocessed") {
						return { outcome: "unprocessed", code: "dependency_unprocessed" };
					}
					first ??= skipped("from_skipped");
				} else if (!instance.found) {
					first ??= skipped("from_not_found");
				}
			} else if (parent.op.op === "query" && parent.each === undefined) {
				const instance = state.instances[0];
				if (!instance.ran && instance.result.outcome === "unprocessed") {
					return { outcome: "unprocessed", code: "dependency_unprocessed" };
				}
			}
		}
		return first;
	}

	/** The computes of the single item of `parent`. The caller checked that the item was found. */
	#itemComputed(parent: string): readonly GraphComputed[] {
		const instance = this.#states.get(parent)!.instances![0];
		invariant(instance.ran && instance.found, "fokos/graph: a value comes from an item that is absent");
		return instance.computed;
	}

	/** The cell of `ref` from the single item of its parent. */
	#itemCell(ref: GraphSourceRef): ProjectedWireCell {
		return cellOf(rowsOf(this.#itemComputed(ref.parent)[ref.request])[0], ref);
	}

	/**
	 * Starts an operation of kind get or query. Returns null when the whole operation does not run.
	 * Else it adds the reads of its instances to `pending`.
	 */
	#prepare(planned: PlannedOp, pending: PendingRead[]): Building | null {
		const notRun = (result: GraphNotRun) => {
			this.#states.set(planned.name, { result, instances: null });
			return null;
		};
		const fromParents = this.#fromParents(planned);
		if (fromParents !== null) {
			return notRun(fromParents);
		}
		const { op } = planned;
		// A skip condition with `from` is over one item: it decides for the whole operation.
		if (planned.skip !== undefined && op.skipIf?.from !== undefined) {
			if (rowsOf(this.#itemComputed(planned.skip.parent)[planned.skip.request])[0].skip) {
				return notRun(skipped("skip_if"));
			}
		}
		if (planned.each === undefined) {
			const b: Building = { op: planned, instances: [undefined] };
			const bound = this.#bindRead(planned, null, (ref) => this.#itemCell(ref));
			if ("notRun" in bound) {
				return notRun(bound.notRun);
			}
			this.#addRead(b, 0, null, bound.ok, pending);
			return b;
		}

		const elements = this.#elementsOf(planned);
		if ("notRun" in elements) {
			return notRun(elements.notRun);
		}
		const b: Building = { op: planned, instances: Array.from({ length: elements.ok.length }) };
		const perElementSkip = planned.skip !== undefined && op.skipIf?.from === undefined;
		elements.ok.forEach((element, i) => {
			if ("notRun" in element) {
				b.instances[i] = { ran: false, result: element.notRun };
				return;
			}
			const row = element.ok;
			if (perElementSkip && row.skip) {
				b.instances[i] = { ran: false, result: skipped("skip_if") };
				return;
			}
			const elementsRequest = planned.elements!.request;
			const bound = this.#bindRead(planned, i, (ref) =>
				ref.request === elementsRequest && ref.parent === planned.elements!.parent ? cellOf(row, ref) : this.#itemCell(ref),
			);
			if ("notRun" in bound) {
				b.instances[i] = { ran: false, result: bound.notRun };
				return;
			}
			this.#addRead(b, i, i, bound.ok, pending);
		});
		return b;
	}

	/** The rows of the elements of an `each` operation, one for each element, or the reason it does not run. */
	#elementsOf(planned: PlannedOp): Bound<Array<{ ok: GraphComputedRow } | { notRun: GraphNotRun }>> {
		const { parent, request } = planned.elements!;
		const parentOp = this.#plan.byName.get(parent)!;
		const instances = this.#states.get(parent)!.instances!;
		if (planned.each!.path !== undefined) {
			const computed = this.#itemComputed(parent)[request];
			if ("missingPath" in computed) {
				if (planned.op.onMissing === "fail") {
					throw this.#fail(
						graphError("graph_missing_path", planned.name, null, "each.path is absent in the item of each.from", {
							path: planned.each!.path,
						}),
						planned.name,
						null,
					);
				}
				return { notRun: skipped("missing_path") };
			}
			if ("notArray" in computed) {
				throw this.#fail(
					graphError("graph_each_not_array", planned.name, null, "the value at each.path is not an array", { path: planned.each!.path }),
					planned.name,
					null,
				);
			}
			return { ok: computed.rows.map((row) => ({ ok: row })) };
		}
		if (parentOp.op.op === "query") {
			const instance = instances[0];
			invariant(instance.ran, "fokos/graph: the elements come from a query that did not run");
			return { ok: rowsOf(instance.computed[request]).map((row) => ({ ok: row })) };
		}
		// A get with `each`: one element for each of its elements.
		return {
			ok: instances.map((instance) => {
				if (!instance.ran) {
					return {
						notRun:
							instance.result.outcome === "unprocessed"
								? { outcome: "unprocessed", code: "dependency_unprocessed" }
								: skipped("from_skipped"),
					};
				}
				if (!instance.found) {
					return { notRun: skipped("from_not_found") };
				}
				return { ok: rowsOf(instance.computed[request])[0] };
			}),
		};
	}

	/**
	 * Binds a value of instance `index`. A source that is absent skips an operation with
	 * `missing_path`, or fails it with `onMissing: "fail"`. It skips an element with `null_key`, because
	 * an element without a value has no key. A source that cannot be a key fails the graph.
	 */
	#bind(planned: PlannedOp, index: number | null, value: BoundValue, what: string): Bound<HashKey> {
		if ("ok" in value) {
			return value;
		}
		if ("missing" in value) {
			if (index !== null) {
				return { notRun: skipped("null_key") };
			}
			if (planned.op.onMissing === "fail") {
				throw this.#fail(graphError("graph_missing_path", planned.name, index, `a source of ${what} is absent`), planned.name, index);
			}
			return { notRun: skipped("missing_path") };
		}
		if ("null" in value) {
			return { notRun: skipped("null_key") };
		}
		throw this.#fail(
			graphError(
				"graph_invalid_key",
				planned.name,
				index,
				`${what} must be text or bytes, and a source with text around it must be text or a number`,
				{ type: value.invalid },
			),
			planned.name,
			index,
		);
	}

	/** Encodes a key, and raises a key that is not valid with `graph_invalid_key`. */
	#encode<T>(planned: PlannedOp, index: number | null, fn: () => T): T {
		try {
			return fn();
		} catch (e) {
			const cause = FokosError.wrap(e);
			throw this.#fail(
				new FokosValidationError(VALIDATION_CODES.graph_invalid_key, {
					message: `operation "${planned.name}"${index === null ? "" : `, element ${index}`}: ${cause.message}`,
					cause,
					attributes: { graphGet: { op: planned.name, ...(index === null ? {} : { index }) }, keyCode: cause.code },
				}),
				planned.name,
				index,
			);
		}
	}

	/** The read of one instance, with its keys bound and encoded. */
	#bindRead(
		planned: PlannedOp,
		index: number | null,
		cell: (ref: GraphSourceRef) => ProjectedWireCell,
	): Bound<{ read: ReadBody; keys: { hashKey: HashKey; sortKey?: SortKey }; interval?: SkInterval | null }> {
		const hashKey = this.#bind(planned, index, bindValue(planned.hashKey!, cell), "hashKey");
		if ("notRun" in hashKey) {
			return hashKey;
		}
		const { op } = planned;
		const omit = planned.includeInResult ? {} : { omitItem: true as const };
		const computes = planned.computes.length === 0 ? {} : { computes: planned.computes };
		if (op.op === "get") {
			let sortKey: SortKey | undefined;
			if (planned.sortKey !== undefined) {
				const bound = this.#bind(planned, index, bindValue(planned.sortKey, cell), "sortKey");
				if ("notRun" in bound) {
					return bound;
				}
				sortKey = bound.ok;
			}
			const keys = this.#encode(planned, index, () => {
				validateItemKeys(hashKey.ok, sortKey);
				return { hashKey: encodeHashKey(hashKey.ok, this.#ctx.limits), sortKey: encodeSortKey(sortKey, this.#ctx.limits) };
			});
			return {
				ok: {
					read: { kind: "get", ...keys, ...(op.projection === undefined ? {} : { projection: op.projection }), ...omit, ...computes },
					keys: { hashKey: hashKey.ok, ...(sortKey === undefined ? {} : { sortKey }) },
				},
			};
		}
		invariant(op.op === "query", "fokos/graph: a transactGet is not a step read");
		let condition: Parameters<typeof normalizeSkInterval>[0];
		if (planned.sortKeyCondition !== undefined) {
			const bound = bindSortKeyCondition(planned.sortKeyCondition, (template) => bindValue(template, cell));
			if (!("ok" in bound)) {
				const notRun = this.#bind(planned, index, bound, "sortKeyCondition");
				invariant("notRun" in notRun, "fokos/graph: a value that did not bind is not a key");
				return notRun;
			}
			condition = bound.ok as Parameters<typeof normalizeSkInterval>[0];
		}
		const { hk, interval } = this.#encode(planned, index, () => {
			validateItemKeys(hashKey.ok);
			const encode = (k: string | Uint8Array) => encodeSortBound(k, this.#ctx.limits);
			return {
				hk: encodeHashKey(hashKey.ok, this.#ctx.limits),
				interval: (op.index === undefined ? normalizeSkInterval : gsiSkInterval)(condition, encode),
			};
		});
		const limit = Math.min(op.limit ?? DEFAULT_EVALUATED_ITEMS_PER_PAGE, MAX_EVALUATED_ITEMS_PER_PAGE);
		return {
			ok: {
				read: {
					kind: "query",
					hashKey: hk,
					// An empty interval matches no item. The read is not sent.
					interval: interval ?? { lower: { value: NO_SORT_KEY, inclusive: true } },
					direction: op.scanIndexForward === false ? "desc" : "asc",
					limit,
					...(op.filter === undefined ? {} : { filter: op.filter }),
					...(op.projection === undefined ? {} : { projection: op.projection }),
					...omit,
					...computes,
				},
				keys: { hashKey: hashKey.ok },
				interval,
			},
		};
	}

	#addRead(
		b: Building,
		slot: number,
		element: number | null,
		bound: { read: ReadBody; keys: { hashKey: HashKey; sortKey?: SortKey }; interval?: SkInterval | null },
		pending: PendingRead[],
	): void {
		const { op } = b.op;
		if (bound.interval === null) {
			// A sort-key condition that matches no key: the query is complete with no item.
			b.instances[slot] = {
				ran: true,
				found: true,
				computed: b.op.computes.map(() => ({ rows: [] })),
				result: b.op.includeInResult
					? { outcome: "ok", count: 0, scannedCount: 0, items: [] }
					: ({ outcome: "ok", count: 0 } as GraphQueryResult),
			};
			return;
		}
		const index = op.op === "query" ? op.index : undefined;
		pending.push({
			op: b.op,
			element,
			read: { ...bound.read, opIndex: pending.length } as GraphStepRead,
			client: index === undefined ? this.#ctx.partitions : this.#ctx.gsi(index),
			gsi: index !== undefined,
			keys: bound.keys,
		});
	}

	/** Sends the reads of one wave: one fan-out for each shard group, and each deferred query. */
	async #runSteps(pending: PendingRead[], building: Building[]): Promise<void> {
		if (pending.length === 0) {
			return;
		}
		const byOp = new Map(building.map((b) => [b.op.name, b]));
		const groups = new Map<PartitionClient, PendingRead[]>();
		for (const read of pending) {
			const group = groups.get(read.client) ?? [];
			group.push(read);
			groups.set(read.client, group);
		}
		const answered = await Promise.all(
			[...groups].map(async ([client, reads]) => {
				const spans = reads.map(({ read }) =>
					itemSpan({ hashKey: read.hashKey, sortKey: read.kind === "get" ? read.sortKey : (read.interval.lower?.value ?? NO_SORT_KEY) }),
				);
				return await client.fanOut(
					"apiGraphGetStep",
					spans,
					(at): GraphStepRequest => ({
						items: at.map((i) => reads[i].read),
						maxResponseBytes: MAX_PAYLOAD_BYTES_PER_BATCH,
					}),
				);
			}),
		);
		const deferred: PendingRead[] = [];
		for (const parts of answered) {
			this.#stats.stepRpcs += parts.length;
			for (const part of parts) {
				this.#takePart(part, pending, byOp, deferred);
			}
		}
		await Promise.all(deferred.map((read) => this.#runDeferredQuery(read, byOp.get(read.op.name)!)));
	}

	/** Joins one step answer. The first failure fails the graph. */
	#takePart(
		part: FokosFanOutPart<FokosDBPolicy, GraphStepRequest, GraphStepResponse>,
		pending: PendingRead[],
		byOp: Map<string, Building>,
		deferred: PendingRead[],
	): void {
		if (part.status === "rejected") {
			const first = pending[part.request.items[0].opIndex];
			throw this.#fail(part.reason, first.op.name, first.element);
		}
		const { value, routing } = part.value;
		const answer = answerMeta(value.partitions, routing);
		this.#forwardCount += answer.forwardCount;
		const indexes = answer.partitions.map((entry) => this.#join.add(entry));
		const at = (partitionIndex: number | undefined) => (partitionIndex === undefined ? undefined : indexes[partitionIndex]);
		for (const failure of value.failed) {
			if (failure.code === "response_too_large" && failure.error === undefined) {
				for (const opIndex of failure.opIndexes) {
					const read = pending[opIndex];
					this.#slot(byOp, read, { ran: false, result: { outcome: "unprocessed", code: "response_too_large" } });
				}
				continue;
			}
			const first = pending[failure.opIndexes[0]];
			invariant(failure.error !== undefined, "fokos/graph: a step failure has no error");
			throw this.#fail(FokosError.fromWire(failure.error), first.op.name, first.element);
		}
		for (const entry of value.answers) {
			const read = pending[entry.opIndex];
			this.#stats.bytesRead += entry.bytes;
			if (entry.kind === "deferred") {
				deferred.push(read);
				continue;
			}
			this.#slot(byOp, read, this.#instanceOf(read, entry, at(entry.partitionIndex)!));
		}
	}

	#slot(byOp: Map<string, Building>, read: PendingRead, instance: Instance): void {
		byOp.get(read.op.name)!.instances[read.element ?? 0] = instance;
	}

	#instanceOf(read: PendingRead, entry: Exclude<GraphStepAnswer, { kind: "deferred" }>, partitionIndex: number): Instance {
		const { op, includeInResult, name } = read.op;
		const computed = entry.computed ?? [];
		if (entry.kind === "get") {
			if (!entry.found && op.op === "get" && op.onNotFound === "fail") {
				throw this.#fail(graphError("graph_item_not_found", name, read.element, "the item is absent"), name, read.element);
			}
			const count = entry.found ? 1 : 0;
			this.#stats.itemsRead += count;
			if (!includeInResult) {
				return { ran: true, found: entry.found, computed, result: { outcome: "ok", count } as GraphGetResult };
			}
			let item: ReadResultItem | undefined;
			if (entry.item !== undefined) {
				const itemOf = entry.item;
				item = this.#decode(name, read.element, () => this.#ctx.decodeItem(itemOf, this.#names.get(name), read.keys));
			}
			return {
				ran: true,
				found: entry.found,
				computed,
				result: { outcome: "ok", count, partitionIndex, ...(item === undefined ? {} : { item }) },
			};
		}
		this.#stats.itemsRead += entry.count;
		if (!includeInResult) {
			return { ran: true, found: true, computed, result: { outcome: "ok", count: entry.count } as GraphQueryResult };
		}
		const items = this.#decode(name, read.element, () => this.#ctx.decodeQueryItems(entry.items, this.#names.get(name) ?? null, read.gsi));
		return { ran: true, found: true, computed, result: { outcome: "ok", count: entry.count, scannedCount: entry.scannedCount, items } };
	}

	#decode<T>(op: string, index: number | null, fn: () => T): T {
		try {
			return fn();
		} catch (e) {
			throw this.#fail(e, op, index);
		}
	}

	/**
	 * A query that the partition did not own as a whole. The Worker reads it with `apiQueryItems`, which
	 * walks the range tree, page by page, until the limit or the end of the interval. A query that does
	 * not fit in `MAX_PAYLOAD_BYTES_PER_BATCH` is `unprocessed` with `response_too_large`.
	 */
	async #runDeferredQuery(pending: PendingRead, b: Building): Promise<void> {
		const read = pending.read;
		invariant(read.kind === "query", "fokos/graph: only a query is deferred");
		const { client } = pending;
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
				throw this.#fail(e, pending.op.name, pending.element);
			}
			this.#stats.stepRpcs++;
			const { value, routing } = answer;
			const meta = answerMeta(value.partitions, routing);
			this.#forwardCount += meta.forwardCount;
			for (const entry of meta.partitions) {
				this.#join.add(entry);
			}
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
				b.instances[pending.element ?? 0] = { ran: false, result: { outcome: "unprocessed", code: "response_too_large" } };
				return;
			}
			cursor = value.nextCursor;
		}
		this.#stats.bytesRead += bytes;
		const computed: GraphComputed[] = rows.map((r) => ({ rows: r }));
		const instance = this.#instanceOf(
			pending,
			{ kind: "query", opIndex: read.opIndex, partitionIndex: 0, bytes, items, count, scannedCount, computed },
			0,
		);
		b.instances[pending.element ?? 0] = instance;
	}

	/** Binds the items of a `transactGet`. Any item that does not bind decides for the whole operation. */
	#prepareTransact(planned: PlannedOp): Bound<TransactGetItemKey[]> {
		const fromParents = this.#fromParents(planned);
		if (fromParents !== null) {
			return { notRun: fromParents };
		}
		const { op } = planned;
		invariant(op.op === "transactGet", "fokos/graph: not a transactGet");
		if (planned.skip !== undefined && rowsOf(this.#itemComputed(planned.skip.parent)[planned.skip.request])[0].skip) {
			return { notRun: skipped("skip_if") };
		}
		const cell = (ref: GraphSourceRef) => this.#itemCell(ref);
		const items: TransactGetItemKey[] = [];
		for (const [i, item] of planned.transactItems!.entries()) {
			const hashKey = this.#bind(planned, null, bindValue(item.hashKey, cell), `items[${i}].hashKey`);
			if ("notRun" in hashKey) {
				return hashKey;
			}
			let sortKey: SortKey | undefined;
			if (item.sortKey !== undefined) {
				const bound = this.#bind(planned, null, bindValue(item.sortKey, cell), `items[${i}].sortKey`);
				if ("notRun" in bound) {
					return bound;
				}
				sortKey = bound.ok;
			}
			const projection = op.items[i].projection;
			items.push({
				hashKey: hashKey.ok,
				...(sortKey === undefined ? {} : { sortKey }),
				...(projection === undefined ? {} : { projection }),
			});
		}
		return { ok: items };
	}

	async #runTransact(planned: PlannedOp, items: TransactGetItemKey[]): Promise<void> {
		let res: TransactGetItemsResult;
		try {
			res = await this.#ctx.transactGet(items);
		} catch (e) {
			const err = FokosError.wrap(e);
			// The error of `transactGetItems` has the `meta` of its own answers: the graph adds them.
			const own = (err as { meta?: FokosMeta }).meta;
			if (own !== undefined) {
				this.#addMeta(own);
				delete (err as { meta?: FokosMeta }).meta;
			}
			throw this.#fail(err, planned.name, null);
		}
		const indexes = this.#addMeta(res.meta);
		const count = res.items.filter((item) => item.item !== undefined).length;
		this.#stats.itemsRead += count;
		this.#stats.stepRpcs++;
		const result: GraphResult = planned.includeInResult
			? { outcome: "ok", count, items: res.items.map((item) => ({ ...item, partitionIndex: indexes[item.partitionIndex] })) }
			: { outcome: "ok", count };
		this.#states.set(planned.name, { result, instances: null });
	}

	#addMeta(meta: FokosMeta): number[] {
		this.#forwardCount += meta.forwardCount;
		return meta.partitions.map((entry) => this.#join.add(entry));
	}

	/** Records the state of an operation whose instances all have an answer. */
	#complete(b: Building): void {
		const instances = b.instances.map((instance, i) => {
			invariant(instance !== undefined, `fokos/graph: element ${i} of operation "${b.op.name}" has no answer`);
			return instance;
		});
		if (b.op.each === undefined) {
			this.#states.set(b.op.name, { result: instances[0].result, instances });
			return;
		}
		const count = instances.reduce((sum, instance) => sum + (instance.result.outcome === "ok" ? instance.result.count : 0), 0);
		const result = (
			b.op.includeInResult ? { outcome: "ok", count, elements: instances.map((instance) => instance.result) } : { outcome: "ok", count }
		) as GraphResult;
		this.#states.set(b.op.name, { result, instances });
	}
}

/** Runs a graph. */
export async function runGraph(ctx: GraphExecutorContext, opts: GraphGetItemsOptions): Promise<GraphGetItemsResult> {
	return await new GraphExecutor(ctx, opts).run();
}
