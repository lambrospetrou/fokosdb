/**
 * The executor of `graphGetItems`. It sends each read when its keys are known, takes the keys of the next
 * reads from the answer, and starts again. The reads that are ready at one time go out together, in one
 * step for each partition. A step also carries the operations that depend on its
 * reads, and the partition answers the reads of them that it owns. The executor sends the other ones.
 */
import type {
	GraphQueryPiece,
	GraphReadData,
	GraphReadKeys,
	GraphStepNode,
	GraphStepRead,
	GraphStepRequest,
	GraphStepResponse,
} from "../protocol/fokosdb/graph.js";
import type { SkInterval } from "../protocol/fokosdb/items.js";
import type { FokosMeta } from "../protocol/fokosdb/meta.js";
import type { FokosDBLimits, FokosDBPolicy } from "../protocol/fokosdb/policy.js";
import type { PartitionOps } from "../server/do-partition.js";
import {
	dropCallCost,
	type FokosCallCost,
	type FokosCallResult,
	type FokosRetryPolicy,
	type FokosShardingClient,
} from "../sharding/client.js";
import { classifyBatchFailure } from "../shared/batch-failure.js";
import { FokosError } from "../shared/errors.js";
import {
	bindGraphNode,
	countOf,
	graphReadSpan,
	graphResultOf,
	listOf,
	readStateOf,
	stepNodeOf,
	type GraphOpState,
	type GraphReadState,
} from "../shared/graph/bind.js";
import { nameGraphOp, planGraph, type GraphNode, type GraphReadNode, type GraphTransactGetNode } from "../shared/graph/plan.js";
import { graphFailures, retryGraphOf } from "../shared/graph/retry.js";
import type { GraphGetItemsOptions, GraphGetItemsResult, GraphNotRun } from "../shared/graph/types.js";
import invariant from "../shared/invariant.js";
import { answerMeta, PartitionMetaJoin } from "../shared/partition-meta.js";
import { clipToChildRange } from "../shared/query/sk-interval.js";
import type { TransactGetItemKey, TransactGetItemsResult } from "../shared/transaction-api-types.js";

type PartitionsClient = FokosShardingClient<FokosDBPolicy, PartitionOps>;

export type GraphExecutorDeps = {
	limits: FokosDBLimits;
	/** False: a step carries only its reads, and the executor sends every read. */
	localContinuation: boolean;
	/** The client of a GSI, or of the base table when `index` is absent. */
	partitions: (index: string | undefined) => PartitionsClient;
	/** A new retry policy of a read. */
	retryPolicy: () => FokosRetryPolicy;
	transactGetItems: (items: TransactGetItemKey[]) => Promise<TransactGetItemsResult>;
	/** The public error of `e`, with the `meta` of the answers so far. */
	errorWithMeta: (e: unknown, soFar: FokosMeta) => FokosError;
};

/**
 * The reads of one operation. `left` counts the reads with no answer. `visits` has the visit that answered each
 * read, at the same index. `depth` is the longest chain of calls that its answers waited for.
 */
type OpenOp = { node: GraphReadNode; reads: GraphReadState[]; visits: PartitionVisit[]; left: number; depth: number };

/**
 * One read to send, in the call at `depth` of a chain. Its answer goes to `op.reads[index]`. `found` is present
 * for the rest of a query with a limit: the pieces of its earlier calls.
 */
type PendingRead = { op: OpenOp; keys: GraphReadKeys; index: number; depth: number; found?: readonly GraphQueryPiece[] };

/**
 * One partition in one step: its index in `meta`, and the answers of the reads that it continued with, by
 * `localIdOf`. The partition read all its answers of the step at one time.
 */
type PartitionVisit = { metaIndex: number; local: Map<string, GraphReadData> };

/** One text for each different read of an operation. */
function localIdOf(node: string, keys: GraphReadKeys): string {
	const boundOf = (bound: SkInterval["lower"]) => (bound === undefined ? "" : `${bound.inclusive}${bound.value.toHex()}`);
	const sortKeys = "interval" in keys ? `${boundOf(keys.interval.lower)},${boundOf(keys.interval.upper)}` : keys.sortKey.toHex();
	return `${keys.hashKey.toHex()},${sortKeys},${node}`;
}

export async function executeGraph(opts: GraphGetItemsOptions, deps: GraphExecutorDeps): Promise<GraphGetItemsResult> {
	return await new GraphRun(opts, deps).run();
}

class GraphRun {
	readonly #opts: GraphGetItemsOptions;
	readonly #deps: GraphExecutorDeps;
	readonly #collect: boolean;
	/** Each node comes after its dependencies. */
	readonly #nodes: readonly GraphNode[];
	/** The nodes that wait for a dependency, in the same order. */
	#waiting: readonly GraphNode[];
	readonly #states = new Map<string, GraphOpState>();
	/** The longest chain of calls that each completed operation waited for. */
	readonly #depths = new Map<string, number>();
	/** The reads that did not fit in the answer of their partition, and the rest of each query with a limit. The next calls send them. */
	#resend: PendingRead[] = [];
	readonly #opened = new Map<string, OpenOp>();
	readonly #join = new PartitionMetaJoin();
	readonly #done = Promise.withResolvers<void>();
	#forwardCount = 0;
	#stepRpcs = 0;
	#localReads = 0;
	#bytesRead = 0;
	#calls = 0;
	#scheduled = false;
	/** True after an error that ends the graph: no new call starts, and no step retries. */
	#failed = false;

	constructor(opts: GraphGetItemsOptions, deps: GraphExecutorDeps) {
		this.#opts = opts;
		this.#deps = deps;
		this.#collect = opts.onFailure === "collect";
		this.#nodes = planGraph(opts.ops, deps.limits);
		this.#waiting = this.#nodes;
	}

	async run(): Promise<GraphGetItemsResult> {
		this.#advance();
		await this.#done.promise;
		let itemsRead = 0;
		for (const state of this.#states.values()) {
			itemsRead += "reads" in state ? countOf(state.reads) : 0;
		}
		const results = Object.fromEntries(this.#nodes.map((node) => [node.name, graphResultOf(node, this.#states.get(node.name)!)]));
		const failures = graphFailures(this.#nodes, this.#states);
		const retry = retryGraphOf(this.#opts, this.#nodes, this.#states, failures);
		return {
			results: results as GraphGetItemsResult["results"],
			complete: failures.length === 0,
			failures,
			...(retry === undefined ? {} : { retry }),
			stats: {
				waves: Math.max(0, ...this.#depths.values()),
				stepRpcs: this.#stepRpcs,
				itemsRead,
				localReads: this.#localReads,
				bytesRead: this.#bytesRead,
			},
			meta: this.#meta(),
		};
	}

	/** Binds each node whose dependencies completed, and starts the calls of its reads and of the reads in `#resend`. */
	#advance(): void {
		const pending = this.#resend;
		this.#resend = [];
		const snapshots: Array<{ node: GraphTransactGetNode; items: TransactGetItemKey[]; depth: number }> = [];
		// A node comes after its dependencies, so a node that needs no call can make a later node of the
		// same pass ready.
		this.#waiting = this.#waiting.filter((node) => {
			if (!node.deps.every((dep) => this.#states.has(dep))) {
				return true;
			}
			const depth = Math.max(0, ...node.deps.map((dep) => this.#depths.get(dep)!));
			const binding = bindGraphNode(node, this.#states, this.#deps.limits, (e, index) => this.#fail(e, node, index));
			if ("outcome" in binding) {
				this.#complete(node, binding, depth);
			} else if (binding.kind === "transactGet") {
				snapshots.push({ node: node as GraphTransactGetNode, items: binding.items, depth: depth + 1 });
			} else {
				this.#open(node as GraphReadNode, binding.reads, depth, pending);
			}
			return false;
		});
		const calls = snapshots.map(({ node, items, depth }) => async () => {
			this.#complete(node, { reads: [await this.#transactGet(node, items)] }, depth);
		});
		// The reads of one shard group share the steps.
		for (const [index, reads] of Map.groupBy(pending, ({ op }) => indexOf(op.node))) {
			calls.push(...this.#steps(index, reads));
		}
		this.#calls += calls.length;
		for (const call of calls) {
			void this.#run(call);
		}
		if (this.#calls === 0) {
			invariant(this.#waiting.length === 0, "fokos/graphGetItems: no read of the graph is ready");
			this.#done.resolve();
		}
	}

	async #run(call: () => Promise<void>): Promise<void> {
		try {
			await call();
			this.#calls--;
			if (this.#scheduled || this.#failed) {
				return;
			}
			// The answers that arrive together share the next calls.
			this.#scheduled = true;
			await Promise.resolve();
			this.#scheduled = false;
			if (!this.#failed) {
				this.#advance();
			}
		} catch (e) {
			this.#failed = true;
			this.#done.reject(e);
		}
	}

	#complete(node: GraphNode, state: GraphOpState, depth: number): void {
		this.#states.set(node.name, state);
		this.#depths.set(node.name, depth);
	}

	/** Stores the states of the reads that have one or have an answer, and adds the reads to send to `pending`. */
	#open(node: GraphReadNode, bound: Array<GraphReadKeys | GraphReadState>, depth: number, pending: PendingRead[]): void {
		// A read to send keeps its place in the list, and its answer replaces it.
		const op: OpenOp = { node, reads: bound as GraphReadState[], visits: [], left: 0, depth };
		this.#opened.set(node.name, op);
		const visitsOf = this.#visitsOfItems(node);
		for (const [index, keys] of bound.entries()) {
			if ("outcome" in keys) {
				continue;
			}
			const id = localIdOf(node.name, keys);
			const visit = visitsOf(index).find(({ local }) => local.has(id));
			if (visit === undefined) {
				op.left++;
				pending.push({ op, keys, index, depth: depth + 1 });
			} else {
				this.#localReads++;
				op.reads[index] = this.#stateOf(op, index, keys, visit.local.get(id)!, visit);
			}
		}
		if (op.left === 0) {
			this.#complete(node, { reads: op.reads }, op.depth);
		}
	}

	/**
	 * The visits that gave the items of read `index` of `node`. Only these visits can have a local answer for the
	 * read: a local answer of another visit can be older than the item.
	 */
	#visitsOfItems(node: GraphReadNode): (index: number) => readonly PartitionVisit[] {
		const list = listOf(node);
		if (list === undefined) {
			const visits = node.deps.map((dep) => this.#opened.get(dep)!.visits[0]);
			return () => visits;
		}
		const { reads, visits } = this.#opened.get(list)!;
		const ofElement = reads.flatMap((read, i) => (read.outcome === "ok" ? read.rows.map(() => visits[i]) : []));
		return (index) => [ofElement[index]];
	}

	/** A copy, because an answer that arrives after a failure still changes the joined list. */
	#meta(): FokosMeta {
		return { forwardCount: this.#forwardCount, partitions: [...this.#join.partitions] };
	}

	/**
	 * What `e` does: it gives the outcome of the operation or of the element at `index`, or it throws and ends
	 * the graph. The error has the name of the operation and the `meta` of the answers so far.
	 */
	#fail(e: unknown, node: GraphNode, index?: number): GraphNotRun {
		const err = nameGraphOp(this.#deps.errorWithMeta(e, this.#meta()), node.name, index);
		if (!this.#collect) {
			throw err;
		}
		const { limitBytes, limitItems } = err.attributes;
		return {
			...classifyBatchFailure(err, { write: false, local: false }),
			...(typeof limitBytes === "number" ? { limitBytes } : {}),
			...(typeof limitItems === "number" ? { limitItems } : {}),
		};
	}

	/** Joins the `meta` of an answer, and returns the new index of each of its partitions. */
	#joinMeta(meta: FokosMeta): number[] {
		this.#forwardCount += meta.forwardCount;
		return meta.partitions.map((entry) => this.#join.add(entry));
	}

	async #transactGet(node: GraphNode, items: TransactGetItemKey[]): Promise<GraphReadState> {
		let answer: TransactGetItemsResult;
		try {
			answer = await this.#deps.transactGetItems(items);
		} catch (e) {
			// The error can have the entries of the partitions that answered.
			const own = (e as { meta?: FokosMeta } | null)?.meta;
			if (own !== undefined) {
				this.#joinMeta(own);
			}
			return this.#fail(e, node);
		}
		const indexes = this.#joinMeta(answer.meta);
		const results = answer.items.map((item) => ({ ...item, partitionIndex: indexes[item.partitionIndex] }));
		const count = results.reduce((sum, { item }) => sum + (item === undefined ? 0 : 1), 0);
		return { outcome: "ok", count, rows: [], result: { outcome: "ok", count, items: results } };
	}

	/** The calls of the reads of one shard group: one step to each partition. */
	#steps(index: string | undefined, reads: readonly PendingRead[]): Array<() => Promise<void>> {
		const partitions = this.#deps.partitions(index);
		const spans = reads.map(({ keys }) => graphReadSpan(keys, (hashKey) => partitions.routingHashOf(hashKey)));
		return partitions.plan(spans).map(({ ctx, footprintIndexes }) => {
			// The graph of the step depends on the state of now, so the request is made before any call starts.
			const request = this.#stepRequest(index, reads, footprintIndexes);
			return async () => {
				let answer: FokosCallResult<GraphStepResponse>;
				try {
					// Each step has its own retry policy, so the faults of one partition do not use the attempts of another.
					answer = await partitions.send("apiGraphGetStep", ctx, request, { retry: this.#retryPolicy() });
				} catch (e) {
					// The partition names the read that failed. An error of the whole call gets the name of its first read.
					this.#stepRpcs += (e as Partial<FokosCallCost> | null)?.clientRpcs ?? 0;
					dropCallCost(e);
					const err = FokosError.wrap(e);
					const { readIndex } = err.attributes;
					delete err.attributes.readIndex;
					const { op, index } = reads[typeof readIndex === "number" ? readIndex : request.reads[0].readIndex];
					const failure = this.#fail(err, op.node, elementIndex(op.node, index));
					for (const { readIndex } of request.reads) {
						this.#finish(reads[readIndex], failure);
					}
					return;
				}
				const { value, routing, clientRpcs } = answer;
				this.#stepRpcs += clientRpcs;
				const visits = this.#joinMeta(answerMeta(value.partitions, routing)).map(
					(metaIndex): PartitionVisit => ({ metaIndex, local: new Map() }),
				);
				for (const answer of value.local) {
					this.#bytesRead += answer.bytes;
					visits[answer.partitionIndex].local.set(localIdOf(answer.node, answer.keys), answer);
				}
				const noAnswer = new Set(footprintIndexes);
				for (const read of value.reads) {
					noAnswer.delete(read.readIndex);
					this.#bytesRead += read.bytes;
					const pending = reads[read.readIndex];
					const { op, index, keys, found = [] } = pending;
					const answer = read.kind === "query" ? { ...read, pieces: [...found, ...read.pieces] } : read;
					const rest = restOf(op.node, keys, answer);
					if (rest !== undefined) {
						this.#resend.push({ ...pending, ...rest, depth: pending.depth + 1 });
						continue;
					}
					this.#finish(pending, this.#stateOf(op, index, keys, answer, visits[read.partitionIndex]));
				}
				// Without an answer, the same step would go out again without an end.
				invariant(noAnswer.size < footprintIndexes.length, "fokos/graphGetItems: a step answers at least one read");
				for (const readIndex of noAnswer) {
					const read = reads[readIndex];
					this.#resend.push({ ...read, depth: read.depth + 1 });
				}
			};
		});
	}

	#retryPolicy(): FokosRetryPolicy {
		const policy = this.#deps.retryPolicy();
		return { ...policy, shouldRetry: (err, nextAttempt) => !this.#failed && policy.shouldRetry(err, nextAttempt) };
	}

	/** Stores the state of a read that was sent. The last one completes its operation. */
	#finish({ op, index, depth }: PendingRead, state: GraphReadState): void {
		op.reads[index] = state;
		op.depth = Math.max(op.depth, depth);
		if (--op.left === 0) {
			this.#complete(op.node, { reads: op.reads }, op.depth);
		}
	}

	#stateOf(op: OpenOp, index: number, keys: GraphReadKeys, answer: GraphReadData, visit: PartitionVisit): GraphReadState {
		op.visits[index] = visit;
		try {
			return readStateOf(op.node.read, keys, answer, visit.metaIndex);
		} catch (e) {
			return this.#fail(e, op.node, elementIndex(op.node, index));
		}
	}

	/** The step of one partition: its reads, the operations of those reads, and the graph after them. */
	#stepRequest(index: string | undefined, reads: readonly PendingRead[], at: readonly number[]): GraphStepRequest {
		const ops: Array<GraphStepRequest["ops"][number]> = [];
		const used = new Map<string, number>();
		const stepReads = at.map((readIndex): GraphStepRead => {
			const { op, keys } = reads[readIndex];
			const { name, read } = op.node;
			let opIndex = used.get(name);
			if (opIndex === undefined) {
				opIndex = ops.push({ name, ...read.step }) - 1;
				used.set(name, opIndex);
			}
			return { readIndex, op: opIndex, ...keys };
		});
		const graph = this.#deps.localContinuation ? this.#continuation(index, new Set(used.keys())) : [];
		return { ops, reads: stepReads, ...(this.#collect ? { collect: true } : {}), ...(graph.length === 0 ? {} : { graph }) };
	}

	/** The waiting operations that a partition can bind from the reads of a step. `inStep` has the names of the operations of the step. */
	#continuation(index: string | undefined, inStep: Set<string>): GraphStepNode[] {
		const nodes: GraphStepNode[] = [];
		for (const node of this.#waiting) {
			if (node.kind === "transactGet" || indexOf(node) !== index) {
				continue;
			}
			const stepNode = stepNodeOf(node, inStep, this.#states, this.#deps.limits);
			if (stepNode !== undefined) {
				inStep.add(node.name);
				nodes.push(stepNode);
			}
		}
		return nodes;
	}
}

/** The rest of a query with a limit, after an answer that ends before the limit and before the end of the interval. */
function restOf({ read }: GraphReadNode, keys: GraphReadKeys, answer: GraphReadData): Pick<PendingRead, "keys" | "found"> | undefined {
	if (answer.kind !== "query" || answer.next === undefined) {
		return undefined;
	}
	const { query } = read.step;
	invariant(query?.limit !== undefined && "interval" in keys, "fokos/graphGetItems: only a query with a limit has a rest");
	const { pieces, next } = answer;
	const interval = query.direction === "asc" ? clipToChildRange(keys.interval, next, null) : clipToChildRange(keys.interval, null, next);
	const limit = query.limit - pieces.reduce((sum, { items }) => sum + items.length, 0);
	return { keys: { ...keys, interval, limit }, found: pieces };
}

const indexOf = ({ read }: GraphReadNode): string | undefined => (read.op === "query" ? read.index : undefined);

function elementIndex(node: GraphNode, index: number): number | undefined {
	return node.kind === "forEach" ? index : undefined;
}
