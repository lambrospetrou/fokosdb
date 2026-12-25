/**
 * The executor of `graphGetItems`. It runs the graph in waves: it sends every read whose keys are known,
 * waits for the answers, takes the keys of the next reads from them, and starts again. One wave sends at
 * most one step to each partition.
 */
import type { GraphReadAnswer, GraphStepOp, GraphStepRead, GraphStepRequest, GraphStepResponse } from "../protocol/fokosdb/graph.js";
import type { FokosMeta } from "../protocol/fokosdb/meta.js";
import type { FokosDBLimits, FokosDBPolicy } from "../protocol/fokosdb/policy.js";
import type { PartitionOps } from "../server/do-partition.js";
import type { FokosCallResult, FokosRetryPolicy, FokosShardingClient } from "../sharding/client.js";
import type { FokosSpan } from "../sharding/runtime-types.js";
import { itemSpan } from "../sharding/storage-position.js";
import { FokosError } from "../shared/errors.js";
import {
	bindGraphNode,
	countOf,
	graphResultOf,
	readStateOf,
	type GraphOpState,
	type GraphReadRequest,
	type GraphReadState,
} from "../shared/graph/bind.js";
import { nameGraphOp, planGraph, type GraphNode, type GraphReadPlan } from "../shared/graph/plan.js";
import type { GraphGetItemsOptions, GraphGetItemsResult } from "../shared/graph/types.js";
import invariant from "../shared/invariant.js";
import { answerMeta, PartitionMetaJoin } from "../shared/partition-meta.js";
import { sortKeyStorageInterval } from "../shared/query/sort-key-interval.js";
import type { TransactGetItemKey, TransactGetItemsResult } from "../shared/transaction-api-types.js";

type PartitionsClient = FokosShardingClient<FokosDBPolicy, PartitionOps>;

export type GraphExecutorDeps = {
	limits: FokosDBLimits;
	/** The client of a GSI, or of the base table when `index` is absent. */
	partitions: (index: string | undefined) => PartitionsClient;
	/** A new retry policy of a read. */
	retryPolicy: () => FokosRetryPolicy;
	transactGetItems: (items: TransactGetItemKey[]) => Promise<TransactGetItemsResult>;
	/** The public error of `e`, with the `meta` of the answers so far. */
	errorWithMeta: (e: unknown, soFar: FokosMeta) => FokosError;
};

/** One read of a wave. Its answer goes to `reads[index]`. */
type WaveRead = {
	node: Exclude<GraphNode, { kind: "transactGet" }>;
	request: GraphReadRequest;
	reads: GraphReadState[];
	index: number;
};

export async function executeGraph(opts: GraphGetItemsOptions, deps: GraphExecutorDeps): Promise<GraphGetItemsResult> {
	const nodes = planGraph(opts.ops, deps.limits);
	const run = new GraphRun(deps);
	const states = new Map<string, GraphOpState>();
	let waiting = nodes;
	let waves = 0;
	while (waiting.length > 0) {
		// A node comes after its dependencies, so a node that needs no call can make a later node of the
		// same pass ready.
		const pending = new Map<string, GraphOpState>();
		const reads: WaveRead[] = [];
		const calls: Array<() => Promise<void>> = [];
		waiting = waiting.filter((node) => {
			if (!node.deps.every((dep) => states.has(dep))) {
				return true;
			}
			const binding = run.guard(() => bindGraphNode(node, states, deps.limits));
			if ("outcome" in binding) {
				states.set(node.name, binding);
				return false;
			}
			if (binding.kind === "transactGet") {
				calls.push(async () => {
					pending.set(node.name, { reads: [await run.transactGet(node, binding.items)] });
				});
				return false;
			}
			invariant(node.kind !== "transactGet", "fokos/graphGetItems: a transactGet has no reads of a step");
			const before = reads.length;
			// A read that needs a call keeps its place in the list, and its answer replaces it.
			const list = binding.reads as GraphReadState[];
			for (const [index, read] of binding.reads.entries()) {
				if (!("outcome" in read)) {
					reads.push({ node, request: read, reads: list, index });
				}
			}
			(reads.length === before ? states : pending).set(node.name, { reads: list });
			return false;
		});
		for (const [index, group] of groupByIndex(reads)) {
			calls.push(...run.steps(deps.partitions(index), group));
		}
		if (calls.length === 0) {
			invariant(pending.size === 0 && waiting.length === 0, "fokos/graphGetItems: no read of the graph is ready");
			break;
		}
		waves++;
		// The first failure ends the graph. The answers that are still in flight have no use.
		await Promise.all(calls.map(async (call) => await call())).catch((e: unknown) => {
			run.failed = true;
			throw e;
		});
		for (const [name, state] of pending) {
			states.set(name, state);
		}
	}
	const results = Object.fromEntries(nodes.map((node) => [node.name, graphResultOf(node, states.get(node.name)!)]));
	let itemsRead = 0;
	for (const state of states.values()) {
		itemsRead += "reads" in state ? countOf(state.reads) : 0;
	}
	return {
		results: results as GraphGetItemsResult["results"],
		stats: { waves, stepRpcs: run.stepRpcs, itemsRead, bytesRead: run.bytesRead },
		meta: run.meta(),
	};
}

/** The reads of each shard group: of each GSI, and of the base table. */
function groupByIndex(reads: readonly WaveRead[]): Map<string | undefined, WaveRead[]> {
	const groups = new Map<string | undefined, WaveRead[]>();
	for (const read of reads) {
		const plan = read.node.read;
		const index = plan.op === "query" ? plan.index : undefined;
		const group = groups.get(index);
		if (group) {
			group.push(read);
		} else {
			groups.set(index, [read]);
		}
	}
	return groups;
}

/** The calls of one graph, and the counts and the `meta` of their answers. */
class GraphRun {
	stepRpcs = 0;
	bytesRead = 0;
	/** True after the first failure. No step retries after it. */
	failed = false;
	readonly #deps: GraphExecutorDeps;
	readonly #join = new PartitionMetaJoin();
	#forwardCount = 0;

	constructor(deps: GraphExecutorDeps) {
		this.#deps = deps;
	}

	/** A copy, because an answer that arrives after a failure still changes the joined list. */
	meta(): FokosMeta {
		return { forwardCount: this.#forwardCount, partitions: [...this.#join.partitions] };
	}

	/** Gives an error of `fn` the `meta` of the answers so far. */
	guard<T>(fn: () => T): T {
		try {
			return fn();
		} catch (e) {
			throw this.#deps.errorWithMeta(e, this.meta());
		}
	}

	/** Joins the `meta` of an answer, and returns the new index of each of its partitions. */
	#joinMeta(meta: FokosMeta): number[] {
		this.#forwardCount += meta.forwardCount;
		return meta.partitions.map((entry) => this.#join.add(entry));
	}

	async transactGet(node: GraphNode, items: TransactGetItemKey[]): Promise<GraphReadState> {
		let answer: TransactGetItemsResult;
		try {
			answer = await this.#deps.transactGetItems(items);
		} catch (e) {
			// The error can have the entries of the partitions that answered.
			const own = (e as { meta?: FokosMeta } | null)?.meta;
			if (own !== undefined) {
				this.#joinMeta(own);
			}
			throw nameGraphOp(this.#deps.errorWithMeta(e, this.meta()), node.name);
		}
		const indexes = this.#joinMeta(answer.meta);
		const results = answer.items.map((item) => ({ ...item, partitionIndex: indexes[item.partitionIndex] }));
		const count = results.reduce((sum, { item }) => sum + (item === undefined ? 0 : 1), 0);
		return { outcome: "ok", count, rows: [], result: { outcome: "ok", count, items: results } };
	}

	/** The calls of the reads of one shard group: one step to each partition. Each call stores the state of its reads. */
	steps(partitions: PartitionsClient, reads: readonly WaveRead[]): Array<() => Promise<void>> {
		const spans = reads.map(
			({ request }): FokosSpan =>
				"interval" in request
					? { kind: "interval", interval: sortKeyStorageInterval(partitions.routingHashOf(request.hk), request.hk, request.interval) }
					: itemSpan({ hashKey: request.hk, sortKey: request.sk }),
		);
		return partitions.plan(spans).map(({ ctx, footprintIndexes }) => async () => {
			const request = stepRequest(reads, footprintIndexes);
			let answer: FokosCallResult<GraphStepResponse>;
			try {
				// Each step has its own retry policy, so the faults of one partition do not use the attempts of another.
				answer = await partitions.send("apiGraphGetStep", ctx, request, { retry: this.#retryPolicy() });
			} catch (e) {
				throw this.#stepError(e, reads, request);
			}
			const { value, routing, clientRpcs } = answer;
			this.stepRpcs += clientRpcs;
			const indexes = this.#joinMeta(answerMeta(value.partitions, routing));
			for (const read of value.reads) {
				this.bytesRead += read.bytes;
				this.#settle(reads[read.readIndex], read, indexes);
			}
		});
	}

	#retryPolicy(): FokosRetryPolicy {
		const policy = this.#deps.retryPolicy();
		return { ...policy, shouldRetry: (err, nextAttempt) => !this.failed && policy.shouldRetry(err, nextAttempt) };
	}

	#settle({ node, request, reads, index }: WaveRead, answer: GraphReadAnswer, indexes: readonly number[]): void {
		try {
			reads[index] = readStateOf(node.read, request, answer, (i) => indexes[i]);
		} catch (e) {
			throw this.#deps.errorWithMeta(nameGraphOp(e, node.name, elementIndex(node, index)), this.meta());
		}
	}

	/** The error of a step names the operation of the read that failed. An error of the whole call names its first read. */
	#stepError(e: unknown, reads: readonly WaveRead[], request: GraphStepRequest): FokosError {
		const err = this.#deps.errorWithMeta(e, this.meta());
		const { readIndex } = err.attributes;
		delete err.attributes.readIndex;
		const { node, index } = reads[typeof readIndex === "number" ? readIndex : request.reads[0].readIndex];
		return nameGraphOp(err, node.name, elementIndex(node, index));
	}
}

function elementIndex(node: GraphNode, index: number): number | undefined {
	return node.kind === "forEach" ? index : undefined;
}

/** The step of one partition: its reads, and the operations of those reads. */
function stepRequest(reads: readonly WaveRead[], at: readonly number[]): GraphStepRequest {
	const ops: GraphStepOp[] = [];
	const opIndexes = new Map<GraphReadPlan, number>();
	const stepReads = at.map((readIndex): GraphStepRead => {
		const { node, request } = reads[readIndex];
		let op = opIndexes.get(node.read);
		if (op === undefined) {
			op = ops.push(node.read.step) - 1;
			opIndexes.set(node.read, op);
		}
		const read = { readIndex, op, hashKey: request.hk };
		return "interval" in request ? { ...read, interval: request.interval } : { ...read, sortKey: request.sk };
	});
	return { ops, reads: stepReads };
}
