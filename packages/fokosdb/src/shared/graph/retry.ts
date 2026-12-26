/**
 * What failed in a graph that ended, and the graph that reads it again. This module does no I/O.
 */
import type { HashKey } from "../../protocol/fokosdb/items.js";
import type { GraphValue } from "../../protocol/fokosdb/graph.js";
import type { GraphOpState, GraphReadOk, GraphReadState } from "./bind.js";
import { mapKeys, type GraphNode } from "./plan.js";
import type { FromValue, GraphFailure, GraphGetItemsOptions, GraphOp } from "./types.js";

type States = ReadonlyMap<string, GraphOpState>;

/** Each operation that failed, and each element of a `forEach` that failed. */
export function graphFailures(nodes: readonly GraphNode[], states: States): GraphFailure[] {
	const failures: GraphFailure[] = [];
	for (const { name, kind } of nodes) {
		const add = (read: GraphReadState, index?: number) => {
			if (read.outcome === "unprocessed" || read.outcome === "rejected") {
				const { error_id: _errorId, ...failure } = read;
				failures.push({ op: name, ...(index === undefined ? {} : { index }), ...failure });
			}
		};
		const state = states.get(name)!;
		if ("outcome" in state) {
			add(state);
		} else {
			state.reads.forEach((read, index) => add(read, kind === "forEach" ? index : undefined));
		}
	}
	return failures;
}

/**
 * The graph of the operations with an `unprocessed` failure. A value from an operation that is not in the
 * graph is a literal.
 *
 * A `forEach` and its `from` are always in the graph together. The elements of a `forEach` have no literal
 * form, and the positions of its results refer to the items of one read of `from`.
 */
export function retryGraphOf(
	opts: GraphGetItemsOptions,
	nodes: readonly GraphNode[],
	states: States,
	failures: readonly GraphFailure[],
): GraphGetItemsOptions | undefined {
	const names = new Set(failures.filter(({ outcome }) => outcome === "unprocessed").map(({ op }) => op));
	if (names.size === 0) {
		return undefined;
	}
	for (let size = 0; size < names.size; ) {
		size = names.size;
		for (const node of nodes) {
			// A `forEach` that is skipped or rejected has no elements.
			if (node.kind === "forEach" && (names.has(node.name) || (names.has(node.from) && "reads" in states.get(node.name)!))) {
				names.add(node.name).add(node.from);
			}
		}
	}
	const ops = nodes
		.filter(({ name }) => names.has(name))
		.map((node): [string, GraphOp] => [node.name, retryOp(opts.ops[node.name], node, names, states)]);
	return { ...opts, ops: Object.fromEntries(ops) };
}

function retryOp(op: GraphOp, node: GraphNode, names: ReadonlySet<string>, states: States): GraphOp {
	const kept: GraphOp = { ...op };
	if (kept.skipIf !== undefined && !names.has(kept.skipIf.from)) {
		// It was false, because a skipped operation has no retry.
		delete kept.skipIf;
	}
	if (kept.op === "forEach" || node.kind === "forEach") {
		// The values of a `forEach` come from its elements.
		return kept;
	}
	const planned: GraphValue[] = [];
	for (const read of node.kind === "transactGet" ? node.items : [node.read]) {
		mapKeys(read, (value: GraphValue) => {
			planned.push(value);
			return value;
		});
	}
	// `planned` has the values of the operation in the order of `mapKeys`. The operation was bound with each
	// value of an operation that completed, so the value is a valid key.
	let next = 0;
	const literalOf = (value: HashKey | FromValue): HashKey | FromValue => {
		const cell = planned[next++];
		if ("literal" in cell || names.has(cell.from!)) {
			return value;
		}
		const { reads } = states.get(cell.from!) as { reads: GraphReadOk[] };
		return reads[0].rows[0][cell.column] as HashKey;
	};
	return kept.op === "transactGet" ? { ...kept, items: kept.items.map((item) => mapKeys(item, literalOf)) } : mapKeys(kept, literalOf);
}
