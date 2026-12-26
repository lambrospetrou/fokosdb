// The checker of a concurrent history: is there an order of the operations that explains every answer?
//
// The input is the record of a run: when each operation started, when it got its answer, and what the
// answer says about each key. The checker looks for an order that agrees with real time and with every
// answer. It does these searches:
//
//   1. One for each key, with all the operations. This is linearizability.
//   2. One for all the keys together, without the plain reads. This is strict serializability. Plain reads
//      give no snapshot of a transaction: one can see a key after the commit, and the next one a key before it.
//
// The search is the one of Wing and Gong (https://doi.org/10.1006/jpdc.1993.1015), with a memo of the
// states that it visited.
//
// This module is pure, so it can also run in Node.js over a history that a failure printed.
import { isDeepStrictEqual } from "node:util";

/** The data of an item. It is flat, so an update is a merge of the fields. */
export type Document = { readonly [field: string]: string | number };

/**
 * What an operation says about one key. A condition is an `exists` step before the write, and so is the
 * answer that a delete found an item. An old image that a write returned is a `read` step before it.
 * `version` is the version that the answer reported. It is absent when the answer did not report one.
 */
export type Step =
	| { type: "read"; key: string; item: { data: Document; version: number } | null }
	| { type: "exists"; key: string; exists: boolean }
	| { type: "put"; key: string; data: Document; version?: number }
	| { type: "update"; key: string; set: Document; version?: number }
	| { type: "delete"; key: string };

/**
 * One operation of a history. All its steps occur at one moment, in their order. The parts of a call
 * that is not atomic, for example the items of a batch, are different operations with the same times.
 *
 * An operation that applied nothing and says nothing about a key is not in the history.
 */
export type Operation = {
	name: string;
	/** `start` and `end` are numbers of one clock. An operation comes before each one that starts after its end. */
	start: number;
	/** The time of the answer. An `unknown` write can apply at any time after its start, or never. */
	end: number | "unknown";
	steps: readonly Step[];
	/** True for a read that gives no snapshot of a transaction. */
	plainRead?: boolean;
};

/**
 * One key of the state. `data` is `null` when the item does not exist, and `version` is then the version of
 * the delete. A new item starts above it, at a version that the checker cannot know. Thus `version` is only
 * a lower bound until an answer reports the version (`exact`).
 */
type Cell = { data: Document | null; version: number; exact: boolean };

/** The cell after an answer reported its version, or `null` when the cell cannot have that version. */
function withVersion(cell: Cell, reported: number): Cell | null {
	const agrees = cell.exact ? reported === cell.version : reported >= cell.version;
	return agrees ? { ...cell, version: reported, exact: true } : null;
}

function written(cell: Cell, data: Document, reported: number | undefined): Cell | null {
	const next = { ...cell, data, version: cell.version + 1 };
	return reported === undefined ? next : withVersion(next, reported);
}

/** The cell after the step, or `null` when the step does not agree with the cell. */
function applyStep(cell: Cell, step: Step): Cell | null {
	switch (step.type) {
		case "read":
			if (step.item === null || cell.data === null) {
				return step.item === cell.data ? cell : null;
			}
			return isDeepStrictEqual(step.item.data, cell.data) ? withVersion(cell, step.item.version) : null;
		case "exists":
			return step.exists === (cell.data !== null) ? cell : null;
		case "put":
			return written(cell, step.data, step.version);
		case "update":
			return written(cell, { ...cell.data, ...step.set }, step.version);
		case "delete":
			return cell.data === null ? cell : { data: null, version: cell.version + 1, exact: false };
	}
}

type State = ReadonlyMap<string, Cell>;

/** The state after the operation, or `null` when a step does not agree. */
function applyOperation(state: State, { steps }: Operation): State | null {
	const next = new Map(state);
	for (const step of steps) {
		const cell = applyStep(next.get(step.key)!, step);
		if (cell === null) {
			return null;
		}
		next.set(step.key, cell);
	}
	return next;
}

/** Looks for an order of the operations, and visits at most `maxStates` states. It returns why it found none. */
function search(history: readonly Operation[], maxStates: number): string | undefined {
	const visited = new Set<string>();
	let longest = { count: -1, next: [] as Operation[] };

	/** True when some order of the operations `left` continues from `state`. They are indexes of `history`. */
	const canContinue = (left: readonly number[], state: State): boolean => {
		if (left.every((i) => history[i].end === "unknown")) {
			return true;
		}
		const id = `${left.join()} ${JSON.stringify([...state.values()])}`;
		if (visited.has(id) || visited.size === maxStates) {
			return false;
		}
		visited.add(id);

		// An operation that starts after another one ended must wait for it.
		const firstEnd = Math.min(...left.map((i) => history[i].end).filter((end) => end !== "unknown"));
		const candidates = left.filter((i) => history[i].start <= firstEnd);
		if (history.length - left.length > longest.count) {
			longest = { count: history.length - left.length, next: candidates.map((i) => history[i]) };
		}
		return candidates.some((i) => {
			const after = applyOperation(state, history[i]);
			const others = left.filter((other) => other !== i);
			return after !== null && canContinue(others, after);
		});
	};

	const keys = new Set(history.flatMap((op) => op.steps.map((step) => step.key)));
	const empty: State = new Map([...keys].map((key) => [key, { data: null, version: 0, exact: false }]));
	if (canContinue([...history.keys()], empty)) {
		return undefined;
	}
	const reason =
		visited.size === maxStates ? `the search stopped at ${maxStates} states, so it has no result` : "no order explains the answers";
	const next = longest.next.map((op) => `\n  ${JSON.stringify(op)}`).join("");
	return `${reason}. The longest order has ${longest.count} of ${history.length} operations, and stops before these:${next}`;
}

/**
 * Checks the history of a run that started with no items. It returns the searches that found no order, so an
 * order explains the history when the list is empty. A search that stops at `maxStates` is in the list too.
 */
export function checkHistory(history: readonly Operation[], maxStates = 1_000_000): string[] {
	const violations: string[] = [];
	const check = (name: string, ops: readonly Operation[]) => {
		const violation = search(ops, maxStates);
		if (violation !== undefined) {
			violations.push(`${name}: ${violation}`);
		}
	};
	for (const key of new Set(history.flatMap((op) => op.steps.map((step) => step.key)))) {
		const ofKey = history
			.map((op) => ({ ...op, steps: op.steps.filter((step) => step.key === key) }))
			.filter(({ steps }) => steps.length > 0);
		check(`key ${key}`, ofKey);
	}
	const withoutPlainReads = history.filter((op) => !op.plainRead);
	check("all keys", withoutPlainReads);
	return violations;
}
