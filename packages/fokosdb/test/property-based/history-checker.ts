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
// This module is pure, so that a test can use it with any driver. It must not import `cloudflare:`,
// `vitest`, or `fast-check`. A history is plain JSON, so a test can print it, and the checker gives the same
// result for the copy.

/** The data of an item. It is flat, so that two documents are equal when their fields are equal. */
export type Document = { readonly [field: string]: string | number | boolean | null };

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
	/**
	 * The time of the answer. `pending` is a write that applies, but no answer gives the time. `unknown`
	 * is a write that can apply at any time after its start, or never.
	 */
	end: number | "pending" | "unknown";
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
type State = ReadonlyMap<string, Cell>;

/** The most states that one search visits. The number of states grows with the unknown outcomes. */
const MAX_STATES = 1_000_000;

/** The document as a string that does not depend on the order of the fields. */
function canonical(data: Document | null): string {
	return data === null ? "null" : JSON.stringify(Object.entries(data).sort(([a], [b]) => (a < b ? -1 : 1)));
}

function write(cell: Cell, data: Document, reported: number | undefined): Cell | null {
	const version = cell.version + 1;
	if (reported === undefined) {
		return { data, version, exact: cell.exact };
	}
	return (cell.exact ? reported === version : reported >= version) ? { data, version: reported, exact: true } : null;
}

/** The cell after the step, or `null` when the step does not agree with the cell. */
function applyStep(cell: Cell, step: Step): Cell | null {
	switch (step.type) {
		case "read": {
			if (step.item === null || cell.data === null) {
				return step.item === cell.data ? cell : null;
			}
			const { data, version } = step.item;
			if (canonical(data) !== canonical(cell.data)) {
				return null;
			}
			if (cell.exact) {
				return version === cell.version ? cell : null;
			}
			return version >= cell.version ? { data, version, exact: true } : null;
		}
		case "exists":
			return step.exists === (cell.data !== null) ? cell : null;
		case "put":
			return write(cell, step.data, step.version);
		case "update":
			return write(cell, { ...cell.data, ...step.set }, step.version);
		case "delete":
			return cell.data === null ? cell : { data: null, version: cell.version + 1, exact: false };
	}
}

/** The state after the operation, or `null` when a step does not agree. It is `state` itself when nothing changed. */
function applyOperation(state: State, steps: readonly Step[]): State | null {
	let next = state;
	for (const step of steps) {
		const cell = next.get(step.key)!;
		const after = applyStep(cell, step);
		if (after === null) {
			return null;
		}
		if (after !== cell) {
			next = new Map(next).set(step.key, after);
		}
	}
	return next;
}

const isReadOnly = (op: Operation): boolean => op.steps.every((step) => step.type === "read" || step.type === "exists");

/**
 * True when an operation that must apply reports a version below the version of the state. The version of a
 * key only increases, so no order that continues from this state can apply the operation.
 */
const isTooLate = (state: State, op: Operation): boolean =>
	op.end !== "unknown" &&
	op.steps.some((step) => {
		const version = step.type === "read" ? step.item?.version : step.type === "put" || step.type === "update" ? step.version : undefined;
		return version !== undefined && version < state.get(step.key)!.version;
	});

/** Looks for an order of the operations. `violation` is absent when the search found one. */
function search(history: readonly Operation[], maxStates: number): { states: number; violation?: string } {
	const ops = [...history].sort((a, b) => a.start - b.start);
	const keys = new Set(ops.flatMap((op) => op.steps.map((step) => step.key)));
	// Each state has the keys in this order, so equal states have equal signatures.
	const empty: State = new Map([...keys].map((key) => [key, { data: null, version: 0, exact: false }]));
	const signature = (state: State) => [...state.values()].map((c) => `${canonical(c.data)}${c.exact ? "=" : ">="}${c.version}`).join();

	const visited = new Set<string>();
	const stack = [{ applied: 0n, count: 0, state: empty }];
	let longest = { count: -1, next: [] as Operation[] };
	const failure = (reason: string) => {
		const next = longest.next.map((op) => `\n  ${JSON.stringify(op)}`).join("");
		return {
			states: visited.size,
			violation: `${reason}. The longest order has ${longest.count} of ${ops.length} operations, and stops before these:${next}`,
		};
	};
	while (stack.length > 0) {
		const { applied, count, state } = stack.pop()!;
		const id = `${applied} ${signature(state)}`;
		if (visited.has(id)) {
			continue;
		}
		if (visited.size === maxStates) {
			return failure(`the search went above the limit of ${maxStates} states, so it has no result`);
		}
		visited.add(id);

		const remaining = ops.map((op, i) => ({ op, bit: 1n << BigInt(i) })).filter(({ bit }) => (applied & bit) === 0n);
		if (remaining.every(({ op }) => op.end === "unknown")) {
			return { states: visited.size };
		}
		// An operation that starts after another one ended must wait for it.
		const firstEnd = Math.min(...remaining.map(({ op }) => (typeof op.end === "number" ? op.end : Infinity)));
		const candidates = remaining.filter(({ op }) => op.start <= firstEnd);
		if (count > longest.count) {
			longest = { count, next: candidates.map(({ op }) => op) };
		}
		if (remaining.some(({ op }) => isTooLate(state, op))) {
			continue;
		}

		let branches: typeof stack = [];
		for (const { op, bit } of candidates) {
			const after = applyOperation(state, op.steps);
			if (after === null) {
				continue;
			}
			const branch = { applied: applied | bit, count: count + 1, state: after };
			if (after === state && isReadOnly(op)) {
				// This read is correct here and changes nothing, so each order that has it later also permits it now.
				branches = [branch];
				break;
			}
			branches.push(branch);
		}
		// The stack gives the last branch first.
		stack.push(...branches.reverse());
	}
	return failure("no order explains the answers");
}

/**
 * The operations of the search over all the keys, which has no plain reads. A plain read still shows that a
 * write applied before the read ended, when no other operation writes a value that the read returned. That
 * write then gets the end of the read as its end. Without this, the search could put a transaction after a
 * delete that removed what the transaction wrote, although a plain read saw the transaction before the delete.
 */
function withoutPlainReads(history: readonly Operation[]): Operation[] {
	const valueId = (key: string, field: string, value: unknown) => JSON.stringify([key, field, value]);
	const writers = new Map<string, Set<Operation>>();
	for (const op of history) {
		for (const step of op.steps) {
			for (const [field, value] of Object.entries(step.type === "put" ? step.data : step.type === "update" ? step.set : {})) {
				const id = valueId(step.key, field, value);
				writers.set(id, (writers.get(id) ?? new Set()).add(op));
			}
		}
	}
	const ends = new Map<Operation, number>();
	for (const op of history) {
		if (!op.plainRead || typeof op.end !== "number") {
			continue;
		}
		for (const step of op.steps) {
			for (const [field, value] of Object.entries(step.type === "read" && step.item !== null ? step.item.data : {})) {
				const [writer, ...others] = writers.get(valueId(step.key, field, value)) ?? [];
				if (writer !== undefined && others.length === 0) {
					ends.set(writer, Math.min(op.end, ends.get(writer) ?? (typeof writer.end === "number" ? writer.end : Infinity)));
				}
			}
		}
	}
	return history.filter((op) => !op.plainRead).map((op) => ({ ...op, end: ends.get(op) ?? op.end }));
}

/**
 * Checks the history of a run that started with no items. `violations` is empty when an order
 * explains the history. A search that goes above `maxStates` has no result, and that is a violation too.
 * `states` is the number of states of the largest search.
 */
export function checkHistory(history: readonly Operation[], maxStates = MAX_STATES): { violations: string[]; states: number } {
	for (const op of history) {
		// A time that is missing would hide a violation, because the search would then accept more orders.
		if (!(op.end === "pending" || op.end === "unknown" ? Number.isFinite(op.start) : op.start <= op.end && op.end < Infinity)) {
			throw new Error(`an operation of the history has times that are not valid: ${JSON.stringify(op)}`);
		}
	}
	const violations: string[] = [];
	let states = 0;
	const check = (name: string, ops: readonly Operation[]) => {
		const result = search(ops, maxStates);
		states = Math.max(states, result.states);
		if (result.violation !== undefined) {
			violations.push(`${name}: ${result.violation}`);
		}
	};
	for (const key of new Set(history.flatMap((op) => op.steps.map((step) => step.key)))) {
		const ofKey = history.map((op) => ({ ...op, steps: op.steps.filter((step) => step.key === key) }));
		check(
			`key ${key}`,
			ofKey.filter((op) => op.steps.length > 0),
		);
	}
	check("all keys", withoutPlainReads(history));
	return { violations, states };
}
