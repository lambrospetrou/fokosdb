// The driver of the concurrent histories: the calls that the clients make, and the recorder that turns each
// call and its answer into operations for history-checker.ts.
//
// Each call of a run stores a value that no other call of the run stores, so a read shows which call it saw.
// The value "3.4" is from `programs[3][4]`. A read of a value that no operation of the history wrote can come
// from a call that the database refused, because the history does not have such a call.
import fc from "fast-check";
import type { FokosDB } from "../../src/client/db.js";
import type { BatchWriteItem } from "../../src/shared/batch-api-types.js";
import { FokosConditionCheckError } from "../../src/shared/errors-operations.js";
import { CONFLICT_CODES, FokosConflictError, FokosTransactionPendingError, isRuntimeFault } from "../../src/shared/errors.js";
import type { TxOp as ControlledOp } from "../controlled-partition-do.js";
import { testControlledPartitionStub } from "../stub-helpers.js";
import { controlledCoordinator } from "../transactions/tx-helpers.js";
import {
	arbOptionalCondition,
	cancelCode,
	keyId,
	participantsOf,
	readPool,
	rootPartitionOf,
	sendPinned,
	toTransactWriteItem,
	type ItemKey,
	type TxOp,
} from "./harness.js";
import { checkHistory, type Document, type Operation, type Step } from "./history-checker.js";

/** One call of the public API. `write` is `putItem`, `updateItem`, or `deleteItem`. */
export type Call =
	| { api: "getItem"; key: ItemKey }
	| { api: "batchGetItems" | "transactGetItems"; keys: ItemKey[] }
	| { api: "write"; op: TxOp }
	| { api: "batchWriteItems"; ops: TxOp[] }
	/** With a token, a transaction on one partition also goes to the coordinator. */
	| { api: "transactWriteItems"; ops: TxOp[]; withToken: boolean };

/** Makes the next calls between the objects of a table fail. A call of a different client can be the one that fails. */
export type LoseCalls = {
	/** `initiateWrite` is the call to the coordinator, and each other operation is a call to `partition`. */
	lose: "initiateWrite" | ControlledOp;
	partition: string;
	/** True when the Durable Object does its work and the answer is lost. False when the request is lost. */
	replyLost: boolean;
	/** The number of calls in sequence that are lost. It is one for `initiateWrite`. */
	times: number;
};

/** What one client does, one step after the other. */
export type Program = readonly (Call | LoseCalls)[];

// ─── The input of a run ───────────────────────────────────────────────────────

const CLIENTS = 6;
const STEPS_PER_CLIENT = 10;

/** The losses of a client, on the partitions of `keys`. */
function arbLoseCalls(db: FokosDB, keys: readonly ItemKey[]): fc.Arbitrary<LoseCalls> {
	const where = {
		partition: fc.constantFrom(...new Set(keys.map((key) => rootPartitionOf(db, key)))),
		replyLost: fc.boolean(),
	};
	const loseOneCall = fc.record({
		...where,
		lose: fc.constantFrom(
			"apiPutItem",
			"apiUpdateItem",
			"apiDeleteItem",
			"apiBatchWriteItems",
			"txExecuteSingleShot",
			"initiateWrite",
			"txPrepare",
			"txCommit",
			"txCancel",
		),
		times: fc.constant(1),
	});
	// While a participant does not get its commit, the other participants of the transaction already show it. A
	// read of a part of a transaction needs that time.
	const loseCommits = fc.record({ ...where, lose: fc.constant("txCommit"), times: fc.constant(20) });
	return fc.oneof({ weight: 2, arbitrary: loseOneCall }, { weight: 1, arbitrary: loseCommits });
}

/** The programs of the clients over `keys`. The first keys are drawn more often, so that the calls meet on them. */
export function arbPrograms(db: FokosDB, keys: readonly ItemKey[], withLostCalls: boolean): fc.Arbitrary<Program[]> {
	const arbKey = fc.constantFrom(...keys.flatMap((key, i) => Array<ItemKey>(i === 0 ? 3 : i === 1 ? 2 : 1).fill(key)));
	const arbKeys = fc.uniqueArray(arbKey, { minLength: 2, maxLength: 3, selector: keyId });
	const losses = withLostCalls ? [{ weight: 3, arbitrary: arbLoseCalls(db, keys) }] : [];
	const arbStep = (client: number, i: number): fc.Arbitrary<Call | LoseCalls> => {
		const by = `${client}.${i}`;
		const arbOp = (...operations: TxOp["operation"][]): fc.Arbitrary<TxOp> =>
			fc.tuple(fc.constantFrom(...operations), arbKey, arbOptionalCondition).map(([operation, key, expectExists]): TxOp => {
				switch (operation) {
					case "put":
						return { operation, key, expectExists, data: { by } };
					case "update":
						// Each client sets a field of its own, so a lost update shows as a field that is missing.
						return { operation, key, expectExists, actions: [{ action: "set", field: `client${client}`, value: by }] };
					case "delete":
						return { operation, key, expectExists };
					case "check":
						return { operation, key, expectExists: expectExists ?? true };
				}
			});
		const arbOps = (...operations: TxOp["operation"][]) =>
			fc.uniqueArray(arbOp(...operations), { minLength: 2, maxLength: 3, selector: (op) => keyId(op.key) });
		return fc.oneof(
			{ weight: 2, arbitrary: arbKey.map((key): Call => ({ api: "getItem", key })) },
			{ weight: 1, arbitrary: arbKeys.map((ks): Call => ({ api: "batchGetItems", keys: ks })) },
			{ weight: 2, arbitrary: arbKeys.map((ks): Call => ({ api: "transactGetItems", keys: ks })) },
			{ weight: 3, arbitrary: arbOp("put", "put", "update", "delete").map((op): Call => ({ api: "write", op })) },
			{ weight: 1, arbitrary: arbOps("put", "put", "delete").map((ops): Call => ({ api: "batchWriteItems", ops })) },
			{
				weight: 3,
				arbitrary: fc
					.tuple(arbOps("put", "put", "update", "delete", "check"), fc.boolean())
					.map(([ops, withToken]): Call => ({ api: "transactWriteItems", ops, withToken })),
			},
			...losses,
		);
	};
	const indexes = (length: number) => Array.from({ length }, (_, i) => i);
	return fc.tuple(...indexes(CLIENTS).map((client) => fc.tuple(...indexes(STEPS_PER_CLIENT).map((i) => arbStep(client, i)))));
}

// ─── The recorder ─────────────────────────────────────────────────────────────

/** What one operation of a call answered. A batch and a cancelled transaction give one answer for each item. */
type Answer = { outcome: string; steps: Step[]; end?: "unknown" };

const readStep = (key: ItemKey, item: { data?: unknown; version?: number } | undefined): Step => ({
	type: "read",
	key: keyId(key),
	item: item === undefined ? null : { data: item.data as Document, version: item.version! },
});

const existsStep = (key: ItemKey, exists: boolean): Step => ({ type: "exists", key: keyId(key), exists });

/** What `op` says when its condition held. */
const conditionSteps = (op: TxOp): Step[] => (op.expectExists === undefined ? [] : [existsStep(op.key, op.expectExists)]);

/** What `op` says when it applied: its condition held, and it wrote. */
function appliedSteps(op: TxOp, version?: number): Step[] {
	const key = keyId(op.key);
	switch (op.operation) {
		case "put":
			return [...conditionSteps(op), { type: "put", key, data: op.data as Document, version }];
		case "update": {
			const set = Object.fromEntries(op.actions.flatMap((a) => (a.action === "set" ? [[a.field, a.value]] : []))) as Document;
			return [...conditionSteps(op), { type: "update", key, set, version }];
		}
		case "delete":
			return [...conditionSteps(op), { type: "delete", key }];
		case "check":
			return conditionSteps(op);
	}
}

/** Sends the calls of one run, and records the history. */
export class HistoryRecorder {
	readonly history: Operation[] = [];
	/** How often each API gave each outcome. */
	readonly outcomes = new Map<string, number>();
	#clock = 0;
	#losesCalls = false;

	constructor(readonly db: FokosDB) {}

	/** Sends one call and records its answer. */
	async send(call: Call): Promise<void> {
		const start = ++this.#clock;
		const answers = await this.#answersOf(call);
		this.#record(call.api, start, answers);
	}

	/** Reads `keys` in one transaction, and waits for the locks. */
	async readAll(keys: readonly ItemKey[]): Promise<void> {
		const start = ++this.#clock;
		const items = await readPool(this.db, keys);
		this.#record("transactGetItems", start, [{ outcome: "ok", steps: items.map(({ item }, i) => readStep(keys[i], item)) }]);
	}

	async lose({ lose, partition, replyLost, times }: LoseCalls): Promise<void> {
		this.#losesCalls = true;
		// The runtime marks the error of a lost call in this way.
		const fault = { durableObjectReset: true };
		if (lose === "initiateWrite") {
			await controlledCoordinator(this.db).testInitiateWriteFault(fault, { before: !replyLost });
		} else {
			const rule = { error: "the test loses this call", afterWork: replyLost, times, fault };
			await testControlledPartitionStub(partition).testTxResponse(lose, rule);
		}
	}

	#record(api: Call["api"], start: number, answers: readonly Answer[]): void {
		const answeredAt = ++this.#clock;
		for (const { outcome, steps, end = answeredAt } of answers) {
			const name = `${api}: ${outcome}`;
			this.outcomes.set(name, (this.outcomes.get(name) ?? 0) + 1);
			if (steps.length > 0) {
				this.history.push({ name: api, start, end, steps, plainRead: api === "getItem" || api === "batchGetItems" });
			}
		}
	}

	/** The answers of the operations of the call. All the steps of one answer occur at one moment. */
	async #answersOf(call: Call): Promise<Answer[]> {
		const { db } = this;
		try {
			switch (call.api) {
				case "getItem": {
					const { item } = await db.getItem(call.key);
					return [{ outcome: "ok", steps: [readStep(call.key, item)] }];
				}
				case "batchGetItems": {
					const { items } = await db.batchGetItems({ items: call.keys });
					return items.map((result, i) => {
						if (result.outcome !== "ok") {
							throw new Error(`a batch read did not answer: ${result.code}`);
						}
						return { outcome: "ok", steps: [readStep(call.keys[i], result.item)] };
					});
				}
				case "transactGetItems": {
					const { items } = await db.transactGetItems({ items: call.keys });
					return [{ outcome: "ok", steps: items.map(({ item }, i) => readStep(call.keys[i], item)) }];
				}
				case "write":
					return [{ outcome: "ok", steps: await this.#write(call.op) }];
				case "batchWriteItems": {
					const { results } = await db.batchWriteItems({ items: call.ops.map(toTransactWriteItem) as BatchWriteItem[] });
					return results.map((result, i): Answer => {
						const op = call.ops[i];
						if (result.outcome === "unknown") {
							return this.#unknown([op]);
						}
						if (result.outcome !== "ok") {
							return this.#refused(op, result.code);
						}
						return result.operation === "put"
							? { outcome: "ok", steps: appliedSteps(op, result.version) }
							: { outcome: "ok", steps: [existsStep(op.key, result.deleted), ...appliedSteps(op)] };
					});
				}
				case "transactWriteItems": {
					const { ops } = call;
					// With a token, a call that is lost is sent again until it answers. Only a transaction on one partition
					// can have no token, because the client then sends it to that partition.
					const token = call.withToken || participantsOf(db, ops).length > 1 ? crypto.randomUUID() : undefined;
					const results = await sendPinned(db, ops, token);
					if (results === undefined) {
						return [{ outcome: "ok", steps: ops.flatMap((op) => appliedSteps(op)) }];
					}
					// Each participant of a cancelled transaction answers alone, so the conditions are not one snapshot.
					return results.map((result, i) => {
						const code = cancelCode(result);
						if (code !== undefined) {
							return this.#refused(ops[i], code);
						}
						return { outcome: result.outcome, steps: result.outcome === "passed" ? conditionSteps(ops[i]) : [] };
					});
				}
			}
		} catch (e) {
			if (FokosConflictError.is(e)) {
				return [{ outcome: e.code, steps: [] }];
			}
			if (call.api === "write" && FokosConditionCheckError.is(e)) {
				return [this.#refused(call.op, e.code)];
			}
			if (call.api === "write" && isRuntimeFault(e)) {
				return [this.#unknown([call.op])];
			}
			if (call.api === "transactWriteItems" && FokosTransactionPendingError.is(e)) {
				return [this.#unknown(call.ops)];
			}
			throw e;
		}
	}

	/** A write of one item. It asks for the old item, so its answer is also a read. */
	async #write(op: TxOp): Promise<Step[]> {
		const request = toTransactWriteItem(op);
		const returnValues = "all_old";
		switch (request.operation) {
			case "put": {
				const { item, version } = await this.db.putItem({ ...request, returnValues });
				return [readStep(op.key, item), ...appliedSteps(op, version)];
			}
			case "update": {
				const { item, version } = await this.db.updateItem({ ...request, returnValues });
				return [readStep(op.key, item), ...appliedSteps(op, version)];
			}
			case "delete": {
				const { item, deleted } = await this.db.deleteItem({ ...request, returnValues });
				return [readStep(op.key, item), existsStep(op.key, deleted), ...appliedSteps(op)];
			}
			case "check":
				throw new Error("a check is an operation of a transaction only");
		}
	}

	/** An operation that did not apply, in a batch or in a cancelled transaction. An unexpected code fails the run. */
	#refused(op: TxOp, code: string): Answer {
		if (code === "condition_failed") {
			return { outcome: code, steps: [existsStep(op.key, !op.expectExists)] };
		}
		// `foreign_error` is the code of a participant that never answered the prepare.
		if (Object.hasOwn(CONFLICT_CODES, code) || (code === "foreign_error" && this.#losesCalls)) {
			return { outcome: code, steps: [] };
		}
		throw new Error(`the database answered ${code} for ${op.operation}(${keyId(op.key)})`);
	}

	/** Operations that applied together, or did not apply. An error of the library must not look like a lost call. */
	#unknown(ops: readonly TxOp[]): Answer {
		if (!this.#losesCalls) {
			throw new Error("the outcome of a write is unknown, and the test lost no call");
		}
		return { outcome: "unknown", steps: ops.flatMap((op) => appliedSteps(op)), end: "unknown" };
	}
}

/**
 * Runs the programs at the same time, one for each client. It then reads all the keys in one transaction, so
 * that a write that is missing fails the run when no client read its key.
 *
 * It fails when no order of the calls explains the answers. Each error has the history in its message, and the
 * checker gives the same result again for that history.
 */
export async function runPrograms(db: FokosDB, keys: readonly ItemKey[], programs: readonly Program[]): Promise<HistoryRecorder> {
	const recorder = new HistoryRecorder(db);
	const runClient = async (program: Program) => {
		for (const step of program) {
			await ("lose" in step ? recorder.lose(step) : recorder.send(step));
		}
	};
	try {
		await Promise.all(programs.map(runClient));
		// A loss that no call met must not reach the next run. The loss of `initiateWrite` has no control that
		// clears it, but it loses one call only, and a client then sends that transaction again.
		for (const step of programs.flat()) {
			if ("lose" in step && step.lose !== "initiateWrite") {
				await testControlledPartitionStub(step.partition).testClearTxResponse(step.lose);
			}
		}
		await recorder.readAll(keys);
		const violations = checkHistory(recorder.history);
		if (violations.length > 0) {
			throw new Error(violations.join("\n"));
		}
	} catch (e) {
		throw new Error(`${String(e)}\nThe history:\n${JSON.stringify(recorder.history)}`, { cause: e });
	}
	return recorder;
}
