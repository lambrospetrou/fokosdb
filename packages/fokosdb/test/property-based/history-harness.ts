// The driver of the concurrent histories: the calls that a client makes, and the recorder that turns each
// call and its answer into operations for history-checker.ts.
//
// Each call of a run stores a value that no other call of the run stores, so a read shows which call it saw.
// The value "3.4" is from `programs[3][4]`. A read of a value that no operation of the history wrote can come
// from a call that the database refused, because the history does not have such a call.
import fc from "fast-check";
import type { FokosDB } from "../../src/client/db.js";
import type { BatchWriteItem } from "../../src/shared/batch-api-types.js";
import { FokosConditionCheckError, FokosTransactionCancelledError } from "../../src/shared/errors-operations.js";
import {
	CORE_INTERNAL_CODES,
	FokosError,
	isRuntimeFault,
	FokosTransactionPendingError,
	TRANSACTION_PENDING_CODES,
} from "../../src/shared/errors.js";
import type { PutItemOptions, UpdateItemOptions } from "../../src/shared/types.js";
import type { TxOp as ControlledOp } from "../controlled-partition-do.js";
import { testControlledPartitionStub } from "../stub-helpers.js";
import { controlledCoordinator } from "../transactions/tx-helpers.js";
import {
	arbOptionalCondition,
	cancelCode,
	keyId,
	participantsOf,
	rootPartitionOf,
	sleep,
	toTransactWriteItem,
	type ItemKey,
	type TxOp,
} from "./harness.js";
import { checkHistory, type Document, type Operation, type Step } from "./history-checker.js";

/**
 * A call that is lost while a client waits. `initiateWrite` is the call to the coordinator, and each other
 * operation is a call to `partition`.
 */
export type LostCall = {
	op: "initiateWrite" | ControlledOp;
	partition: string;
	/** True when the Durable Object does its work and the answer is lost. False when the request is lost. */
	replyLost: boolean;
	/** The number of calls in sequence that are lost. It is one for `initiateWrite`. */
	times: number;
};

type ReadApi = "getItem" | "batchGetItems" | "transactGetItems";
type WriteApi = "write" | "batchWriteItems" | "transactWriteItems";
/** One call of the public API. `getItem` has one key. */
export type Call =
	| { api: ReadApi; keys: ItemKey[] }
	| {
			api: WriteApi;
			ops: TxOp[];
			/** True when a transaction has a token, so it always goes to the coordinator. */
			withToken?: boolean;
			lost?: LostCall;
	  };

// ─── The programs of the clients ──────────────────────────────────────────────

// A lost write that no token can replay has an unknown outcome. Each one makes the search longer, so a run has
// at most this number of them. The items of one batch count as one.
const MAX_LOST_WRITES = 4;

/** The partition operation of a write of one item. */
const singleWriteOf = ({ operation }: TxOp): ControlledOp =>
	operation === "update" ? "apiUpdateItem" : operation === "delete" ? "apiDeleteItem" : "apiPutItem";

/** The call that a client write loses: `drawn` for a transaction that goes to the coordinator, else its only call. */
function lostCallOf(db: FokosDB, api: WriteApi, ops: readonly TxOp[], withToken: boolean, drawn: Omit<LostCall, "partition">): LostCall {
	const participants = participantsOf(db, ops);
	const lost = { partition: participants[0], replyLost: drawn.replyLost, times: 1 };
	if (api === "batchWriteItems") {
		return { ...lost, op: "apiBatchWriteItems" };
	}
	if (api === "write") {
		return { ...lost, op: singleWriteOf(ops[0]) };
	}
	if (participants.length === 1 && !withToken) {
		return { ...lost, op: "txExecuteSingleShot" };
	}
	// The coordinator cancels a transaction after three lost prepares.
	return { ...lost, op: drawn.op, times: drawn.op === "txPrepare" ? Math.min(drawn.times, 3) : drawn.times };
}

/**
 * The calls of `clients` clients over `keys`. The first keys are drawn more often, so that the calls meet on
 * them. With `withLostCalls`, half of the writes lose a call. After `MAX_LOST_WRITES`, only the transactions
 * that a token can replay lose one.
 */
export function arbPrograms(
	db: FokosDB,
	keys: readonly ItemKey[],
	{ clients, callsPerClient, withLostCalls }: { clients: number; callsPerClient: number; withLostCalls: boolean },
): fc.Arbitrary<Call[][]> {
	const arbKey = fc.constantFrom(...keys.flatMap((key, i) => Array<ItemKey>(i === 0 ? 3 : i === 1 ? 2 : 1).fill(key)));
	const arbOp = fc.record({
		key: arbKey,
		operation: fc.constantFrom("put", "put", "update", "delete", "check"),
		expectExists: arbOptionalCondition,
	});
	// A coordinator sends a commit again after 0 to 40 ms. When 5 commit requests to one participant are lost, the
	// other participants apply the transaction much earlier. The coordinator stops after 250 ms, and the replay
	// gives it 250 ms more. With 60 lost calls, both answers are pending.
	const arbLost = fc.record({
		op: fc.constantFrom<LostCall["op"]>("initiateWrite", "txPrepare", "txCommit", "txCommit", "txCommit", "txCancel"),
		replyLost: fc.boolean(),
		times: fc.constantFrom(1, 5, 5, 20, 60),
	});
	const arbCall = fc.record({
		api: fc.constantFrom(
			...(["write", "write", "write", "getItem", "getItem", "batchGetItems", "batchWriteItems"] as const),
			...(["transactWriteItems", "transactWriteItems", "transactWriteItems", "transactGetItems", "transactGetItems"] as const),
		),
		ops: fc.uniqueArray(arbOp, { minLength: 2, maxLength: 3, selector: (op) => keyId(op.key) }),
		withToken: fc.boolean(),
		lost: withLostCalls ? fc.option(arbLost, { freq: 2 }) : fc.constant(null),
	});
	const length = (n: number) => ({ minLength: n, maxLength: n });
	return fc.array(fc.array(arbCall, length(callsPerClient)), length(clients)).map((programs) => {
		let lostWrites = 0;
		return programs.map((calls, client) =>
			calls.map(({ api, ops: drawn, withToken, lost: drawnLost }, i): Call => {
				if (api === "getItem" || api === "batchGetItems" || api === "transactGetItems") {
					const ks = drawn.map((op) => op.key);
					return { api, keys: api === "getItem" ? ks.slice(0, 1) : ks };
				}
				const by = `${client}.${i}`;
				const ops = drawn.map(({ key, operation, expectExists }): TxOp => {
					if (operation === "delete") {
						return { key, expectExists, operation };
					}
					if (operation === "check" && api === "transactWriteItems") {
						return { key, expectExists: expectExists ?? true, operation };
					}
					// Each client sets a field of its own, so a lost update shows as a field that is missing.
					return operation === "update" && api !== "batchWriteItems"
						? { key, expectExists, operation, actions: [{ action: "set", field: `client${client}`, value: by }] }
						: { key, expectExists, operation: "put", data: { by } };
				});
				if (api === "transactWriteItems") {
					const lost = drawnLost === null ? undefined : lostCallOf(db, api, ops, withToken, drawnLost);
					return lost?.op === "txExecuteSingleShot" && ++lostWrites > MAX_LOST_WRITES ? { api, ops } : { api, ops, withToken, lost };
				}
				const call = { api, ops: api === "write" ? ops.slice(0, 1) : ops };
				return drawnLost === null || ++lostWrites > MAX_LOST_WRITES
					? call
					: { ...call, lost: lostCallOf(db, api, call.ops, false, drawnLost) };
			}),
		);
	});
}

// ─── The recorder ─────────────────────────────────────────────────────────────

// The codes that say that the call applied nothing and read nothing. A table that does not split gives
// only these. A code that is not here and that is not from a lost call fails the run.
const REFUSAL_CODES: ReadonlySet<string> = new Set([
	"item_locked_by_transaction",
	"pending_conflict",
	"timestamp_conflict",
	"clock_skew",
	"pending_write",
	"read_conflict",
]);

const readStep = (key: ItemKey, item: { data?: unknown; version?: number } | undefined): Step => ({
	type: "read",
	key: keyId(key),
	item: item === undefined ? null : { data: item.data as Document, version: item.version! },
});

/** What `op` says when its condition held. */
const conditionSteps = (op: TxOp): Step[] =>
	op.expectExists === undefined ? [] : [{ type: "exists", key: keyId(op.key), exists: op.expectExists }];

/** What `op` says when it applied: its condition held, and it wrote. */
function appliedSteps(op: TxOp, version?: number): Step[] {
	const key = keyId(op.key);
	const condition = conditionSteps(op);
	switch (op.operation) {
		case "put":
			return [...condition, { type: "put", key, data: op.data as Document, version }];
		case "update": {
			const set = Object.fromEntries(op.actions.flatMap((a) => (a.action === "set" ? [[a.field, a.value]] : []))) as Document;
			return [...condition, { type: "update", key, set, version }];
		}
		case "delete":
			return [...condition, { type: "delete", key }];
		case "check":
			return condition;
	}
}

/** What `op` says when its condition failed: the opposite of the condition. */
const failedConditionSteps = (op: TxOp): Step[] => [{ type: "exists", key: keyId(op.key), exists: !op.expectExists }];

/** The steps of one operation. `end` is there when no answer gives the time at which the operation applied. */
type Answer = { steps: Step[]; end?: "pending" | "unknown" };

/** Sends the calls of the clients of one run, and records the history. */
export class HistoryRecorder {
	readonly history: Operation[] = [];
	/**
	 * How often each API gave each outcome, and how often a client made each operation lose calls. A batch and a
	 * cancelled transaction also count each operation.
	 */
	readonly outcomes = new Map<string, number>();
	#clock = 0;
	/** The operations with a rule that loses calls, by the name of the partition. */
	readonly #lost = new Map<string, Set<ControlledOp>>();

	constructor(readonly db: FokosDB) {}

	/**
	 * Sends one call and records its answer. It returns false when the answer says nothing about a key. A
	 * transaction whose outcome is open, and which has a token, is sent one more time. The two calls are one
	 * operation, because the coordinator applies a token one time.
	 */
	async send(call: Call): Promise<boolean> {
		if ("lost" in call && call.lost) {
			await this.#lose(call.lost);
		}
		const start = ++this.#clock;
		let answers: Answer[];
		try {
			answers = await this.#answersOf(call);
		} catch (e) {
			const code = FokosError.is(e) ? e.code : undefined;
			this.#count(call.api, String(code));
			if (FokosConditionCheckError.is(e) && "ops" in call) {
				answers = [{ steps: failedConditionSteps(call.ops[0]) }];
			} else if (call.api === "write" && isRuntimeFault(e) && this.#isLostCall(code, call.ops[0], singleWriteOf(call.ops[0]))) {
				answers = [{ steps: appliedSteps(call.ops[0]), end: "unknown" }];
			} else if (code !== undefined && REFUSAL_CODES.has(code)) {
				answers = [];
			} else {
				throw e;
			}
		}
		const answeredAt = ++this.#clock;
		const plainRead = call.api === "getItem" || call.api === "batchGetItems";
		const operations = answers
			.filter(({ steps }) => steps.length > 0)
			.map(({ steps, end = answeredAt }) => ({ name: call.api, start, end, steps, plainRead }));
		this.history.push(...operations);
		return operations.length > 0;
	}

	/** Makes the next calls of `lost.op` fail. A call of a different client can be the one that fails. */
	async #lose({ op, partition, replyLost, times }: LostCall): Promise<void> {
		this.#count("lost", op);
		// The runtime marks the error of a lost call in this way.
		const fault = { durableObjectReset: true };
		if (op === "initiateWrite") {
			await controlledCoordinator(this.db).testInitiateWriteFault(fault, { before: !replyLost });
			return;
		}
		this.#lost.set(partition, (this.#lost.get(partition) ?? new Set()).add(op));
		await testControlledPartitionStub(partition).testTxResponse(op, {
			error: "the test loses this call",
			afterWork: replyLost,
			times,
			fault,
		});
	}

	/** Gives each pending commit the current time as its end. */
	endPendingCommits(): void {
		const end = ++this.#clock;
		for (const op of this.history) {
			op.end = op.end === "pending" ? end : op.end;
		}
	}

	/** Lets every later call reach its partition. */
	async stopLosses(): Promise<void> {
		for (const [partition, ops] of this.#lost) {
			await Promise.all([...ops].map((op) => testControlledPartitionStub(partition).testClearTxResponse(op)));
		}
	}

	/**
	 * True for the error of a lost call, which does not say if the call applied. An error of the library code
	 * can have the same code, so this is true only when the test loses `lostOp` calls to the partition of `op`.
	 */
	#isLostCall(code: string | undefined, op: TxOp, lostOp: ControlledOp): boolean {
		return code === CORE_INTERNAL_CODES.foreign_error.code && this.#lost.get(rootPartitionOf(this.db, op.key))?.has(lostOp) === true;
	}

	/** The operations of the answer. All the steps of one operation occur at one moment. */
	async #answersOf(call: Call): Promise<Answer[]> {
		const { db } = this;
		switch (call.api) {
			case "getItem": {
				const [key] = call.keys;
				const { item } = await db.getItem(key);
				this.#count(call.api, "ok");
				return [{ steps: [readStep(key, item)] }];
			}
			case "batchGetItems": {
				const { items } = await db.batchGetItems({ items: call.keys });
				return items.map((result, i) => {
					this.#count(call.api, result.outcome);
					if (result.outcome !== "ok") {
						throw new Error(`a batch read did not answer: ${result.code}`);
					}
					return { steps: [readStep(call.keys[i], result.item)] };
				});
			}
			case "transactGetItems": {
				const { items } = await db.transactGetItems({ items: call.keys });
				this.#count(call.api, "ok");
				return [{ steps: items.map(({ item }, i) => readStep(call.keys[i], item)) }];
			}
			case "write":
				return [{ steps: await this.#write(call.ops[0]) }];
			case "batchWriteItems": {
				const { results } = await db.batchWriteItems({ items: call.ops.map(toTransactWriteItem) as BatchWriteItem[] });
				return results.map((result, i): Answer => {
					const op = call.ops[i];
					if (result.outcome === "unknown") {
						this.#count(call.api, "unknown");
						if (!this.#isLostCall(result.code, op, "apiBatchWriteItems")) {
							throw new Error(`a batch write has an unknown outcome with no lost call: ${result.code}`);
						}
						return { steps: appliedSteps(op), end: "unknown" };
					}
					if (result.outcome !== "ok") {
						return { steps: this.#failedOp(call.api, op, result.code) };
					}
					this.#count(call.api, "ok");
					return result.operation === "put"
						? { steps: appliedSteps(op, result.version) }
						: { steps: [{ type: "exists", key: keyId(op.key), exists: result.deleted }, ...appliedSteps(op)] };
				});
			}
			case "transactWriteItems":
				return await this.#transactWrite(call.ops, call.withToken ? crypto.randomUUID() : undefined);
		}
	}

	async #transactWrite(ops: readonly TxOp[], token: string | undefined): Promise<Answer[]> {
		const api = "transactWriteItems";
		const steps = ops.flatMap((op) => appliedSteps(op));
		let end: Answer["end"];
		for (const name of [api, `${api} again`]) {
			try {
				await this.db.transactWriteItems({ items: ops.map(toTransactWriteItem), clientRequestToken: token });
				this.#count(name, "ok");
				return [{ steps }];
			} catch (e) {
				if (FokosTransactionCancelledError.is(e)) {
					this.#count(name, e.code);
					if (end === "pending") {
						throw new Error(`a transaction was cancelled after its commit decision: ${JSON.stringify(ops.map((op) => keyId(op.key)))}`);
					}
					// Each participant answers alone, so the conditions are not one snapshot. An operation passes
					// when its condition holds.
					return e.results.map((result, i) => {
						const code = cancelCode(result);
						if (code === undefined) {
							return { steps: result.outcome === "passed" ? conditionSteps(ops[i]) : [] };
						}
						// A participant that never answered the prepare says nothing about the operation.
						if (this.#isLostCall(code, ops[i], "txPrepare")) {
							this.#count(api, "prepare lost");
							return { steps: [] };
						}
						return { steps: this.#failedOp(api, ops[i], code) };
					});
				}
				if (!FokosTransactionPendingError.is(e)) {
					throw e;
				}
				this.#count(name, e.code);
				// A commit decision is final, so the second answer cannot make it open again.
				end = e.code === TRANSACTION_PENDING_CODES.transaction_commit_pending.code || end === "pending" ? "pending" : "unknown";
				token = e.attributes.idempotencyToken as string | undefined;
				if (token === undefined) {
					break;
				}
			}
		}
		return [{ steps, end }];
	}

	/** A write of one item. It asks for the old item, so its answer is also a read. */
	async #write(op: TxOp): Promise<Step[]> {
		const { operation, ...request } = toTransactWriteItem(op);
		const returnValues = "all_old" as const;
		let old: { data?: unknown; version?: number } | undefined;
		let version: number | undefined;
		const deleted: Step[] = [];
		if (operation === "put") {
			({ item: old, version } = await this.db.putItem({ ...(request as PutItemOptions), returnValues }));
		} else if (operation === "update") {
			({ item: old, version } = await this.db.updateItem({ ...(request as UpdateItemOptions), returnValues }));
		} else {
			const answer = await this.db.deleteItem({ ...request, returnValues });
			old = answer.item;
			deleted.push({ type: "exists", key: keyId(op.key), exists: answer.deleted });
		}
		this.#count("write", `${operation} ok`);
		return [readStep(op.key, old), ...deleted, ...appliedSteps(op, version)];
	}

	/** One operation that did not apply, in a batch or in a cancelled transaction. */
	#failedOp(api: string, op: TxOp, code: string): Step[] {
		this.#count(api, code);
		if (code === "condition_failed") {
			return failedConditionSteps(op);
		}
		if (!REFUSAL_CODES.has(code)) {
			throw new Error(`${api} answered ${code} for ${op.operation}(${keyId(op.key)})`);
		}
		return [];
	}

	#count(api: string, outcome: string): void {
		const name = `${api}: ${outcome}`;
		this.outcomes.set(name, (this.outcomes.get(name) ?? 0) + 1);
	}

	/** Fails when no order of the calls explains the answers. The checker gives the same result again for the history that this prints. */
	expectExplained(): void {
		const { violations } = checkHistory(this.history);
		if (violations.length > 0) {
			throw new Error(`${violations.join("\n")}\nThe history:\n${JSON.stringify(this.history)}`);
		}
	}
}

/**
 * Runs the programs at the same time. Each client sends its calls one after the other. It then reads all the keys
 * in one transaction, so that a write that is missing fails the run when no client read its key. Each error has
 * the history in its message.
 */
export async function recordPrograms(db: FokosDB, keys: readonly ItemKey[], programs: readonly Call[][]): Promise<HistoryRecorder> {
	const recorder = new HistoryRecorder(db);
	const readAll = async () => {
		const deadline = Date.now() + 30_000;
		while (!(await recorder.send({ api: "transactGetItems", keys: [...keys] }))) {
			if (Date.now() > deadline) {
				throw new Error("the last read of the run found a lock or a conflict for 30 s");
			}
			await sleep(50);
		}
	};
	try {
		await Promise.all(
			programs.map(async (calls) => {
				for (const call of calls) {
					await recorder.send(call);
				}
			}),
		);
		await recorder.stopLosses();
		// A participant can hold a lock for some time after the coordinator answers a cancel or a pending commit.
		await readAll();
		// A transaction with a pending commit locks its keys until the commit applies, and the read above found no
		// lock. Thus each one applied before that read ended, and the next read must see it.
		recorder.endPendingCommits();
		await readAll();
	} catch (e) {
		throw new Error(`${String(e)}\nThe history:\n${JSON.stringify(recorder.history)}`, { cause: e });
	}
	return recorder;
}
