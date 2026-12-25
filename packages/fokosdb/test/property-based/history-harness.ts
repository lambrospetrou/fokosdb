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
import { FokosError } from "../../src/shared/errors.js";
import type { PutItemOptions, UpdateItemOptions } from "../../src/shared/types.js";
import { arbOptionalCondition, cancelCode, keyId, sleep, toTransactWriteItem, type ItemKey, type TxOp } from "./harness.js";
import { checkHistory, type Document, type Operation, type Step } from "./history-checker.js";

type ReadApi = "getItem" | "batchGetItems" | "transactGetItems";
/** One call of the public API. `getItem` has one key. */
export type Call = { api: ReadApi; keys: ItemKey[] } | { api: "write" | "batchWriteItems" | "transactWriteItems"; ops: TxOp[] };

// ─── The programs of the clients ──────────────────────────────────────────────

/** The calls of `clients` clients over `keys`. The first keys are drawn more often, so that the calls meet on them. */
export function arbPrograms(keys: readonly ItemKey[], clients: number, callsPerClient: number): fc.Arbitrary<Call[][]> {
	const arbKey = fc.constantFrom(...keys.flatMap((key, i) => Array<ItemKey>(i === 0 ? 3 : i === 1 ? 2 : 1).fill(key)));
	const arbOp = fc.record({
		key: arbKey,
		operation: fc.constantFrom("put", "put", "update", "delete", "check"),
		expectExists: arbOptionalCondition,
	});
	const arbCall = fc.record({
		api: fc.constantFrom(
			...(["write", "write", "write", "getItem", "getItem", "batchGetItems", "batchWriteItems"] as const),
			...(["transactWriteItems", "transactWriteItems", "transactWriteItems", "transactGetItems", "transactGetItems"] as const),
		),
		ops: fc.uniqueArray(arbOp, { minLength: 2, maxLength: 3, selector: (op) => keyId(op.key) }),
	});
	const length = (n: number) => ({ minLength: n, maxLength: n });
	return fc.array(fc.array(arbCall, length(callsPerClient)), length(clients)).map((programs) =>
		programs.map((calls, client) =>
			calls.map(({ api, ops: drawn }, i): Call => {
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
				return { api, ops: api === "write" ? ops.slice(0, 1) : ops };
			}),
		),
	);
}

// ─── The recorder ─────────────────────────────────────────────────────────────

// The codes that say that the call applied nothing and read nothing. A table with no fault and no split
// gives only these. A code that is not here fails the run.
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

/** Sends the calls of the clients of one run, and records the history. */
export class HistoryRecorder {
	readonly history: Operation[] = [];
	/** How often each API gave each outcome. A batch and a cancelled transaction also count each operation. */
	readonly outcomes = new Map<string, number>();
	#clock = 0;

	constructor(readonly db: FokosDB) {}

	/** Sends one call and records its answer. It returns false when the answer says nothing about a key. */
	async send(call: Call): Promise<boolean> {
		const start = ++this.#clock;
		let end: Operation["end"];
		let answers: Step[][];
		try {
			answers = await this.#answersOf(call);
			end = ++this.#clock;
		} catch (e) {
			end = ++this.#clock;
			const code = FokosError.is(e) ? e.code : undefined;
			this.#count(call.api, String(code));
			if (code === "transaction_commit_pending" && "ops" in call) {
				// The decision is durable, but the commit did not reach every participant before the answer.
				[answers, end] = [[call.ops.flatMap((op) => appliedSteps(op))], "pending"];
			} else if (code === "transaction_undecided" && "ops" in call) {
				[answers, end] = [[call.ops.flatMap((op) => appliedSteps(op))], "unknown"];
			} else if (FokosConditionCheckError.is(e) && "ops" in call) {
				answers = [failedConditionSteps(call.ops[0])];
			} else if (FokosTransactionCancelledError.is(e) && "ops" in call) {
				// Each participant answers alone, so the conditions are not one snapshot. An operation passes when
				// its condition holds.
				answers = e.results.flatMap((result, i) => {
					const op = call.ops[i];
					const reason = cancelCode(result);
					if (reason !== undefined) {
						return this.#failedOp(call.api, op, reason);
					}
					return result.outcome === "passed" ? [conditionSteps(op)] : [];
				});
			} else if (code !== undefined && REFUSAL_CODES.has(code)) {
				return false;
			} else {
				throw e;
			}
		}
		const plainRead = call.api === "getItem" || call.api === "batchGetItems";
		const operations = answers.filter((steps) => steps.length > 0).map((steps) => ({ name: call.api, start, end, steps, plainRead }));
		this.history.push(...operations);
		return operations.length > 0;
	}

	/** The steps of each operation of the answer. All the steps of one operation occur at one moment. */
	async #answersOf(call: Call): Promise<Step[][]> {
		const { db } = this;
		switch (call.api) {
			case "getItem": {
				const [key] = call.keys;
				const { item } = await db.getItem(key);
				this.#count(call.api, "ok");
				return [[readStep(key, item)]];
			}
			case "batchGetItems": {
				const { items } = await db.batchGetItems({ items: call.keys });
				return items.map((result, i) => {
					this.#count(call.api, result.outcome);
					if (result.outcome !== "ok") {
						throw new Error(`a batch read did not answer: ${result.code}`);
					}
					return [readStep(call.keys[i], result.item)];
				});
			}
			case "transactGetItems": {
				const { items } = await db.transactGetItems({ items: call.keys });
				this.#count(call.api, "ok");
				return [items.map(({ item }, i) => readStep(call.keys[i], item))];
			}
			case "write":
				return [await this.#write(call.ops[0])];
			case "batchWriteItems": {
				const { results } = await db.batchWriteItems({ items: call.ops.map(toTransactWriteItem) as BatchWriteItem[] });
				return results.flatMap((result, i) => {
					const op = call.ops[i];
					if (result.outcome !== "ok") {
						return this.#failedOp(call.api, op, result.outcome === "unknown" ? `unknown: ${result.code}` : result.code);
					}
					this.#count(call.api, "ok");
					return result.operation === "put"
						? [appliedSteps(op, result.version)]
						: [[{ type: "exists", key: keyId(op.key), exists: result.deleted }, ...appliedSteps(op)]];
				});
			}
			case "transactWriteItems": {
				await db.transactWriteItems({ items: call.ops.map(toTransactWriteItem) });
				this.#count(call.api, "ok");
				return [call.ops.flatMap((op) => appliedSteps(op))];
			}
		}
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
	#failedOp(api: string, op: TxOp, code: string): Step[][] {
		this.#count(api, code);
		if (code === "condition_failed") {
			return [failedConditionSteps(op)];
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
 * in one transaction, so that a lost write fails the run when no client read its key.
 */
export async function recordPrograms(db: FokosDB, keys: readonly ItemKey[], programs: readonly Call[][]): Promise<HistoryRecorder> {
	const recorder = new HistoryRecorder(db);
	await Promise.all(
		programs.map(async (calls) => {
			for (const call of calls) {
				await recorder.send(call);
			}
		}),
	);
	// A participant can hold a lock for a short time after the coordinator answers a cancel.
	const deadline = Date.now() + 30_000;
	while (!(await recorder.send({ api: "transactGetItems", keys: [...keys] }))) {
		if (Date.now() > deadline) {
			throw new Error("the last read of the run found a lock or a conflict for 30 s");
		}
		await sleep(50);
	}
	return recorder;
}
