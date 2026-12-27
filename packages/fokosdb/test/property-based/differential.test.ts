// Two tables with the same options get the same calls, one after the other. Only table B gets repartitions,
// and each answer must be the same on both tables. Thus a repartition must not change an answer.
//
// A repartition continues in the background, so the next calls meet the import. The size caps are far above
// what a run writes, so no partition splits alone, and the program sets where each repartition starts.
//
// Table A gives the correct answer, so the suite predicts nothing. It does not find a defect that is the same
// on both tables. The model suites of this directory find it.
import fc from "fast-check";
import { runInDurableObject } from "cloudflare:test";
import { describe, expect, it, vi } from "vitest";
import type { RepartitionRequest } from "../../src/client/admin.js";
import type { FokosDB } from "../../src/client/db.js";
import type { FokosDBPartitionDO } from "../../src/server/do-partition.js";
import type { BatchWriteItem } from "../../src/shared/batch-api-types.js";
import { FOKOS_DB_CODES, FokosTransactionCancelledError } from "../../src/shared/errors-operations.js";
import { FokosError, FokosUnavailableError } from "../../src/shared/errors.js";
import type { TransactWriteItem } from "../../src/shared/transaction-api-types.js";
import type { QueryItemsOptions, ScanItemsOptions } from "../../src/shared/types.js";
import { SHARDING_UNAVAILABLE_CODES } from "../../src/sharding/errors.js";
import { testPartitionStub } from "../stub-helpers.js";
import {
	arbItemData,
	cancelCode,
	expectEndState,
	keyId,
	makeTestDB,
	propertyRuns,
	retryWhile,
	rootPartitionOf,
	toTransactWriteItem,
	txOpArbitrary,
	untilAvailable,
	type ItemKey,
} from "./harness.js";

const DEFAULT_RUNS = 8;
const PROPERTY_RUNS = propertyRuns(DEFAULT_RUNS);
// An import takes less than 1 s, so a wait of this time finds one that does not end.
const WAIT = { timeout: 30_000, interval: 10 };
// A run takes about 1 s alone. This allows for the load of the full suite, and for one wait that fails. A failure
// shrinks until this limit. The test timeout comes later, because it hides the report.
const PROPERTY_TIME_LIMIT_MS = PROPERTY_RUNS * 5_000 + 60_000;
const PROPERTY_TIMEOUT_MS = PROPERTY_TIME_LIMIT_MS + 30_000;

// ─── The program ──────────────────────────────────────────────────────────────

/** One call of the public API: the name of a method of `FokosDB`, and its request. */
type Call =
	| { api: "getItem"; request: ItemKey }
	| { api: "putItem" | "updateItem" | "deleteItem"; request: TransactWriteItem & { returnValues?: string } }
	| { api: "batchGetItems" | "transactGetItems"; request: { items: ItemKey[] } }
	| { api: "batchWriteItems" | "transactWriteItems"; request: { items: TransactWriteItem[] } }
	| { api: "queryItems"; request: QueryItemsOptions }
	| { api: "scanItems"; request: ScanItemsOptions };

type Step = Call | { repartition: RepartitionRequest };

// One hash key has many items, so that its range tree can split.
const HOT = "hot";
const SORT_KEYS = [undefined, "a", "b", "c", "d", new Uint8Array([1]), new Uint8Array([2])];
const KEYS: readonly ItemKey[] = [
	...SORT_KEYS.map((sortKey) => ({ hashKey: HOT, sortKey })),
	...["k1", "k2", "k3", new Uint8Array([3, 4])].map((hashKey) => ({ hashKey })),
];

// No item expires during a run.
const TTL_AT = 4_000_000_000;
// Most keys start with an item, and half of the items have a TTL.
const FIRST_CALL: Call = {
	api: "batchWriteItems",
	request: {
		items: KEYS.filter((_, i) => i % 3 !== 2).map((key, i) => ({
			operation: "put",
			...key,
			data: { n: i },
			ttlAt: i % 2 === 0 ? TTL_AT + i : undefined,
		})),
	},
};

// Puts each key that has no item. A range split waits until its partition has two items.
const FILL: Call = {
	api: "batchWriteItems",
	request: {
		items: KEYS.map((key) => ({
			operation: "put",
			...key,
			data: "fill",
			condition: { op: "not_exists", args: [{ ref: "hashKey" }] },
		})),
	},
};

const arbKey = fc.constantFrom(...KEYS);
const oneToFour = <T extends ItemKey>(item: fc.Arbitrary<T>) => fc.uniqueArray(item, { minLength: 1, maxLength: 4, selector: keyId });
const arbTtlAt = fc.option(fc.integer({ min: TTL_AT, max: TTL_AT + 9 }), { nil: undefined });
const arbWrite = fc.tuple(txOpArbitrary(arbKey, arbItemData), arbTtlAt).map(
	([op, ttlAt]): TransactWriteItem => ({
		...toTransactWriteItem(op),
		...(op.operation === "put" || op.operation === "update" ? { ttlAt } : {}),
		returnValuesOnConditionCheckFailure: "all_old",
	}),
);
const arbWriteOf = (...operations: TransactWriteItem["operation"][]) => arbWrite.filter(({ operation }) => operations.includes(operation));

const arbSingleWrite = fc.tuple(arbWriteOf("put", "update", "delete"), fc.constantFrom("none", "all_old")).map(
	([write, returnValues]): Call => ({
		api: write.operation === "put" ? "putItem" : write.operation === "update" ? "updateItem" : "deleteItem",
		request: { ...write, returnValues },
	}),
);
const arbQuery = fc.record({
	hashKey: fc.constantFrom(HOT, HOT, "k1"),
	sortKeyCondition: fc.constantFrom(undefined, { op: "gte", value: "b" } as const, { op: "between", lower: "a", upper: "c" } as const),
	scanIndexForward: fc.boolean(),
});
const arbCall: fc.Arbitrary<Call> = fc.oneof(
	{ weight: 4, arbitrary: arbSingleWrite },
	{ weight: 1, arbitrary: arbKey.map((request): Call => ({ api: "getItem", request })) },
	{ weight: 1, arbitrary: oneToFour(arbKey).map((items): Call => ({ api: "batchGetItems", request: { items } })) },
	{ weight: 1, arbitrary: oneToFour(arbKey).map((items): Call => ({ api: "transactGetItems", request: { items } })) },
	{ weight: 2, arbitrary: oneToFour(arbWriteOf("put", "delete")).map((items): Call => ({ api: "batchWriteItems", request: { items } })) },
	{ weight: 4, arbitrary: oneToFour(arbWrite).map((items): Call => ({ api: "transactWriteItems", request: { items } })) },
	{
		weight: 2,
		arbitrary: fc
			.tuple(fc.array(arbQuery, { minLength: 1, maxLength: 2 }), fc.constantFrom(undefined, 2))
			.map(([queries, limit]): Call => ({ api: "queryItems", request: { queries, limit } })),
	},
	{ weight: 1, arbitrary: fc.constantFrom(undefined, 3).map((limit): Call => ({ api: "scanItems", request: { limit } })) },
);

const PROMOTE_HOT: Step = { repartition: { kind: "key_promotion", hashKey: HOT } };
const arbRepartition: fc.Arbitrary<RepartitionRequest> = fc.oneof(
	{ weight: 2, arbitrary: arbKey.map(({ hashKey }) => ({ kind: "hash_split" as const, target: { hashKey } })) },
	{ weight: 1, arbitrary: arbKey.map(({ hashKey }) => ({ kind: "key_promotion" as const, hashKey })) },
	{
		weight: 4,
		arbitrary: fc.constantFrom(...SORT_KEYS).map((sortKey) => ({ kind: "range_split" as const, target: { hashKey: HOT, sortKey } })),
	},
);
const arbStep: fc.Arbitrary<Step> = fc.oneof(
	{ weight: 3, arbitrary: arbCall },
	{ weight: 1, arbitrary: arbRepartition.map((repartition) => ({ repartition })) },
);
// The shrink replaces a step by `undefined`, so a counterexample can have fewer steps than `minLength`.
const arbSteps = fc
	.array(fc.option(arbStep, { nil: undefined, freq: 100 }), { minLength: 20, maxLength: 40 })
	.map((steps) => steps.filter((step) => step !== undefined));
// A range split needs a promoted key, so each program asks for a promotion of the hot key near its start.
const arbProgram = fc.tuple(fc.nat({ max: 9 }), arbSteps).map(([at, steps]) => steps.toSpliced(at, 0, PROMOTE_HOT));

// ─── The answers ──────────────────────────────────────────────────────────────

const TRANSIENT_CODES = new Set(Object.values(FOKOS_DB_CODES).flatMap(({ code, retryable }) => (retryable ? [code as string] : [])));

/** True when the call applied nothing, and the same call can get a different answer later. */
const isTransient = (e: unknown): boolean =>
	FokosTransactionCancelledError.is(e)
		? e.results.some((result) => TRANSIENT_CODES.has(cancelCode(result) ?? ""))
		: FokosError.is(e) && TRANSIENT_CODES.has(e.code);

/** Sends one call until it gets an answer that does not change. An error of the library is an answer too. */
async function answerOf(db: FokosDB, { api, request }: Call): Promise<unknown> {
	const deadline = Date.now() + WAIT.timeout;
	const batchResults: { outcome: string }[] = [];
	const send = async (): Promise<unknown> => {
		switch (api) {
			case "batchGetItems":
			case "batchWriteItems": {
				// Each operation of a batch answers alone, so only the operations with no answer go again.
				const left = [...request.items.keys()].filter((i) => batchResults[i] === undefined);
				const items = left.map((i) => request.items[i]);
				const results =
					api === "batchGetItems"
						? (await db.batchGetItems({ items })).items
						: (await db.batchWriteItems({ items: items as BatchWriteItem[] })).results;
				results.forEach((result, n) => {
					if (result.outcome !== "unprocessed" || !TRANSIENT_CODES.has(result.code)) {
						batchResults[left[n]] = result;
					}
				});
				if (left.some((i) => batchResults[i] === undefined)) {
					throw new FokosUnavailableError(SHARDING_UNAVAILABLE_CODES.partition_migrating, { message: "the batch is not complete" });
				}
				return batchResults;
			}
			case "queryItems":
			case "scanItems": {
				const items: unknown[] = [];
				let cursor: string | undefined;
				do {
					const page = api === "queryItems" ? await db.queryItems({ ...request, cursor }) : await db.scanItems({ ...request, cursor });
					items.push(...page.items);
					cursor = page.cursor;
				} while (cursor !== undefined);
				return items;
			}
			default:
				return await (db[api] as (request: unknown) => Promise<unknown>).call(db, request);
		}
	};
	try {
		return await retryWhile(send, (e) => isTransient(e) && Date.now() < deadline);
	} catch (e) {
		if (!FokosError.is(e)) {
			throw e;
		}
		const { code, reason, results } = e as FokosError & { reason?: unknown; results?: unknown };
		return { code, reason, results };
	}
}

// These fields name partitions, costs, and one call. A version can differ too, and `#compareVersions` compares it.
const NOT_COMPARED = new Set(["meta", "partitionIndex", "transactionId", "idempotencyToken", "error_id", "version"]);

const isRecord = (value: unknown): value is Record<string, unknown> =>
	typeof value === "object" && value !== null && !(value instanceof Uint8Array);

/** `answer` with only the fields that must be the same on both tables. */
function comparable(answer: unknown): unknown {
	if (Array.isArray(answer)) {
		return answer.map(comparable);
	}
	if (!isRecord(answer)) {
		return answer;
	}
	const fields = Object.entries(answer).filter(([name]) => !NOT_COMPARED.has(name));
	return Object.fromEntries(fields.map(([name, value]) => [name, name === "data" ? value : comparable(value)]));
}

/** Each version in `answer`, with the key of its item. An answer with no key is for the operation at its index in `keys`. */
function versionsIn(answer: unknown, keys: ItemKey | readonly ItemKey[]): { id: string; version: number }[] {
	if (Array.isArray(answer)) {
		return answer.flatMap((value, i) => versionsIn(value, Array.isArray(keys) ? keys[i] : keys));
	}
	if (!isRecord(answer)) {
		return [];
	}
	const key = "hashKey" in answer ? (answer as ItemKey) : keys;
	return Object.entries(answer).flatMap(([name, value]) => {
		if (name === "version") {
			return [{ id: keyId(key as ItemKey), version: value as number }];
		}
		return name === "data" || name === "meta" ? [] : versionsIn(value, key);
	});
}

class TwoTables {
	readonly a = makeTestDB();
	readonly b = makeTestDB();
	/** The partitions of B that queued a repartition, and the kind of each repartition. */
	readonly queued: { kind: RepartitionRequest["kind"]; partitionId: string }[] = [];
	/**
	 * For each item, the version on B minus the version on A. A partition starts a new item above the highest
	 * version that it deleted, so the two versions can differ. The difference stays the same until a delete.
	 */
	readonly #versionOffsets = new Map<string, number>();
	/** The highest version of each key on B. The versions of a key do not go down, also after a delete. */
	readonly #highestOnB = new Map<string, number>();

	/** Sends the steps one after the other. It fails on the first answer that is not the same on both tables. */
	async run(steps: readonly Step[]): Promise<void> {
		for (const step of steps) {
			await ("repartition" in step ? this.#repartition(step.repartition) : this.#call(step));
		}
	}

	/** Waits until B completes each repartition. */
	async settle(): Promise<void> {
		for (const { partitionId } of this.queued) {
			await vi.waitFor(async () => {
				const status = await this.b.admin.repartitionStatus({ partitionId });
				expect(status).toMatchObject({ exists: true, unfinishedPromotions: 0 });
				expect(["cleaned", undefined]).toContain(status.exists ? status.split?.state : undefined);
			}, WAIT);
		}
	}

	async #repartition(request: RepartitionRequest): Promise<void> {
		const { queued, kind, partitionId } = await untilAvailable(() => this.b.admin.repartition(request));
		if (queued) {
			this.queued.push({ kind, partitionId });
		}
	}

	async #call(call: Call): Promise<void> {
		const [onA, onB] = await Promise.all([answerOf(this.a, call), answerOf(this.b, call)]);
		expect(comparable(onB), `the answer of table B to ${call.api}`).toEqual(comparable(onA));
		this.#compareVersions(call, onA, onB);
	}

	#compareVersions({ api, request }: Call, onA: unknown, onB: unknown): void {
		const keys = "items" in request ? request.items : (request as ItemKey);
		const versionsOnA = versionsIn(onA, keys);
		const versionsOnB = versionsIn(onB, keys);
		expect(versionsOnB.map(({ id }) => id)).toEqual(versionsOnA.map(({ id }) => id));
		const highestBefore = new Map(this.#highestOnB);
		for (const [i, { id, version }] of versionsOnB.entries()) {
			const offset = version - versionsOnA[i].version;
			const what = `the version of ${id} on table B, after ${api}`;
			expect(offset, `${what}, minus the version on table A`).toBe(this.#versionOffsets.get(id) ?? offset);
			expect(version, what).toBeGreaterThanOrEqual(highestBefore.get(id) ?? 0);
			this.#versionOffsets.set(id, offset);
			this.#highestOnB.set(id, Math.max(version, this.#highestOnB.get(id) ?? 0));
		}
		for (const write of [keys].flat()) {
			if ("operation" in write && write.operation === "delete") {
				this.#versionOffsets.delete(keyId(write));
			}
		}
	}
}

// ─── The suite ────────────────────────────────────────────────────────────────

describe("FokosDB repartition — differential property", () => {
	it("a repartition changes no answer", { timeout: PROPERTY_TIMEOUT_MS }, async () => {
		const kinds = new Set<string>();
		let runs = 0;
		await fc.assert(
			fc.asyncProperty(arbProgram, async (program) => {
				const tables = new TwoTables();
				await tables.run([FIRST_CALL, ...program, FILL]);
				// Until an import is complete, a read goes to the source. Only this scan reads all the copies.
				await tables.settle();
				await tables.run([{ api: "scanItems", request: {} }]);
				await expectEndState(tables.b);
				tables.queued.forEach(({ kind }) => kinds.add(kind));
				runs++;
			}),
			{ numRuns: PROPERTY_RUNS, interruptAfterTimeLimit: PROPERTY_TIME_LIMIT_MS, markInterruptAsFailure: true },
		);

		// A replay of a few runs can be too short for each kind.
		if (runs >= DEFAULT_RUNS) {
			expect([...kinds].sort()).toEqual(["hash_split", "key_promotion", "range_split"]);
		}
	});

	it.each([
		{ changes: "a TTL", set: "ttl_epoch_utc_seconds = NULL", report: "the answer of table B to getItem" },
		{ changes: "a version", set: "v = v + 1", report: /the version of \S+ on table B/ },
	])("finds $changes that changes on one table only", async ({ set, report }) => {
		const tables = new TwoTables();
		const key = KEYS[0];
		await tables.run([FIRST_CALL, { api: "getItem", request: key }]);
		await runInDurableObject(testPartitionStub(rootPartitionOf(tables.b, key)), (_: FokosDBPartitionDO, state: DurableObjectState) => {
			state.storage.sql.exec(`UPDATE items SET ${set}`);
		});
		await expect(tables.run([{ api: "getItem", request: key }])).rejects.toThrow(report);
	});
});
