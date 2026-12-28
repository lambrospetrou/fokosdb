// Random writes go to a table with two GSIs. A short time after the writes, each GSI must hold exactly the
// entries that the items of the table give.
//
// The suite reads the items back and calculates the entries from them, so it needs no model of the writes.
// The model suites of this directory check that a write gives the correct item.
import { runInDurableObject } from "cloudflare:test";
import fc from "fast-check";
import { describe, expect, it, vi } from "vitest";
import { FokosDB } from "../../src/client/db.js";
import type { FokosDBPartitionDO } from "../../src/server/do-partition.js";
import { FokosError } from "../../src/shared/errors.js";
import type { TransactWriteItem } from "../../src/shared/transaction-api-types.js";
import { testNamespaces } from "../namespaces.js";
import { TARGET_WAIT } from "../partition-do/helpers.js";
import { testPartitionStub } from "../stub-helpers.js";
import { keyId, propertyRuns, rootPartitionOf, type ItemKey } from "./harness.js";

const PROPERTY_RUNS = propertyRuns(8);
// A run takes about 0.5 s alone. This allows for the load of the full suite. A failure shrinks until this limit.
// The test timeout comes later, because it hides the report.
const PROPERTY_TIME_LIMIT_MS = PROPERTY_RUNS * 3_000 + 30_000;

// ─── The program ──────────────────────────────────────────────────────────────

/** One call of the public API: the name of a method of `FokosDB`, and its request. */
type Call = { api: "putItem" | "updateItem" | "deleteItem" | "batchWriteItems" | "transactWriteItems"; request: unknown };

const KEYS: readonly ItemKey[] = [
	{ hashKey: "k1", sortKey: "a" },
	{ hashKey: "k1", sortKey: "b" },
	{ hashKey: "k2" },
	{ hashKey: "k3" },
	{ hashKey: new Uint8Array([1, 2]), sortKey: new Uint8Array([3]) },
];

// Two values only, so that items share a GSI key and a write frequently gives an item its earlier GSI key again.
// The two values are in different root partitions of a GSI.
const arbAttribute = fc.oneof(
	{ weight: 5, arbitrary: fc.constantFrom("x", "z") },
	// An item with one of these values, or with no value, has no entry in the GSI of the attribute.
	{ weight: 1, arbitrary: fc.constantFrom("", null, 7, true) },
);
const arbData = fc.oneof(
	{ weight: 8, arbitrary: fc.record({ status: arbAttribute, at: arbAttribute, owner: arbAttribute }, { requiredKeys: [] }) },
	{ weight: 1, arbitrary: fc.constant("text") },
);
// No TTL, a time in the past, and two times in the future.
const arbTtlAt = fc.constantFrom(undefined, undefined, undefined, 1, 4_000_000_000, 4_000_000_001);
const arbPath = fc.constantFrom("status", "at", "owner").map((name) => ({ ref: "data" as const, path: `$.${name}` }));
const arbUpdate = fc.oneof(
	{ weight: 3, arbitrary: fc.tuple(arbPath, arbAttribute).map(([target, val]) => [{ action: "set" as const, target, value: { val } }]) },
	{ weight: 1, arbitrary: arbPath.map((target) => [{ action: "remove" as const, target }]) },
);

const arbKey = fc.constantFrom(...KEYS);
const arbPut = fc
	.tuple(arbKey, arbData, arbTtlAt)
	.map(([key, data, ttlAt]): TransactWriteItem => ({ operation: "put", ...key, data, ttlAt }));
const arbDelete = arbKey.map((key): TransactWriteItem => ({ operation: "delete", ...key }));
const arbUpdateItem = fc
	.tuple(arbKey, arbUpdate, arbTtlAt)
	.map(([key, update, ttlAt]): TransactWriteItem => ({ operation: "update", ...key, update, ttlAt }));
const oneToFour = (write: fc.Arbitrary<TransactWriteItem>) => fc.uniqueArray(write, { minLength: 1, maxLength: 4, selector: keyId });
const arbCall: fc.Arbitrary<Call> = fc.oneof(
	{ weight: 3, arbitrary: arbPut.map((request): Call => ({ api: "putItem", request })) },
	{ weight: 3, arbitrary: arbUpdateItem.map((request): Call => ({ api: "updateItem", request })) },
	{ weight: 2, arbitrary: arbDelete.map((request): Call => ({ api: "deleteItem", request })) },
	{ weight: 2, arbitrary: oneToFour(fc.oneof(arbPut, arbDelete)).map((items): Call => ({ api: "batchWriteItems", request: { items } })) },
	{
		weight: 3,
		arbitrary: oneToFour(fc.oneof(arbPut, arbUpdateItem, arbDelete)).map(
			(items): Call => ({ api: "transactWriteItems", request: { items } }),
		),
	},
);
// The GSIs must agree after each round. In a round, the writes do not wait for the GSIs, so one export can
// have only the last of some images. A write of a later round changes an entry that a GSI has.
const arbRounds = fc.array(fc.array(arbCall, { minLength: 1, maxLength: 8 }), { minLength: 1, maxLength: 11 });

async function send(db: FokosDB, { api, request }: Call): Promise<void> {
	try {
		const answer = await (db[api] as (request: unknown) => Promise<{ results?: { outcome: string }[] }>).call(db, request);
		if (api === "batchWriteItems") {
			expect(answer.results?.filter(({ outcome }) => outcome !== "ok")).toEqual([]);
		}
	} catch (e) {
		// An update does not apply to a text item. The check reads what the table then has.
		if (!FokosError.is(e) || e.origin !== "caller") {
			throw e;
		}
	}
}

// ─── The entries ──────────────────────────────────────────────────────────────

/** One entry as text, so that two entries compare and an error shows them: the GSI, its keys, the base keys, the data, and the TTL. */
const entryText = (...fields: unknown[]) => JSON.stringify(fields);

async function drain<I>(readPage: (cursor?: string) => Promise<{ items: I[]; cursor?: string }>): Promise<I[]> {
	const items: I[] = [];
	let cursor: string | undefined;
	do {
		const page = await readPage(cursor);
		items.push(...page.items);
		cursor = page.cursor;
	} while (cursor !== undefined);
	return items;
}

const isGsiKey = (value: unknown) => typeof value === "string" && value !== "";

/** The entries that the items of the table give, from the definitions of the two GSIs in `GsiMaterializationDO`. */
async function expectedEntries(db: FokosDB): Promise<string[]> {
	const items = await drain((cursor) => db.scanItems({ cursor }));
	return items.flatMap(({ hashKey, sortKey, data, ttlAt }) => {
		const { status, at, owner } = data as { status?: unknown; at?: unknown; owner?: unknown };
		return [
			...(isGsiKey(status) && isGsiKey(at) ? [entryText("byStatus", status, at, hashKey, sortKey, data, ttlAt)] : []),
			...(isGsiKey(owner) ? [entryText("byOwner", owner, undefined, hashKey, sortKey, { status }, ttlAt)] : []),
		];
	});
}

async function actualEntries(db: FokosDB): Promise<string[]> {
	const entries = await Promise.all(
		(["byStatus", "byOwner"] as const).map(async (gsi) =>
			(await drain((cursor) => db.gsi(gsi).scanItems({ cursor }))).map((e) =>
				entryText(gsi, e.hashKey, e.sortKey, e.baseHashKey, e.baseSortKey, e.data, e.ttlAt),
			),
		),
	);
	return entries.flat();
}

/** Fails when the GSIs do not have exactly the entries that the items give. */
async function compareGsis(db: FokosDB): Promise<void> {
	const expected = await expectedEntries(db);
	const actual = await actualEntries(db);
	const missing = expected.filter((entry) => !actual.includes(entry));
	const extra = actual.filter((entry, i) => !expected.includes(entry) || actual.indexOf(entry) !== i);
	if (missing.length + extra.length > 0) {
		throw new Error(["the GSIs do not agree with the table", "missing:", ...missing, "extra:", ...extra].join("\n"));
	}
}

const waitForGsis = (db: FokosDB) => vi.waitFor(() => compareGsis(db), TARGET_WAIT);

// ─── The suite ────────────────────────────────────────────────────────────────

const makeGsiDB = () =>
	new FokosDB({
		table: { name: `test.pbt.${crypto.randomUUID()}`, rootTreesN: 2, hashSplitN: 2 },
		namespaces: testNamespaces("PARTITION_DO", "TRANSACTION_COORDINATOR_DO", "GSI_MATERIALIZATION_DO"),
		captureChanges: true,
	});

describe("FokosDB GSIs — convergence property", () => {
	it("each GSI gets the entries that the items give", { timeout: PROPERTY_TIME_LIMIT_MS + 30_000 }, async () => {
		await fc.assert(
			fc.asyncProperty(arbRounds, async (rounds) => {
				const db = makeGsiDB();
				for (const calls of rounds) {
					for (const call of calls) {
						await send(db, call);
					}
					await waitForGsis(db);
				}
			}),
			{ numRuns: PROPERTY_RUNS, interruptAfterTimeLimit: PROPERTY_TIME_LIMIT_MS, markInterruptAsFailure: true },
		);
	});

	it.each([
		{ defect: "an extra entry", sql: "DELETE FROM items", report: /extra:\n\["byStatus","x","x","k2"/ },
		{
			defect: "an old entry",
			sql: `UPDATE items SET data = jsonb('{"status":"y","at":"x"}')`,
			report: /missing:\n\["byStatus","y".*\nextra:\n\["byStatus","x"/,
		},
	])("finds $defect", async ({ sql, report }) => {
		const db = makeGsiDB();
		const key = { hashKey: "k2" };
		await db.putItem({ ...key, data: { status: "x", at: "x" } });
		await waitForGsis(db);
		// The partition does not see this change, so it does not export it.
		await runInDurableObject(testPartitionStub(rootPartitionOf(db, key)), (_: FokosDBPartitionDO, state: DurableObjectState) => {
			state.storage.sql.exec(sql);
		});
		await expect(compareGsis(db)).rejects.toThrow(report);
	});
});
