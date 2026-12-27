/**
 * A `query` of `graphGetItems` with a `limit`, over the range partitions of one hash key: it reads one of them
 * at a time, in its order, and stops when it has its items.
 */
import { env } from "cloudflare:workers";
import { beforeAll, describe, expect, it, vi } from "vitest";
import { FokosDB } from "../src/client/db.js";
import type { ConditionExpression, GraphOp } from "../src/client/index.js";
import { TARGET_WAIT } from "./partition-do/helpers.js";
import { makeDB } from "./transactions/tx-helpers.js";

const SORT_KEYS = Array.from({ length: 40 }, (_, i) => `s${String(i).padStart(2, "0")}`);
const PER_PARTITION = 10;
const data = (path: string) => ({ ref: "data", path }) as const;
const sortKeysOf = (items: unknown) => (items as Array<{ sortKey: string }>).map(({ sortKey }) => sortKey);
const evenOnly: ConditionExpression = { op: "eq", args: [data("$.even"), { val: true }] };

describe("graphGetItems — a query with a limit over range partitions", () => {
	let db: FokosDB;

	/** Moves `hashKey` to a range tree, and splits it into range partitions of `PER_PARTITION` items. */
	async function splitOverRange(hashKey: string): Promise<void> {
		await db.admin.repartition({ kind: "key_promotion", hashKey });
		await vi.waitFor(async () => {
			const status = await db.admin.repartitionStatus({ hashKey });
			expect(status.exists && status.promotion?.state).toBe("cleaned");
		}, TARGET_WAIT);
		await db.admin.repartition({ kind: "range_split", target: { hashKey } });
		for (const sortKey of SORT_KEYS.filter((_, i) => i % PER_PARTITION === 0)) {
			await vi.waitFor(async () => {
				const status = await db.admin.repartitionStatus({ hashKey, sortKey });
				expect(status.exists && status.import === null && status.depth).toBe(1);
			}, TARGET_WAIT);
		}
	}

	beforeAll(async () => {
		db = makeDB({
			controlled: true,
			rootTreesN: 1,
			rangeSplitN: SORT_KEYS.length / PER_PARTITION,
			retry: { baseDelayMs: 1, maxDelayMs: 2, maxAttempts: 1 },
		});
		await db.batchWriteItems({
			items: SORT_KEYS.map((sortKey, n) => ({ operation: "put", hashKey: "q", sortKey, data: { n, even: n % 2 === 0 } })),
		});
		await splitOverRange("q");
	}, 60_000);

	/** Each step that reaches the range partition of a sort key fails, until `stop`. */
	async function failPartitionOf(sortKey: string) {
		const status = await db.admin.repartitionStatus({ hashKey: "q", sortKey });
		const owner = env.CONTROLLED_PARTITION_DO.getByName(status.exists ? status.doName : expect.fail("no partition"));
		await owner.testTxResponse("apiGraphGetStep", { error: "lost" });
		return { stop: () => owner.testClearTxResponse("apiGraphGetStep") };
	}

	it("gives the items and the scannedCount of one scan, and makes one step for each range partition that it needs", async () => {
		for (const scanIndexForward of [true, false]) {
			for (const filter of [undefined, evenOnly]) {
				const ordered = scanIndexForward ? SORT_KEYS : [...SORT_KEYS].reverse();
				const matches = filter === undefined ? ordered : ordered.filter((sortKey) => Number(sortKey.slice(1)) % 2 === 0);
				for (const limit of [1, 5, 6, 10, 11, 20, 23, 40, 41]) {
					const { results, stats } = await db.graphGetItems({
						ops: { q: { op: "query", hashKey: "q", limit, scanIndexForward, ...(filter === undefined ? {} : { filter }) } },
					});
					const expected = matches.slice(0, limit);
					const scannedCount = expected.length < limit ? ordered.length : ordered.indexOf(expected.at(-1)!) + 1;
					const name = `limit ${limit}, forward ${scanIndexForward}, filter ${filter !== undefined}`;
					expect(sortKeysOf(results.q.items), name).toEqual(expected);
					expect(results.q, name).toMatchObject({ count: expected.length, scannedCount });
					const steps = Math.ceil(scannedCount / PER_PARTITION);
					expect(stats, name).toMatchObject({ waves: steps, stepRpcs: steps });
				}
			}
		}
	});

	it("keeps the bounds of its sort-key condition in each step", async () => {
		const read = async (op: Partial<Extract<GraphOp, { op: "query" }>>) =>
			(await db.graphGetItems({ ops: { q: { op: "query", hashKey: "q", ...op } } })).results.q;
		for (const sortKeyCondition of [
			{ op: "between", lower: "s08", upper: "s31" },
			{ op: "range", lower: { value: "s08", inclusive: false }, upper: { value: "s31", inclusive: false } },
			{ op: "gt", value: "s09" },
			{ op: "lte", value: "s30" },
			{ op: "begins_with", prefix: "s" },
		] as const) {
			for (const scanIndexForward of [true, false]) {
				// A query with no limit reads its range partitions in parallel.
				const whole = await read({ sortKeyCondition, scanIndexForward });
				expect(await read({ sortKeyCondition, scanIndexForward, limit: 100 })).toEqual(whole);
				expect((await read({ sortKeyCondition, scanIndexForward, limit: 13 })).items).toEqual(whole.items!.slice(0, 13));
			}
		}
	});

	it("does not depend on the range partitions after its last item", async () => {
		const { stop } = await failPartitionOf("s20");
		try {
			// A new client has no routes, so its step goes through the routers.
			const ops = {
				first: { op: "query", hashKey: "q", limit: 20 },
				last: { op: "query", hashKey: "q", limit: 10, scanIndexForward: false },
				crossing: { op: "query", hashKey: "q", limit: 21 },
				after: { op: "forEach", from: "crossing", do: { op: "get", hashKey: { expr: { ref: "hashKey" } } } },
			} satisfies Record<string, GraphOp>;
			const { results, retry } = await new FokosDB(db.options()).graphGetItems({ ops, onFailure: "collect" });
			const failed = { outcome: "unprocessed", code: "foreign_error", error_id: expect.any(String) };
			expect(results).toEqual({
				first: expect.objectContaining({ outcome: "ok", count: 20 }),
				last: expect.objectContaining({ outcome: "ok", count: 10 }),
				crossing: failed,
				after: { outcome: "unprocessed", code: "dependency_unprocessed" },
			});
			// The retry reads the query from its start.
			expect(retry?.ops).toEqual({ crossing: ops.crossing, after: ops.after });
			await stop();
			expect((await db.graphGetItems(retry!)).results.crossing).toMatchObject({ outcome: "ok", count: 21, scannedCount: 21 });
		} finally {
			await stop();
		}
	});

	it("continues from a query in the partition that completes it in one step, and sends the other reads together", async () => {
		const itemsOf = (from: string): GraphOp => ({
			op: "forEach",
			from,
			do: { op: "get", hashKey: { expr: { ref: "hashKey" } }, sortKey: { expr: { ref: "sortKey" } } },
		});
		const one = await db.graphGetItems({ ops: { q: { op: "query", hashKey: "q", limit: 10 }, items: itemsOf("q") } });
		expect(one.results.items).toMatchObject({ outcome: "ok", count: 10 });
		expect(one.stats).toMatchObject({ waves: 1, stepRpcs: 1, localReads: 10 });

		// The two queries share each step, and their dependents start after the second one.
		const two = await db.graphGetItems({
			ops: {
				a: { op: "query", hashKey: "q", limit: 12 },
				b: { op: "query", hashKey: "q", limit: 15, filter: { op: "gte", args: [data("$.n"), { val: 0 }] } },
				items: itemsOf("a"),
			},
		});
		expect(two.results).toMatchObject({ a: { count: 12 }, b: { count: 15 }, items: { count: 12 } });
		expect(two.stats).toMatchObject({ waves: 3, stepRpcs: 3, localReads: 0 });
	});

	it("keeps its first items when the rest of it does not fit after the other reads of a step", async () => {
		await db.batchWriteItems({ items: SORT_KEYS.map((sortKey) => ({ operation: "put", hashKey: "large", sortKey, data: "x" })) });
		await splitOverRange("large");
		// The second range partition has 14 MiB on the wire, so one answer holds the rest of only one query.
		for (const sortKey of SORT_KEYS.slice(PER_PARTITION, 2 * PER_PARTITION)) {
			await db.putItem({ hashKey: "large", sortKey, data: "x".repeat(700 * 1024) });
		}
		const query = { op: "query", hashKey: "large", limit: 20 } as const;
		const { results, stats } = await db.graphGetItems({ ops: { a: query, b: query } });
		for (const result of [results.a, results.b]) {
			expect(sortKeysOf(result.items)).toEqual(SORT_KEYS.slice(0, 20));
			expect(result).toMatchObject({ count: 20, scannedCount: 20 });
		}
		expect(stats.waves).toBe(3);
	});
});
