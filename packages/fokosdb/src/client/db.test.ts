import { env } from "cloudflare:workers";
import { describe, expect, expectTypeOf, it, vi } from "vitest";
import { FokosDB } from "./db.js";
import { isFokosDBError } from "../shared/errors-operations.js";
import { FokosDBStd } from "./fokos-std.js";
import invariant from "../shared/invariant.js";
import { FokosDBTransactionCoordinatorDO } from "../server/do-transaction-coordinator.js";
import { FokosDBPartitionDO } from "../server/do-partition.js";
import {
	DEFAULT_EVALUATED_ITEMS_PER_PAGE,
	DEFAULT_RESPONSE_BYTES_PER_PAGE,
	MAX_EVALUATED_BYTES_PER_PAGE,
	MAX_EVALUATED_ITEMS_PER_PAGE,
	MAX_PARTITION_VISITS_PER_PAGE,
	MAX_RESPONSE_BYTES_PER_PAGE,
} from "../shared/query/page-budget.js";
import { testNamespaces, type PartitionNamespaceKey } from "../../test/namespaces.js";
import { namespaceFingerprint } from "../shared/namespaces.js";
import { FokosShardingClient } from "../sharding/client.js";
import type { FokosOperationSpec } from "../sharding/runtime-types.js";
import { MAX_ITEM_BYTES, MAX_ITEMS_PER_REQUEST } from "../shared/transaction-limits.js";
import { KeyCodec } from "../sharding/key-codec.js";
import type { ConditionExpression, ProjectionExpression } from "../protocol/fokosdb/expressions.js";
import type { JsonValue } from "../protocol/fokosdb/json.js";
import type { GsiReadItem, ProjectedItem, ProjectedReadItem, QueryItemsOptions, ReadItem, ReadResultItem } from "../shared/types.js";
import type { BatchGetItemResult } from "../shared/batch-api-types.js";
import { fokosErrorWith } from "../../test/errors-matchers.js";
import { attachRouting } from "../sharding/envelope.js";
import { FokosUnavailableError, type FokosError } from "../shared/errors.js";
import { SHARDING_UNAVAILABLE_CODES } from "../sharding/errors.js";
import { TestPartition } from "../../test/partition-do/partition-harness.js";
import { owningPartition } from "../../test/transactions/tx-helpers.js";
import { TARGET_WAIT } from "../../test/partition-do/helpers.js";
import type { TestCustomOps } from "../../test/custom-ops.js";
import type { CallPartitionResult } from "../shared/custom-operation-types.js";

// Run the whole suite against every partition DO namespace so a divergence in a customer-provided
// class (e.g. CUSTOM_PARTITION_DO) is caught as a regression. makeDB is the only namespace-coupled
// point, so binding it once per case via closure keeps every test body untouched.
// Every case under "isolated-fixture cases" builds its own table, so they all run concurrently.
// A describe that installs a prototype or module spy stays outside the block: a sequential
// describe is a barrier the runner never overlaps with the concurrent tests.
describe.each(["PARTITION_DO", "CUSTOM_PARTITION_DO"] as const)("FokosDB over %s", (ns) => {
	const makeDB = () => makeDBFor(ns);

	// Every case here builds its own table, so all of them run concurrently.
	describe.concurrent("isolated-fixture cases", () => {
		describe("FokosDB — public results carry no internal routing state", () => {
			// The envelope's route evidence and its `_hint.rangeAncestors` are partition-to-partition routing
			// state whose boundaries are KeyBytes, so leaking them would also serialize as {"0":97,"1":98}
			// over HTTP. db.ts is the boundary where they stop. Asserted on every method that returns a
			// meta, and on the per-partition metas, since each is a separate exit that has to build it.
			it("returns a public meta on every method, and no routing evidence", async () => {
				const db = makeDB();

				const put = await db.putItem({ hashKey: "alice", sortKey: "sk1", data: "x" });
				const get = await db.getItem({ hashKey: "alice", sortKey: "sk1" });
				const missing = await db.getItem({ hashKey: "alice", sortKey: "nope" });
				const query = await db.queryItems({ queries: [{ hashKey: "alice" }] });
				const write = await db.transactWriteItems({ items: [{ operation: "put", hashKey: "alice", sortKey: "sk2", data: "y" }] });
				const read = await db.transactGetItems({ items: [{ hashKey: "alice", sortKey: "sk1" }] });
				const upd = await db.updateItem({
					hashKey: "alice",
					sortKey: "sk3",
					update: [{ action: "set", target: { ref: "data", path: "$.n" }, value: { val: 1 } }],
				});
				const del = await db.deleteItem({ hashKey: "alice", sortKey: "sk1" });

				// The table has one root partition, which runs every request.
				const root = put.meta.partitions[0];
				invariant(root.servedByActorName, "a single-partition result names its partition");
				expect(root.servedByActorId).toBe(env[ns].idFromName(root.servedByActorName).toString());
				for (const meta of [put.meta, get.meta, missing.meta, query.meta, write.meta, read.meta, upd.meta, del.meta]) {
					expect(meta).not.toHaveProperty("servedBy");
					expect(meta).not.toHaveProperty("coordinator");
					expect(meta.forwardCount).toBe(0);
					expect(meta.partitions).toHaveLength(1);
					for (const entry of meta.partitions) {
						expect(entry).not.toHaveProperty("_rangeAncestors");
						expect(entry).not.toHaveProperty("actorId");
						expect(entry).toMatchObject({ servedByActorId: root.servedByActorId, servedByActorName: root.servedByActorName, hashDepth: 0 });
						// A hash partition has no range depth.
						expect(entry).not.toHaveProperty("rangeDepth");
					}
				}
				expect(read.items[0].partitionIndex).toBe(0);
				// A transaction entry carries no counts.
				expect(write.meta.partitions[0]).not.toHaveProperty("rowsRead");
				expect(query.meta.partitions[0].itemCount).toBe(query.items.length);
			});
		});

		describe("FokosDB — TTL", () => {
			it("stores, returns, and clears ttlAt", async () => {
				const db = makeDB();
				const ttlAt = Math.floor(Date.now() / 1000) + 3600;

				await db.putItem({ hashKey: "ttl", sortKey: "item", data: "v1", ttlAt });
				expect(await db.getItem({ hashKey: "ttl", sortKey: "item" })).toMatchObject({ item: { ttlAt } });
				expect((await db.queryItems({ queries: [{ hashKey: "ttl" }] })).items[0].ttlAt).toBe(ttlAt);

				await db.putItem({ hashKey: "ttl", sortKey: "item", data: "v2" });
				const cleared = await db.getItem({ hashKey: "ttl", sortKey: "item" });
				expect(cleared).toMatchObject({ item: { data: "v2" } });
				// An item with no TTL has no `ttlAt` key, on every read path.
				expect(cleared.item).not.toHaveProperty("ttlAt");
				expect((await db.queryItems({ queries: [{ hashKey: "ttl" }] })).items[0]).not.toHaveProperty("ttlAt");
				const projected = await db.getItem({ hashKey: "ttl", sortKey: "item", projection: [{ expr: { ref: "version" } }] });
				expect(projected.item).not.toHaveProperty("ttlAt");
			});

			it.each([0, -1, 1.5])("rejects invalid ttlAt %s for direct and transactional puts", async (ttlAt) => {
				const db = makeDB();
				await expect(db.putItem({ hashKey: "invalid-ttl", data: "v", ttlAt })).rejects.toThrow(fokosErrorWith("ttl_at_invalid"));
				await expect(db.transactWriteItems({ items: [{ hashKey: "invalid-ttl-tx", operation: "put", data: "v", ttlAt }] })).rejects.toThrow(
					fokosErrorWith("ttl_at_invalid"),
				);
			});

			it("accepts a past ttlAt and deletes the item in a later cycle", async () => {
				const db = makeDB();
				const ttlAt = Math.max(1, Math.floor(Date.now() / 1000) - 1);
				await db.putItem({ hashKey: "past-ttl", data: "v", ttlAt });
				// The sweep can legally run before this read, so only a row that survived is checked.
				const first = await db.getItem({ hashKey: "past-ttl" });
				if (first.item) {
					expect(first.item.ttlAt).toBe(ttlAt);
				}

				await vi.waitFor(async () => expect((await db.getItem({ hashKey: "past-ttl" })).item).toBeUndefined(), {
					timeout: 3_000,
					interval: 100,
				});
			});
		});

		describe("FokosDB.queryItems — projections", () => {
			it("returns flat projected records by resolved name", async () => {
				const db = makeDB();
				await db.putItem({ hashKey: "alice", sortKey: "a1", data: { n: 1, s: "x" } });
				await db.putItem({ hashKey: "alice", sortKey: "a2", data: { s: "y" } });
				await db.putItem({ hashKey: "alice", sortKey: "a3", data: { n: 3, s: "z", k: [1, 2] } });
				await db.putItem({ hashKey: "alice", sortKey: "a4", data: "text-item" });

				const res = await db.queryItems({
					queries: [{ hashKey: "alice" }],
					projection: [
						{ expr: { ref: "sortKey" }, as: "id" },
						{ expr: { ref: "data", path: "$.n" } },
						{ expr: { ref: "data", path: "$.k" }, as: "k" },
						{ expr: { fn: "sqlite.upper", args: [{ ref: "data", path: "$.s" }] }, as: "S" },
						{ expr: { ref: "data" } },
					],
				});

				expect(res.items).toEqual([
					{ kind: "projected", data: { id: "a1", "$.n": 1, S: "X", data: { n: 1, s: "x" } } },
					{ kind: "projected", data: { id: "a2", S: "Y", data: { s: "y" } } },
					{ kind: "projected", data: { id: "a3", "$.n": 3, k: [1, 2], S: "Z", data: { n: 3, s: "z", k: [1, 2] } } },
					// A path over a text item is missing. A function over a missing argument sees NULL.
					{ kind: "projected", data: { id: "a4", S: null, data: "text-item" } },
				]);
				// A missing cell leaves the key absent, not undefined.
				expect(Object.keys(res.items[1].data)).not.toContain("$.n");
				expect(res.count).toBe(4);
				expect(res.scannedCount).toBe(4);
			});

			it("rejects a projection with count selection", async () => {
				const db = makeDB();
				await expect(
					db.queryItems({ queries: [{ hashKey: "alice" }], select: "count", projection: [{ expr: { ref: "sortKey" } }] }),
				).rejects.toThrow(fokosErrorWith("query_projection_with_count"));
			});

			it("resumes a cursor with another projection or none, with no gap or duplicate", async () => {
				const db = makeDB();
				for (const sk of ["a1", "a2", "a3", "a4"]) {
					await db.putItem({ hashKey: "alice", sortKey: sk, data: "x" });
				}
				const projectionA: ProjectionExpression[] = [{ expr: { ref: "sortKey" }, as: "id" }];
				const projectionB: ProjectionExpression[] = [{ expr: { ref: "sortKey" }, as: "sk" }];

				const first = await db.queryItems({ queries: [{ hashKey: "alice" }], projection: projectionA, limit: 2 });
				expect(first.items).toEqual([
					{ kind: "projected", data: { id: "a1" } },
					{ kind: "projected", data: { id: "a2" } },
				]);
				expect(first.cursor).toBeDefined();

				// The cursor holds a position, so the next page can have another projection.
				const second = await db.queryItems({ queries: [{ hashKey: "alice" }], projection: projectionB, limit: 1, cursor: first.cursor });
				expect(second.items).toEqual([{ kind: "projected", data: { sk: "a3" } }]);
				expect(second.cursor).toBeDefined();

				// The next page can also have no projection.
				const third = await db.queryItems({ queries: [{ hashKey: "alice" }], cursor: second.cursor });
				expect(sksOf(third)).toEqual(["a4"]);
				expect(third.cursor).toBeUndefined();
			});

			it("paginates projected rows across sub-queries without gaps or duplicates", async () => {
				const db = makeDB();
				for (const sk of ["a1", "a2", "a3"]) {
					await db.putItem({ hashKey: "alice", sortKey: sk, data: "x" });
				}
				for (const sk of ["b1", "b2", "b3"]) {
					await db.putItem({ hashKey: "bob", sortKey: sk, data: "x" });
				}

				const queries = [{ hashKey: "alice" }, { hashKey: "bob" }];
				const projection: ProjectionExpression[] = [{ expr: { ref: "sortKey" }, as: "id" }];
				const got: unknown[] = [];
				let cursor: string | undefined;
				let pages = 0;
				for (;;) {
					const res = await db.queryItems({ queries, projection, limit: 2, cursor });
					got.push(...res.items.map((item) => item.data.id));
					pages++;
					if (res.cursor === undefined) {
						break;
					}
					cursor = res.cursor;
					expect(pages).toBeLessThan(50);
				}

				expect(got).toEqual(["a1", "a2", "a3", "b1", "b2", "b3"]);
				expect(pages).toBeGreaterThan(1);
			});
		});

		describe("FokosDB.getItem — projections", () => {
			it("returns a flat projected record for a found item, across cell kinds", async () => {
				const db = makeDB();
				await db.putItem({
					hashKey: "alice",
					sortKey: "j1",
					data: { n: 1, s: "alpha", none: null, k: [1, 2] },
				});

				const res = await db.getItem({
					hashKey: "alice",
					sortKey: "j1",
					projection: [
						{ expr: { ref: "sortKey" }, as: "id" },
						{ expr: { ref: "data", path: "$.n" } },
						{ expr: { ref: "data", path: "$.s" }, as: "name" },
						{ expr: { ref: "data", path: "$.none" } },
						{ expr: { ref: "data", path: "$.absent" }, as: "missing" },
						{ expr: { ref: "data", path: "$.k" }, as: "k" },
						{ expr: { ref: "version" }, as: "ver" },
					],
				});

				// The item holds only the record of the projection: no keys and no version.
				expect(res).toEqual({
					item: { kind: "projected", data: { id: "j1", "$.n": 1, name: "alpha", "$.none": null, k: [1, 2], ver: 1 } },
					meta: expect.anything(),
				});
				invariant(res.item);
				expect(Object.keys(res)).toEqual(["item", "meta"]);
				expect(Object.keys(res.item)).toEqual(["kind", "data"]);
				expect(Object.keys(res.item.data)).not.toContain("missing");
			});

			it("projects a bytes cell as a Uint8Array", async () => {
				const db = makeDB();
				await db.putItem({ hashKey: "alice", sortKey: "b1", data: new Uint8Array([1, 2, 3]) });

				const res = await db.getItem({ hashKey: "alice", sortKey: "b1", projection: [{ expr: { ref: "data" }, as: "bytes" }] });
				invariant(res.item);
				expect(res.item.data.bytes).toEqual(new Uint8Array([1, 2, 3]));
			});

			it("returns no item for a missing item", async () => {
				const db = makeDB();
				const res = await db.getItem({ hashKey: "alice", sortKey: "nope", projection: [{ expr: { ref: "data" } }] });
				expect(res).toEqual({ meta: expect.anything() });
			});
		});

		describe("FokosDB reads — the caller's own type", () => {
			type Player = { name: string; score: number };

			it("types the json value and the projected record of every read", async () => {
				const db = makeDB();
				await db.putItem({ hashKey: "alice", sortKey: "p1", data: { name: "alpha", score: 3 } });

				const whole = await db.getItem<Player>({ hashKey: "alice", sortKey: "p1" });
				invariant(whole.item?.kind === "json");
				expect(whole.item.data.name).toBe("alpha");

				const projected = await db.getItem<Pick<Player, "name">>({
					hashKey: "alice",
					sortKey: "p1",
					projection: [{ expr: { ref: "data", path: "$.name" }, as: "name" }],
				});
				invariant(projected.item);
				expect(projected.item.data.name).toBe("alpha");

				const page = await db.queryItems<Pick<Player, "score">>({
					queries: [{ hashKey: "alice", sortKeyCondition: { op: "eq", value: "p1" } }],
					projection: [{ expr: { ref: "data", path: "$.score" }, as: "score" }],
				});
				expect(page.items[0].data.score).toBe(3);

				// One request, two unrelated items: each position is typed by its own member of the tuple.
				await db.putItem({ hashKey: "alice", sortKey: "p2", data: { label: "beta" } });
				const read = await db.transactGetItems<[Player, { label: string }]>({
					items: [
						{ hashKey: "alice", sortKey: "p1" },
						{ hashKey: "alice", sortKey: "p2" },
					],
				});
				const [first, second] = [read.items[0].item, read.items[1].item];
				invariant(first?.kind === "json");
				expect(first.data.score).toBe(3);
				invariant(second?.kind === "json");
				expect(second.data.label).toBe("beta");
			});

			// Type-level contract, never executed: the tuple fixes the item count in both directions, and a
			// call that names no type keeps the widest types.
			async function _transactGetItemsArity(db: FokosDB) {
				// @ts-expect-error two types named, one item passed
				await db.transactGetItems<[Player, Player]>({ items: [{ hashKey: "a" }] });
				// @ts-expect-error one type named, two items passed
				await db.transactGetItems<[Player]>({ items: [{ hashKey: "a" }, { hashKey: "b" }] });
				const wide = await db.transactGetItems({ items: [{ hashKey: "a" }] });
				const item = wide.items[0].item;
				if (item?.kind === "json") {
					const value: JsonValue = item.data;
					void value;
				}
			}
			void _transactGetItemsArity;

			it("types each item of batchGetItems by position", async () => {
				const db = makeDB();
				await db.putItem({ hashKey: "alice", sortKey: "p1", data: { name: "alpha", score: 3 } });
				await db.putItem({ hashKey: "alice", sortKey: "p2", data: { label: "beta" } });
				const read = await db.batchGetItems<[Player, { label: string }]>({
					items: [
						{ hashKey: "alice", sortKey: "p1" },
						{ hashKey: "alice", sortKey: "p2" },
					],
				});
				const [first, second] = [read.items[0].item, read.items[1].item];
				invariant(first?.kind === "json");
				expect(first.data.score).toBe(3);
				invariant(second?.kind === "json");
				expect(second.data.label).toBe("beta");
			});

			// Type-level contract, never executed: the same rules as `transactGetItems`.
			async function _batchGetItemsArity(db: FokosDB) {
				// @ts-expect-error two types named, one item passed
				await db.batchGetItems<[Player, Player]>({ items: [{ hashKey: "a" }] });
				// @ts-expect-error one type named, two items passed
				await db.batchGetItems<[Player]>({ items: [{ hashKey: "a" }, { hashKey: "b" }] });
				const wide = await db.batchGetItems({ items: [{ hashKey: "a" }] });
				const item = wide.items[0].item;
				if (item?.kind === "json") {
					const value: JsonValue = item.data;
					void value;
				}
			}
			void _batchGetItemsArity;

			// Type-level contract, never executed. Each read method:
			// - after `if (r.item)`, `r.item.data` is valid with no other check;
			// - a request with a projection array gets the projected type, a request with no projection
			//   gets the complete type, and a request whose projection can be `undefined` gets the union;
			// - `item.kind` narrows the union, also in code that does not know the request.
			async function _readItemNarrowing(db: FokosDB, maybe: ProjectionExpression[] | undefined) {
				const projection: ProjectionExpression[] = [{ expr: { ref: "data", path: "$.name" }, as: "name" }];

				const got = await db.getItem<Player>({ hashKey: "a" });
				expectTypeOf(got.item).toEqualTypeOf<ReadItem<Player> | undefined>();
				const gotProjected = await db.getItem<{ name: string }>({ hashKey: "a", projection });
				expectTypeOf(gotProjected.item).toEqualTypeOf<ProjectedReadItem<{ name: string }> | undefined>();
				const gotEither = await db.getItem({ hashKey: "a", projection: maybe });
				expectTypeOf(gotEither.item).toEqualTypeOf<ReadResultItem | undefined>();
				if (gotProjected.item) {
					expectTypeOf(gotProjected.item.data.name).toEqualTypeOf<string>();
				}
				if (gotEither.item) {
					expectTypeOf(gotEither.item.data).not.toBeUndefined();
					// @ts-expect-error `version` is only on a complete item
					void gotEither.item.version;
					if (gotEither.item.kind === "projected") {
						expectTypeOf(gotEither.item.data).toEqualTypeOf<ProjectedItem>();
					} else {
						expectTypeOf(gotEither.item.version).toEqualTypeOf<number>();
					}
				}

				const page = await db.queryItems({ queries: [{ hashKey: "a" }] });
				expectTypeOf(page.items).toEqualTypeOf<ReadItem[]>();
				const pageProjected = await db.queryItems({ queries: [{ hashKey: "a" }], projection });
				expectTypeOf(pageProjected.items).toEqualTypeOf<ProjectedReadItem[]>();
				const pageEither = await db.queryItems({ queries: [{ hashKey: "a" }], projection: maybe });
				expectTypeOf(pageEither.items).toEqualTypeOf<ReadItem[] | ProjectedReadItem[]>();

				const scan = await db.scanItems({});
				expectTypeOf(scan.items).toEqualTypeOf<ReadItem[]>();
				const scanProjected = await db.scanItems({ projection });
				expectTypeOf(scanProjected.items).toEqualTypeOf<ProjectedReadItem[]>();
				const scanEither = await db.scanItems({ projection: maybe });
				expectTypeOf(scanEither.items).toEqualTypeOf<ReadItem[] | ProjectedReadItem[]>();

				const gsi = db.gsi("byStatus");
				expectTypeOf((await gsi.queryItems({ queries: [{ hashKey: "a" }] })).items).toEqualTypeOf<GsiReadItem[]>();
				expectTypeOf((await gsi.queryItems({ queries: [{ hashKey: "a" }], projection })).items).toEqualTypeOf<ProjectedReadItem[]>();
				expectTypeOf((await gsi.queryItems({ queries: [{ hashKey: "a" }], projection: maybe })).items).toEqualTypeOf<
					GsiReadItem[] | ProjectedReadItem[]
				>();
				expectTypeOf((await gsi.scanItems({})).items).toEqualTypeOf<GsiReadItem[]>();
				expectTypeOf((await gsi.scanItems({ projection })).items).toEqualTypeOf<ProjectedReadItem[]>();
				expectTypeOf((await gsi.scanItems({ projection: maybe })).items).toEqualTypeOf<GsiReadItem[] | ProjectedReadItem[]>();

				const tx = await db.transactGetItems({ items: [{ hashKey: "a" }, { hashKey: "b", projection }] });
				expectTypeOf(tx.items[0].item).toEqualTypeOf<ReadResultItem | undefined>();
				if (tx.items[1].item) {
					expectTypeOf(tx.items[1].item.data).not.toBeUndefined();
				}

				const batch = await db.batchGetItems({ items: [{ hashKey: "a" }] });
				const entry = batch.items[0];
				expectTypeOf(entry.item).toEqualTypeOf<ReadResultItem | undefined>();
				if (entry.item) {
					expectTypeOf(entry.outcome).toEqualTypeOf<"ok">();
					expectTypeOf(entry.item.data).not.toBeUndefined();
				}
				const item: ProjectedReadItem = { kind: "projected", data: {} };
				// @ts-expect-error a rejected entry has no item
				const rejected: BatchGetItemResult = { outcome: "rejected", code: "expression_invalid", error_id: "e", item };
				void rejected;
			}
			void _readItemNarrowing;
		});

		describe("FokosDB.queryItems — filters", () => {
			// Mixed data kinds under one hash key: the filter must evaluate per candidate and must not
			// change candidate selection, so every case scans all four items. A missing operand makes a
			// comparison false, which is what keeps the text and bytes items out of the numeric cases.
			it.each<{ name: string; filter: ConditionExpression; expected: string[] }>([
				{ name: "eq", filter: { op: "eq", args: [{ ref: "data", path: "$.n" }, { val: 1 }] }, expected: ["j1"] },
				{ name: "ne", filter: { op: "ne", args: [{ ref: "data", path: "$.n" }, { val: 1 }] }, expected: ["j2"] },
				{ name: "eq on a boolean", filter: { op: "eq", args: [{ ref: "data", path: "$.flag" }, { val: true }] }, expected: ["j1"] },
				// A stored JSON null equals a null literal, and a path that is absent does not.
				{ name: "eq on a JSON null", filter: { op: "eq", args: [{ ref: "data", path: "$.none" }, { val: null }] }, expected: ["j1"] },
				{ name: "lt", filter: { op: "lt", args: [{ ref: "data", path: "$.n" }, { val: 2 }] }, expected: ["j1"] },
				{ name: "lte", filter: { op: "lte", args: [{ ref: "data", path: "$.n" }, { val: 2 }] }, expected: ["j1", "j2"] },
				{ name: "gt", filter: { op: "gt", args: [{ ref: "data", path: "$.n" }, { val: 1 }] }, expected: ["j2"] },
				{ name: "gte", filter: { op: "gte", args: [{ ref: "data", path: "$.n" }, { val: 1 }] }, expected: ["j1", "j2"] },
				{
					name: "between",
					filter: { op: "between", args: [{ ref: "data", path: "$.n" }, { val: 2 }, { val: 5 }] },
					expected: ["j2"],
				},
				{
					name: "in",
					filter: { op: "in", args: [{ ref: "data", path: "$.s" }, { val: "alpha" }, { val: "gamma" }] },
					expected: ["j1"],
				},
				{
					name: "and",
					filter: {
						op: "and",
						args: [
							{ op: "gte", args: [{ ref: "data", path: "$.n" }, { val: 1 }] },
							{ op: "eq", args: [{ ref: "data", path: "$.s" }, { val: "beta" }] },
						],
					},
					expected: ["j2"],
				},
				{
					name: "or",
					filter: {
						op: "or",
						args: [
							{ op: "eq", args: [{ ref: "data", path: "$.n" }, { val: 1 }] },
							{ op: "eq", args: [{ ref: "data", path: "$.s" }, { val: "beta" }] },
						],
					},
					expected: ["j1", "j2"],
				},
				{
					name: "not",
					filter: { op: "not", args: [{ op: "exists", args: [{ ref: "data", path: "$.n" }] }] },
					expected: ["b1", "t1"],
				},
				{ name: "exists", filter: { op: "exists", args: [{ ref: "data", path: "$.tags" }] }, expected: ["j1", "j2"] },
				{ name: "not_exists", filter: { op: "not_exists", args: [{ ref: "data", path: "$.s" }] }, expected: ["b1", "t1"] },
				{
					name: "begins_with on a path",
					filter: { op: "begins_with", args: [{ ref: "data", path: "$.s" }, { val: "al" }] },
					expected: ["j1"],
				},
				{
					name: "begins_with on whole text data",
					filter: { op: "begins_with", args: [{ ref: "data" }, { val: "text-" }] },
					expected: ["t1"],
				},
				{
					name: "contains on a JSON array",
					filter: { op: "contains", args: [{ ref: "data", path: "$.tags" }, { val: "x" }] },
					expected: ["j1"],
				},
				{
					name: "contains on byte data",
					filter: { op: "contains", args: [{ ref: "data" }, { b64: "Ag==" }] },
					expected: ["b1"],
				},
				{
					name: "sort-key reference",
					filter: { op: "gte", args: [{ ref: "sortKey" }, { val: "j2" }] },
					expected: ["j2", "t1"],
				},
			])("every condition operator as a filter, on mixed data kinds: $name", async ({ filter, expected }) => {
				const db = makeDB();
				await db.putItem({ hashKey: "alice", sortKey: "j1", data: { n: 1, s: "alpha", tags: ["x", "y"], flag: true, none: null } });
				await db.putItem({ hashKey: "alice", sortKey: "j2", data: { n: 2, s: "beta", tags: ["y"] } });
				await db.putItem({ hashKey: "alice", sortKey: "t1", data: "text-value" });
				await db.putItem({ hashKey: "alice", sortKey: "b1", data: new Uint8Array([1, 2, 3]) });

				const res = await db.queryItems({ queries: [{ hashKey: "alice" }], filter });

				expect(sksOf(res)).toEqual(expected);
				expect(res.count).toBe(expected.length);
				expect(res.scannedCount).toBe(4);
			});

			it("a filter that rejects every candidate pages the whole interval", async () => {
				const db = makeDB();
				for (let i = 0; i < 5; i++) {
					await db.putItem({ hashKey: "alice", sortKey: `s${i}`, data: { n: i } });
				}
				const filter: ConditionExpression = { op: "eq", args: [{ ref: "data", path: "$.n" }, { val: 999 }] };

				const first = await db.queryItems({ queries: [{ hashKey: "alice" }], filter, limit: 2 });
				expect(first.items).toEqual([]);
				expect(first.count).toBe(0);
				expect(first.scannedCount).toBe(2);
				expect(first.cursor).toBeDefined();

				let count = first.count;
				let scannedCount = first.scannedCount;
				let cursor = first.cursor;
				let pages = 1;
				for (;;) {
					const res = await db.queryItems({ queries: [{ hashKey: "alice" }], filter, limit: 2, cursor });
					expect(res.items).toEqual([]);
					count += res.count;
					scannedCount += res.scannedCount;
					pages++;
					if (res.cursor === undefined) {
						break;
					}
					cursor = res.cursor;
					expect(pages).toBeLessThan(50);
				}
				expect(count).toBe(0);
				expect(scannedCount).toBe(5);
			});

			it("count mode with a filter returns the matched count of the page", async () => {
				const db = makeDB();
				for (let i = 0; i < 5; i++) {
					await db.putItem({ hashKey: "alice", sortKey: `s${i}`, data: { n: i } });
				}
				const filter: ConditionExpression = { op: "gte", args: [{ ref: "data", path: "$.n" }, { val: 3 }] };

				const res = await db.queryItems({ queries: [{ hashKey: "alice" }], filter, select: "count" });
				expect(res.items).toEqual([]);
				expect(res.count).toBe(2);
				expect(res.scannedCount).toBe(5);
				expect(res.count).toBeLessThan(res.scannedCount);
			});

			it("resumes a filtered cursor with another filter or none, with no gap or duplicate", async () => {
				const db = makeDB();
				for (const sk of ["a1", "a2", "a3", "a4"]) {
					await db.putItem({ hashKey: "alice", sortKey: sk, data: "x" });
				}
				const filterA: ConditionExpression = { op: "gte", args: [{ ref: "sortKey" }, { val: "a2" }] };
				const filterB: ConditionExpression = { op: "ne", args: [{ ref: "sortKey" }, { val: "a3" }] };

				// limit 2 evaluates two candidates: a1 is rejected and a2 is matched, so one item returns.
				const first = await db.queryItems({ queries: [{ hashKey: "alice" }], filter: filterA, limit: 2 });
				expect(sksOf(first)).toEqual(["a2"]);
				expect(first.cursor).toBeDefined();

				// The cursor holds a position, so the next page can have another filter. a3 is rejected and a4 is matched.
				const second = await db.queryItems({ queries: [{ hashKey: "alice" }], filter: filterB, limit: 2, cursor: first.cursor });
				expect(sksOf(second)).toEqual(["a4"]);
				expect(second.scannedCount).toBe(2);

				// The next page can also have no filter. It starts after a2, so it returns a3 and a4.
				const third = await db.queryItems({ queries: [{ hashKey: "alice" }], cursor: first.cursor });
				expect(sksOf(third)).toEqual(["a3", "a4"]);
				expect(third.cursor).toBeUndefined();
			});

			it("a filter and a projection compose in one request", async () => {
				const db = makeDB();
				for (let i = 0; i < 5; i++) {
					await db.putItem({ hashKey: "alice", sortKey: `s${i}`, data: { n: i, s: `v${i}` } });
				}

				const res = await db.queryItems({
					queries: [{ hashKey: "alice" }],
					filter: { op: "gte", args: [{ ref: "data", path: "$.n" }, { val: 3 }] },
					projection: [{ expr: { ref: "sortKey" }, as: "id" }, { expr: { ref: "data", path: "$.n" } }],
				});

				expect(res.items).toEqual([
					{ kind: "projected", data: { id: "s3", "$.n": 3 } },
					{ kind: "projected", data: { id: "s4", "$.n": 4 } },
				]);
				expect(res.count).toBe(2);
				expect(res.scannedCount).toBe(5);
			});
		});

		describe("FokosDB.queryItems — sort-key condition operators", () => {
			const ALL_SKS = ["a", "ab", "abc", "b", "ba", "c", "d"];

			async function populateAndQuery(sortKeyCondition: Parameters<FokosDB["queryItems"]>[0]["queries"][0]["sortKeyCondition"]) {
				const db = makeDB();
				for (const sk of ALL_SKS) {
					await db.putItem({ hashKey: "k", sortKey: sk, data: "x" });
				}
				return await db.queryItems({ queries: [{ hashKey: "k", sortKeyCondition }] });
			}

			it("eq: returns only the exact match", async () => {
				const res = await populateAndQuery({ op: "eq", value: "b" });
				expect(sksOf(res)).toEqual(["b"]);
			});

			it("gt: returns items strictly greater", async () => {
				const res = await populateAndQuery({ op: "gt", value: "b" });
				expect(sksOf(res)).toEqual(["ba", "c", "d"]);
			});

			it("gte: returns items greater or equal", async () => {
				const res = await populateAndQuery({ op: "gte", value: "b" });
				expect(sksOf(res)).toEqual(["b", "ba", "c", "d"]);
			});

			it("lt: returns items strictly less", async () => {
				const res = await populateAndQuery({ op: "lt", value: "b" });
				expect(sksOf(res)).toEqual(["a", "ab", "abc"]);
			});

			it("lte: returns items less or equal", async () => {
				const res = await populateAndQuery({ op: "lte", value: "b" });
				expect(sksOf(res)).toEqual(["a", "ab", "abc", "b"]);
			});

			it("between: returns items in the inclusive range", async () => {
				const res = await populateAndQuery({ op: "between", lower: "ab", upper: "c" });
				expect(sksOf(res)).toEqual(["ab", "abc", "b", "ba", "c"]);
			});

			it("between: empty when lower > upper", async () => {
				const res = await populateAndQuery({ op: "between", lower: "z", upper: "a" });
				expect(sksOf(res)).toEqual([]);
			});

			it("begins_with: matches the prefix", async () => {
				const res = await populateAndQuery({ op: "begins_with", prefix: "a" });
				expect(sksOf(res)).toEqual(["a", "ab", "abc"]);
			});

			it("begins_with: single-character prefix that is also an exact key", async () => {
				const res = await populateAndQuery({ op: "begins_with", prefix: "b" });
				expect(sksOf(res)).toEqual(["b", "ba"]);
			});

			it("begins_with: multi-character prefix", async () => {
				const res = await populateAndQuery({ op: "begins_with", prefix: "ab" });
				expect(sksOf(res)).toEqual(["ab", "abc"]);
			});

			it("begins_with: empty prefix matches all", async () => {
				const res = await populateAndQuery({ op: "begins_with", prefix: "" });
				expect(sksOf(res)).toEqual(ALL_SKS);
			});

			it("begins_with: no matching prefix returns empty", async () => {
				const res = await populateAndQuery({ op: "begins_with", prefix: "zzz" });
				expect(sksOf(res)).toEqual([]);
			});

			it("range: exclusive lower, inclusive upper", async () => {
				const res = await populateAndQuery({
					op: "range",
					lower: { value: "a", inclusive: false },
					upper: { value: "b", inclusive: true },
				});
				expect(sksOf(res)).toEqual(["ab", "abc", "b"]);
			});

			it("range: open-ended (lower only)", async () => {
				const res = await populateAndQuery({ op: "range", lower: { value: "c", inclusive: true } });
				expect(sksOf(res)).toEqual(["c", "d"]);
			});

			it("range: open-ended (upper only)", async () => {
				const res = await populateAndQuery({ op: "range", upper: { value: "b", inclusive: false } });
				expect(sksOf(res)).toEqual(["a", "ab", "abc"]);
			});

			it("no sort condition: returns all items for the hash key", async () => {
				const res = await populateAndQuery(undefined);
				expect(sksOf(res)).toEqual(ALL_SKS);
			});

			it("begins_with works correctly with scanIndexForward=false", async () => {
				const db = makeDB();
				for (const sk of ALL_SKS) {
					await db.putItem({ hashKey: "k", sortKey: sk, data: "x" });
				}
				const res = await db.queryItems({
					queries: [{ hashKey: "k", sortKeyCondition: { op: "begins_with", prefix: "a" }, scanIndexForward: false }],
				});
				expect(sksOf(res)).toEqual(["abc", "ab", "a"]);
			});
		});

		describe("FokosDB.queryItems — negative prefix match with FokosDBStd.notBeginsWith", () => {
			// The complement of a prefix is two ranges, one sub-query each. The fixture covers every
			// boundary: an item with no sort key (sorts first), the bare prefix, keys under the prefix, the
			// successor key itself, a later string key, and a binary key (sorts after every string).
			const BIN = new Uint8Array([1]);
			const EXPECTED_ASC = [undefined, "a", "order$", "p", BIN];

			async function populate() {
				const db = makeDB();
				await db.putItem({ hashKey: "k", data: "x" });
				for (const sk of ["a", "order#", "order#1", "order$", "p"]) {
					await db.putItem({ hashKey: "k", sortKey: sk, data: "x" });
				}
				await db.putItem({ hashKey: "k", sortKey: BIN, data: "x" });
				return db;
			}

			it("returns every item whose sort key does not begin with the prefix, in sort order", async () => {
				const db = await populate();
				const res = await db.queryItems({ queries: FokosDBStd.notBeginsWith("k", "order#") });
				expect(sksOf(res)).toEqual(EXPECTED_ASC);
				expect(res.count).toBe(EXPECTED_ASC.length);
			});

			it("keeps the order reversed with scanIndexForward=false", async () => {
				const db = await populate();
				const res = await db.queryItems({ queries: FokosDBStd.notBeginsWith("k", "order#", { scanIndexForward: false }) });
				expect(sksOf(res)).toEqual([...EXPECTED_ASC].reverse());
			});

			it("pages across the boundary between the two ranges without a gap or a duplicate", async () => {
				const db = await populate();
				const queries = FokosDBStd.notBeginsWith("k", "order#");
				const seen: Array<string | Uint8Array | undefined> = [];
				let cursor: string | undefined;
				let pages = 0;
				for (;;) {
					const res = await db.queryItems({ queries, limit: 2, cursor });
					seen.push(...sksOf(res));
					pages++;
					if (res.cursor === undefined) {
						break;
					}
					cursor = res.cursor;
					expect(pages).toBeLessThan(50);
				}
				expect(seen).toEqual(EXPECTED_ASC);
				expect(pages).toBeGreaterThan(1);
			});

			it("mixes with other sub-queries and count mode", async () => {
				const db = await populate();
				await db.putItem({ hashKey: "other", sortKey: "z", data: "x" });
				const res = await db.queryItems({
					queries: [...FokosDBStd.notBeginsWith("k", "order#"), { hashKey: "other" }],
					select: "count",
				});
				expect(res.items).toEqual([]);
				expect(res.count).toBe(EXPECTED_ASC.length + 1);
			});
		});

		describe("FokosDB — item data kinds (bytes / text / json)", () => {
			it("round-trips each kind through put→get, exposing the reconstructed value and its kind", async () => {
				const db = makeDB();
				const bytes = new Uint8Array([0, 1, 2, 255]);
				const obj = { a: 1, nested: { b: [true, "x", null] }, list: [1, 2, 3] };

				await db.putItem({ hashKey: "k", sortKey: "bytes", data: bytes });
				await db.putItem({ hashKey: "k", sortKey: "text", data: "hello" });
				await db.putItem({ hashKey: "k", sortKey: "json", data: obj });

				const gotBytes = await db.getItem({ hashKey: "k", sortKey: "bytes" });
				const gotText = await db.getItem({ hashKey: "k", sortKey: "text" });
				const gotJson = await db.getItem({ hashKey: "k", sortKey: "json" });

				expect(gotBytes).toMatchObject({ item: { kind: "bytes", data: bytes } });
				expect(gotText).toMatchObject({ item: { kind: "text", data: "hello" } });
				expect(gotJson).toMatchObject({ item: { kind: "json" } });
				if (gotJson.item) {
					expect(gotJson.item.data).toEqual(obj);
				} // deep structural equality after JSONB round-trip
			});

			it("keeps a bare string as opaque text (not JSON-wrapped), byte-identical on read", async () => {
				const db = makeDB();
				const jsonText = '{"a":1}'; // legitimate JSON *text* stored as a string stays a string
				await db.putItem({ hashKey: "k", sortKey: "s", data: jsonText });
				const got = await db.getItem({ hashKey: "k", sortKey: "s" });
				expect(got).toMatchObject({ item: { kind: "text", data: jsonText } });
			});

			it("exposes kind on queryItems results and parses json rows", async () => {
				const db = makeDB();
				await db.putItem({ hashKey: "q", sortKey: "1", data: "plain" });
				await db.putItem({ hashKey: "q", sortKey: "2", data: { n: 42 } });

				const res = await db.queryItems({ queries: [{ hashKey: "q" }] });
				expect(res.items).toMatchObject([
					{ sortKey: "1", kind: "text", data: "plain" },
					{ sortKey: "2", kind: "json", data: { n: 42 } },
				]);
			});

			it("round-trips a json value written and read through a transaction", async () => {
				const db = makeDB();
				const obj = { status: "active", tags: ["a", "b"] };
				const write = await db.transactWriteItems({
					items: [{ hashKey: "t", sortKey: "j", operation: "put", data: obj }],
				});
				// A cancelled write raises, so a returned result is the commit.
				expect(write.transactionId).toEqual(expect.any(String));

				const read = await db.transactGetItems({ items: [{ hashKey: "t", sortKey: "j" }] });
				expect(read.items[0]).toMatchObject({ item: { kind: "json", data: obj } });
			});

			it("rejects data that is not JSON-serializable", async () => {
				const db = makeDB();
				const circular: Record<string, unknown> = {};
				circular.self = circular;
				// Intentionally passing a non-serializable value; cast past the JsonComposite type to reach the runtime guard.
				await expect(db.putItem({ hashKey: "k", sortKey: "bad", data: circular as never })).rejects.toThrow(
					fokosErrorWith("item_data_not_json_serializable"),
				);
			});

			// `JsonComposite` accepts arrays and objects only. TypeScript says so, and these pin that the
			// runtime agrees, which is what a JS caller meets. A primitive stored silently as json would make
			// the declared type a lie.
			it.each([
				["a number", 5],
				["a boolean", true],
				["null", null],
				["a function", () => {}],
			])("rejects %s as top-level data, in putItem and transactWriteItems alike", async (_name, data) => {
				const db = makeDB();
				const expected = fokosErrorWith("item_data_wrong_type");

				await expect(db.putItem({ hashKey: "k", sortKey: "prim", data: data as never })).rejects.toThrow(expected);
				await expect(
					db.transactWriteItems({ items: [{ hashKey: "k", sortKey: "prim", operation: "put", data: data as never }] }),
				).rejects.toThrow(expected);
			});

			// The one value the guard above lets through that JSON.stringify still drops: a toJSON that
			// returns undefined makes the WHOLE document undefined, not just that field.
			it("rejects an object whose toJSON() returns undefined, and says so", async () => {
				const db = makeDB();
				const data = { toJSON: () => undefined };
				await expect(db.putItem({ hashKey: "k", sortKey: "tojson", data: data as never })).rejects.toThrow(
					fokosErrorWith("item_data_not_json_serializable"),
				);
			});
		});

		describe("FokosDB — results carry the caller's own keys", () => {
			it("reports an absent sortKey as undefined on put, get and delete", async () => {
				const db = makeDB();

				await db.putItem({ hashKey: "no-sk", data: "v" });
				expect((await db.putItem({ hashKey: "no-sk", data: "v", returnValues: "all_old" })).item).toMatchObject({
					hashKey: "no-sk",
					sortKey: undefined,
				});

				const got = await db.getItem({ hashKey: "no-sk" });
				invariant(got.item);
				expect(got.item.hashKey).toBe("no-sk");
				expect(got.item.sortKey).toBeUndefined();

				expect((await db.deleteItem({ hashKey: "no-sk", returnValues: "all_old" })).item).toMatchObject({
					hashKey: "no-sk",
					sortKey: undefined,
				});
			});

			it("returns a binary key as the bytes the caller passed, not the encoded form", async () => {
				const db = makeDB();
				// KeyCodec 0xFF-tags a binary key, so the stored form differs from this one.
				const hashKey = new Uint8Array([1, 2, 3]);
				const sortKey = new Uint8Array([9]);

				await db.putItem({ hashKey, sortKey, data: "v" });
				expect((await db.putItem({ hashKey, sortKey, data: "v", returnValues: "all_old" })).item).toMatchObject({ hashKey, sortKey });

				const got = await db.getItem({ hashKey, sortKey });
				invariant(got.item);
				expect(got.item.hashKey).toEqual(hashKey);
				expect(got.item.sortKey).toEqual(sortKey);
			});
		});

		describe("FokosDB — batchGetItems and batchWriteItems", () => {
			it("returns a public meta and no routing evidence from both batch methods", async () => {
				const db = makeDB();
				await db.putItem({ hashKey: "b", sortKey: "old", data: "v" });

				const write = await db.batchWriteItems({
					items: [
						{ operation: "put", hashKey: "b", sortKey: "new", data: "v" },
						{ operation: "delete", hashKey: "b", sortKey: "old" },
					],
				});
				const read = await db.batchGetItems({
					items: [
						{ hashKey: "b", sortKey: "new" },
						{ hashKey: "b", sortKey: "old" },
					],
				});

				expect(write.results).toEqual([
					{ outcome: "ok", operation: "put", version: 1, partitionIndex: 0 },
					{ outcome: "ok", operation: "delete", deleted: true, partitionIndex: 0 },
				]);
				expect(read.items).toEqual([
					{ outcome: "ok", partitionIndex: 0, item: expect.objectContaining({ sortKey: "new" }) },
					{ outcome: "ok", partitionIndex: 0 },
				]);
				for (const meta of [write.meta, read.meta]) {
					expect(meta).not.toHaveProperty("servedBy");
					expect(meta.forwardCount).toBe(0);
					expect(meta.partitions).toHaveLength(1);
					const [entry] = meta.partitions;
					invariant(entry.servedByActorName, "a batch result names its partition");
					expect(entry.servedByActorId).toBe(env[ns].idFromName(entry.servedByActorName).toString());
					expect(entry).toMatchObject({ hashDepth: 0 });
					expect(entry).not.toHaveProperty("_rangeAncestors");
					expect(entry).not.toHaveProperty("actorId");
				}
				expect(write.meta.partitions[0].rowsWritten).toBeGreaterThan(0);
				expect(read.meta.partitions[0].rowsRead).toBeGreaterThan(0);
			});

			it("round-trips each data kind, the TTL, and the caller's own keys", async () => {
				const db = makeDB();
				const bytes = new Uint8Array([0, 1, 2, 255]);
				const obj = { a: 1, nested: { b: [true, "x", null] } };
				const jsonText = '{"a":1}';
				const binaryKey = { hashKey: new Uint8Array([1, 2, 3]), sortKey: new Uint8Array([9]) };
				const ttlAt = Math.floor(Date.now() / 1000) + 3600;

				const write = await db.batchWriteItems({
					items: [
						{ operation: "put", hashKey: "kinds", sortKey: "bytes", data: bytes },
						{ operation: "put", hashKey: "kinds", sortKey: "text", data: jsonText, ttlAt },
						{ operation: "put", hashKey: "kinds", sortKey: "json", data: obj },
						{ operation: "put", hashKey: "no-sk", data: "v" },
						{ operation: "put", ...binaryKey, data: "bin" },
					],
				});
				expect(write.results.map((r) => r.outcome)).toEqual(["ok", "ok", "ok", "ok", "ok"]);

				const read = await db.batchGetItems({
					items: [
						{ hashKey: "kinds", sortKey: "bytes" },
						{ hashKey: "kinds", sortKey: "text" },
						{ hashKey: "kinds", sortKey: "json" },
						{ hashKey: "no-sk" },
						binaryKey,
					],
				});

				expect(read.items).toEqual([
					expect.objectContaining({
						outcome: "ok",
						item: expect.objectContaining({ hashKey: "kinds", sortKey: "bytes", kind: "bytes", data: bytes }),
					}),
					// The database stores a string as text. It does not parse the string as JSON, also when the string contains JSON.
					expect.objectContaining({
						outcome: "ok",
						item: expect.objectContaining({ hashKey: "kinds", sortKey: "text", kind: "text", data: jsonText, ttlAt }),
					}),
					expect.objectContaining({
						outcome: "ok",
						item: expect.objectContaining({ hashKey: "kinds", sortKey: "json", kind: "json", data: obj }),
					}),
					expect.objectContaining({ outcome: "ok", item: expect.objectContaining({ hashKey: "no-sk", sortKey: undefined, data: "v" }) }),
					// KeyCodec adds a tag to a binary key before it stores the key. The result must show the bytes that the caller sent.
					expect.objectContaining({ outcome: "ok", item: expect.objectContaining({ ...binaryKey, data: "bin" }) }),
				]);
				for (const entry of [read.items[0], read.items[2], read.items[3], read.items[4]]) {
					expect(entry.item).not.toHaveProperty("ttlAt");
				}
				expect(read.unprocessedKeys).toEqual([]);
			});

			it("shares the versions of an item with the single-item methods", async () => {
				const db = makeDB();
				const key = { hashKey: "versions", sortKey: "1" };
				expect((await db.putItem({ ...key, data: "v1" })).version).toBe(1);

				const put = await db.batchWriteItems({ items: [{ operation: "put", ...key, data: "v2" }] });
				expect(put.results).toMatchObject([{ outcome: "ok", operation: "put", version: 2 }]);
				expect(await db.getItem(key)).toMatchObject({ item: { data: "v2", version: 2 } });

				const del = await db.batchWriteItems({
					items: [
						{ operation: "delete", ...key },
						{ operation: "delete", hashKey: "versions", sortKey: "absent" },
					],
				});
				expect(del.results).toMatchObject([
					{ outcome: "ok", operation: "delete", deleted: true },
					{ outcome: "ok", operation: "delete", deleted: false },
				]);
				expect((await db.batchGetItems({ items: [key] })).items).toEqual([{ outcome: "ok", partitionIndex: 0 }]);

				// The delete removes the row at version 2 and records the delete revision 3. Thus, the new row starts at version 4.
				expect((await db.putItem({ ...key, data: "v4" })).version).toBe(4);
				expect((await db.batchGetItems({ items: [key] })).items).toMatchObject([{ outcome: "ok", item: { data: "v4", version: 4 } }]);
			});

			it("joins the answers of a split root and an unsplit root, and each item names its owner", async () => {
				const db = makeDBFor(ns, { rootTreesN: 2, maxSizeMb: 1 });
				const { pCtx, stub } = owningPartition(db, { hashKey: "any", sortKey: "sk" });
				const root = TestPartition.at(pCtx, stub);
				await root.splitHash();
				// There are three owners: the two children of the split root, and the root that did not split.
				// Find two keys for each owner. The request uses the owners in turn: owner 1, owner 2, owner 3,
				// and then owner 1 again.
				const buckets = new Map<string, { depth: number; keys: Array<{ hashKey: string; sortKey: string }> }>();
				for (let i = 0; buckets.size < 3 || [...buckets.values()].some((b) => b.keys.length < 2); i++) {
					const key = { hashKey: `batch-split-${i}`, sortKey: "sk" };
					const rootName = owningPartition(db, key).pCtx.doName;
					const split = rootName === root.doName;
					const owner = split ? (await root.childOwning(key.hashKey)).doName : rootName;
					const bucket = buckets.get(owner) ?? { depth: split ? 1 : 0, keys: [] };
					if (bucket.keys.length < 2) {
						bucket.keys.push(key);
					}
					buckets.set(owner, bucket);
				}
				const order = [0, 1].flatMap((n) => [...buckets].map(([owner, { depth, keys }]) => ({ owner, depth, key: keys[n] })));
				const keys = order.map(({ key }) => key);
				const entryOf = (i: number) => expect.objectContaining({ servedByActorName: order[i].owner, hashDepth: order[i].depth });

				// This client has no data about the split. Thus, it sends the keys to the split root, and the
				// split root forwards them to its children.
				const write = await db.batchWriteItems({ items: keys.map((key, i) => ({ operation: "put" as const, ...key, data: `v-${i}` })) });

				expect(write.unprocessedItems).toEqual([]);
				expect(write.meta.forwardCount).toBeGreaterThanOrEqual(1);
				expect(write.meta.partitions).toHaveLength(3);
				expect(write.results.map((r) => (r.outcome === "ok" ? write.meta.partitions[r.partitionIndex] : r))).toEqual(
					keys.map((_, i) => entryOf(i)),
				);

				const read = await db.batchGetItems({ items: keys });

				expect(read.unprocessedKeys).toEqual([]);
				expect(read.meta.partitions).toHaveLength(3);
				read.items.forEach((item, i) => {
					expect(item).toMatchObject({ outcome: "ok", item: { ...keys[i], data: `v-${i}` } });
					invariant(item.partitionIndex !== undefined, "a found item names its partition");
					expect(read.meta.partitions[item.partitionIndex]).toEqual(entryOf(i));
				});
			});
		});
	});

	describe("FokosDB — internal codes at the public root", () => {
		it("maps repartition_not_cut_over to partition_migrating and keeps the internal code and error id", async () => {
			const db = makeDB();
			// The repartition protocol tells a target that its source still owns the slice. A client has
			// no repartitions in its vocabulary, and the condition means "retry shortly" to it.
			const leaf = { ref: { partitionId: "01", doName: "leaf" }, actorId: "actor", hashDepth: 1, rangeDepth: 0, role: "executed" as const };
			const internal = attachRouting(
				new FokosUnavailableError(SHARDING_UNAVAILABLE_CODES.repartition_not_cut_over, {
					message: "the source still owns this slice",
					attributes: { repartitionId: "r1" },
				}),
				{ servedBy: [{ ...leaf, _rangeAncestors: [] }], forwardCount: 1, servedByTruncated: false },
			);
			const spy = vi.spyOn(FokosDBPartitionDO.prototype, "apiGetItem").mockRejectedValue(internal);
			try {
				await expect(db.getItem({ hashKey: "alice" })).rejects.toThrow(fokosErrorWith("partition_migrating"));
				const raised: FokosError = await db.getItem({ hashKey: "alice" }).then(
					() => {
						throw new Error("getItem resolved; it must raise the mapped error");
					},
					(e: FokosError) => e,
				);
				expect(raised.error_id).toBe(internal.error_id);
				expect(raised.attributes.runtimeCode).toBe(SHARDING_UNAVAILABLE_CODES.repartition_not_cut_over.code);
				// The mapping builds a new error object, so the routing must move with it. The public
				// boundary then turns it into the meta a result would carry, and drops the routing itself.
				invariant(isFokosDBError(raised), "getItem must raise a FokosDBError");
				// Partition ID "01" names a range partition, so the entry has only the range depth.
				expect(raised.meta).toEqual({
					forwardCount: 1,
					partitions: [{ servedByActorId: "actor", servedByActorName: "leaf", rangeDepth: 0 }],
				});
				expect(raised).not.toHaveProperty("routing");
			} finally {
				spy.mockRestore();
			}
		});
	});

	describe("FokosDB — errors after a partition answered", () => {
		it("gives an error from the decode of an answer the meta of the partition that answered", async () => {
			const db = makeDB();
			const leaf = { ref: { partitionId: "01", doName: "leaf" }, actorId: "actor", hashDepth: 1, rangeDepth: 0, role: "executed" as const };
			const answer = {
				value: {
					found: true,
					item: { data: "{not json", kind: "json", version: 1 },
					partitions: [{ actorId: "actor", rangeDepth: 0, rowsRead: 1, rowsWritten: 0, databaseSize: 1 }],
				},
				routing: { servedBy: [{ ...leaf, _rangeAncestors: [] }], forwardCount: 1, servedByTruncated: false },
			};
			const spy = vi.spyOn(FokosDBPartitionDO.prototype, "apiGetItem").mockResolvedValue(answer as never);
			try {
				const raised = await db.getItem({ hashKey: "alice" }).then(
					() => {
						throw new Error("getItem resolved; it must raise item_data_parse_failed");
					},
					(e: unknown) => e,
				);
				invariant(isFokosDBError(raised), "getItem must raise a FokosDBError");
				expect(raised.code).toBe("item_data_parse_failed");
				expect(raised.meta).toEqual({
					forwardCount: 1,
					partitions: [
						{ servedByActorId: "actor", servedByActorName: "leaf", rangeDepth: 0, rowsRead: 1, rowsWritten: 0, databaseSize: 1 },
					],
				});
			} finally {
				spy.mockRestore();
			}
		});

		it("gives an error of a later sub-query the entries of the sub-queries that answered, and the raiser", async () => {
			const db = makeDB();
			const put = await db.putItem({ hashKey: "alice", sortKey: "a1", data: "x" });
			const raiser = {
				ref: { partitionId: "00000001", doName: "raiser" },
				actorId: "raiser-actor",
				hashDepth: 1,
				rangeDepth: 0,
				role: "executed" as const,
			};
			// The client does not send this error again, so the second sub-query raises it.
			const failure = attachRouting(
				new FokosUnavailableError(SHARDING_UNAVAILABLE_CODES.repartition_not_cut_over, { message: "not cut over" }),
				{
					servedBy: [raiser],
					forwardCount: 3,
					servedByTruncated: false,
				},
			);
			// The first sub-query runs the real method. The second one fails.
			const original = Reflect.get(FokosDBPartitionDO.prototype, "apiQueryItems") as FokosDBPartitionDO["apiQueryItems"];
			const spy = vi
				.spyOn(FokosDBPartitionDO.prototype, "apiQueryItems")
				.mockImplementationOnce(function (this: FokosDBPartitionDO, ...args) {
					return original.apply(this, args);
				})
				.mockRejectedValueOnce(failure);
			try {
				const raised = await db.queryItems({ queries: [{ hashKey: "alice" }, { hashKey: "bob" }] }).then(
					() => {
						throw new Error("queryItems resolved; the second sub-query must fail");
					},
					(e: unknown) => e,
				);
				invariant(isFokosDBError(raised), "queryItems must raise a FokosDBError");
				const { servedByActorId, servedByActorName } = put.meta.partitions[0];
				expect(raised.meta).toEqual({
					forwardCount: 3,
					partitions: [
						expect.objectContaining({ servedByActorId, servedByActorName, hashDepth: 0, itemCount: 1 }),
						{ servedByActorId: "raiser-actor", servedByActorName: "raiser", hashDepth: 1 },
					],
				});
				expect(raised).not.toHaveProperty("routing");
			} finally {
				spy.mockRestore();
			}
		});

		it("raises a validation error before any I/O with no meta", async () => {
			const raised = await makeDB()
				.putItem({ hashKey: "alice", data: "v", ttlAt: -1 })
				.then(
					() => {
						throw new Error("putItem resolved; it must raise ttl_at_invalid");
					},
					(e: unknown) => e,
				);
			invariant(isFokosDBError(raised), "putItem must raise a FokosDBError");
			expect(raised).not.toHaveProperty("meta");
		});
	});

	describe("FokosDB — the namespaces option", () => {
		it("keeps the namespaces of the constructor when the caller changes its options object later", async () => {
			const namespaces = { ...testNamespaces(ns) };
			const db = new FokosDB({ table: { name: `test.${crypto.randomUUID()}`, rootTreesN: 1, hashSplitN: 2 }, namespaces });
			await db.putItem({ hashKey: "k", data: "v" });

			namespaces.partitions = ns === "PARTITION_DO" ? env.CUSTOM_PARTITION_DO : env.PARTITION_DO;

			expect(Object.isFrozen(db.options().namespaces)).toBe(true);
			expect(db.options().namespaces.partitions).toBe(env[ns]);
			expect((await db.getItem({ hashKey: "k" })).item?.data).toBe("v");
		});
	});

	describe("FokosDB — transaction coordinator pool", () => {
		it("derives two coordinator roots per root partition", () => {
			expect(makeDBFor(ns, { rootTreesN: 1 }).options().table.coordinatorRootsN).toBe(2);
			expect(makeDBFor(ns, { rootTreesN: 3 }).options().table.coordinatorRootsN).toBe(6);
			expect(makeDBFor(ns, { rootTreesN: 32_501 }).options().table.coordinatorRootsN).toBe(65_000);
			expect(makeDBFor(ns, { rootTreesN: 65_000 }).options().table.coordinatorRootsN).toBe(65_000);
		});

		it("uses and validates an explicit coordinatorRootsN value", () => {
			expect(makeDBFor(ns, { rootTreesN: 3, coordinatorRootsN: 5 }).options().table.coordinatorRootsN).toBe(5);
			for (const coordinatorRootsN of [0, -1, 1.5, 65001]) {
				expect(() => makeDBFor(ns, { coordinatorRootsN })).toThrow(fokosErrorWith("num_tx_coordinators_invalid"));
			}
		});

		it("destroys the coordinator group of the table first, and then the partitions", async () => {
			const db = makeDBFor(ns, { rootTreesN: 2 });
			const walked: Array<{ shardGroup: string; rootTreesN: number }> = [];
			const walk = vi.spyOn(FokosShardingClient.prototype, "destroy").mockImplementation(async function (
				this: FokosShardingClient<unknown, FokosOperationSpec>,
			) {
				const { topology } = this.entryOf({
					kind: "item",
					key: { hashKey: KeyCodec.encode("k"), sortKey: KeyCodec.encodeOptional(undefined) },
				});
				walked.push({ shardGroup: topology.shardGroup, rootTreesN: topology.rootTreesN });
			});
			try {
				await expect(db.destroy()).resolves.toEqual({ ok: true });
				const table = db.options().table.name;
				expect(walked).toEqual([
					{ shardGroup: `fokos.tc.${table}.${namespaceFingerprint(env[ns], undefined)}`, rootTreesN: 4 },
					{ shardGroup: `fokos.p.${table}`, rootTreesN: 2 },
				]);
			} finally {
				walk.mockRestore();
			}
		});
	});

	describe("FokosDB.queryItems — multi sub-query fan-out", () => {
		it("groups results per sub-query in request order, sk-ordered within each group", async () => {
			const db = makeDB();
			for (const sk of ["a3", "a1", "a2"]) {
				await db.putItem({ hashKey: "alice", sortKey: sk, data: "x" });
			}
			for (const sk of ["b2", "b1"]) {
				await db.putItem({ hashKey: "bob", sortKey: sk, data: "x" });
			}

			const res = await db.queryItems({ queries: [{ hashKey: "alice" }, { hashKey: "bob" }] });

			// alice's group (sorted) precedes bob's group (sorted) — list order across groups, sk order within.
			expect(sksOf(res)).toEqual(["a1", "a2", "a3", "b1", "b2"]);
			expect(res.count).toBe(5);
			expect(res.scannedCount).toBe(5);
			expect(res.cursor).toBeUndefined();
			// One leaf scan per sub-query (both route to the same single root DO, listed once per RPC).
			expect(res.meta.partitions).toHaveLength(2);
			expect(res.meta.partitions.map((p) => p.itemCount)).toEqual([3, 2]);
			expect(res.meta.rowsReturned).toBe(5);
		});

		it("count selection returns the page count with no items", async () => {
			const db = makeDB();
			for (const sk of ["a1", "a2", "a3"]) {
				await db.putItem({ hashKey: "alice", sortKey: sk, data: "x" });
			}
			for (const sk of ["b1", "b2"]) {
				await db.putItem({ hashKey: "bob", sortKey: sk, data: "x" });
			}

			const res = await db.queryItems({ queries: [{ hashKey: "alice" }, { hashKey: "bob" }], select: "count" });

			expect(res.items).toEqual([]);
			expect(res.count).toBe(5);
			expect(res.scannedCount).toBe(5);
			expect(res.meta.rowsReturned).toBe(5);
			expect(res.cursor).toBeUndefined();
		});

		it("reverses both the group contents and applies sk DESC within each group", async () => {
			const db = makeDB();
			for (const sk of ["a1", "a2"]) {
				await db.putItem({ hashKey: "alice", sortKey: sk, data: "x" });
			}
			for (const sk of ["b1", "b2"]) {
				await db.putItem({ hashKey: "bob", sortKey: sk, data: "x" });
			}

			const res = await db.queryItems({
				queries: [
					{ hashKey: "alice", scanIndexForward: false },
					{ hashKey: "bob", scanIndexForward: false },
				],
			});

			// Groups stay in request order; only sk order within each group flips.
			expect(sksOf(res)).toEqual(["a2", "a1", "b2", "b1"]);
		});

		it("supports mixed directions: one sub-query ascending, another descending", async () => {
			const db = makeDB();
			for (const sk of ["a1", "a2", "a3"]) {
				await db.putItem({ hashKey: "alice", sortKey: sk, data: "x" });
			}
			for (const sk of ["b1", "b2", "b3"]) {
				await db.putItem({ hashKey: "bob", sortKey: sk, data: "x" });
			}

			const res = await db.queryItems({
				queries: [
					{ hashKey: "alice", scanIndexForward: true },
					{ hashKey: "bob", scanIndexForward: false },
				],
			});

			expect(sksOf(res)).toEqual(["a1", "a2", "a3", "b3", "b2", "b1"]);
		});

		it("allows duplicate hash keys → two consecutive groups (union of disjoint ranges)", async () => {
			const db = makeDB();
			for (const sk of ["s1", "s2", "s3", "s4"]) {
				await db.putItem({ hashKey: "k", sortKey: sk, data: "x" });
			}

			const res = await db.queryItems({
				queries: [
					{ hashKey: "k", sortKeyCondition: { op: "lte", value: "s2" } },
					{ hashKey: "k", sortKeyCondition: { op: "gte", value: "s3" } },
				],
			});

			expect(sksOf(res)).toEqual(["s1", "s2", "s3", "s4"]);
		});

		it("skips an empty-interval sub-query but keeps the others in list order", async () => {
			const db = makeDB();
			for (const sk of ["a1", "a2"]) {
				await db.putItem({ hashKey: "alice", sortKey: sk, data: "x" });
			}
			for (const sk of ["b1"]) {
				await db.putItem({ hashKey: "bob", sortKey: sk, data: "x" });
			}

			const res = await db.queryItems({
				queries: [
					{ hashKey: "alice" },
					{ hashKey: "zzz", sortKeyCondition: { op: "between", lower: "z9", upper: "z1" } }, // lower > upper → empty
					{ hashKey: "bob" },
				],
			});

			expect(sksOf(res)).toEqual(["a1", "a2", "b1"]);
			expect(res.cursor).toBeUndefined();
		});

		it("paginates across sub-queries with a global limit, resuming without gaps or duplicates", async () => {
			const db = makeDB();
			const aliceSks = ["a1", "a2", "a3"];
			const bobSks = ["b1", "b2", "b3"];
			for (const sk of aliceSks) {
				await db.putItem({ hashKey: "alice", sortKey: sk, data: "x" });
			}
			for (const sk of bobSks) {
				await db.putItem({ hashKey: "bob", sortKey: sk, data: "x" });
			}

			const queries = [{ hashKey: "alice" }, { hashKey: "bob" }];
			const got: Array<string | Uint8Array | undefined> = [];
			let cursor: string | undefined;
			let pages = 0;
			for (;;) {
				const res = await db.queryItems({ queries, limit: 2, cursor });
				got.push(...sksOf(res));
				pages++;
				if (res.cursor === undefined) {
					break;
				}
				cursor = res.cursor;
				expect(pages).toBeLessThan(50);
			}

			expect(got).toEqual([...aliceSks, ...bobSks]);
			expect(pages).toBeGreaterThan(1); // genuinely multi-page across the sub-query boundary
			expect(new Set(got.map(String)).size).toBe(got.length); // no duplicates
		});

		it("paginates across the sub-query boundary under a tight byte budget", async () => {
			const db = makeDB();
			const big = "x".repeat(20 * 1024);
			const aliceSks = ["a1", "a2", "a3"];
			const bobSks = ["b1", "b2"];
			for (const sk of aliceSks) {
				await db.putItem({ hashKey: "alice", sortKey: sk, data: big });
			}
			for (const sk of bobSks) {
				await db.putItem({ hashKey: "bob", sortKey: sk, data: big });
			}

			const queries = [{ hashKey: "alice" }, { hashKey: "bob" }];
			const got: Array<string | Uint8Array | undefined> = [];
			let cursor: string | undefined;
			let pages = 0;
			for (;;) {
				const res = await db.queryItems({ queries, maxResponseBytes: 25 * 1024, cursor });
				got.push(...sksOf(res));
				pages++;
				if (res.cursor === undefined) {
					break;
				}
				cursor = res.cursor;
				expect(pages).toBeLessThan(50);
			}

			expect(got).toEqual([...aliceSks, ...bobSks]);
			expect(pages).toBeGreaterThan(1);
			expect(new Set(got.map(String)).size).toBe(got.length);
		});

		it("starts each sub-query after its own exclusiveStartKey, on each page", async () => {
			const db = makeDB();
			for (const hashKey of ["alice", "bob"]) {
				for (const sortKey of [undefined, "a", "b1", "b2", "b3", "c"]) {
					await db.putItem({ hashKey, sortKey, data: "x" });
				}
			}
			const queries: QueryItemsOptions["queries"] = [
				{ hashKey: "alice", exclusiveStartKey: { sortKey: "a" } },
				// Nothing is left of these two queries, so the page skips them.
				{ hashKey: "alice", sortKeyCondition: { op: "eq", value: "c" }, exclusiveStartKey: { sortKey: "c" } },
				{ hashKey: "alice", sortKeyCondition: { op: "lt", value: "b" }, scanIndexForward: false, exclusiveStartKey: {} },
				{
					hashKey: "bob",
					sortKeyCondition: { op: "begins_with", prefix: "b" },
					scanIndexForward: false,
					exclusiveStartKey: { sortKey: "b3" },
				},
				// The start key can name no item. An absent sort key is the key of the item with no sort key.
				{ hashKey: "bob", sortKeyCondition: { op: "lte", value: "b1" }, exclusiveStartKey: {} },
			];
			const expected = ["b1", "b2", "b3", "c", "b2", "b1", "a", "b1"];
			expect(sksOf(await db.queryItems({ queries }))).toEqual(expected);

			for (const limit of [1, 3, 4]) {
				const got: Array<string | Uint8Array | undefined> = [];
				let cursor: string | undefined;
				do {
					const page = await db.queryItems({ queries, limit, cursor });
					got.push(...sksOf(page));
					cursor = page.cursor;
				} while (cursor !== undefined);
				expect(got).toEqual(expected);
			}
			// The start keys are part of the queries that the cursor continues.
			const { cursor } = await db.queryItems({ queries, limit: 1 });
			await expect(
				db.queryItems({ queries: queries.map((q) => ({ ...q, exclusiveStartKey: undefined })), limit: 1, cursor }),
			).rejects.toThrow(fokosErrorWith("cursor_fingerprint_mismatch"));
		});

		it("refuses a start key that is not valid for its query, before any call", async () => {
			const db = makeDB();
			await db.putItem({ hashKey: "k", sortKey: "b", data: "x" });
			const query = (q: Omit<QueryItemsOptions["queries"][number], "hashKey">) => db.queryItems({ queries: [{ hashKey: "k", ...q }] });
			const spy = vi.spyOn(FokosDBPartitionDO.prototype, "apiQueryItems");
			try {
				for (const scanIndexForward of [true, false]) {
					for (const sortKey of [undefined, "a", "c"]) {
						await expect(
							query({ sortKeyCondition: { op: "eq", value: "b" }, scanIndexForward, exclusiveStartKey: { sortKey } }),
						).rejects.toThrow(fokosErrorWith("query_start_key_outside_query"));
					}
				}
				// A key that is equal to an exclusive bound does not match the condition.
				for (const sortKeyCondition of [
					{ op: "gt", value: "b" },
					{ op: "lt", value: "b" },
					{ op: "begins_with", prefix: "a" },
				] as const) {
					await expect(query({ sortKeyCondition, exclusiveStartKey: { sortKey: "b" } })).rejects.toThrow(
						fokosErrorWith("query_start_key_outside_query"),
					);
				}
				await expect(query({ exclusiveStartKey: { sortKey: "" } })).rejects.toThrow(fokosErrorWith("sort_key_empty"));
				// The types refuse base keys on a table query. A JavaScript caller gets an error.
				const withBaseKey = { sortKey: "a", baseHashKey: "k" } as { sortKey: string };
				for (const notAKey of [withBaseKey, null, "a"] as Array<{ sortKey: string }>) {
					await expect(query({ exclusiveStartKey: notAKey })).rejects.toThrow(fokosErrorWith("query_start_key_invalid"));
				}
				// A returned item is a start key, but only for a query of its hash key.
				const ofAnotherHashKey = { hashKey: "other", sortKey: "a" };
				await expect(query({ exclusiveStartKey: ofAnotherHashKey })).rejects.toThrow(fokosErrorWith("query_start_key_invalid"));
				await expect(
					query({ sortKeyCondition: { op: "between", lower: "c", upper: "a" }, exclusiveStartKey: { sortKey: "b" } }),
				).rejects.toThrow(fokosErrorWith("query_start_key_outside_query"));
				expect(spy).not.toHaveBeenCalled();
			} finally {
				spy.mockRestore();
			}
			expect(sksOf(await query({ exclusiveStartKey: { hashKey: undefined, sortKey: "a" } as { sortKey: string } }))).toEqual(["b"]);
			const { items } = await query({ sortKeyCondition: { op: "eq", value: "b" } });
			expect(sksOf(await query({ exclusiveStartKey: items[0] as { sortKey: string } }))).toEqual([]);
		});

		it("returns no item when no key can be between the two bounds", async () => {
			const db = makeDB();
			await db.putItem({ hashKey: "k", sortKey: Uint8Array.of(1), data: "x" });
			const bound = (...bytes: number[]) => ({ value: Uint8Array.of(...bytes), inclusive: false });
			const page = await db.queryItems({
				queries: [{ hashKey: "k", sortKeyCondition: { op: "range", lower: bound(1), upper: bound(1, 0) } }],
			});
			expect(page.items).toEqual([]);
		});

		it("rejects a cursor whose request fingerprint differs from the resumed request", async () => {
			const db = makeDB();
			for (const sk of ["a1", "a2", "a3"]) {
				await db.putItem({ hashKey: "alice", sortKey: sk, data: "x" });
			}
			await db.putItem({ hashKey: "bob", sortKey: "b1", data: "x" });

			const first = await db.queryItems({ queries: [{ hashKey: "alice" }], limit: 2 });
			expect(first.cursor).toBeDefined();

			// Same cursor, different queries[] → fingerprint mismatch.
			await expect(db.queryItems({ queries: [{ hashKey: "bob" }], cursor: first.cursor })).rejects.toThrow(
				fokosErrorWith("cursor_fingerprint_mismatch"),
			);
		});

		it("rejects a cursor whose direction differs from the resumed request", async () => {
			const db = makeDB();
			for (const sk of ["a1", "a2", "a3"]) {
				await db.putItem({ hashKey: "alice", sortKey: sk, data: "x" });
			}

			const first = await db.queryItems({ queries: [{ hashKey: "alice" }], limit: 2 });
			expect(first.cursor).toBeDefined();

			await expect(db.queryItems({ queries: [{ hashKey: "alice", scanIndexForward: false }], cursor: first.cursor })).rejects.toThrow(
				fokosErrorWith("cursor_direction_mismatch"),
			);
		});

		it("rejects a malformed cursor", async () => {
			const db = makeDB();
			await expect(db.queryItems({ queries: [{ hashKey: "alice" }], cursor: "not-a-real-cursor!!" })).rejects.toThrow(
				fokosErrorWith("cursor_malformed"),
			);
		});

		it("errors on an empty queries list", async () => {
			const db = makeDB();
			await expect(db.queryItems({ queries: [] })).rejects.toThrow(fokosErrorWith("query_queries_empty"));
		});

		it("resolves the page budgets from the constants", async () => {
			const db = makeDB();
			await db.putItem({ hashKey: "alice", sortKey: "a1", data: "x" });

			const spy = vi.spyOn(FokosDBPartitionDO.prototype, "apiQueryItems");
			try {
				await db.queryItems({ queries: [{ hashKey: "alice" }] });
				const defaults = spy.mock.calls.at(-1)![1];
				expect(defaults.remainingEvaluatedItems).toBe(DEFAULT_EVALUATED_ITEMS_PER_PAGE);
				expect(defaults.remainingEvaluatedBytes).toBe(MAX_EVALUATED_BYTES_PER_PAGE);
				expect(defaults.remainingResponseBytes).toBe(DEFAULT_RESPONSE_BYTES_PER_PAGE);
				expect(defaults.remainingPartitionVisits).toBe(MAX_PARTITION_VISITS_PER_PAGE);
				expect(defaults.allowOversizedFirstItem).toBe(true);
				expect(defaults.select).toBe("projection");

				await db.queryItems({ queries: [{ hashKey: "alice" }], limit: 10 ** 9, maxResponseBytes: 10 ** 12, select: "count" });
				const clamped = spy.mock.calls.at(-1)![1];
				expect(clamped.remainingEvaluatedItems).toBe(MAX_EVALUATED_ITEMS_PER_PAGE);
				expect(clamped.remainingResponseBytes).toBe(MAX_RESPONSE_BYTES_PER_PAGE);
				expect(clamped.select).toBe("count");
			} finally {
				spy.mockRestore();
			}
		});

		it("explicit projection selection returns the same page as the default", async () => {
			const db = makeDB();
			for (const sk of ["a1", "a2", "a3"]) {
				await db.putItem({ hashKey: "alice", sortKey: sk, data: "x" });
			}

			const res = await db.queryItems({ queries: [{ hashKey: "alice" }], select: "projection" });
			expect(sksOf(res)).toEqual(["a1", "a2", "a3"]);
			expect(res.count).toBe(3);
			expect(res.scannedCount).toBe(3);
		});

		it("count selection spans multiple, duplicate, and empty sub-queries", async () => {
			const db = makeDB();
			for (const sk of ["a1", "a2", "a3"]) {
				await db.putItem({ hashKey: "alice", sortKey: sk, data: "x" });
			}
			for (const sk of ["b1", "b2"]) {
				await db.putItem({ hashKey: "bob", sortKey: sk, data: "x" });
			}
			for (const sk of ["s1", "s2", "s3", "s4"]) {
				await db.putItem({ hashKey: "k", sortKey: sk, data: "x" });
			}

			const res = await db.queryItems({
				queries: [
					{ hashKey: "alice" },
					{ hashKey: "zzz", sortKeyCondition: { op: "between", lower: "z9", upper: "z1" } }, // empty interval
					{ hashKey: "k", sortKeyCondition: { op: "lte", value: "s2" } },
					{ hashKey: "k", sortKeyCondition: { op: "gte", value: "s2" } },
					{ hashKey: "bob" },
				],
				select: "count",
			});

			expect(res.items).toEqual([]);
			// 3 + 0 + 2 + 3 + 2: the duplicate "s2" counts once per sub-query.
			expect(res.count).toBe(10);
			expect(res.scannedCount).toBe(10);
			expect(res.cursor).toBeUndefined();
			// The empty interval makes no RPC.
			expect(res.meta.partitions).toHaveLength(4);
		});

		it("the first-item exception applies once per page across sub-queries", async () => {
			const db = makeDB();
			const big = "x".repeat(20 * 1024);
			await db.putItem({ hashKey: "alice", sortKey: "a1", data: big });
			await db.putItem({ hashKey: "bob", sortKey: "b1", data: big });

			const queries = [{ hashKey: "alice" }, { hashKey: "bob" }];
			const p1 = await db.queryItems({ queries, maxResponseBytes: 1 });
			expect(sksOf(p1)).toEqual(["a1"]);
			expect(p1.cursor).toBeDefined();

			const p2 = await db.queryItems({ queries, maxResponseBytes: 1, cursor: p1.cursor });
			expect(sksOf(p2)).toEqual(["b1"]);
			expect(p2.cursor).toBeUndefined();
		});

		it("count mode follows the same cursor as projection mode", async () => {
			const db = makeDB();
			for (const sk of ["a1", "a2", "a3"]) {
				await db.putItem({ hashKey: "alice", sortKey: sk, data: "x" });
			}
			for (const sk of ["b1", "b2", "b3"]) {
				await db.putItem({ hashKey: "bob", sortKey: sk, data: "x" });
			}

			const queries = [{ hashKey: "alice" }, { hashKey: "bob" }];
			let count = 0;
			let cursor: string | undefined;
			let pages = 0;
			for (;;) {
				const res = await db.queryItems({ queries, limit: 2, select: "count", cursor });
				count += res.count;
				pages++;
				if (res.cursor === undefined) {
					break;
				}
				cursor = res.cursor;
				expect(pages).toBeLessThan(50);
			}
			expect(count).toBe(6);
			expect(pages).toBeGreaterThan(1);
		});
	});

	describe("FokosDB — limits and key validation are uniform across the APIs", () => {
		it("rejects an over-size clientRequestToken before the coordinator RPC", async () => {
			const db = makeDB();
			const initiateWrite = vi.spyOn(FokosDBTransactionCoordinatorDO.prototype, "initiateWrite");
			try {
				await expect(
					db.transactWriteItems({
						items: [{ hashKey: "token-limit", operation: "put", data: "value" }],
						clientRequestToken: `${"é".repeat(32)}x`,
					}),
				).rejects.toThrow(fokosErrorWith("client_request_token_invalid", { limitBytes: 64 }));
				expect(initiateWrite).not.toHaveBeenCalled();
			} finally {
				initiateWrite.mockRestore();
			}
		});

		it("caps putItem data at the same per-item limit as a transactional put", async () => {
			const db = makeDB();
			const tooBig = new Uint8Array(MAX_ITEM_BYTES + 1);

			await expect(db.putItem({ hashKey: "big", data: tooBig })).rejects.toThrow(fokosErrorWith("item_data_too_large"));
			await expect(db.transactWriteItems({ items: [{ hashKey: "big", operation: "put", data: tooBig }] })).rejects.toThrow(
				fokosErrorWith("item_data_too_large"),
			);

			// Between the two ceilings: under the client's data check, over the store's row measure. The
			// non-transactional putItem is the only caller with no earlier pass, so the store's guard is
			// its answer, and it must leave the item absent.
			const overRow = new Uint8Array(MAX_ITEM_BYTES);
			await expect(db.putItem({ hashKey: "over-row", data: overRow })).rejects.toThrow(
				fokosErrorWith("item_too_large", { hashKey: "over-row" }),
			);
			expect((await db.getItem({ hashKey: "over-row" })).item).toBeUndefined();

			// Exactly at the limit is accepted by both.
			const atLimitPut = new Uint8Array(MAX_ITEM_BYTES - KeyCodec.encode("at-limit").byteLength);
			await expect(db.putItem({ hashKey: "at-limit", data: atLimitPut })).resolves.toMatchObject({ version: 1 });
			const atLimitTx = new Uint8Array(MAX_ITEM_BYTES - KeyCodec.encode("at-limit-tx").byteLength);
			await expect(
				db.transactWriteItems({ items: [{ hashKey: "at-limit-tx", operation: "put", data: atLimitTx }] }),
			).resolves.toMatchObject({ transactionId: expect.any(String) });
		});

		it("caps the transactGetItems item count like the write path", async () => {
			const db = makeDB();
			const items = Array.from({ length: MAX_ITEMS_PER_REQUEST + 1 }, (_, i) => ({ hashKey: `k-${i}` }));
			await expect(db.transactGetItems({ items })).rejects.toThrow(
				fokosErrorWith("transact_items_too_many", { limit: MAX_ITEMS_PER_REQUEST }),
			);
			await expect(db.transactGetItems({ items: [] })).rejects.toThrow(fokosErrorWith("transact_items_empty"));
		});

		it("rejects in queryItems the hash keys that putItem rejects", async () => {
			const db = makeDB();
			for (const hashKey of ["", "h\0k"]) {
				await expect(db.putItem({ hashKey, data: "v" })).rejects.toThrow();
				await expect(db.queryItems({ queries: [{ hashKey }] })).rejects.toThrow();
			}
		});

		it("rejects a key of the wrong type in every operation", async () => {
			const db = makeDB();
			// The types refuse these keys. An ArrayBuffer is the result of crypto.subtle.digest.
			for (const bad of [Uint8Array.of(1, 2).buffer, 5, null] as unknown as string[]) {
				const key = { hashKey: "hk", sortKey: bad };
				const calls: Array<() => Promise<unknown>> = [
					() => db.putItem({ ...key, data: "v" }),
					() => db.getItem(key),
					() => db.updateItem({ ...key, update: [{ action: "remove", target: { ref: "ttlAt" } }] }),
					() => db.deleteItem(key),
					() => db.batchGetItems({ items: [key] }),
					() => db.batchWriteItems({ items: [{ ...key, operation: "put", data: "v" }] }),
					() => db.transactGetItems({ items: [key] }),
					() => db.transactWriteItems({ items: [{ ...key, operation: "put", data: "v" }] }),
					() => db.queryItems({ queries: [{ hashKey: bad }] }),
					() => db.queryItems({ queries: [{ hashKey: "hk", sortKeyCondition: { op: "gte", value: bad } }] }),
					() => db.queryItems({ queries: [{ hashKey: "hk", exclusiveStartKey: { sortKey: bad } }] }),
					() => db.scanItems({ exclusiveStartKey: key }),
				];
				for (const call of calls) {
					await expect(call(), call.toString()).rejects.toThrow(fokosErrorWith("key_type_invalid"));
				}
			}
		});

		it("rejects a NUL in every sort-key bound a query can carry", async () => {
			const db = makeDB();
			const bad = "s\0k";
			for (const sortKeyCondition of [
				{ op: "eq", value: bad },
				{ op: "gt", value: bad },
				{ op: "begins_with", prefix: bad },
				{ op: "between", lower: "a", upper: bad },
				{ op: "range", lower: { value: bad, inclusive: true } },
			] as const) {
				await expect(db.queryItems({ queries: [{ hashKey: "hk", sortKeyCondition }] })).rejects.toThrow(
					fokosErrorWith("key_contains_nul", { key: "sortKey" }),
				);
			}
		});

		// An empty prefix is not an empty key — it means "every sort key" — so the emptiness rule that
		// applies to item keys must not reach query bounds.
		it("still accepts begins_with with an empty prefix", async () => {
			const db = makeDB();
			await db.putItem({ hashKey: "prefix-hk", sortKey: "s1", data: "v" });
			const res = await db.queryItems({ queries: [{ hashKey: "prefix-hk", sortKeyCondition: { op: "begins_with", prefix: "" } }] });
			expect(res.items.map((i) => i.sortKey)).toEqual(["s1"]);
		});
	});
});

describe("FokosDB.callPartition", () => {
	// The partition classes of these namespaces have the custom operations of `test/custom-ops.ts`.
	function makeOpsDB(options: { ns?: PartitionNamespaceKey; maxSizeMb?: number; gsi?: true } = {}) {
		return new FokosDB<TestCustomOps>({
			table: { name: `ops.${crypto.randomUUID()}`, rootTreesN: 1, hashSplitN: 2 },
			namespaces: testNamespaces(
				options.ns ?? "CUSTOM_PARTITION_DO",
				"TRANSACTION_COORDINATOR_DO",
				options.gsi ? "GSI_MATERIALIZATION_DO" : undefined,
			),
			rangeSplitN: 2,
			hashSplitConditions: { maxSizeMb: options.maxSizeMb ?? 500 },
			rangeSplitConditions: { maxSizeMb: 500 },
			...(options.gsi ? { captureChanges: true } : {}),
		});
	}

	const putStep = (hashKey: string, sortKey: string, data: unknown) => ({ op: "putItem" as const, args: { hashKey, sortKey, data } });

	it("runs the operation on the owner of the route key, and returns its value and the meta of that partition", async () => {
		const db = makeOpsDB();
		expect((await db.callPartition({ operation: "increment", hashKey: "user#1", request: { by: 2 } })).value).toEqual({ value: 2 });
		const { value, meta } = await db.callPartition({ operation: "increment", hashKey: "user#1", request: { by: 3 } });

		expect(value).toEqual({ value: 5 });
		expect(meta.partitions).toEqual([
			expect.objectContaining({
				servedByActorName: owningPartition(db, { hashKey: "user#1", sortKey: "sk" }).pCtx.doName,
				hashDepth: 0,
			}),
		]);
		expect(meta.partitions[0].rowsWritten).toBeGreaterThan(0);
		expect((await db.getItem({ hashKey: "user#1" })).item).toMatchObject({ kind: "json", data: { value: 5 } });
		const echo = await db.callPartition({ operation: "script", hashKey: "h", sortKey: "s", request: { steps: [] } });
		expect(echo.value.routeKey).toEqual({ hashKey: "h", sortKey: "s" });
	});

	it("checks the name and the request of the operation against the type of the client", () => {
		const db = makeOpsDB();
		expectTypeOf<Awaited<ReturnType<typeof db.callPartition<"increment">>>>().toEqualTypeOf<CallPartitionResult<{ value: number }>>();
		// A client of a table holds the operations of that table, and a FokosDB without them is the same client.
		expectTypeOf(db).toExtend<FokosDB>();
		const check = () => {
			// @ts-expect-error The request of increment has `by`.
			void db.callPartition({ operation: "increment", hashKey: "h", request: { count: 1 } });
			// @ts-expect-error The table has no operation with this name.
			void db.callPartition({ operation: "nope", hashKey: "h", request: null });
			// @ts-expect-error A client with no type parameter has no custom operation.
			void makeDBFor("CUSTOM_PARTITION_DO").callPartition({ operation: "increment", hashKey: "h", request: { by: 1 } });
		};
		expect(check).toBeTypeOf("function");
	});

	it("answers the errors of the handler and of the partition with their codes", async () => {
		const db = makeOpsDB();
		await expect(db.callPartition({ operation: "script", hashKey: "h", request: { steps: [], throwAfter: "boom" } })).rejects.toThrow(
			fokosErrorWith("custom_operation_failed", { operation: "script", message: "boom" }),
		);
		// The error names the partition that ran the handler.
		const raised = await db
			.callPartition({ operation: "script", hashKey: "h", request: { steps: [], throwAfter: "boom" } })
			.catch((e: unknown) => e);
		invariant(isFokosDBError(raised), "callPartition must raise a FokosDBError");
		expect(raised.meta?.partitions).toEqual([
			expect.objectContaining({ servedByActorName: owningPartition(db, { hashKey: "h", sortKey: "sk" }).pCtx.doName }),
		]);
		const base = makeDBFor("PARTITION_DO") as unknown as FokosDB<TestCustomOps>;
		await expect(base.callPartition({ operation: "increment", hashKey: "h", request: { by: 1 } })).rejects.toThrow(
			fokosErrorWith("custom_operation_unknown", { operation: "increment" }),
		);
		await expect(db.callPartition({ operation: "increment", hashKey: "", request: { by: 1 } })).rejects.toThrow(
			fokosErrorWith("hash_key_empty"),
		);
	});

	it("routes to the owner of the route key after a split and after a promotion", async () => {
		const db = makeOpsDB({ maxSizeMb: 1 });
		const { pCtx, stub } = owningPartition(db, { hashKey: "any", sortKey: "sk" });
		const root = TestPartition.at(pCtx, stub);
		await root.splitHash();
		for (const hashKey of ["a", "b", "c", "d"]) {
			const { value, meta } = await db.callPartition({ operation: "increment", hashKey, request: { by: 1 } });
			expect(value).toEqual({ value: 1 });
			expect(meta.partitions[0]).toMatchObject({ servedByActorName: (await root.childOwning(hashKey)).doName, hashDepth: 1 });
		}

		const leaf = await root.childOwning("alice");
		await leaf.promote("alice");
		const rangeRoot = await leaf.awaitPromoted("alice");
		const { value, meta } = await db.callPartition({
			operation: "script",
			hashKey: "alice",
			sortKey: "s1",
			request: { steps: [putStep("alice", "s1", "A"), { op: "owns", args: { hashKey: "alice", sortKey: "zzz" } }] },
		});
		expect(value.results).toMatchObject([{ ok: { version: expect.any(Number) } }, { ok: true }]);
		expect(meta.partitions[0]).toMatchObject({ servedByActorName: rangeRoot.doName, rangeDepth: 0 });
		expect((await db.getItem({ hashKey: "alice", sortKey: "s1" })).meta.partitions[0].servedByActorName).toBe(rangeRoot.doName);
	});

	it("gives a local query the same cursor as queryItems, so each one continues a page of the other", async () => {
		const db = makeOpsDB();
		for (const sk of ["s1", "s2", "s3", "s4", "s5"]) {
			await db.putItem({ hashKey: "feed", sortKey: sk, data: sk });
		}
		const queries = [{ hashKey: "feed", sortKeyCondition: { op: "begins_with" as const, prefix: "s" } }];
		const localQuery = async (cursor?: string) => {
			const { value } = await db.callPartition({
				operation: "readScript",
				hashKey: "feed",
				request: { steps: [{ op: "queryItems", args: { queries, limit: 2, ...(cursor === undefined ? {} : { cursor }) } }] },
			});
			const [result] = value.results;
			invariant("ok" in result, "the local query succeeds");
			return result.ok as { items: Array<{ sortKey?: unknown }>; cursor?: string };
		};

		// A page of the handler, then the client continues from its cursor.
		const first = await localQuery();
		expect(first.items.map((i) => i.sortKey)).toEqual(["s1", "s2"]);
		invariant(first.cursor !== undefined, "the local page has a cursor");
		const second = await db.queryItems({ queries, limit: 2, cursor: first.cursor });
		expect(sksOf(second)).toEqual(["s3", "s4"]);

		// The handler continues from the cursor of the client.
		invariant(second.cursor !== undefined, "the client page has a cursor");
		const third = await localQuery(second.cursor);
		expect(third.items.map((i) => i.sortKey)).toEqual(["s5"]);
		expect(third.cursor).toBeUndefined();

		// The two paths give the same page and the same cursor for the same options.
		expect((await db.queryItems({ queries, limit: 2 })).cursor).toBe(first.cursor);
	});

	it("sends a write of a handler to a GSI through the change capture", async () => {
		const db = makeOpsDB({ gsi: true });
		await db.callPartition({
			operation: "script",
			hashKey: "o1",
			request: { steps: [putStep("o1", "s", { status: "OPEN", at: "t1", owner: "u" })] },
		});
		await vi.waitFor(async () => {
			const page = await db.gsi("byStatus").queryItems({ queries: [{ hashKey: "OPEN" }] });
			expect(page.items).toMatchObject([{ hashKey: "OPEN", sortKey: "t1", baseHashKey: "o1", baseSortKey: "s" }]);
		}, TARGET_WAIT);
	});
});

// Builds a FokosDB over a fresh, isolated table for the given partition DO namespace. Generous split
// thresholds keep every key on a single root partition so these tests exercise FokosDB.queryItems'
// cross-sub-query fan-out and pagination, not the DO-level range-tree walk (covered in test/partition-do/query-items.test.ts).
function makeDBFor(ns: PartitionNamespaceKey, options?: { rootTreesN?: number; coordinatorRootsN?: number; maxSizeMb?: number }) {
	const tableName = `test.${crypto.randomUUID()}`;
	return new FokosDB({
		table: {
			name: tableName,
			rootTreesN: options?.rootTreesN ?? 1,
			hashSplitN: 2,
			coordinatorRootsN: options?.coordinatorRootsN,
		},
		namespaces: testNamespaces(ns),
		rangeSplitN: 2,
		hashSplitConditions: { maxSizeMb: options?.maxSizeMb ?? 500 },
		rangeSplitConditions: { maxSizeMb: 500 },
	});
}

function sksOf(res: { items: Array<{ sortKey?: string | Uint8Array }> }) {
	return res.items.map((i) => i.sortKey);
}
