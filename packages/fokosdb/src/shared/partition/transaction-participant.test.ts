import { runInDurableObject } from "cloudflare:test";
import { describe, expect, it, vi } from "vitest";
import type { FokosDBPartitionDO } from "../../server/do-partition.js";
import { DEFAULT_PARTITION_CONFIG } from "../../server/host-config.js";
import { testCoordinatorRef, testPartitionStub } from "../../../test/stub-helpers.js";
import { PartitionStore } from "./partition-store.js";
import { parseCoordinatorRef, TransactionParticipant } from "./transaction-participant.js";
import type { PrepareRequest, TransactionItem } from "../../protocol/fokosdb/transactions.js";
import { KeyCodec } from "../../sharding/key-codec.js";
import { TX_ORDER_TS_UNITS_PER_MS } from "../transaction-limits.js";
import invariant from "../invariant.js";
import { conditionTree, updateTree } from "../expression/test-fixtures.js";
import { estimate, itemFacts, ITEMS_MODEL, maxItemEstimate } from "./item-size.js";
import { MAX_CONDITION_CHECK_IMAGE_BYTES_PER_TX, MAX_ITEM_BYTES } from "../transaction-limits.js";
import { fokosErrorWith, invariantFailure } from "../../../test/errors-matchers.js";
import { ALL_ROWS, routingHashFor } from "../../../test/routing-hash.js";

/** The routingHash of a hash key, as the partition stores it. */
const P = (hk: Parameters<typeof routingHashFor>[0]) => routingHashFor(hk);

/** Matches the `results` of a rejected answer that hold a rejected entry whose reason matches `reason`. */
function aRejection(reason: Record<string, unknown>) {
	return expect.arrayContaining([expect.objectContaining({ outcome: "rejected", reason: expect.objectContaining(reason) })]);
}

const kb = (s: string) => KeyCodec.encode(s);

const BASE_NOW = 1_000_000;

type Harness = {
	participant: TransactionParticipant;
	store: PartitionStore;
	clock: { now: number };
	sql: SqlStorage;
};

// Runs `fn` against a TransactionParticipant over REAL Durable Object storage (vitest-pool-workers).
// The FokosDBPartitionDO constructor has already run the schema migrations by the time the callback runs;
// constructing a second PartitionStore over the same storage is safe (migrations are idempotent).
async function withParticipant(fn: (h: Harness) => void | Promise<void>): Promise<void> {
	const stub = testPartitionStub(`participant-test.${crypto.randomUUID()}`);
	await runInDurableObject(stub, async (_instance: FokosDBPartitionDO, state: DurableObjectState) => {
		// The floor gives the bucket threshold m = 1, so each routingHash with an item has a bucket.
		const store = new PartitionStore(state.storage, { promotionFloor: () => maxItemEstimate(ITEMS_MODEL) });
		const clock = { now: BASE_NOW };
		const participant = new TransactionParticipant({
			store,
			routingHashForKey: P,
			now: () => clock.now,
			maxClockSkewMs: () => DEFAULT_PARTITION_CONFIG.maxClockSkewMs,
			staleTransactionMs: () => DEFAULT_PARTITION_CONFIG.staleTransactionMs,
			txOrderTimestamp: () => clock.now * TX_ORDER_TS_UNITS_PER_MS,
			// This store has no routing, so it holds no copy of a moved key.
			ownerCheck: () => () => true,
		});
		await fn({ participant, store, clock, sql: state.storage.sql });
	});
}

// Stamps the request-order opIndex, as db.ts and the transaction coordinator do for a real request.
function withOpIndex(items: Omit<TransactionItem, "opIndex">[]): TransactionItem[] {
	return items.map((item, i) => ({ ...item, opIndex: i }));
}

const COORDINATOR = testCoordinatorRef("tok-test");

function prepareReq(overrides: Omit<Partial<PrepareRequest>, "items"> & { items: Omit<TransactionItem, "opIndex">[] }): PrepareRequest {
	return {
		transactionId: overrides.transactionId ?? crypto.randomUUID(),
		coordinator: overrides.coordinator ?? COORDINATOR,
		transactionTimestamp: overrides.transactionTimestamp ?? (BASE_NOW + 100) * TX_ORDER_TS_UNITS_PER_MS,
		items: withOpIndex(overrides.items),
	};
}

describe("TransactionParticipant - prepare", () => {
	// A lock is released only by the outcome of its transaction, and the recovery job reaches that
	// outcome through these values alone. A lock created without them can never be released, so
	// prepare must refuse rather than store one.
	it.each([
		["transactionId", { transactionId: "" }],
		["coordinator.v", { coordinator: { ...COORDINATOR, v: 2 as never } }],
		["coordinator.idempotencyToken", { coordinator: { ...COORDINATOR, idempotencyToken: "" } }],
		["coordinator.doName", { coordinator: { ...COORDINATOR, doName: "" } }],
	])("refuses to lock an item when %s is empty, so no unreleasable lock is created", async (_name, override) => {
		await withParticipant(({ participant, store }) => {
			const request = prepareReq({
				...override,
				items: [{ hashKey: kb("hk1"), sortKey: kb("sk1"), operation: "put", data: "v1", kind: "text" }],
			});

			expect(() => participant.prepareLocal(request)).toThrow(invariantFailure(/is required/));
			expect(store.pendingLockFor(P(kb("hk1")), kb("hk1"), kb("sk1"))).toBeUndefined();
		});
	});

	it("accepts and locks every item, and re-prepare of the same transaction is idempotent", async () => {
		await withParticipant(({ participant, store }) => {
			const request = prepareReq({
				items: [
					{ hashKey: kb("hk1"), sortKey: kb("sk1"), operation: "put", data: "v1", kind: "text" },
					{ hashKey: kb("hk2"), sortKey: KeyCodec.encodeOptional(undefined), operation: "delete" },
				],
			});

			expect(participant.prepareLocal(request)).toEqual({ outcome: "accepted" });
			expect(store.pendingLockFor(P(kb("hk1")), kb("hk1"), kb("sk1"))?.transaction_id).toBe(request.transactionId);
			expect(store.pendingLockFor(P(kb("hk2")), kb("hk2"), KeyCodec.encodeOptional(undefined))?.transaction_id).toBe(request.transactionId);

			// Idempotent re-prepare: accepted again, no duplicate locks.
			expect(participant.prepareLocal(request)).toEqual({ outcome: "accepted" });
			expect(store.listPendingTxKeys(request.transactionId).length).toBe(2);
		});
	});

	it("rejects with pending_conflict when another transaction holds the lock", async () => {
		await withParticipant(({ participant, store }) => {
			const first = prepareReq({ items: [{ hashKey: kb("hk"), sortKey: kb("sk"), operation: "put", data: "v1", kind: "text" }] });
			expect(participant.prepareLocal(first)).toEqual({ outcome: "accepted" });

			const second = prepareReq({ items: [{ hashKey: kb("hk"), sortKey: kb("sk"), operation: "put", data: "v2", kind: "text" }] });
			expect(participant.prepareLocal(second)).toMatchObject({
				outcome: "rejected",
				results: aRejection({
					code: "pending_conflict",
					hashKey: "hk",
					sortKey: "sk",
					conflictingTransactionId: first.transactionId,
				}),
			});
			expect(store.listPendingTxKeys(second.transactionId).length).toBe(0);
		});
	});

	it("rejects with condition_failed when an item condition does not hold", async () => {
		await withParticipant(({ participant, store }) => {
			store.upsertItem({ routingHash: P(kb("hk")), hk: kb("hk"), sk: kb("sk"), data: "existing", kind: "text", ttlAt: null, txOrderTs: 1 });

			const request = prepareReq({
				items: [
					{
						hashKey: kb("hk"),
						sortKey: kb("sk"),
						operation: "put",
						data: "v",
						kind: "text",
						condition: conditionTree({ op: "not_exists", args: [{ ref: "hashKey" }] }),
					},
				],
			});
			expect(participant.prepareLocal(request)).toMatchObject({
				outcome: "rejected",
				results: aRejection({ code: "condition_failed", hashKey: "hk", sortKey: "sk" }),
			});
			expect(store.listPendingTxKeys(request.transactionId).length).toBe(0);
		});
	});

	// One participant can own more rejected operations than its own answer may carry, so it fills the
	// images in request order and marks the rest. Every node on the way back applies this same rule,
	// which is what keeps each RPC response under the cap.
	it("fills images in request order up to the cap and marks the rest itemOmitted", async () => {
		await withParticipant(({ participant, store }) => {
			// Just under the per-item ceiling: the store measures the whole row, so the data must leave
			// room for both keys and the fixed per-row overhead.
			const imageBytes = MAX_ITEM_BYTES - 2048;
			const data = "x".repeat(imageBytes);
			const fitting = Math.floor(MAX_CONDITION_CHECK_IMAGE_BYTES_PER_TX / imageBytes);
			const itemCount = fitting + 2;

			const keys = Array.from({ length: itemCount }, (_v, i) => kb(`capped-${String(i).padStart(3, "0")}`));
			for (const hk of keys) {
				store.upsertItem({ routingHash: P(hk), hk, sk: KeyCodec.encodeOptional(undefined), data, kind: "text", ttlAt: null, txOrderTs: 1 });
			}

			const request = prepareReq({
				items: keys.map((hashKey) => ({
					hashKey,
					sortKey: KeyCodec.encodeOptional(undefined),
					operation: "delete" as const,
					condition: conditionTree({ op: "not_exists", args: [{ ref: "hashKey" }] }),
					returnValuesOnConditionCheckFailure: "all_old" as const,
				})),
			});

			const res = participant.prepareLocal(request);
			invariant(res.outcome === "rejected" && res.results !== undefined, "expected a rejected prepare with per-operation results");
			expect(res.results).toHaveLength(itemCount);

			let sentBytes = 0;
			for (const [i, r] of res.results.entries()) {
				invariant(r.outcome === "rejected" && r.reason.code === "condition_failed", `op ${i} should have failed its condition`);
				if (i < fitting) {
					expect(r.itemOmitted).toBeUndefined();
					expect(r.reason.item?.data).toBe(data);
					sentBytes += r.imageBytes ?? 0;
				} else {
					expect(r.itemOmitted).toBe("response_too_large");
					expect(r.reason.item).toBeUndefined();
				}
			}
			// The answer stays under the cap, and the dropped images changed no outcome code.
			expect(sentBytes).toBeLessThanOrEqual(MAX_CONDITION_CHECK_IMAGE_BYTES_PER_TX);
			expect(res.results.every((r) => r.outcome === "rejected")).toBe(true);
			expect(store.listPendingTxKeys(request.transactionId).length).toBe(0);
		});
	});

	it("rejects with update_not_applicable when the item is not json", async () => {
		await withParticipant(({ participant, store }) => {
			const updatePlan = updateTree([{ action: "set", target: { ref: "data", path: "$.field" }, value: { val: "new" } }]);

			// The item exists but is kind: "text", not json. An absent item is NOT this case: it has the
			// empty document as its pre-image, so the update creates it.
			store.upsertItem({
				routingHash: P(kb("text-item")),
				hk: kb("text-item"),
				sk: KeyCodec.encodeOptional(undefined),
				data: "text content",
				kind: "text",
				ttlAt: null,
				txOrderTs: 1,
			});
			const textReq = prepareReq({
				items: [{ hashKey: kb("text-item"), sortKey: KeyCodec.encodeOptional(undefined), operation: "update", update: updatePlan }],
			});
			const textRes = participant.prepareLocal(textReq);
			expect(textRes).toMatchObject({
				outcome: "rejected",
				results: aRejection({ code: "update_not_applicable", hashKey: "text-item" }),
			});
			// An absent sort key is left off the reason entirely, never carried as an explicit undefined,
			// so a reason compares equal whether it reached the caller by RPC or through a JSON column.
			invariant(textRes.outcome === "rejected" && textRes.results[0].outcome === "rejected", "expected a rejected prepare");
			expect(textRes.results[0].reason).not.toHaveProperty("sortKey");
		});
	});

	// An update of an absent item creates it, as DynamoDB does. Prepare must write a lock for a key
	// with no row: without one, commit would find an empty key set and report success for a write it
	// never applied.
	it("locks an absent item for an update, and commit creates it", async () => {
		await withParticipant(({ participant, store }) => {
			const sk = KeyCodec.encodeOptional(undefined);
			const plan = updateTree([
				{
					action: "set",
					target: { ref: "data", path: "$.n" },
					value: { fn: "+", args: [{ fn: "if_not_exists", args: [{ ref: "data", path: "$.n" }, { val: 0 }] }, { val: 1 }] },
				},
			]);

			const request = prepareReq({ items: [{ hashKey: kb("fresh"), sortKey: sk, operation: "update", update: plan, ttlAt: 555 }] });
			expect(participant.prepareLocal(request)).toEqual({ outcome: "accepted" });
			expect(store.listPendingTxKeys(request.transactionId).length).toBe(1);
			// Nothing is written before commit.
			expect(store.getItem(P(kb("fresh")), kb("fresh"), sk).row).toBeUndefined();

			const commit = participant.commitLocal({
				transactionId: request.transactionId,
				transactionTimestamp: request.transactionTimestamp,
				items: [{ hashKey: kb("fresh"), sortKey: sk }],
			});
			expect(commit.response).toEqual({ outcome: "committed" });

			const created = store.getItem(P(kb("fresh")), kb("fresh"), sk).row;
			expect(created).toMatchObject({
				v: 1,
				ttl_epoch_utc_seconds: 555,
				last_read_ts: request.transactionTimestamp,
				last_write_ts: request.transactionTimestamp,
			});
			expect(JSON.parse(created?.data as string)).toEqual({ n: 1 });
			// The created item is a new row for its key, so the size accounting must hear about it.
			expect(commit.promotionCandidates).toEqual([{ hashKey: kb("fresh"), keyEstBytes: expect.any(Number) }]);
		});
	});

	it("rejects an update of an absent item when its condition needs the item", async () => {
		await withParticipant(({ participant, store }) => {
			const sk = KeyCodec.encodeOptional(undefined);
			const plan = updateTree([{ action: "set", target: { ref: "data", path: "$.a" }, value: { val: 1 } }]);
			const condition = conditionTree({ op: "exists", args: [{ ref: "hashKey" }] });

			const request = prepareReq({
				items: [{ hashKey: kb("guarded"), sortKey: sk, operation: "update", update: plan, condition }],
			});
			expect(participant.prepareLocal(request)).toMatchObject({
				outcome: "rejected",
				results: aRejection({ code: "condition_failed", hashKey: "guarded" }),
			});
			expect(store.getItem(P(kb("guarded")), kb("guarded"), sk).row).toBeUndefined();
			expect(store.listPendingTxKeys(request.transactionId).length).toBe(0);
		});
	});

	it("rejects with update_value_is_bytes when a value evaluates to bytes for this item", async () => {
		await withParticipant(({ participant, store }) => {
			// The same plan is valid for a text key and not for a binary one, so the cause belongs to the
			// item, not to the expression. A caller that only saw "not applicable" could not tell this
			// apart from a missing item or a missing path, and could not act on it.
			const plan = updateTree([{ action: "set", target: { ref: "data", path: "$.k" }, value: { ref: "hashKey" } }]);
			const sk = KeyCodec.encodeOptional(undefined);
			const binaryKey = KeyCodec.encode(new Uint8Array([1, 2, 3]));
			store.upsertItem({ routingHash: P(binaryKey), hk: binaryKey, sk, data: JSON.stringify({}), kind: "json", ttlAt: null, txOrderTs: 1 });

			const request = prepareReq({ items: [{ hashKey: binaryKey, sortKey: sk, operation: "update", update: plan }] });
			expect(participant.prepareLocal(request)).toMatchObject({
				outcome: "rejected",
				results: aRejection({ code: "update_value_is_bytes", hashKey: KeyCodec.decode(binaryKey) }),
			});
			// The rejection took no lock and wrote nothing.
			expect(store.listPendingTxKeys(request.transactionId).length).toBe(0);
			expect(store.getItem(P(binaryKey), binaryKey, sk).row?.v).toBe(1);

			// The single-shot path answers with the same reason.
			expect(
				participant.executeSingleShot({ items: withOpIndex([{ hashKey: binaryKey, sortKey: sk, operation: "update", update: plan }]) })
					.response,
			).toMatchObject({
				outcome: "rejected",
				results: aRejection({ code: "update_value_is_bytes", hashKey: KeyCodec.decode(binaryKey) }),
			});
		});
	});

	it("refuses an update with the ttlAt field and an action on ttlAt, also from a caller that skips the client", async () => {
		await withParticipant(({ participant, store }) => {
			const hk = kb("ttl-two-sources");
			const sk = KeyCodec.encodeOptional(undefined);
			const plan = updateTree([{ action: "set", target: { ref: "ttlAt" }, value: { val: 2_000_000_000 } }]);
			const item = { hashKey: hk, sortKey: sk, operation: "update" as const, update: plan, ttlAt: 1_900_000_000 };
			const fieldsInvalid = fokosErrorWith("update_ttl_sources_invalid", { hashKey: "ttl-two-sources", opIndex: 0, operation: "update" });

			const request = prepareReq({ items: [item] });
			expect(() => participant.prepareLocal(request)).toThrow(fieldsInvalid);
			expect(() => participant.executeSingleShot({ items: withOpIndex([item]) })).toThrow(fieldsInvalid);
			expect(store.listPendingTxKeys(request.transactionId).length).toBe(0);
			expect(store.getItem(P(hk), hk, sk).row).toBeUndefined();
		});
	});

	it.each(["prepare", "single-shot"] as const)("keeps the item stats facts of a TTL that an update sets and removes (%s)", async (path) => {
		await withParticipant(({ participant, store, clock }) => {
			const hk = kb(`ttl-facts-${path}`);
			const sk = KeyCodec.encodeOptional(undefined);
			store.upsertItem({ routingHash: P(hk), hk, sk, data: JSON.stringify({ n: 1 }), kind: "json", ttlAt: null, txOrderTs: 1 });
			const errors = vi.spyOn(console, "error").mockImplementation(() => {});
			const run = (plan: ReturnType<typeof updateTree>) => {
				const items = [{ hashKey: hk, sortKey: sk, operation: "update" as const, update: plan }];
				if (path === "single-shot") {
					expect(participant.executeSingleShot({ items: withOpIndex(items) }).response).toMatchObject({ outcome: "committed" });
					return;
				}
				clock.now += 1_000;
				const request = prepareReq({ items, transactionTimestamp: clock.now * TX_ORDER_TS_UNITS_PER_MS });
				expect(participant.prepareLocal(request)).toEqual({ outcome: "accepted" });
				const commit = participant.commitLocal({
					transactionId: request.transactionId,
					transactionTimestamp: request.transactionTimestamp,
					items: request.items,
				});
				expect(commit.response).toEqual({ outcome: "committed" });
			};

			run(updateTree([{ action: "set", target: { ref: "ttlAt" }, value: { val: 2_000_000_000 } }]));
			expect(store.getItem(P(hk), hk, sk).row?.ttl_epoch_utc_seconds).toBe(2_000_000_000);
			expect(store.itemStats.factsOf(P(hk))).toMatchObject({ itemCount: 1, indexedItemCount: 1 });

			run(updateTree([{ action: "remove", target: { ref: "ttlAt" } }]));
			expect(store.getItem(P(hk), hk, sk).row?.ttl_epoch_utc_seconds).toBeNull();
			expect(store.itemStats.factsOf(P(hk))).toMatchObject({ itemCount: 1, indexedItemCount: 0 });

			const defects = errors.mock.calls.filter(([entry]) =>
				(entry as { message?: string }).message?.includes("the facts of a bucket disagree with its items"),
			);
			expect(defects).toHaveLength(0);
		});
	});

	it("materializes update document in pending_transactions at prepare and applies it at commit", async () => {
		await withParticipant(({ participant, store }) => {
			const sk = KeyCodec.encodeOptional(undefined);
			store.upsertItem({
				routingHash: P(kb("user")),
				hk: kb("user"),
				sk,
				data: JSON.stringify({ name: "Alice", score: 10 }),
				kind: "json",
				ttlAt: 555,
				txOrderTs: 10,
			});

			const updatePlan = updateTree([
				{ action: "set", target: { ref: "data", path: "$.score" }, value: { val: 20 } },
				{ action: "set", target: { ref: "data", path: "$.role" }, value: { val: "admin" } },
			]);

			const request = prepareReq({
				items: [{ hashKey: kb("user"), sortKey: sk, operation: "update", update: updatePlan }],
			});
			expect(participant.prepareLocal(request)).toEqual({ outcome: "accepted" });

			// The lock row holds the complete new document as JSONB, and inherits the pre-image TTL. It is
			// the binary form, NOT JSON text, so commit binds exactly the bytes the probe measured at
			// prepare: a JSONB-to-text-to-JSONB round trip is not size-stable.
			const pending = store.listPendingTxItems(request.transactionId)[0];
			expect(pending?.operation).toBe("update");
			expect(pending?.kind).toBe("json");
			expect(pending?.ttl_epoch_utc_seconds).toBe(555);
			expect(pending?.data).toBeInstanceOf(Uint8Array);
			invariant(pending?.data);
			const materializedBytes = (pending.data as Uint8Array).byteLength;

			// Commit applies the materialized document
			const commit = participant.commitLocal({
				transactionId: request.transactionId,
				transactionTimestamp: request.transactionTimestamp,
				items: [{ hashKey: kb("user"), sortKey: sk }],
			});
			expect(commit.response).toEqual({ outcome: "committed" });

			const committed = store.getItem(P(kb("user")), kb("user"), sk);
			expect(committed.row?.v).toBe(2);
			expect(committed.row?.ttl_epoch_utc_seconds).toBe(555);
			expect(JSON.parse(committed.row?.data as string)).toEqual({ name: "Alice", score: 20, role: "admin" });

			// Commit stored the pending bytes verbatim, so the size prepare accepted is the size on disk.
			const itemBytes = materializedBytes + kb("user").byteLength + sk.byteLength;
			expect(store.measureItemBytes({ hk: kb("user"), sk, data: pending?.data as Uint8Array, kind: "json" })).toBe(itemBytes);

			// An update reports the new estimate of its routingHash like a put does, so promotion and split
			// accounting see the growth of an item that the request itself never carried. The item is the
			// only item of its routingHash, and it has a TTL.
			const keyBytes = kb("user").byteLength + sk.byteLength;
			expect(commit.promotionCandidates).toEqual([
				{
					hashKey: kb("user"),
					keyEstBytes: Math.ceil(estimate(ITEMS_MODEL, itemFacts(ITEMS_MODEL, { itemBytes, keyBytes, indexed: true }))),
				},
			]);
		});
	});

	it("persists the TTL and the facts of the transaction after prepare accepts it", async () => {
		await withParticipant(({ participant, store }) => {
			const condition = conditionTree({ op: "not_exists", args: [{ ref: "hashKey" }] });
			const request = prepareReq({
				items: [{ hashKey: kb("new"), sortKey: kb("sk"), operation: "put", data: "v", kind: "text", ttlAt: 777, condition }],
			});

			expect(participant.prepareLocal(request)).toEqual({ outcome: "accepted" });
			expect([...store.queryPendingTxPage(null, 1, ALL_ROWS)][0]).toMatchObject({
				ttl_epoch_utc_seconds: 777,
				transaction_ts: request.transactionTimestamp,
				coordinator_json: JSON.stringify(request.coordinator),
				created_at: BASE_NOW,
				guarded_at: null,
				next_recovery_at: BASE_NOW + DEFAULT_PARTITION_CONFIG.staleTransactionMs,
			});
		});
	});

	it("rejects with timestamp_conflict when the item's read watermark is not older", async () => {
		await withParticipant(({ participant, store }) => {
			store.upsertItem({
				routingHash: P(kb("hk")),
				hk: kb("hk"),
				sk: kb("sk"),
				data: "v",
				kind: "text",
				ttlAt: null,
				txOrderTs: (BASE_NOW + 50) * TX_ORDER_TS_UNITS_PER_MS,
			});

			const atTs = prepareReq({
				transactionTimestamp: (BASE_NOW + 50) * TX_ORDER_TS_UNITS_PER_MS, // equal to last_read_ts → conflict
				items: [{ hashKey: kb("hk"), sortKey: kb("sk"), operation: "put", data: "v2", kind: "text" }],
			});
			expect(participant.prepareLocal(atTs)).toMatchObject({
				outcome: "rejected",
				results: aRejection({ code: "timestamp_conflict", hashKey: "hk", sortKey: "sk" }),
			});

			const aboveTs = prepareReq({
				transactionTimestamp: (BASE_NOW + 51) * TX_ORDER_TS_UNITS_PER_MS,
				items: [{ hashKey: kb("hk"), sortKey: kb("sk"), operation: "put", data: "v2", kind: "text" }],
			});
			expect(participant.prepareLocal(aboveTs)).toEqual({ outcome: "accepted" });
		});
	});

	it("accepts a check that orders below the read watermark but above the write watermark", async () => {
		await withParticipant(({ participant, store }) => {
			const sk = kb("sk");
			store.upsertItem({
				routingHash: P(kb("hk")),
				hk: kb("hk"),
				sk,
				data: "v",
				kind: "text",
				ttlAt: null,
				txOrderTs: (BASE_NOW + 10) * TX_ORDER_TS_UNITS_PER_MS,
			});
			// A committed check ordered the item far ahead of the write that created it.
			store.bumpItemReadTs(P(kb("hk")), kb("hk"), sk, (BASE_NOW + 500) * TX_ORDER_TS_UNITS_PER_MS);

			// The check is newer than the last write, so it commits even though an earlier read
			// already ordered the item above it.
			const check = prepareReq({
				transactionTimestamp: (BASE_NOW + 100) * TX_ORDER_TS_UNITS_PER_MS,
				items: [
					{
						hashKey: kb("hk"),
						sortKey: sk,
						operation: "check",
						condition: conditionTree({ op: "exists", args: [{ ref: "hashKey" }] }),
					},
				],
			});
			expect(participant.prepareLocal(check)).toEqual({ outcome: "accepted" });
			participant.cancelLocal(check.transactionId, check.items);

			// A content mutation at the same timestamp orders below the committed read, so it fails.
			const put = prepareReq({
				transactionTimestamp: (BASE_NOW + 100) * TX_ORDER_TS_UNITS_PER_MS,
				items: [{ hashKey: kb("hk"), sortKey: sk, operation: "put", data: "v2", kind: "text" }],
			});
			expect(participant.prepareLocal(put)).toMatchObject({
				outcome: "rejected",
				results: aRejection({ code: "timestamp_conflict", hashKey: "hk", sortKey: "sk" }),
			});
		});
	});

	it("rejects a check at or below the write watermark and accepts one above it", async () => {
		await withParticipant(({ participant, store }) => {
			const sk = kb("sk");
			store.upsertItem({
				routingHash: P(kb("hk")),
				hk: kb("hk"),
				sk,
				data: "v",
				kind: "text",
				ttlAt: null,
				txOrderTs: (BASE_NOW + 10) * TX_ORDER_TS_UNITS_PER_MS,
			});
			const condition = conditionTree({ op: "exists", args: [{ ref: "hashKey" }] });

			for (const transactionTimestamp of [(BASE_NOW + 10) * TX_ORDER_TS_UNITS_PER_MS, (BASE_NOW + 9) * TX_ORDER_TS_UNITS_PER_MS]) {
				const request = prepareReq({
					transactionTimestamp,
					items: [{ hashKey: kb("hk"), sortKey: sk, operation: "check", condition }],
				});
				expect(participant.prepareLocal(request)).toMatchObject({
					outcome: "rejected",
					results: aRejection({ code: "timestamp_conflict", hashKey: "hk", sortKey: "sk" }),
				});
			}

			const above = prepareReq({
				transactionTimestamp: (BASE_NOW + 11) * TX_ORDER_TS_UNITS_PER_MS,
				items: [{ hashKey: kb("hk"), sortKey: sk, operation: "check", condition }],
			});
			expect(participant.prepareLocal(above)).toEqual({ outcome: "accepted" });
		});
	});

	it("still rejects a superseded transaction after a non-transactional write with a lower timestamp", async () => {
		await withParticipant(({ participant, store }) => {
			// 1. A transaction committed with a coordinator clock running ahead of this partition's.
			store.upsertItem({
				routingHash: P(kb("hk")),
				hk: kb("hk"),
				sk: kb("sk"),
				data: "from-tx",
				kind: "text",
				ttlAt: null,
				txOrderTs: (BASE_NOW + 4_000) * TX_ORDER_TS_UNITS_PER_MS,
			});

			// 2. A non-transactional put lands next, stamped with the partition's own (lower) clock.
			store.upsertItem({
				routingHash: P(kb("hk")),
				hk: kb("hk"),
				sk: kb("sk"),
				data: "from-put",
				kind: "text",
				ttlAt: null,
				txOrderTs: BASE_NOW * TX_ORDER_TS_UNITS_PER_MS,
			});

			// 3. A transaction stamped between the two must NOT be able to overwrite the newer put.
			//    It could, if step 2 had lowered the item's watermark.
			const superseded = prepareReq({
				transactionTimestamp: (BASE_NOW + 2_000) * TX_ORDER_TS_UNITS_PER_MS,
				items: [{ hashKey: kb("hk"), sortKey: kb("sk"), operation: "put", data: "stale", kind: "text" }],
			});
			expect(participant.prepareLocal(superseded)).toMatchObject({
				outcome: "rejected",
				results: aRejection({ code: "timestamp_conflict", hashKey: "hk", sortKey: "sk" }),
			});
			expect(store.getItem(P(kb("hk")), kb("hk"), kb("sk")).row?.data).toBe("from-put");
		});
	});

	it("rejects with timestamp_conflict for an ABSENT item via the deletion watermark", async () => {
		await withParticipant(({ participant, store }) => {
			// A transactional delete bumps the watermark even though the row never existed.
			store.deleteItem({
				routingHash: P(kb("gone")),
				hk: kb("gone"),
				sk: KeyCodec.encodeOptional(undefined),
				txOrderTs: (BASE_NOW + 200) * TX_ORDER_TS_UNITS_PER_MS,
				bumpTxOrderTsAlways: true,
			});

			const atWatermark = prepareReq({
				transactionTimestamp: (BASE_NOW + 200) * TX_ORDER_TS_UNITS_PER_MS,
				items: [{ hashKey: kb("absent"), sortKey: KeyCodec.encodeOptional(undefined), operation: "check" }],
			});
			expect(participant.prepareLocal(atWatermark)).toMatchObject({
				outcome: "rejected",
				results: aRejection({ code: "timestamp_conflict", hashKey: "absent" }),
			});

			const aboveWatermark = prepareReq({
				transactionTimestamp: (BASE_NOW + 201) * TX_ORDER_TS_UNITS_PER_MS,
				items: [{ hashKey: kb("absent"), sortKey: KeyCodec.encodeOptional(undefined), operation: "check" }],
			});
			expect(participant.prepareLocal(aboveWatermark)).toEqual({ outcome: "accepted" });
		});
	});

	// A late copy of the prepare of a committed transaction must get a conflict, also after a write that
	// stamps the partition clock removed or created the key. The coordinator clock of the transaction is
	// ahead of the partition clock, inside maxClockSkewMs.
	describe("rejects a late prepare of a committed transaction", () => {
		const X = { hashKey: kb("x"), sortKey: KeyCodec.encodeOptional(undefined) };
		const aheadTs = (BASE_NOW + 1_500) * TX_ORDER_TS_UNITS_PER_MS;

		function commitAhead(participant: TransactionParticipant, item: Omit<TransactionItem, "opIndex">): PrepareRequest {
			const request = prepareReq({ transactionTimestamp: aheadTs, items: [item] });
			expect(participant.prepareLocal(request)).toEqual({ outcome: "accepted" });
			expect(participant.commitLocal(request).response).toEqual({ outcome: "committed" });
			return request;
		}

		it.each([
			[
				"a single-shot delete",
				(participant: TransactionParticipant) => participant.executeSingleShot({ items: withOpIndex([{ ...X, operation: "delete" }]) }),
			],
			// The single-item delete of FokosDBPartitionDO: one deleteItem at the partition clock.
			[
				"a single-item delete",
				(_p: TransactionParticipant, store: PartitionStore) =>
					store.deleteItem({ routingHash: P(X.hashKey), hk: X.hashKey, sk: X.sortKey, txOrderTs: BASE_NOW * TX_ORDER_TS_UNITS_PER_MS }),
			],
		])("after the transaction put X and %s removed it", async (_name, deleteX) => {
			await withParticipant(({ participant, store }) => {
				const request = commitAhead(participant, { ...X, operation: "put", data: "from-tx", kind: "text" });
				deleteX(participant, store);
				expect(store.getItem(P(X.hashKey), X.hashKey, X.sortKey).row).toBeUndefined();

				expect(participant.prepareLocal(request)).toMatchObject({
					outcome: "rejected",
					results: aRejection({ code: "timestamp_conflict", hashKey: "x" }),
				});
				expect(store.getItem(P(X.hashKey), X.hashKey, X.sortKey).row).toBeUndefined();
			});
		});

		it.each([
			[
				"a single-shot put",
				(participant: TransactionParticipant) =>
					participant.executeSingleShot({ items: withOpIndex([{ ...X, operation: "put", data: "new", kind: "text" }]) }),
			],
			// The single-item put of FokosDBPartitionDO: one upsertItem at the partition clock.
			[
				"a single-item put",
				(_p: TransactionParticipant, store: PartitionStore) =>
					store.upsertItem({
						routingHash: P(X.hashKey),
						hk: X.hashKey,
						sk: X.sortKey,
						data: "new",
						kind: "text",
						ttlAt: null,
						txOrderTs: BASE_NOW * TX_ORDER_TS_UNITS_PER_MS,
					}),
			],
		])("after the transaction deleted X and %s created it again", async (_name, putX) => {
			await withParticipant(({ participant, store }) => {
				store.upsertItem({ routingHash: P(X.hashKey), hk: X.hashKey, sk: X.sortKey, data: "old", kind: "text", ttlAt: null, txOrderTs: 1 });
				const request = commitAhead(participant, { ...X, operation: "delete" });
				putX(participant, store);
				// X had v = 1. Its delete has the revision 2, so the new row starts at v = 3.
				expect(store.getItem(P(X.hashKey), X.hashKey, X.sortKey).row).toMatchObject({ data: "new", v: 3, last_read_ts: aheadTs });

				expect(participant.prepareLocal(request)).toMatchObject({
					outcome: "rejected",
					results: aRejection({ code: "timestamp_conflict", hashKey: "x" }),
				});
				expect(store.getItem(P(X.hashKey), X.hashKey, X.sortKey).row?.data).toBe("new");
			});
		});
	});

	// No row can hold the read timestamp of a check on an absent item, so the check raises the deletion
	// watermark of the partition. A later write of the key then cannot order below the read.
	describe("a check on an absent item", () => {
		const X = { hashKey: kb("x"), sortKey: KeyCodec.encodeOptional(undefined) };
		const checkTs = (BASE_NOW + 500) * TX_ORDER_TS_UNITS_PER_MS;
		const olderTs = (BASE_NOW + 300) * TX_ORDER_TS_UNITS_PER_MS;
		const checkAbsent = (): PrepareRequest =>
			prepareReq({
				transactionTimestamp: checkTs,
				items: [{ ...X, operation: "check", condition: conditionTree({ op: "not_exists", args: [{ ref: "hashKey" }] }) }],
			});

		it("raises the deletion watermark at commit, and rejects an older prepare on every absent key", async () => {
			await withParticipant(({ participant, store }) => {
				const check = checkAbsent();
				expect(participant.prepareLocal(check)).toEqual({ outcome: "accepted" });
				expect(store.getMaxDeleteTxOrderTs()).toBe(0);
				expect(participant.commitLocal(check).response).toEqual({ outcome: "committed" });
				expect(store.getMaxDeleteTxOrderTs()).toBe(checkTs);
				// The item stayed absent, so a read transaction sees no change.
				expect(store.getMaxDeletedV()).toBe(0);

				const olderPut = prepareReq({ transactionTimestamp: olderTs, items: [{ ...X, operation: "put", data: "v", kind: "text" }] });
				expect(participant.prepareLocal(olderPut)).toMatchObject({
					outcome: "rejected",
					results: aRejection({ code: "timestamp_conflict", hashKey: "x" }),
				});
				// The watermark is one value for the partition, so it also rejects on another absent key.
				const olderOther = prepareReq({
					transactionTimestamp: olderTs,
					items: [{ ...X, hashKey: kb("other"), operation: "put", data: "v", kind: "text" }],
				});
				expect(participant.prepareLocal(olderOther)).toMatchObject({
					outcome: "rejected",
					results: aRejection({ code: "timestamp_conflict", hashKey: "other" }),
				});

				const newerPut = prepareReq({
					transactionTimestamp: checkTs + 1,
					items: [{ ...X, operation: "put", data: "v", kind: "text" }],
				});
				expect(participant.prepareLocal(newerPut)).toEqual({ outcome: "accepted" });
			});
		});

		it("rejects a late prepare of the committed check, and writes no lock", async () => {
			await withParticipant(({ participant, store }) => {
				const check = checkAbsent();
				expect(participant.prepareLocal(check)).toEqual({ outcome: "accepted" });
				expect(participant.commitLocal(check).response).toEqual({ outcome: "committed" });

				expect(participant.prepareLocal(check)).toMatchObject({
					outcome: "rejected",
					results: aRejection({ code: "timestamp_conflict", hashKey: "x" }),
				});
				expect(store.pendingLockFor(P(X.hashKey), X.hashKey, X.sortKey)).toBeUndefined();
			});
		});

		it("does not raise the deletion watermark at cancel", async () => {
			await withParticipant(({ participant, store }) => {
				const check = checkAbsent();
				expect(participant.prepareLocal(check)).toEqual({ outcome: "accepted" });
				participant.cancelLocal(check.transactionId, check.items);
				expect(store.getMaxDeleteTxOrderTs()).toBe(0);
			});
		});

		it("raises the deletion watermark to the partition clock on the single-partition path", async () => {
			await withParticipant(({ participant, store, clock }) => {
				const res = participant.executeSingleShot({ items: checkAbsent().items });
				expect(res.response).toEqual({ outcome: "committed" });
				expect(store.getMaxDeleteTxOrderTs()).toBe(clock.now * TX_ORDER_TS_UNITS_PER_MS);
				expect(store.getMaxDeletedV()).toBe(0);
			});
		});

		it("does not raise the deletion watermark when the item has a row", async () => {
			await withParticipant(({ participant, store }) => {
				store.upsertItem({ routingHash: P(X.hashKey), hk: X.hashKey, sk: X.sortKey, data: "v", kind: "text", ttlAt: null, txOrderTs: 1 });
				const check = prepareReq({ transactionTimestamp: checkTs, items: [{ ...X, operation: "check" }] });
				expect(participant.prepareLocal(check)).toEqual({ outcome: "accepted" });
				expect(participant.commitLocal(check).response).toEqual({ outcome: "committed" });
				expect(store.getMaxDeleteTxOrderTs()).toBe(0);
				expect(store.getItem(P(X.hashKey), X.hashKey, X.sortKey).row).toMatchObject({ last_read_ts: checkTs, last_write_ts: 1 });
			});
		});
	});

	it("rejects every operation with clock_skew when the transaction timestamp is too far ahead of the injected clock", async () => {
		await withParticipant(({ participant, clock }) => {
			const skewed = prepareReq({
				transactionTimestamp: (clock.now + DEFAULT_PARTITION_CONFIG.maxClockSkewMs + 1) * TX_ORDER_TS_UNITS_PER_MS,
				items: [
					{ hashKey: kb("hk"), sortKey: KeyCodec.encodeOptional(undefined), operation: "put", data: "v", kind: "text" },
					{ hashKey: kb("hk2"), sortKey: kb("sk2"), operation: "delete" },
				],
			});
			const clockSkew = {
				code: "clock_skew",
				serverTimestampMicros: clock.now * TX_ORDER_TS_UNITS_PER_MS,
				transactionTimestampMicros: skewed.transactionTimestamp,
			} as const;
			expect(participant.prepareLocal(skewed)).toEqual({
				outcome: "rejected",
				results: [
					{ outcome: "rejected", opIndex: 0, reason: { ...clockSkew, hashKey: "hk" } },
					{ outcome: "rejected", opIndex: 1, reason: { ...clockSkew, hashKey: "hk2", sortKey: "sk2" } },
				],
			});

			// Exactly at the skew bound is allowed.
			const atBound = prepareReq({
				transactionTimestamp: (clock.now + DEFAULT_PARTITION_CONFIG.maxClockSkewMs) * TX_ORDER_TS_UNITS_PER_MS,
				items: [{ hashKey: kb("hk"), sortKey: KeyCodec.encodeOptional(undefined), operation: "put", data: "v", kind: "text" }],
			});
			expect(participant.prepareLocal(atBound)).toEqual({ outcome: "accepted" });
		});
	});

	it("locks nothing when any item in the request is rejected", async () => {
		await withParticipant(({ participant, store }) => {
			store.upsertItem({
				routingHash: P(kb("conflicting")),
				hk: kb("conflicting"),
				sk: KeyCodec.encodeOptional(undefined),
				data: "v",
				kind: "text",
				ttlAt: null,
				txOrderTs: (BASE_NOW + 500) * TX_ORDER_TS_UNITS_PER_MS,
			});

			const request = prepareReq({
				transactionTimestamp: (BASE_NOW + 100) * TX_ORDER_TS_UNITS_PER_MS,
				items: [
					{ hashKey: kb("fine"), sortKey: KeyCodec.encodeOptional(undefined), operation: "put", data: "v", kind: "text" },
					{ hashKey: kb("conflicting"), sortKey: KeyCodec.encodeOptional(undefined), operation: "put", data: "v", kind: "text" },
				],
			});
			expect(participant.prepareLocal(request)).toMatchObject({
				outcome: "rejected",
				results: aRejection({ code: "timestamp_conflict", hashKey: "conflicting" }),
			});
			expect(store.listPendingTxKeys(request.transactionId).length).toBe(0);
			expect(store.pendingLockFor(P(kb("fine")), kb("fine"), KeyCodec.encodeOptional(undefined))).toBeUndefined();
		});
	});
});

describe("TransactionParticipant - commit", () => {
	it("applies put, delete, and check operations and clears the locks", async () => {
		await withParticipant(({ participant, store }) => {
			store.upsertItem({
				routingHash: P(kb("to-delete")),
				hk: kb("to-delete"),
				sk: KeyCodec.encodeOptional(undefined),
				data: "old",
				kind: "text",
				ttlAt: null,
				txOrderTs: 1,
			});
			store.upsertItem({
				routingHash: P(kb("to-check")),
				hk: kb("to-check"),
				sk: KeyCodec.encodeOptional(undefined),
				data: "kept",
				kind: "text",
				ttlAt: null,
				txOrderTs: 1,
			});

			const request = prepareReq({
				items: [
					{
						hashKey: kb("to-put"),
						sortKey: KeyCodec.encodeOptional(undefined),
						operation: "put",
						data: "new-value",
						kind: "text",
						ttlAt: 777,
					},
					{ hashKey: kb("to-delete"), sortKey: KeyCodec.encodeOptional(undefined), operation: "delete" },
					{ hashKey: kb("to-check"), sortKey: KeyCodec.encodeOptional(undefined), operation: "check" },
				],
			});
			expect(participant.prepareLocal(request)).toEqual({ outcome: "accepted" });

			const commitTs = request.transactionTimestamp;
			const commitItems = request.items.map((item) => (item.operation === "put" ? { ...item, ttlAt: 999 } : item));
			const commit = participant.commitLocal({ transactionId: request.transactionId, transactionTimestamp: commitTs, items: commitItems });
			expect(commit.response).toEqual({ outcome: "committed" });

			// Commit applies the expiry instant from the prepared row, not from the commit request.
			const put = store.getItem(P(kb("to-put")), kb("to-put"), KeyCodec.encodeOptional(undefined)).row;
			expect(put).toMatchObject({ data: "new-value", ttl_epoch_utc_seconds: 777, last_read_ts: commitTs, last_write_ts: commitTs });
			expect(commit.promotionCandidates).toEqual([{ hashKey: kb("to-put"), keyEstBytes: expect.any(Number) }]);

			// delete: row gone, the deletion watermark advanced to the commit timestamp, and
			// max_deleted_v recorded the delete revision (v + 1) of the removed row.
			expect(store.getItem(P(kb("to-delete")), kb("to-delete"), KeyCodec.encodeOptional(undefined)).row).toBeUndefined();
			expect(store.getMaxDeleteTxOrderTs()).toBe(commitTs);
			expect(store.getDeletionMetadata().maxDeletedV).toBe(2);

			// check: data untouched, only the read watermark advanced.
			expect(store.getItem(P(kb("to-check")), kb("to-check"), KeyCodec.encodeOptional(undefined)).row).toMatchObject({
				data: "kept",
				last_read_ts: commitTs,
				last_write_ts: 1,
			});

			// All locks for the transaction are gone.
			expect(store.listPendingTxKeys(request.transactionId).length).toBe(0);

			// A commit retry finds no locks and applies nothing a second time: every timestamp and
			// both deletion-metadata values stay exactly where the first commit left them.
			const afterCommit = {
				put: store.getItem(P(kb("to-put")), kb("to-put"), KeyCodec.encodeOptional(undefined)).row,
				check: store.getItem(P(kb("to-check")), kb("to-check"), KeyCodec.encodeOptional(undefined)).row,
				metadata: store.getDeletionMetadata(),
			};
			const retryCommit = participant.commitLocal({
				transactionId: request.transactionId,
				transactionTimestamp: commitTs,
				items: commitItems,
			});
			expect(retryCommit.response).toEqual({ outcome: "committed" });
			// A retry re-applies nothing, so it grew no key and must name no candidate.
			expect(retryCommit.promotionCandidates).toEqual([]);
			expect(store.getItem(P(kb("to-put")), kb("to-put"), KeyCodec.encodeOptional(undefined)).row).toEqual(afterCommit.put);
			expect(store.getItem(P(kb("to-check")), kb("to-check"), KeyCodec.encodeOptional(undefined)).row).toEqual(afterCommit.check);
			expect(store.getDeletionMetadata()).toEqual(afterCommit.metadata);
		});
	});

	it("repairs the bucket of a committed delete when the stored facts disagree with the items, and logs it one time", async () => {
		await withParticipant(({ participant, store, sql }) => {
			const hk = kb("drift");
			for (const sk of ["1", "2"]) {
				store.upsertItem({ routingHash: P(hk), hk, sk: kb(sk), data: "value", kind: "text", ttlAt: null, txOrderTs: 1 });
			}
			const exact = store.itemStats.factsOf(P(hk));
			// The bucket says one item of 1 byte: the delete would make its bytes negative.
			sql.exec(`UPDATE item_stats SET item_count = 1, item_bytes = 1 WHERE routing_hash = ?`, P(hk));
			const request = prepareReq({ items: [{ hashKey: hk, sortKey: kb("1"), operation: "delete" }] });
			expect(participant.prepareLocal(request)).toEqual({ outcome: "accepted" });

			const errors = vi.spyOn(console, "error").mockImplementation(() => {});
			const commit = participant.commitLocal({
				transactionId: request.transactionId,
				transactionTimestamp: request.transactionTimestamp,
				items: request.items,
			});
			expect(commit.response).toEqual({ outcome: "committed" });
			const defects = errors.mock.calls.filter(([entry]) =>
				(entry as { message?: string }).message?.includes("the facts of a bucket disagree with its items"),
			);
			expect(defects).toHaveLength(1);
			expect(store.itemStats.factsOf(P(hk))).toEqual({
				...exact,
				itemCount: 1,
				itemBytes: exact.itemBytes / 2,
				keyBytes: exact.keyBytes / 2,
			});
		});
	});

	it("keeps the copies of a moved key, and asks the owner one time for each hash key", async () => {
		await withParticipant(({ participant, store, clock }) => {
			const request = prepareReq({
				items: [
					{ hashKey: kb("owned"), sortKey: kb("sk"), operation: "put", data: "v1", kind: "text" },
					...["a", "b", "c"].map((sk) => ({
						hashKey: kb("moved"),
						sortKey: kb(sk),
						operation: "put" as const,
						data: "v1",
						kind: "text" as const,
					})),
				],
			});
			expect(participant.prepareLocal(request)).toEqual({ outcome: "accepted" });

			// A promotion moved the key "moved" away, so its rows here are copies.
			const asked: string[] = [];
			const source = new TransactionParticipant({
				store,
				routingHashForKey: P,
				now: () => clock.now,
				maxClockSkewMs: () => DEFAULT_PARTITION_CONFIG.maxClockSkewMs,
				staleTransactionMs: () => DEFAULT_PARTITION_CONFIG.staleTransactionMs,
				ownerCheck: () => (key) => {
					asked.push(KeyCodec.pairForLog(key.hashKey, key.sortKey));
					return KeyCodec.compare(key.hashKey, kb("moved")) !== 0;
				},
			});
			const commit = {
				transactionId: request.transactionId,
				transactionTimestamp: request.transactionTimestamp,
				items: [{ hashKey: kb("owned"), sortKey: kb("sk") }],
			};
			expect(source.commitLocal(commit).response).toEqual({ outcome: "committed" });

			expect(asked).toHaveLength(1);
			expect(store.getItem(P(kb("owned")), kb("owned"), kb("sk")).row).toMatchObject({ data: "v1" });
			expect(store.listPendingTxKeys(request.transactionId).map((row) => KeyCodec.decode(row.sk))).toEqual(["a", "b", "c"]);
		});
	});

	it("is idempotent: committing a transaction with no pending locks is a no-op", async () => {
		await withParticipant(({ participant, store }) => {
			const commit = participant.commitLocal({ transactionId: "unknown-tx", transactionTimestamp: BASE_NOW, items: [] });
			expect(commit.response).toEqual({ outcome: "committed" });
			expect(store.getMaxDeleteTxOrderTs()).toBe(0);
			expect(commit.promotionCandidates).toEqual([]);
		});
	});

	it("throws when the request item count does not match the pending locks", async () => {
		await withParticipant(({ participant }) => {
			const request = prepareReq({
				items: [
					{ hashKey: kb("a"), sortKey: KeyCodec.encodeOptional(undefined), operation: "put", data: "v", kind: "text" },
					{ hashKey: kb("b"), sortKey: KeyCodec.encodeOptional(undefined), operation: "put", data: "v", kind: "text" },
				],
			});
			expect(participant.prepareLocal(request)).toEqual({ outcome: "accepted" });

			expect(() =>
				participant.commitLocal({
					transactionId: request.transactionId,
					transactionTimestamp: request.transactionTimestamp,
					items: [request.items[0]],
				}),
			).toThrow(fokosErrorWith("commit_keyset_mismatch", { pendingItems: 2, requestItems: 1 }));
		});
	});

	it("throws when a request item is not among the pending locks", async () => {
		await withParticipant(({ participant }) => {
			const request = prepareReq({
				items: [
					{ hashKey: kb("a"), sortKey: KeyCodec.encodeOptional(undefined), operation: "put", data: "v", kind: "text" },
					{ hashKey: kb("b"), sortKey: KeyCodec.encodeOptional(undefined), operation: "put", data: "v", kind: "text" },
				],
			});
			expect(participant.prepareLocal(request)).toEqual({ outcome: "accepted" });

			expect(() =>
				participant.commitLocal({
					transactionId: request.transactionId,
					transactionTimestamp: request.transactionTimestamp,
					items: [request.items[0], { hashKey: kb("c"), sortKey: KeyCodec.encodeOptional(undefined) }],
				}),
			).toThrow(fokosErrorWith("commit_keyset_mismatch"));
		});
	});
});

describe("TransactionParticipant - single shot", () => {
	it("stores the TTL of a put", async () => {
		await withParticipant(({ participant, store }) => {
			const sortKey = KeyCodec.encodeOptional(undefined);
			expect(
				participant.executeSingleShot({
					items: withOpIndex([{ hashKey: kb("ttl-put"), sortKey, operation: "put", data: "value", kind: "text", ttlAt: 777 }]),
				}).response,
			).toEqual({ outcome: "committed" });
			expect(store.getItem(P(kb("ttl-put")), kb("ttl-put"), sortKey).row?.ttl_epoch_utc_seconds).toBe(777);
		});
	});

	it("executes single-shot update and preserves TTL when omitted", async () => {
		await withParticipant(({ participant, store }) => {
			const sortKey = KeyCodec.encodeOptional(undefined);
			store.upsertItem({
				routingHash: P(kb("u1")),
				hk: kb("u1"),
				sk: sortKey,
				data: JSON.stringify({ count: 1, name: "item1" }),
				kind: "json",
				ttlAt: 999,
				txOrderTs: 10,
			});

			const updatePlan = updateTree([{ action: "set", target: { ref: "data", path: "$.count" }, value: { val: 2 } }]);

			const res = participant.executeSingleShot({
				items: withOpIndex([{ hashKey: kb("u1"), sortKey, operation: "update", update: updatePlan }]),
			});
			expect(res.response).toEqual({ outcome: "committed" });

			const updated = store.getItem(P(kb("u1")), kb("u1"), sortKey);
			expect(updated.row?.v).toBe(2);
			expect(JSON.parse(updated.row?.data as string)).toEqual({ count: 2, name: "item1" });
			expect(updated.row?.ttl_epoch_utc_seconds).toBe(999);
		});
	});

	it("creates the item when a single-shot update finds none", async () => {
		await withParticipant(({ participant, store }) => {
			const sortKey = KeyCodec.encodeOptional(undefined);
			const updatePlan = updateTree([{ action: "set", target: { ref: "data", path: "$.a" }, value: { val: 1 } }]);

			const res = participant.executeSingleShot({
				items: withOpIndex([{ hashKey: kb("missing-u"), sortKey, operation: "update", update: updatePlan, ttlAt: 42 }]),
			});
			expect(res.response).toEqual({ outcome: "committed" });

			const created = store.getItem(P(kb("missing-u")), kb("missing-u"), sortKey).row;
			expect(created).toMatchObject({ v: 1, ttl_epoch_utc_seconds: 42 });
			expect(JSON.parse(created?.data as string)).toEqual({ a: 1 });
			expect(res.promotionCandidates).toEqual([{ hashKey: kb("missing-u"), keyEstBytes: expect.any(Number) }]);
		});
	});

	it("rejects a single-shot update of an absent item whose target has no parent", async () => {
		await withParticipant(({ participant, store }) => {
			const sortKey = KeyCodec.encodeOptional(undefined);
			// The empty pre-image has no `$.a`, so `$.a.b` has no parent to write into.
			const updatePlan = updateTree([{ action: "set", target: { ref: "data", path: "$.a.b" }, value: { val: 1 } }]);

			const res = participant.executeSingleShot({
				items: withOpIndex([{ hashKey: kb("no-parent"), sortKey, operation: "update", update: updatePlan }]),
			});
			expect(res.response).toMatchObject({
				outcome: "rejected",
				results: aRejection({ code: "update_not_applicable", hashKey: "no-parent" }),
			});
			// A rejected single-shot writes nothing, so it names no candidate.
			expect(res.promotionCandidates).toEqual([]);
			expect(store.getItem(P(kb("no-parent")), kb("no-parent"), sortKey).row).toBeUndefined();
		});
	});
});

describe("TransactionParticipant - cancel", () => {
	it("removes every lock of the transaction so the items become preparable again", async () => {
		await withParticipant(({ participant, store }) => {
			const request = prepareReq({
				items: [
					{ hashKey: kb("a"), sortKey: KeyCodec.encodeOptional(undefined), operation: "put", data: "v", kind: "text" },
					{ hashKey: kb("b"), sortKey: KeyCodec.encodeOptional(undefined), operation: "put", data: "v", kind: "text" },
				],
			});
			expect(participant.prepareLocal(request)).toEqual({ outcome: "accepted" });

			participant.cancelLocal(request.transactionId, request.items);
			expect(store.listPendingTxKeys(request.transactionId).length).toBe(0);

			const retry = prepareReq({
				items: [{ hashKey: kb("a"), sortKey: KeyCodec.encodeOptional(undefined), operation: "put", data: "v2", kind: "text" }],
			});
			expect(participant.prepareLocal(retry)).toEqual({ outcome: "accepted" });
		});
	});

	// A cancelled update must leave no trace of the document prepare materialized: not the item, not
	// its version, and not the size accounting that a materialized pending row would otherwise skew.
	it("discards the materialized document of an update and leaves the item untouched", async () => {
		await withParticipant(({ participant, store }) => {
			const sk = KeyCodec.encodeOptional(undefined);
			store.upsertItem({
				routingHash: P(kb("user")),
				hk: kb("user"),
				sk,
				data: JSON.stringify({ score: 10 }),
				kind: "json",
				ttlAt: null,
				txOrderTs: 10,
			});

			const plan = updateTree([{ action: "set", target: { ref: "data", path: "$.score" }, value: { val: 999 } }]);
			const request = prepareReq({ items: [{ hashKey: kb("user"), sortKey: sk, operation: "update", update: plan }] });
			expect(participant.prepareLocal(request)).toEqual({ outcome: "accepted" });

			participant.cancelLocal(request.transactionId, request.items);

			expect(store.listPendingTxKeys(request.transactionId).length).toBe(0);
			const item = store.getItem(P(kb("user")), kb("user"), sk);
			expect(item.row?.v).toBe(1);
			expect(JSON.parse(item.row?.data as string)).toEqual({ score: 10 });
			// Nothing applied, so no call reported a new size for this key.

			// The key is preparable again, and the second update sees the ORIGINAL pre-image.
			const retry = prepareReq({ items: [{ hashKey: kb("user"), sortKey: sk, operation: "update", update: plan }] });
			expect(participant.prepareLocal(retry)).toEqual({ outcome: "accepted" });
			const commit = participant.commitLocal({
				transactionId: retry.transactionId,
				transactionTimestamp: retry.transactionTimestamp,
				items: [{ hashKey: kb("user"), sortKey: sk }],
			});
			const committed = store.getItem(P(kb("user")), kb("user"), sk);
			expect(committed.row?.v).toBe(2);
			expect(JSON.parse(committed.row?.data as string)).toEqual({ score: 999 });
			// Applied exactly once, for this key. The byte arithmetic of the estimate is partition-store's
			// own test: item_bytes measures the stored JSONB, which is not the length of the JSON text.
			expect(commit.promotionCandidates).toHaveLength(1);
			expect(commit.promotionCandidates[0].hashKey).toEqual(kb("user"));
		});
	});
});

describe("TransactionParticipant - readForTransaction", () => {
	it("returns version and ttl per found item, so the TC can compare `v` and the caller gets the version", async () => {
		await withParticipant(({ participant, store }) => {
			const sk = KeyCodec.encodeOptional(undefined);
			// Two writes carrying the same transaction order timestamp: the item timestamps are identical, only `v`
			// moves. This is the pair the two-phase read must be able to tell apart.
			store.upsertItem({ routingHash: P(kb("k")), hk: kb("k"), sk, data: "first", kind: "text", ttlAt: 777, txOrderTs: 100 });
			const before = participant.readForTransactionLocal({ items: [{ hashKey: kb("k"), sortKey: sk }] }).items[0];

			store.upsertItem({ routingHash: P(kb("k")), hk: kb("k"), sk, data: "second", kind: "text", ttlAt: 777, txOrderTs: 100 });
			const after = participant.readForTransactionLocal({ items: [{ hashKey: kb("k"), sortKey: sk }] }).items[0];

			invariant(before.found && after.found);
			expect(before.ttlAt).toBe(777);
			// `v` moves, which is why it is the conflict datum of a found item.
			expect(before.version).toBe(1);
			expect(after.version).toBe(2);
		});
	});

	it("echoes canonical KeyBytes and returns data, maxDeletedV of an absent item, and hasPendingWrite per item", async () => {
		await withParticipant(({ participant, store }) => {
			store.upsertItem({
				routingHash: P(kb("existing")),
				hk: kb("existing"),
				sk: KeyCodec.encodeOptional(undefined),
				data: "value",
				kind: "text",
				ttlAt: null,
				txOrderTs: 42,
			});
			const lock = prepareReq({
				items: [{ hashKey: kb("locked-absent"), sortKey: KeyCodec.encodeOptional(undefined), operation: "put", data: "v", kind: "text" }],
			});
			expect(participant.prepareLocal(lock)).toEqual({ outcome: "accepted" });

			const response = participant.readForTransactionLocal({
				items: [
					{ hashKey: kb("existing"), sortKey: KeyCodec.encodeOptional(undefined) },
					{ hashKey: kb("locked-absent"), sortKey: KeyCodec.encodeOptional(undefined) },
					{ hashKey: kb("missing"), sortKey: KeyCodec.encodeOptional(undefined) },
				],
			});
			// Keys come back as canonical KeyBytes (sortKey [] = absent), not decoded: the TC pairs the
			// two read phases by bytes, and db.ts decodes once at the public exit.
			const ABSENT = KeyCodec.encodeOptional(undefined);
			expect(response.items).toEqual([
				{
					found: true,
					hashKey: kb("existing"),
					sortKey: ABSENT,
					data: "value",
					kind: "text",
					version: 1,
					ttlAt: undefined,
					hasPendingWrite: false,
				},
				{
					found: false,
					hashKey: kb("locked-absent"),
					sortKey: ABSENT,
					maxDeletedV: 0,
					hasPendingWrite: true,
				},
				{ found: false, hashKey: kb("missing"), sortKey: ABSENT, maxDeletedV: 0, hasPendingWrite: false },
			]);
		});
	});

	it("reports the max_deleted_v of the partition for an absent item, and a delete of another item raises it", async () => {
		await withParticipant(({ participant, store }) => {
			const sk = KeyCodec.encodeOptional(undefined);
			const read = () =>
				participant.readForTransactionLocal({
					items: [
						{ hashKey: kb("found"), sortKey: sk },
						{ hashKey: kb("absent"), sortKey: sk },
					],
				}).items;
			store.upsertItem({ routingHash: P(kb("found")), hk: kb("found"), sk, data: "f", kind: "text", ttlAt: null, txOrderTs: 1 });
			store.upsertItem({ routingHash: P(kb("other")), hk: kb("other"), sk, data: "o", kind: "text", ttlAt: null, txOrderTs: 1 });
			store.upsertItem({ routingHash: P(kb("other")), hk: kb("other"), sk, data: "o", kind: "text", ttlAt: null, txOrderTs: 1 });

			const before = read();
			store.deleteItem({ routingHash: P(kb("other")), hk: kb("other"), sk, txOrderTs: 2 });
			const after = read();

			// The found item carries no delete value, so the delete of another item leaves it unchanged.
			expect(after[0]).toEqual(before[0]);
			expect(after[0]).not.toHaveProperty("maxDeletedV");
			expect(before[1]).toMatchObject({ found: false, maxDeletedV: 0 });
			expect(after[1]).toMatchObject({ found: false, maxDeletedV: 3 });
		});
	});

	it("classifies a pending lock by its operation: only a check reads as no pending write", async () => {
		await withParticipant(({ participant, store }) => {
			const hk = kb("k");
			const sk = KeyCodec.encodeOptional(undefined);
			store.upsertItem({ routingHash: P(hk), hk, sk, data: JSON.stringify({}), kind: "json", ttlAt: null, txOrderTs: 1 });
			const hasPendingWrite = () => participant.readForTransactionLocal({ items: [{ hashKey: hk, sortKey: sk }] }).items[0].hasPendingWrite;

			// A pending check cannot change the item, so the read may serialize on either side of it.
			const check = prepareReq({
				items: [
					{
						hashKey: hk,
						sortKey: sk,
						operation: "check",
						condition: conditionTree({ op: "exists", args: [{ ref: "hashKey" }] }),
					},
				],
			});
			expect(participant.prepareLocal(check)).toEqual({ outcome: "accepted" });
			expect(hasPendingWrite()).toBe(false);
			participant.cancelLocal(check.transactionId, check.items);

			// Every content mutation counts as a pending write.
			const put = prepareReq({ items: [{ hashKey: hk, sortKey: sk, operation: "put", data: "v2", kind: "text" }] });
			expect(participant.prepareLocal(put)).toEqual({ outcome: "accepted" });
			expect(hasPendingWrite()).toBe(true);
			participant.cancelLocal(put.transactionId, put.items);

			const updatePlan = updateTree([{ action: "set", target: { ref: "data", path: "$.x" }, value: { val: 1 } }]);
			const update = prepareReq({ items: [{ hashKey: hk, sortKey: sk, operation: "update", update: updatePlan }] });
			expect(participant.prepareLocal(update)).toEqual({ outcome: "accepted" });
			expect(hasPendingWrite()).toBe(true);
			participant.cancelLocal(update.transactionId, update.items);

			const del = prepareReq({ items: [{ hashKey: hk, sortKey: sk, operation: "delete" }] });
			expect(participant.prepareLocal(del)).toEqual({ outcome: "accepted" });
			expect(hasPendingWrite()).toBe(true);
			participant.cancelLocal(del.transactionId, del.items);

			// An operation value the code does not know counts as a pending write, not a read.
			store.insertPendingLock({
				routingHash: P(hk),
				hk,
				sk,
				transaction_id: "unknown-op",
				transaction_ts: BASE_NOW * TX_ORDER_TS_UNITS_PER_MS,
				operation: "frobnicate",
				op_list: [[0, "put"] as [number, "put"]],
				data: null,
				kind: null,
				ttl_epoch_utc_seconds: null,
				coordinator_json: JSON.stringify(COORDINATOR),
				created_at: BASE_NOW,
				guarded_at: null,
				next_recovery_at: BASE_NOW,
			});
			expect(hasPendingWrite()).toBe(true);
		});
	});
});

describe("parseCoordinatorRef", () => {
	it("reads back the reference that prepare stores", () => {
		expect(parseCoordinatorRef(JSON.stringify(COORDINATOR), "tx")).toEqual(COORDINATOR);
	});

	// A lock row can outlive the code that wrote it, so a reference that this code cannot read must
	// fail with a code that names the lock, and never reach a stub with an undefined name.
	it.each([
		["is not JSON", "{not json"],
		["has an unknown version", "null"],
		["has an unknown version", JSON.stringify({ ...COORDINATOR, v: 2 })],
		["has an unknown version", JSON.stringify({ doName: COORDINATOR.doName, idempotencyToken: "tok" })],
		["has no idempotency token", JSON.stringify({ ...COORDINATOR, idempotencyToken: "" })],
		["has no coordinator name", JSON.stringify({ ...COORDINATOR, doName: "" })],
		["has no coordinator name", JSON.stringify({ v: COORDINATOR.v, idempotencyToken: "tok" })],
	])("refuses a reference that %s", (detail, json) => {
		expect(() => parseCoordinatorRef(json, "tx-bad")).toThrow(
			fokosErrorWith("unexpected_transaction_state", { detail: `the coordinator reference of a lock ${detail}`, transactionId: "tx-bad" }),
		);
	});
});

describe("TransactionParticipant - stale transactions", () => {
	it("claims a transaction only once its locks age past the staleness bound (injected clock)", async () => {
		await withParticipant(({ participant, clock }) => {
			const request = prepareReq({
				items: [
					{ hashKey: kb("a"), sortKey: KeyCodec.encodeOptional(undefined), operation: "put", data: "v", kind: "text" },
					{ hashKey: kb("b"), sortKey: KeyCodec.encodeOptional(undefined), operation: "put", data: "v", kind: "text" },
				],
			});
			expect(participant.prepareLocal(request)).toEqual({ outcome: "accepted" });

			// Locks were created at clock.now — not yet stale.
			expect(participant.claimStaleTransactions(clock.now, 10)).toEqual([]);

			clock.now += DEFAULT_PARTITION_CONFIG.staleTransactionMs;
			expect(participant.claimStaleTransactions(clock.now, 10)).toEqual([
				{ transaction_id: request.transactionId, coordinator_json: JSON.stringify(COORDINATOR), created_at: BASE_NOW },
			]);
		});
	});
});

describe("TransactionParticipant - claimStaleTransactions", () => {
	// A coordinator that answers `driving` leaves the lock in place. The claim moves the transaction
	// back before the call, so the next attempt waits and the other transactions come first.
	it("claims the due transactions and moves each one back by half its age, within the limits", async () => {
		await withParticipant(({ participant, store, clock }) => {
			const staleMs = DEFAULT_PARTITION_CONFIG.staleTransactionMs;
			const lock = (name: string, createdAt: number, nextRecoveryAt: number) =>
				store.insertPendingLock({
					routingHash: P(kb(name)),
					hk: kb(name),
					sk: kb("sk"),
					transaction_id: name,
					transaction_ts: createdAt * TX_ORDER_TS_UNITS_PER_MS,
					operation: "put",
					op_list: [[0, "put"] as [number, "put"]],
					data: "v",
					kind: "text",
					ttl_epoch_utc_seconds: null,
					coordinator_json: JSON.stringify(COORDINATOR),
					created_at: createdAt,
					guarded_at: null,
					next_recovery_at: nextRecoveryAt,
				});
			for (const [name, ageMs] of Object.entries({ young: 6_000, old: 40_000, ancient: 20 * 60_000 })) {
				lock(name, BASE_NOW - ageMs, BASE_NOW - ageMs + staleMs);
			}
			lock("fresh", BASE_NOW, BASE_NOW + 1);
			// Claims one at a time until none is due at the start time, as one step of the job does.
			const claimStep = () => {
				const dueAt = clock.now;
				const claimed: string[] = [];
				for (let [row] = participant.claimStaleTransactions(dueAt, 1); row; [row] = participant.claimStaleTransactions(dueAt, 1)) {
					claimed.push(row.transaction_id);
				}
				return claimed;
			};

			expect(claimStep()).toEqual(["ancient", "old", "young"]);
			const nextAttempts = Object.fromEntries(
				["young", "old", "ancient"].map((name) => [name, store.listPendingTxItems(name)[0].next_recovery_at - BASE_NOW]),
			);
			expect(nextAttempts).toEqual({ young: staleMs, old: 20_000, ancient: 30_000 });

			// Nothing is due until the earliest next attempt.
			expect(claimStep()).toEqual([]);
			clock.now = BASE_NOW + staleMs;
			expect(claimStep()).toEqual(["fresh", "young"]);
		});
	});
});
