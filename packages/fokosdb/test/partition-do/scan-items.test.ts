/**
 * `apiScanItems`: one call of a scan. A call walks the storage interval `[start, end)` inside the
 * partition tree, in the storage order `(routingHash, hk, sk)`, and answers with the position where the
 * scan continues, or null at the end of the interval.
 */
import { describe, expect, it } from "vitest";
import { fokosErrorWith } from "../errors-matchers.js";
import type { ScanItemsRpcRequest, ScanItemsRpcResponse } from "../../src/protocol/fokosdb/items.js";
import { MAX_EVALUATED_BYTES_PER_PAGE, MAX_EVALUATED_ITEMS_PER_PAGE } from "../../src/shared/query/page-budget.js";
import { KeyCodec } from "../../src/sharding/key-codec.js";
import { PartitionIdHelper } from "../../src/sharding/partition-id.js";
import { compareStorageKeys } from "../../src/sharding/storage-position.js";
import type { FokosEnvelope } from "../../src/protocol/sharding/envelope.js";
import type { FokosStoragePosition } from "../../src/protocol/sharding/keys.js";
import { kb } from "./helpers.js";
import { CONTROLLED_NS, makePartition, withMigrationHeld, type TestPartition } from "./partition-harness.js";
import { fullItems } from "../full-items.js";

const ZERO = new Uint8Array(8);

const stepRequest = (start: FokosStoragePosition, overrides: Partial<ScanItemsRpcRequest> = {}): ScanItemsRpcRequest => ({
	start,
	end: null,
	remainingEvaluatedItems: MAX_EVALUATED_ITEMS_PER_PAGE,
	remainingEvaluatedBytes: MAX_EVALUATED_BYTES_PER_PAGE,
	remainingResponseBytes: 64 * 1024 * 1024,
	remainingPartitionVisits: 100,
	allowOversizedFirstItem: true,
	select: "projection",
	plan: null,
	...overrides,
});

async function step(partition: TestPartition, req: ScanItemsRpcRequest): Promise<FokosEnvelope<ScanItemsRpcResponse>> {
	return (await partition.stub.apiScanItems(partition.ctx, req)) as unknown as FokosEnvelope<ScanItemsRpcResponse>;
}

/** The keys of the items of a step, as `hk/sk` text. */
const keysOf = (answer: ScanItemsRpcResponse) =>
	fullItems(answer.items).map((item) => `${KeyCodec.decode(item.hk) as string}/${KeyCodec.decode(item.sk) as string}`);

/** The `hk/sk` text of each key, in the storage order of `partition`. */
function inStorageOrder(partition: TestPartition, keys: Array<[string, string]>): string[] {
	const position = ([hk, sk]: [string, string]) => ({ routingHash: partition.routingHashOf(hk), hk: kb(hk), sk: kb(sk) });
	return [...keys].sort((a, b) => compareStorageKeys(position(a), position(b))).map(([hk, sk]) => `${hk}/${sk}`);
}

async function putAll(partition: TestPartition, keys: Array<[string, string]>): Promise<void> {
	for (const [hk, sk] of keys) {
		await partition.put({ hashKey: kb(hk), sortKey: kb(sk), data: `${hk}/${sk}`, kind: "text" });
	}
}

const KEYS: Array<[string, string]> = Array.from({ length: 12 }, (_, i) => [`user-${i % 5}`, `s${i}`]);

describe("FokosDBPartitionDO — apiScanItems", () => {
	it("reads every row of an owner in the storage order, and ends the table with no next position", async () => {
		const partition = makePartition();
		await putAll(partition, KEYS);
		const { value, routing } = await step(partition, stepRequest({ routingHash: ZERO }));
		expect(keysOf(value)).toEqual(inStorageOrder(partition, KEYS));
		expect(value).toMatchObject({ count: KEYS.length, scannedCount: KEYS.length, next: null });
		expect(routing.forwardCount).toBe(0);
	});

	it("stops at the budget at the position after the last evaluated row, and the next call starts there", async () => {
		const partition = makePartition();
		await putAll(partition, KEYS);
		const expected = inStorageOrder(partition, KEYS);
		const first = (await step(partition, stepRequest({ routingHash: ZERO }, { remainingEvaluatedItems: 5 }))).value;
		expect(keysOf(first)).toEqual(expected.slice(0, 5));
		const last = first.lastEvaluated!;
		expect(`${KeyCodec.decode(last.hk) as string}/${KeyCodec.decode(last.sk) as string}`).toBe(expected[4]);
		expect(first.next).toEqual({
			routingHash: partition.routingHashOf(KeyCodec.decode(last.hk) as string),
			hk: last.hk,
			sk: KeyCodec.after(last.sk),
		});

		const second = (await step(partition, stepRequest(first.next!))).value;
		expect(keysOf(second)).toEqual(expected.slice(5));
		expect(second.next).toBeNull();
	});

	it("gives no last key when the response budget stops the step before its first row", async () => {
		const partition = makePartition();
		await putAll(partition, KEYS);
		const { value } = await step(
			partition,
			stepRequest({ routingHash: ZERO }, { remainingResponseBytes: 1, allowOversizedFirstItem: false }),
		);
		// The call evaluated no row, so the scan continues at its start.
		expect(value).toMatchObject({ items: [], scannedCount: 0, lastEvaluated: null, next: { routingHash: ZERO } });
	});

	it("ends at the end of the segment, with no next slice", async () => {
		const partition = makePartition();
		await putAll(partition, KEYS);
		const expected = inStorageOrder(partition, KEYS);
		const middle = partition.routingHashOf(expected[6].split("/")[0]);
		const { value } = await step(partition, stepRequest({ routingHash: ZERO }, { end: { routingHash: middle } }));
		expect(keysOf(value)).toEqual(
			expected.filter(
				(key) => compareStorageKeys({ routingHash: partition.routingHashOf(key.split("/")[0]) }, { routingHash: middle }) < 0,
			),
		);
		expect(value).toMatchObject({ next: null });
	});

	it("walks the rows of a hash partition, the range tree of a promoted routingHash, and the rows after it, in one call", async () => {
		const partition = makePartition();
		const keys: Array<[string, string]> = [...KEYS, ["alice", "a1"], ["alice", "a2"]];
		await putAll(partition, keys);
		await partition.rpc.debugForcePromoteKey(partition.ctx, { hashKey: kb("alice") });
		const rangeRoot = await partition.awaitPromoted("alice");
		const promoted = partition.routingHashOf("alice");

		const { value, routing } = await step(partition, stepRequest({ routingHash: ZERO }));
		expect(value.next).toBeNull();
		expect(routing.servedBy.map((node) => node.ref.doName)).toContain(rangeRoot.doName);
		expect(keysOf(value).filter((key) => key.startsWith("alice/"))).toEqual(["alice/a1", "alice/a2"]);
		// The hash partition keeps stale copies of the promoted rows until its cleanup, and the scan reads
		// the rows of the range tree in their place, one time each.
		expect(keysOf(value)).toEqual(inStorageOrder(partition, keys));
		expect(compareStorageKeys({ routingHash: promoted }, { routingHash: ZERO })).toBeGreaterThan(0);
	});

	it("plans at most 10 promoted routingHashes in one call, and continues at the next one", async () => {
		const partition = makePartition();
		const hot = Array.from({ length: 11 }, (_, i) => `hot-${i}`);
		const keys: Array<[string, string]> = [...KEYS, ...hot.map((hk): [string, string] => [hk, "a"])];
		await putAll(partition, keys);
		for (const hk of hot) {
			await partition.rpc.debugForcePromoteKey(partition.ctx, { hashKey: kb(hk) });
			await partition.awaitPromoted(hk);
		}
		const promoted = hot
			.map((hk) => partition.routingHashOf(hk))
			.sort((a, b) => compareStorageKeys({ routingHash: a }, { routingHash: b }));

		const first = (await step(partition, stepRequest({ routingHash: ZERO }))).value;
		// The plan stops at the 11th promoted routingHash, and the scan continues there.
		expect(first.next).toEqual({
			routingHash: promoted[10],
			hk: KeyCodec.encodeOptional(undefined),
			sk: KeyCodec.encodeOptional(undefined),
		});
		const second = (await step(partition, stepRequest(first.next!))).value;
		expect(second.next).toBeNull();
		expect([...keysOf(first), ...keysOf(second)]).toEqual(inStorageOrder(partition, keys));
	});

	it("reads only the caller slice when a hash child reads through its source", { concurrent: false }, async () => {
		const partition = makePartition({ ns: CONTROLLED_NS, hashSplitN: 2, hashSplitConditions: { maxSizeMb: 1 } });
		await putAll(partition, KEYS);
		await withMigrationHeld(partition, async (waitForAllChildRequests) => {
			const filler = await partition.triggerHashSplit();
			await partition.awaitSplitStarted();
			await waitForAllChildRequests();
			const all: Array<[string, string]> = [
				...KEYS,
				...filler.map((item): [string, string] => [KeyCodec.decode(item.hashKey) as string, KeyCodec.decode(item.sortKey!) as string]),
			];
			for (const child of await partition.children()) {
				const { start, end } = PartitionIdHelper.routingHashInterval(child.ctx.partitionId, child.ctx.topology);
				const childEnd = end === null ? null : { routingHash: end };
				const { value, routing } = await step(child, stepRequest({ routingHash: start }, { select: "count", end: childEnd }));
				expect(routing.servedBy.find((n) => n.ref.doName === child.doName)?.role).toBe("read_through");
				const inChild = all.filter(([hk]) => {
					const rh = { routingHash: partition.routingHashOf(hk) };
					return compareStorageKeys(rh, { routingHash: start }) >= 0 && (end === null || compareStorageKeys(rh, { routingHash: end }) < 0);
				});
				expect(value).toMatchObject({ scannedCount: inChild.length, next: null });
			}
		});
	});

	it("refuses a descending walk across routingHashes on an importing child, before the source reads", { concurrent: false }, async () => {
		const partition = makePartition({ ns: CONTROLLED_NS, hashSplitN: 2, hashSplitConditions: { maxSizeMb: 1 } });
		await putAll(partition, KEYS);
		await withMigrationHeld(partition, async (waitForAllChildRequests) => {
			await partition.triggerHashSplit();
			await partition.awaitSplitStarted();
			await waitForAllChildRequests();
			for (const child of await partition.children()) {
				const { start, end } = PartitionIdHelper.routingHashInterval(child.ctx.partitionId, child.ctx.topology);
				const childEnd = end === null ? null : { routingHash: end };
				// FokosDB scans ascending only, so the test sets the order of the child. The child imports,
				// so it would send the request to its source, which plans in ascending order. It refuses it first.
				await child.controlled.testScanOrder("desc");
				await expect(step(child, stepRequest({ routingHash: start }, { select: "count", end: childEnd }))).rejects.toThrow(
					fokosErrorWith("sharding_operation_invalid", { operation: "apiScanItems" }),
				);
			}
		});
	});
});
