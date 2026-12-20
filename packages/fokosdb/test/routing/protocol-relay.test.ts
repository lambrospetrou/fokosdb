/**
 * A router forwards a request at the level of its sender, and a `fan_out` gives each sub-request the
 * higher of the level of the sender and the level of this release. The answer value does not change.
 */
import { describe, expect, it } from "vitest";
import { FOKOS_PROTOCOL_LEVEL } from "../../src/protocol/sharding/level.js";
import type { BatchGetItemsRpcResponse, GetItemRpcResponse } from "../../src/protocol/fokosdb/items.js";
import type { FokosEnvelope } from "../../src/protocol/sharding/envelope.js";
import { MAX_PAYLOAD_BYTES_PER_BATCH } from "../../src/shared/transaction-limits.js";
import type { FokosDBRouteContext } from "../../src/protocol/fokosdb/policy.js";
import { refOf } from "../../src/sharding/route-context.js";
import { kb, repartitionStatus } from "../partition-do/helpers.js";
import { CONTROLLED_NS, makePartition, type TestPartition } from "../partition-do/partition-harness.js";

const L = FOKOS_PROTOCOL_LEVEL;

/** A split root, and one hash key with an item on each of its two children. */
async function splitRoot(): Promise<{ root: TestPartition; children: TestPartition[]; keys: string[] }> {
	const root = makePartition({ ns: CONTROLLED_NS, hashSplitN: 2, hashSplitConditions: { maxSizeMb: 1 } });
	const children = await root.splitHash();
	const keys: string[] = [];
	for (let i = 0; keys.length < children.length; i++) {
		const key = `relay-${i}`;
		const owner = await root.childOwning(key);
		if (owner.doName === children[keys.length].doName) {
			await root.put({ hashKey: kb(key), sortKey: kb("s"), data: `v-${key}`, kind: "text" });
			keys.push(key);
		}
	}
	return { root, children, keys };
}

const at = (ctx: FokosDBRouteContext, protocol: number): FokosDBRouteContext => ({ ...ctx, protocol });

async function lastLevel(child: TestPartition, op: "apiGetItem" | "apiBatchGetItems"): Promise<number | null | undefined> {
	return (await child.controlled.testTxLevels(op)).at(-1);
}

describe("the level of a relayed request", () => {
	it("forwards a one_owner request at the level of the sender, and the answer does not change", async () => {
		const { root, children, keys } = await splitRoot();
		const req = { hashKey: kb(keys[0]), sortKey: kb("s") };
		const get = async (protocol: number) => {
			const { partitions: _, ...value } = (
				(await root.stub.apiGetItem(at(root.ctx, protocol), req)) as unknown as FokosEnvelope<GetItemRpcResponse>
			).value;
			return value;
		};
		const expected = await get(L);
		for (const sender of [L - 1, L + 1]) {
			expect(await get(sender)).toEqual(expected);
			expect(await lastLevel(children[0], "apiGetItem")).toBe(sender);
		}
	});

	it("sends each sub-request of a fan_out at the higher of the two levels, and the answer does not change", async () => {
		const { root, children, keys } = await splitRoot();
		const req = {
			items: keys.map((key, opIndex) => ({ opIndex, hashKey: kb(key), sortKey: kb("s") })),
			maxResponseBytes: MAX_PAYLOAD_BYTES_PER_BATCH,
		};
		const batchGet = async (protocol: number) => {
			const { found, notFound, failed } = (
				(await root.stub.apiBatchGetItems(at(root.ctx, protocol), req)) as unknown as FokosEnvelope<BatchGetItemsRpcResponse>
			).value;
			return { found, notFound, failed };
		};
		const expected = await batchGet(L);
		expect(expected.found).toHaveLength(keys.length);
		for (const sender of [L - 1, L + 1]) {
			expect(await batchGet(sender)).toEqual(expected);
			for (const child of children) {
				expect(await lastLevel(child, "apiBatchGetItems")).toBe(Math.max(L, sender));
			}
		}
	});

	// The root forwards `repartitionStatus` to the child with the level of this release.
	it("passes the check for a forwarded admin call", async () => {
		const { root, children } = await splitRoot();
		for (const child of children) {
			const target = { kind: "partition", ref: refOf(child.ctx) } as const;
			expect(await repartitionStatus(root.stub, root.ctx, target)).toMatchObject({ ref: refOf(child.ctx) });
		}
	});
});
