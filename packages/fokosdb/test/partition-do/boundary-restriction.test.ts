import { describe, expect, it, vi } from "vitest";
import type { RangeBoundaryRestriction } from "../../src/protocol/fokosdb/policy.js";
import { KeyCodec } from "../../src/sharding/key-codec.js";
import { kb } from "./helpers.js";
import { makeRangeRoot, rangeOf, type TestPartition } from "./partition-harness.js";

const MAX_SIZE_MB = 1;
const ITEM_DATA = "x".repeat(50 * 1024);
const BY_FAMILY: RangeBoundaryRestriction = { kind: "delimiter", delimiter: "#", depth: 1 };

/** An empty range root that splits into two children. */
const rangeRoot = async (boundaryRestriction?: RangeBoundaryRestriction) =>
	(await makeRangeRoot(2, { rangeSplitConditions: { maxSizeMb: MAX_SIZE_MB, ...(boundaryRestriction && { boundaryRestriction }) } })).root;

/** Writes `count` items of families of `familySize` items: `f00#0`, `f00#1`, and so on. It returns the database size. */
async function fill(root: TestPartition, count: number, familySize: number, from = 0): Promise<number> {
	let size = 0;
	for (let i = from; i < from + count; i++) {
		const sortKey = kb(`f${String(Math.floor(i / familySize)).padStart(2, "0")}#${i % familySize}`);
		const put = await root.put({ hashKey: kb("alice"), sortKey, data: ITEM_DATA, kind: "text" });
		size = put.meta.partitions[0].databaseSize;
	}
	return size;
}

/** The boundary between the two children of `root`, after its split completes. */
async function boundaryOf(root: TestPartition): Promise<string> {
	await root.awaitSplitCompleted();
	const starts = (await root.children()).map((child) => rangeOf(child.ctx).startBoundary).filter((start) => start !== null);
	expect(starts).toHaveLength(1);
	return KeyCodec.decode(starts[0]) as string;
}

/** The warnings about key families while `run` runs. */
async function familyWarnings(run: () => Promise<void>): Promise<Record<string, unknown>[]> {
	const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
	await run();
	const lines = warn.mock.calls.map(([line]) => line as Record<string, unknown>);
	return lines.filter((line) => /key family|key-family/.test(String(line?.message)));
}

describe("FokosDBPartitionDO — the boundary restriction of a range split", () => {
	// The middle of 10 items is in the family `f01`, which has the items 4 to 6 of 10.
	it("puts the boundary of an admin split between two families, and inside a family with no restriction", async () => {
		const warnings = await familyWarnings(async () => {
			const [kept, cut] = [await rangeRoot(BY_FAMILY), await rangeRoot()];
			for (const root of [kept, cut]) {
				await fill(root, 10, 3);
				await root.requestSplit();
			}
			expect(await boundaryOf(kept)).toBe("f02");
			expect(await boundaryOf(cut)).toBe("f01#2");
		});
		expect(warnings).toEqual([]);
	});

	it("uses a delimiter of bytes, and a later request with the same policy gives no warning", async () => {
		const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
		const root = await rangeRoot({ kind: "delimiter", delimiter: Uint8Array.of(0x23), depth: 1 });
		await fill(root, 10, 3);
		await root.requestSplit();
		expect(await boundaryOf(root)).toBe("f02");
		expect(warn).not.toHaveBeenCalled();
	});

	it("puts the boundary of a size split between two families", async () => {
		const root = await rangeRoot(BY_FAMILY);
		const warnings = await familyWarnings(async () => {
			let written = 0;
			while ((await fill(root, 1, 3, written++)) <= MAX_SIZE_MB * 1024 * 1024) {
				expect(written).toBeLessThan(30);
			}
			expect(await boundaryOf(root)).toMatch(/^f\d\d$/);
		});
		expect(warnings).toEqual([]);
	});

	it("splits a family that is too large, and logs one warning", async () => {
		const root = await rangeRoot(BY_FAMILY);
		const warnings = await familyWarnings(async () => {
			await fill(root, 10, 10);
			await root.requestSplit();
			expect(await boundaryOf(root)).toBe("f00#5");
		});
		expect(warnings).toEqual([
			expect.objectContaining({
				message: "fokos/partition: a range split cuts a key family, because no edge of the family is near enough",
				cutBoundaries: 1,
				families: ['hk="alice", sk="f00"'],
			}),
		]);
	});

	it("splits with no restriction when the policy has an unknown kind", async () => {
		const root = await rangeRoot();
		await fill(root, 10, 3);
		// A later release can store a policy with a kind that this release does not know.
		const policy = {
			...root.ctx.policy,
			rangeSplitConditions: { ...root.ctx.policy.rangeSplitConditions, boundaryRestriction: { kind: "later" } as never },
		};
		await root.rpc.apiGetItem(
			{ ...root.ctx, policy, policyVersion: root.ctx.policyVersion + 1 },
			{ hashKey: kb("alice"), sortKey: kb("f00#0") },
		);
		const warnings = await familyWarnings(async () => {
			await root.requestSplit();
			expect(await boundaryOf(root)).toBe("f01#2");
		});
		expect(warnings).toEqual([expect.objectContaining({ kind: "later" })]);
	});
});
