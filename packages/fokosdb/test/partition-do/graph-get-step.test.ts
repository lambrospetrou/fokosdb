/**
 * `apiGraphGetStep`: the reads of one step of `graphGetItems`, and the values that each read computes
 * for the operations that depend on it.
 */
import { describe, expect, it } from "vitest";
import type { FokosEnvelope } from "../../src/sharding/runtime-types.js";
import type { GraphCompute, GraphStepRead, GraphStepResponse } from "../../src/shared/graph/wire.js";
import { KeyCodec } from "../../src/sharding/key-codec.js";
import { MAX_PAYLOAD_BYTES_PER_BATCH } from "../../src/shared/transaction-limits.js";
import { kb } from "./helpers.js";
import { makePartition, makeTriggeredRangeRoot, type TestPartition } from "./partition-harness.js";

const NO_SK = KeyCodec.encodeOptional(undefined);
const data = (path: string) => ({ ref: "data" as const, path });

async function step(
	partition: TestPartition,
	items: GraphStepRead[],
	maxResponseBytes = MAX_PAYLOAD_BYTES_PER_BATCH,
): Promise<GraphStepResponse> {
	const envelope = (await partition.stub.apiGraphGetStep(partition.ctx, {
		items,
		maxResponseBytes,
	})) as unknown as FokosEnvelope<GraphStepResponse>;
	return envelope.value;
}

const putJson = (partition: TestPartition, hashKey: string, sortKey: string, value: unknown) =>
	partition.put({ hashKey: kb(hashKey), sortKey: sortKey === "" ? NO_SK : kb(sortKey), data: JSON.stringify(value), kind: "json" });

const get = (
	opIndex: number,
	hashKey: string,
	sortKey: string,
	extra: Partial<Extract<GraphStepRead, { kind: "get" }>> = {},
): GraphStepRead => ({
	opIndex,
	kind: "get",
	hashKey: kb(hashKey),
	sortKey: sortKey === "" ? NO_SK : kb(sortKey),
	...extra,
});

describe.concurrent("FokosDBPartitionDO — apiGraphGetStep", () => {
	it("computes the values of the dependents over an item and over each element of its array", async () => {
		const partition = makePartition();
		await putJson(partition, "post", "meta", {
			authorId: 7,
			list: [{ id: "a", draft: true }, { id: "b" }, "text", 3, true, null, [1, 2], { other: 1 }],
		});
		const item: GraphCompute = { scope: "item", sources: [data("$.authorId"), { ref: "hashKey" }, data("$.absent")] };
		const elements: GraphCompute = {
			scope: "elements",
			path: "$.list",
			condition: { op: "eq", args: [data("$.draft"), { val: true }] },
			sources: [data("$.id"), data("$")],
		};
		const res = await step(partition, [
			get(0, "post", "meta", { omitItem: true, computes: [item, elements] }),
			get(1, "absent", "", { computes: [item] }),
		]);

		expect(res.failed).toEqual([]);
		const [found, absent] = res.answers;
		expect(found).toMatchObject({ opIndex: 0, kind: "get", found: true });
		expect(found).not.toHaveProperty("item");
		expect(found.computed![0]).toEqual({ rows: [{ skip: false, cells: [7, "post", undefined] }] });
		const rows = (found.computed![1] as { rows: Array<{ skip: boolean; cells: unknown[] }> }).rows;
		expect(rows.map((r) => r.skip)).toEqual([true, false, false, false, false, false, false, false]);
		expect(rows.map((r) => r.cells[0])).toEqual(["a", "b", undefined, undefined, undefined, undefined, undefined, undefined]);
		expect(rows.map((r) => r.cells[1])).toEqual([
			{ json: JSON.stringify({ id: "a", draft: true }) },
			{ json: JSON.stringify({ id: "b" }) },
			"text",
			3,
			true,
			null,
			{ json: "[1,2]" },
			{ json: JSON.stringify({ other: 1 }) },
		]);
		expect(absent).toMatchObject({ opIndex: 1, kind: "get", found: false, computed: [{ rows: [] }] });
	});

	it("answers missingPath and notArray for the array of an each operation", async () => {
		const partition = makePartition();
		await putJson(partition, "a", "", { list: "x" });
		await partition.put({ hashKey: kb("t"), sortKey: NO_SK, data: "text", kind: "text" });
		const compute = (path: string): GraphCompute => ({ scope: "elements", path, sources: [] });
		const res = await step(partition, [
			get(0, "a", "", { computes: [compute("$.list"), compute("$.absent")] }),
			get(1, "t", "", { computes: [compute("$.list")] }),
		]);
		expect(res.answers.map((a) => a.computed)).toEqual([[{ notArray: true }, { missingPath: true }], [{ missingPath: true }]]);
	});

	it("runs a query with the values of each matched item, and a read that fails fails alone", async () => {
		const partition = makePartition();
		for (let i = 1; i <= 5; i++) {
			await putJson(partition, "feed", `e${i}`, { target: `t${i}`, keep: i % 2 === 1 });
		}
		const res = await step(partition, [
			{
				opIndex: 0,
				kind: "query",
				hashKey: kb("feed"),
				interval: { lower: { value: kb("e"), inclusive: true } },
				direction: "desc",
				limit: 4,
				filter: { op: "eq", args: [data("$.keep"), { val: true }] },
				omitItem: true,
				computes: [{ scope: "item", sources: [data("$.target")] }],
			},
			get(1, "feed", "e1", { projection: [{ expr: { fn: "nope", args: [] } as never }] }),
		]);
		expect(res.answers).toEqual([
			{
				opIndex: 0,
				partitionIndex: 0,
				kind: "query",
				items: [],
				count: 2,
				scannedCount: 4,
				computed: [
					{
						rows: [
							{ skip: false, cells: ["t5"] },
							{ skip: false, cells: ["t3"] },
						],
					},
				],
				bytes: expect.any(Number),
			},
		]);
		expect(res.failed).toEqual([
			{ opIndexes: [1], code: expect.any(String), partitionIndex: 0, error: expect.objectContaining({ code: expect.any(String) }) },
		]);
	});

	it("answers each read after the first that does not fit with response_too_large", async () => {
		const partition = makePartition();
		const big = "x".repeat(2000);
		for (const k of ["a", "b", "c"]) {
			await putJson(partition, k, "", { big });
		}
		const all = await step(partition, [get(0, "a", ""), get(1, "b", ""), get(2, "c", "")]);
		const one = all.answers[0].bytes;
		const res = await step(partition, [get(0, "a", ""), get(1, "b", ""), get(2, "c", "")], one + one / 2);
		expect(res.answers.map((a) => a.opIndex)).toEqual([0]);
		expect(res.failed).toEqual([{ opIndexes: [1, 2], code: "response_too_large", partitionIndex: 0 }]);
	});

	it("defers a query whose interval is not in one partition of a range tree, and runs one that is", async () => {
		const { root, hashPartition, sks } = await makeTriggeredRangeRoot(2);
		await root.awaitSplitCompleted();
		const sorted = [...sks].sort();
		const query = (opIndex: number, lower: string, upper?: string): GraphStepRead => ({
			opIndex,
			kind: "query",
			hashKey: kb("alice"),
			interval: {
				lower: { value: lower === "" ? NO_SK : kb(lower), inclusive: true },
				...(upper === undefined ? {} : { upper: { value: kb(upper), inclusive: true } }),
			},
			direction: "asc",
			limit: 1000,
			omitItem: true,
		});
		const res = await step(hashPartition, [query(0, ""), query(1, sorted[0], sorted[0])]);
		expect(res.failed).toEqual([]);
		const byOp = new Map(res.answers.map((a) => [a.opIndex, a]));
		expect(byOp.get(0), JSON.stringify(res.answers)).toMatchObject({ kind: "deferred" });
		expect(byOp.get(1)).toMatchObject({ kind: "query", count: 1 });
	});
});
