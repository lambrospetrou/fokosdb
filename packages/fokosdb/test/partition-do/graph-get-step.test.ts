/**
 * `apiGraphGetStep`: the reads of one step of `graphGetItems`, and the values that each read computes
 * for the operations that depend on it.
 */
import { describe, expect, it } from "vitest";
import type { FokosEnvelope } from "../../src/sharding/runtime-types.js";
import type { GraphCompute, GraphContinuation, GraphStepRead, GraphStepResponse } from "../../src/shared/graph/wire.js";
import type { GraphOp } from "../../src/shared/graph/types.js";
import { planGraph } from "../../src/shared/graph/plan.js";
import { GraphState } from "../../src/shared/graph/state.js";
import { KeyCodec } from "../../src/sharding/key-codec.js";
import { DEFAULT_LIMITS, MAX_PAYLOAD_BYTES_PER_BATCH } from "../../src/shared/transaction-limits.js";
import { kb } from "./helpers.js";
import { makePartition, makeRangeRoot, makeTriggeredRangeRoot, type TestPartition } from "./partition-harness.js";

const NO_SK = KeyCodec.encodeOptional(undefined);
const data = (path: string) => ({ ref: "data" as const, path });

async function step(
	partition: TestPartition,
	items: GraphStepRead[],
	maxResponseBytes = MAX_PAYLOAD_BYTES_PER_BATCH,
	continuation?: GraphContinuation,
): Promise<GraphStepResponse> {
	const envelope = (await partition.stub.apiGraphGetStep(partition.ctx, {
		items,
		maxResponseBytes,
		...(continuation === undefined ? {} : { continuation }),
	})) as unknown as FokosEnvelope<GraphStepResponse>;
	return envelope.value;
}

/**
 * The first step of a graph, as the Worker sends it: the reads that are ready at the start, and the
 * continuation of the graph below them.
 */
function firstStep(ops: Record<string, GraphOp>): { items: GraphStepRead[]; continuation: GraphContinuation } {
	const state = new GraphState(planGraph({ ops }), DEFAULT_LIMITS);
	const items = state.ready().reads.map((r, opIndex) => ({ ...r.read, opIndex, op: r.op, element: r.element }) as GraphStepRead);
	const counts = Object.fromEntries(items.map((item) => [item.op, 1]));
	return { items, continuation: { ops, limits: DEFAULT_LIMITS, counts, known: {} } };
}

/** The operation and the element of each answer, in order. */
const instancesOf = (res: GraphStepResponse) => res.answers.map((a) => `${a.op}${a.element === null ? "" : `[${a.element}]`}@${a.opIndex}`);

const putJson = (partition: TestPartition, hashKey: string, sortKey: string, value: unknown) =>
	partition.put({ hashKey: kb(hashKey), sortKey: sortKey === "" ? NO_SK : kb(sortKey), data: JSON.stringify(value), kind: "json" });

const get = (
	opIndex: number,
	hashKey: string,
	sortKey: string,
	extra: Partial<Extract<GraphStepRead, { kind: "get" }>> = {},
): GraphStepRead => ({
	op: `g${opIndex}`,
	element: null,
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
				op: "feed",
				element: null,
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
				op: "feed",
				element: null,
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
			op: `q${opIndex}`,
			element: null,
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

	it("continues the graph below its reads with the reads that it owns, each after its parents", async () => {
		const partition = makePartition();
		await putJson(partition, "a", "", { next: "b" });
		await putJson(partition, "b", "", { list: ["c", "absent", "c"] });
		await putJson(partition, "c", "", { n: 1 });
		const ops = {
			a: { op: "get", hashKey: "a" },
			b: { op: "get", hashKey: { from: "a", path: "$.next" } },
			each: { op: "get", each: { from: "b", path: "$.list" }, hashKey: { path: "$" } },
			after: { op: "query", each: { from: "each" }, hashKey: { key: "hashKey" } },
		} satisfies Record<string, GraphOp>;
		const { items, continuation } = firstStep(ops);
		const res = await step(partition, items, MAX_PAYLOAD_BYTES_PER_BATCH, continuation);
		expect(res.failed).toEqual([]);
		// The absent element skips its query: the state decides it, and no read runs for it.
		expect(instancesOf(res)).toEqual(["a@0", "b@-1", "each[0]@-1", "each[1]@-1", "each[2]@-1", "after[0]@-1", "after[2]@-1"]);
		expect(res.answers[6]).toMatchObject({ kind: "query", count: 1 });

		// Without a continuation, only the reads of the step run.
		expect(instancesOf(await step(partition, items))).toEqual(["a@0"]);
	});

	it("leaves a read that it does not own to the Worker, and keeps a prefix that fits", async () => {
		const { hashPartition } = await makeRangeRoot(2);
		await putJson(hashPartition, "a", "", { next: "alice", other: "b" });
		await putJson(hashPartition, "b", "", { big: "x".repeat(2000) });
		const ops = {
			a: { op: "get", hashKey: "a" },
			// The range tree of the promoted key owns it, not the hash partition.
			promoted: { op: "query", hashKey: { from: "a", path: "$.next" } },
			afterPromoted: { op: "get", each: { from: "promoted" }, hashKey: { key: "hashKey" } },
			b: { op: "get", hashKey: { from: "a", path: "$.other" } },
			afterB: { op: "get", hashKey: { from: "b", key: "hashKey" }, sortKey: "x" },
		} satisfies Record<string, GraphOp>;
		const { items, continuation } = firstStep(ops);
		const all = await step(hashPartition, items, MAX_PAYLOAD_BYTES_PER_BATCH, continuation);
		expect(instancesOf(all)).toEqual(["a@0", "b@-1", "afterB@-1"]);
		const first = all.answers[0].bytes;
		const small = await step(hashPartition, items, first + 100, continuation);
		expect(small.failed).toEqual([]);
		expect(instancesOf(small)).toEqual(["a@0"]);
	});

	it("merges the parts of a router: the reads of the step first, then a prefix of each part", async () => {
		const { root } = await makeTriggeredRangeRoot(2);
		await root.awaitSplitCompleted();
		const put = (sk: string, value: unknown) =>
			root.put({ hashKey: kb("alice"), sortKey: kb(sk), data: JSON.stringify(value), kind: "json" });
		// "a…" sorts before every filler key, and "z…" after: each pair is in a different child.
		await put("a1", { next: "a2" });
		await put("a2", { big: "x".repeat(1500) });
		await put("z1", { next: "z2", pad: "x".repeat(3000) });
		await put("z2", { n: 1 });
		const ops = {
			a1: { op: "get", hashKey: "alice", sortKey: "a1" },
			a2: { op: "get", hashKey: "alice", sortKey: { from: "a1", path: "$.next" } },
			z1: { op: "get", hashKey: "alice", sortKey: "z1" },
			z2: { op: "get", hashKey: "alice", sortKey: { from: "z1", path: "$.next" } },
		} satisfies Record<string, GraphOp>;
		const { items, continuation } = firstStep(ops);
		const all = await step(root, items, MAX_PAYLOAD_BYTES_PER_BATCH, continuation);
		expect(all.failed).toEqual([]);
		expect(instancesOf(all)).toEqual(["a1@0", "z1@1", "a2@-1", "z2@-1"]);
		const bytes = Object.fromEntries(all.answers.map((a) => [a.op, a.bytes]));

		// a2 does not fit after the reads of the step, but z2 after it does.
		const noA2 = await step(root, items, bytes.a1 + bytes.z1 + bytes.z2, continuation);
		expect(noA2.failed).toEqual([]);
		expect(instancesOf(noA2)).toEqual(["a1@0", "z1@1", "z2@-1"]);

		// z1 does not fit, so its part keeps none of the reads after it.
		const noZ1 = await step(root, items, bytes.a1 + bytes.a2 + bytes.z2, continuation);
		expect(noZ1.failed).toEqual([{ opIndexes: [1], code: "response_too_large", partitionIndex: expect.any(Number) }]);
		expect(instancesOf(noZ1)).toEqual(["a1@0", "a2@-1"]);
	});
});
