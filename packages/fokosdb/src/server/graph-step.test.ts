import { describe, expect, it } from "vitest";
import { kb } from "../../test/partition-do/helpers.js";
import type { GraphLocalAnswer, GraphReadAnswer, GraphStepRequest, GraphStepResponse } from "../protocol/fokosdb/graph.js";
import type { FokosPart } from "../sharding/runtime-types.js";
import { mergeGraphStep } from "./graph-step.js";

describe("mergeGraphStep", () => {
	const query = (start: string, rows: string[]): GraphReadAnswer => ({
		kind: "query",
		readIndex: 0,
		partitionIndex: 0,
		bytes: 1,
		pieces: [{ start: kb(start), items: rows.map((row) => ({ row: [row] })), scannedCount: rows.length }],
	});
	const tooLarge: GraphReadAnswer = { kind: "too_large", readIndex: 0, partitionIndex: 0, bytes: 0, limit: { limitItems: 100_000 } };

	function join(direction: "asc" | "desc", ...answers: GraphReadAnswer[]): GraphReadAnswer {
		const request: GraphStepRequest = {
			ops: [{ name: "q", columns: [], query: { direction } }],
			reads: [{ readIndex: 0, op: 0, hashKey: kb("h"), interval: {} }],
		};
		const parts = answers.map((answer) => ({ request, result: { reads: [answer], local: [], partitions: [] } }));
		const { reads } = mergeGraphStep(parts as unknown as FokosPart<GraphStepRequest, GraphStepResponse>[]);
		expect(reads).toHaveLength(1);
		return reads[0];
	}

	it("puts the parts of a query in its order, also when another router has a part between them", () => {
		const [a, b, c] = [query("a", ["a1", "a2"]), query("b", ["b1"]), query("c", ["c1"])];
		const rows = (answer: GraphReadAnswer) =>
			answer.kind === "query" && answer.pieces.flatMap(({ items }) => items.map(({ row }) => row[0]));
		for (const parts of [
			[c, a, b],
			[join("asc", c, a), b],
		]) {
			expect(rows(join("asc", ...parts))).toEqual(["a1", "a2", "b1", "c1"]);
		}
		expect(rows(join("desc", join("desc", a, c), b))).toEqual(["c1", "b1", "a1", "a2"]);
	});

	it("gives no items of a query when a part of it does not fit", () => {
		const [a, c] = [query("a", ["a1"]), query("c", ["c1"])];
		expect(join("asc", a, tooLarge, c)).toEqual(tooLarge);
		expect(join("asc", join("asc", a, tooLarge), c)).toEqual(tooLarge);
	});
});

describe("mergeGraphStep — the reads that do not fit", () => {
	const MB = 1024 * 1024;
	/** `of` has the reads of the request of the part. Without it, the request has only the reads with an answer. */
	type Part = { of?: number[]; reads: GraphReadAnswer[]; local?: GraphLocalAnswer[] };
	const get = (readIndex: number, mb: number): GraphReadAnswer => ({ kind: "get", readIndex, bytes: mb * MB, partitionIndex: 0, row: [] });
	const part = (readIndex: number, mb: number, start: string): GraphReadAnswer => ({
		kind: "query",
		readIndex,
		partitionIndex: 0,
		bytes: mb * MB,
		pieces: [{ start: kb(start), items: [{ row: ["x".repeat((mb * MB) / 2)] }], scannedCount: 1 }],
	});
	const keys = { hashKey: kb("h"), sortKey: kb("s") };
	const local: GraphLocalAnswer = { node: "n", keys, kind: "get", bytes: 1, partitionIndex: 0 };

	function merge(...parts: Part[]) {
		const answers = parts.map(({ reads, of = reads.map(({ readIndex }) => readIndex), local = [] }) => {
			const request: GraphStepRequest = {
				ops: [{ name: "q", columns: [], query: { direction: "asc" } }],
				reads: of.map((readIndex) => ({ readIndex, op: 0, hashKey: kb("h"), interval: {} })),
			};
			return { request, result: { reads, local, partitions: [] } };
		});
		const { reads, local } = mergeGraphStep(answers as unknown as FokosPart<GraphStepRequest, GraphStepResponse>[]);
		return { reads: reads.map(({ readIndex, kind }) => [readIndex, kind]), local: local.length };
	}

	it("leaves a read that does not fit after the other ones, and gives no answer of the graph", () => {
		expect(merge({ reads: [get(1, 10), get(2, 4)] }, { reads: [get(0, 16)], local: [local] })).toEqual({
			reads: [
				[0, "get"],
				[2, "get"],
			],
			local: 0,
		});
		expect(merge({ reads: [get(0, 1)] }, { reads: [get(1, 1)], local: [local] })).toMatchObject({ local: 1 });
	});

	it("leaves the whole query when a part of it did not run", () => {
		expect(merge({ of: [0, 1], reads: [get(0, 1)] }, { reads: [part(1, 1, "a")] }, { of: [1, 2], reads: [get(2, 1)] })).toEqual({
			reads: [
				[0, "get"],
				[2, "get"],
			],
			local: 0,
		});
	});

	it("rejects a query whose parts fit and whose join does not", () => {
		expect(merge({ reads: [part(1, 14, "a")] }, { reads: [part(1, 14, "b")] }, { reads: [get(0, 12), get(2, 1)] })).toEqual({
			reads: [
				[0, "get"],
				[1, "too_large"],
				[2, "get"],
			],
			local: 0,
		});
	});
});

describe("mergeGraphStep — the answers of the graph", () => {
	it("drops the last answers when the fields of the answers are together above the limit", () => {
		// The two parts have 60,000 answers with no bytes of values, and 40 MB of fields.
		const bound = new Uint8Array(256) as ReturnType<typeof kb>;
		const local = Array.from(
			{ length: 30_000 },
			(): GraphLocalAnswer => ({
				node: "n",
				partitionIndex: 0,
				keys: { hashKey: kb("h"), interval: { lower: { value: bound, inclusive: true } } },
				kind: "query",
				bytes: 0,
				pieces: [{ start: bound, items: [], scannedCount: 0 }],
			}),
		);
		const parts = [1, 2].map(() => ({ request: { ops: [], reads: [] }, result: { reads: [], local, partitions: [] } }));
		const joined = mergeGraphStep(parts as unknown as FokosPart<GraphStepRequest, GraphStepResponse>[]).local;
		expect(joined.length).toBeGreaterThan(30_000);
		expect(joined.length * (2 * 256 + 160)).toBeLessThanOrEqual(24 * 1024 * 1024);
	});
});
