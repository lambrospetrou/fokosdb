import { describe, expect, it } from "vitest";
import { kb } from "../../test/partition-do/helpers.js";
import type { GraphReadAnswer, GraphStepRequest, GraphStepResponse } from "../protocol/fokosdb/graph.js";
import type { FokosPart } from "../sharding/runtime-types.js";
import { mergeGraphStep } from "./graph-step.js";

describe("mergeGraphStep", () => {
	const piece = (start: string, rows: string[], scanned?: number[]) => ({
		start: kb(start),
		items: rows.map((row, i) => ({ row: [row], ...(scanned === undefined ? {} : { scanned: scanned[i] }) })),
		scannedCount: scanned === undefined ? rows.length : 100,
	});
	const query = (...pieces: ReturnType<typeof piece>[]): GraphReadAnswer => ({ kind: "query", readIndex: 0, bytes: 1, pieces });
	const tooLarge = (start: string): GraphReadAnswer => ({
		kind: "unprocessed",
		readIndex: 0,
		bytes: 0,
		code: "response_too_large",
		start: kb(start),
	});

	function merge(direction: "asc" | "desc", limit: number | undefined, ...answers: GraphReadAnswer[]) {
		const request: GraphStepRequest = {
			ops: [{ columns: [], query: { direction, ...(limit === undefined ? {} : { limit }) } }],
			reads: [{ readIndex: 0, op: 0, hashKey: kb("h"), interval: {} }],
		};
		const parts = answers.map((answer) => ({ request, result: { reads: [answer], partitions: [] } }));
		const { reads } = mergeGraphStep(parts as unknown as FokosPart<GraphStepRequest, GraphStepResponse>[]);
		expect(reads).toHaveLength(1);
		const [answer] = reads;
		return answer.kind === "query"
			? {
					rows: answer.pieces.flatMap(({ items }) => items.map(({ row }) => row[0])),
					scanned: answer.pieces.reduce((sum, { scannedCount }) => sum + scannedCount, 0),
				}
			: answer.kind;
	}

	it("puts the parts in the order of the query, and cuts them at its limit", () => {
		const [a, b, c] = [query(piece("a", ["a1", "a2"])), query(piece("b", ["b1", "b2"])), query(piece("c", ["c1"]))];
		expect(merge("asc", undefined, c, a, b)).toEqual({ rows: ["a1", "a2", "b1", "b2", "c1"], scanned: 5 });
		expect(merge("asc", 3, c, a, b)).toEqual({ rows: ["a1", "a2", "b1"], scanned: 3 });
		expect(merge("desc", 2, a, c, b)).toEqual({ rows: ["c1", "b1"], scanned: 2 });
	});

	it("counts the items that a filtered query read up to its last item", () => {
		const [a, b] = [query(piece("a", ["a1"], [40])), query(piece("b", ["b1", "b2"], [7, 90]))];
		expect(merge("asc", 1, a, b)).toEqual({ rows: ["a1"], scanned: 40 });
		expect(merge("asc", 2, a, b)).toEqual({ rows: ["a1", "b1"], scanned: 107 });
		expect(merge("asc", 4, a, b)).toEqual({ rows: ["a1", "b1", "b2"], scanned: 200 });
	});

	it("is unprocessed only when a part that does not fit is before the limit", () => {
		const a = query(piece("a", ["a1", "a2"]));
		expect(merge("asc", 2, tooLarge("b"), a)).toEqual({ rows: ["a1", "a2"], scanned: 2 });
		expect(merge("desc", 2, a, tooLarge("b"))).toBe("unprocessed");
		expect(merge("asc", 3, a, tooLarge("b"))).toBe("unprocessed");
		expect(merge("asc", undefined, a, tooLarge("b"))).toBe("unprocessed");
		expect(merge("asc", 2, tooLarge("a"), query(piece("b", ["b1", "b2"])))).toBe("unprocessed");
	});
});
