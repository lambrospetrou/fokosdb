import { describe, expect, it } from "vitest";
import { kb } from "../../test/partition-do/helpers.js";
import type { GraphLocalAnswer, GraphReadAnswer, GraphStepRequest, GraphStepResponse } from "../protocol/fokosdb/graph.js";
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
		kind: "failed",
		outcome: "unprocessed",
		readIndex: 0,
		bytes: 0,
		code: "response_too_large",
		start: kb(start),
	});

	function join(direction: "asc" | "desc", limit: number | undefined, ...answers: GraphReadAnswer[]): GraphReadAnswer {
		const request: GraphStepRequest = {
			ops: [{ name: "q", columns: [], query: { direction, ...(limit === undefined ? {} : { limit }) } }],
			reads: [{ readIndex: 0, op: 0, hashKey: kb("h"), interval: {} }],
		};
		const parts = answers.map((answer) => ({ request, result: { reads: [answer], local: [], partitions: [] } }));
		const { reads } = mergeGraphStep(parts as unknown as FokosPart<GraphStepRequest, GraphStepResponse>[]);
		expect(reads).toHaveLength(1);
		return reads[0];
	}

	function merge(...args: Parameters<typeof join>) {
		const answer = join(...args);
		return answer.kind === "query"
			? {
					rows: answer.pieces.flatMap(({ items }) => items.map(({ row }) => row[0])),
					scanned: answer.pieces.reduce((sum, { scannedCount }) => sum + scannedCount, 0),
				}
			: answer.kind === "failed" && answer.outcome;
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

	it("never loses the items of a part that another router joined with a part that does not fit", () => {
		// One router has the first and the last part, and the router above it has the part between them. That part fills the limit.
		const [a, b, c] = [query(piece("a", ["a1"])), query(piece("b", ["b1", "b2"])), query(piece("c", ["c1"]))];
		expect(merge("asc", 2, join("asc", 2, a, tooLarge("c")), b)).toBe("unprocessed");
		expect(merge("desc", 2, join("desc", 2, c, tooLarge("a")), b)).toBe("unprocessed");
		// The limit ends before the first part of the router.
		expect(merge("asc", 1, join("asc", 1, b, tooLarge("c")), a)).toEqual({ rows: ["a1"], scanned: 1 });
	});
});

describe("mergeGraphStep — the answers of the graph", () => {
	/** Joins two parts whose local answers are queries with no item and a lower bound of 512 bytes. */
	function mergeLocal(count: number) {
		const request: GraphStepRequest = { ops: [], reads: [] };
		const start = new Uint8Array(512) as ReturnType<typeof kb>;
		const local = Array.from(
			{ length: count },
			(_, i): GraphLocalAnswer => ({
				node: "n",
				element: 0,
				...(i === 0 ? {} : { parent: { local: i - 1 } }),
				kind: "query",
				bytes: 0,
				pieces: [{ start, items: [], scannedCount: 0 }],
			}),
		);
		const parts = [1, 2].map(() => ({ request, result: { reads: [], local, partitions: [] } }));
		return mergeGraphStep(parts as unknown as FokosPart<GraphStepRequest, GraphStepResponse>[]).local;
	}

	it("moves the parent of each answer with the answers of its part", () => {
		expect(mergeLocal(3).map(({ parent }) => parent)).toEqual([
			undefined,
			{ local: 0 },
			{ local: 1 },
			undefined,
			{ local: 3 },
			{ local: 4 },
		]);
	});

	it("drops the last answers when the fields of the answers are together above the limit", () => {
		// 60,000 answers have no bytes of values, and 40 MB of fields.
		const local = mergeLocal(30_000);
		expect(local.length).toBeGreaterThan(30_000);
		expect(local.length * (512 + 160)).toBeLessThanOrEqual(24 * 1024 * 1024);
	});
});
