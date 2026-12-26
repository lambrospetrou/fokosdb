import fc from "fast-check";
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
		kind: "too_large",
		readIndex: 0,
		bytes: 0,
		limit: { limitItems: 100_000 },
		start: kb(start),
	});

	function join(direction: "asc" | "desc", limit: number | undefined, ...answers: GraphReadAnswer[]): GraphReadAnswer {
		const request: GraphStepRequest = {
			ops: [{ name: "q", columns: [], query: { direction, ...(limit === undefined ? {} : { limit }) } }],
			reads: [{ readIndex: 0, op: 0, hashKey: kb("h"), interval: {} }],
		};
		const parts = answers.map((answer) => ({ request, result: { reads: [answer], left: [], local: [], partitions: [] } }));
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

	it("is too large only when a part that does not fit is before the limit", () => {
		const a = query(piece("a", ["a1", "a2"]));
		expect(merge("asc", 2, tooLarge("b"), a)).toEqual({ rows: ["a1", "a2"], scanned: 2 });
		expect(merge("desc", 2, a, tooLarge("b"))).toBe("too_large");
		expect(merge("asc", 3, a, tooLarge("b"))).toBe("too_large");
		expect(merge("asc", undefined, a, tooLarge("b"))).toBe("too_large");
		expect(merge("asc", 2, tooLarge("a"), query(piece("b", ["b1", "b2"])))).toBe("too_large");
	});

	it("keeps the items before a part that does not fit, for a router that has the part between them", () => {
		// One router has the first and the last part, and the router above it has the part between them.
		const [a, b, c] = [query(piece("a", ["a1"])), query(piece("b", ["b1", "b2"])), query(piece("c", ["c1"]))];
		expect(merge("asc", 3, join("asc", 3, a, tooLarge("c")), b)).toEqual({ rows: ["a1", "b1", "b2"], scanned: 3 });
		expect(merge("asc", 2, join("asc", 2, tooLarge("c"), a), b)).toEqual({ rows: ["a1", "b1"], scanned: 2 });
		expect(merge("desc", 2, join("desc", 2, c, tooLarge("a")), b)).toEqual({ rows: ["c1", "b1"], scanned: 2 });
		expect(merge("asc", 1, join("asc", 1, b, tooLarge("c")), a)).toEqual({ rows: ["a1"], scanned: 1 });
		// The parts before the one that does not fit do not hold the limit.
		expect(merge("asc", 4, join("asc", 4, a, tooLarge("c")), b)).toBe("too_large");
		expect(merge("asc", 2, join("asc", 2, tooLarge("a"), c), b)).toBe("too_large");
		// The same rule applies after more than one router.
		const inner = join("asc", 3, join("asc", 3, a, tooLarge("d")), c);
		expect(merge("asc", 3, inner, b)).toEqual({ rows: ["a1", "b1", "b2"], scanned: 3 });
	});

	it("gives the same answer for each way to divide the parts over routers", () => {
		// Each part has a number of items, or it does not fit. `router` is the inner router that joins it.
		const arbPart = fc.record({ items: fc.option(fc.integer({ min: 0, max: 3 }), { freq: 3 }), router: fc.integer({ min: 0, max: 2 }) });
		fc.assert(
			fc.property(
				fc.array(arbPart, { minLength: 2, maxLength: 8 }),
				fc.constantFrom("asc" as const, "desc" as const),
				fc.option(fc.integer({ min: 1, max: 8 }), { nil: undefined }),
				(parts, direction, limit) => {
					const answers = parts.map(({ items }, i) =>
						items === null
							? tooLarge(`p${i}`)
							: query(
									piece(
										`p${i}`,
										Array.from({ length: items }, (_, n) => `${i}.${n}`),
									),
								),
					);
					const routers = Map.groupBy(answers, (_, i) => parts[i].router);
					const joined = [...routers.values()].map((group) => (group.length === 1 ? group[0] : join(direction, limit, ...group)));
					expect(merge(direction, limit, ...joined)).toEqual(merge(direction, limit, ...answers));
				},
			),
			{ numRuns: 2_000 },
		);
	});

	it("keeps the items before a part that makes the join too large", () => {
		const large = (start: string, name: string): GraphReadAnswer => ({
			kind: "query",
			readIndex: 0,
			bytes: 14 * 1024 * 1024,
			pieces: [{ start: kb(start), items: [{ row: [name.padEnd(7 * 1024 * 1024)] }], scannedCount: 1 }],
		});
		const names = (answer: GraphReadAnswer) =>
			answer.kind === "query" && answer.pieces.flatMap(({ items }) => items.map(({ row }) => (row[0] as string).trim()));
		const inner = join("asc", 2, large("a", "a1"), large("c", "c1"));
		expect(inner.kind).toBe("too_large");
		expect(names(join("asc", 2, inner, query(piece("b", ["b1"]))))).toEqual(["a1", "b1"]);
	});
});

describe("mergeGraphStep — the reads that do not fit", () => {
	const MB = 1024 * 1024;
	type Part = { reads: GraphReadAnswer[]; left?: number[]; local?: GraphLocalAnswer[] };
	const get = (readIndex: number, mb: number): GraphReadAnswer => ({ kind: "get", readIndex, bytes: mb * MB, partitionIndex: 0, row: [] });
	const part = (readIndex: number, mb: number, start: string): GraphReadAnswer => ({
		kind: "query",
		readIndex,
		bytes: mb * MB,
		pieces: [{ start: kb(start), items: [{ row: ["x".repeat((mb * MB) / 2)] }], scannedCount: 1 }],
	});
	const local: GraphLocalAnswer = { node: "n", element: 0, kind: "get", bytes: 1, partitionIndex: 0 };

	function merge(...parts: Part[]) {
		const request: GraphStepRequest = {
			ops: [{ name: "q", columns: [], query: { direction: "asc" } }],
			reads: [0, 1, 2].map((readIndex) => ({ readIndex, op: 0, hashKey: kb("h"), interval: {} })),
		};
		const answers = parts.map((part) => ({ request, result: { left: [], local: [], partitions: [], ...part } }));
		const { reads, left, local } = mergeGraphStep(answers as unknown as FokosPart<GraphStepRequest, GraphStepResponse>[]);
		return { reads: reads.map(({ readIndex, kind }) => [readIndex, kind]), left, local: local.length };
	}

	it("leaves a read that does not fit after the other ones, and gives no answer of the graph", () => {
		expect(merge({ reads: [get(1, 10), get(2, 4)] }, { reads: [get(0, 16)], local: [local] })).toEqual({
			reads: [
				[0, "get"],
				[2, "get"],
			],
			left: [1],
			local: 0,
		});
		expect(merge({ reads: [get(0, 1)] }, { reads: [get(1, 1)], local: [local] })).toMatchObject({ left: [], local: 1 });
	});

	it("leaves the whole query when a part of it did not run", () => {
		expect(merge({ reads: [get(0, 1)], left: [1] }, { reads: [part(1, 1, "a")] }, { reads: [], left: [1] })).toEqual({
			reads: [[0, "get"]],
			left: [1],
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
			left: [],
			local: 0,
		});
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
		const parts = [1, 2].map(() => ({ request, result: { reads: [], left: [], local, partitions: [] } }));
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
