/** The items and the random graphs of the property-based tests of graphGetItems. */
import fc from "fast-check";
import type { FokosDB, GraphOp, SortKeyCondition } from "../../src/client/index.js";
import { data, element, splitOverRange, waitForSplit } from "../graph-helpers.js";

export const HASH_KEYS = ["h0", "h1", "h2", "h3", "h4"];
export const SORT_KEYS = Array.from({ length: 24 }, (_, i) => `s${String(i).padStart(2, "0")}`);
export const HOT = HASH_KEYS[0];

/** An item names other items, and some of its names are absent, null, or of an item that does not exist. */
function itemData(h: number, s: number): Record<string, unknown> {
	const at = h * SORT_KEYS.length + s;
	const target = (n: number) => ({
		hk: (at + n) % 3 === 0 ? HOT : HASH_KEYS[(at * n + s) % HASH_KEYS.length],
		sk: SORT_KEYS[(at * 7 + n * 5) % SORT_KEYS.length],
		prefix: ["", "s", "s0", "s1"][(at + n) % 4],
	});
	return {
		n: s,
		...(at % 11 === 3 ? {} : { hk: at % 2 === 0 ? HASH_KEYS[h] : target(1).hk }),
		sk: at % 13 === 5 ? null : at % 17 === 7 ? "absent" : target(2).sk,
		prefix: target(1).prefix,
		...(at % 7 === 6 ? {} : { list: Array.from({ length: at % 9 }, (_, i) => (i === 3 ? {} : target(i + 1))) }),
	};
}

/** An operation that does not run hides the operations after it, so the graphs rarely have one. */
const arbRarely = fc.integer({ min: 0, max: 7 }).map((n) => n === 7);

/** The choices of one operation. Each number selects from the candidates that the graph has at that operation. */
const arbOp = fc.record({
	kind: fc.oneof(
		{ weight: 3, arbitrary: fc.constant("get" as const) },
		{ weight: 3, arbitrary: fc.constant("query" as const) },
		{ weight: 3, arbitrary: fc.constant("forEachArray" as const) },
		{ weight: 6, arbitrary: fc.constant("forEachList" as const) },
		{ weight: 1, arbitrary: fc.constant("transactGet" as const) },
	),
	parent: fc.nat(),
	other: fc.nat(),
	literalHash: arbRarely.chain((literal) => (literal ? fc.constantFrom(...HASH_KEYS) : fc.constant(undefined))),
	bounds: fc.tuple(fc.constantFrom(...SORT_KEYS), fc.constantFrom(...SORT_KEYS)),
	condition: fc.constantFrom("none", "eq", "gte", "lt", "between", "begins_with", "range"),
	limit: fc.option(fc.integer({ min: 1, max: 30 }), { nil: undefined, freq: 1 }),
	forward: fc.boolean(),
	filter: arbRarely,
	query: arbRarely,
	skipIf: arbRarely,
	skipElement: arbRarely,
	include: fc.boolean(),
	projected: fc.boolean(),
});
export type OpChoice = typeof arbOp extends fc.Arbitrary<infer T> ? T : never;

export function graphOf(choices: readonly OpChoice[]): Record<string, GraphOp> {
	const ops: Record<string, GraphOp> = {};
	/** One of the last names, so that the graph has long chains. */
	const recent = (names: readonly string[], n: number) => names[names.length - 1 - (n % Math.min(names.length, 2))];
	// A value comes from the item of a get, and the elements of a list from a query or from a forEach of gets.
	const gets: string[] = [];
	const lists: string[] = [];
	choices.forEach((choice, i) => {
		const { parent, other, bounds, projected } = choice;
		const name = `op${i}`;
		const from = gets.length === 0 ? undefined : recent(gets, parent);
		const value = (path: string) => ({ from: from!, path });
		const hashKey = from === undefined || choice.literalHash !== undefined ? (choice.literalHash ?? HOT) : value("$.hk");
		const sortKey = from === undefined ? bounds[0] : value("$.sk");
		const shape = {
			...(choice.include ? {} : { includeInResult: false }),
			...(choice.skipIf && gets.length > 0
				? { skipIf: { from: gets[other % gets.length], condition: { op: "gte", args: [data("$.n"), { val: 18 }] } as const } }
				: {}),
		};
		const read = projected ? { projection: [{ expr: data("$.n"), as: "n" }] } : {};
		const queryFields = {
			...read,
			...(choice.limit === undefined ? {} : { limit: choice.limit }),
			...(choice.filter ? { filter: { op: "lt", args: [data("$.n"), { val: 16 }] } as const } : {}),
			scanIndexForward: choice.forward,
		};
		const conditionOf = <V>(low: V, prefix: V): { sortKeyCondition?: object } => {
			const [, upper] = bounds;
			switch (choice.condition) {
				case "none":
					return {};
				case "eq":
				case "gte":
				case "lt":
					return { sortKeyCondition: { op: choice.condition, value: low } };
				case "between":
					return { sortKeyCondition: { op: "between", lower: low, upper } };
				case "begins_with":
					return { sortKeyCondition: { op: "begins_with", prefix } };
				case "range":
					return { sortKeyCondition: { op: "range", lower: { value: low, inclusive: false } } };
			}
		};
		const forEach = (elements: { from: string; path?: string }, hk: object, sk: object, prefix: object): GraphOp => ({
			...shape,
			op: "forEach",
			...elements,
			...(choice.skipElement ? { skipElementIf: { op: "eq", args: [sk, { val: "s05" }] } as never } : {}),
			do: (choice.query
				? { op: "query", hashKey: { expr: hk }, ...conditionOf({ expr: sk }, { expr: prefix }), ...queryFields }
				: { op: "get", hashKey: { expr: hk }, sortKey: { expr: sk }, ...read }) as never,
		});
		if (choice.kind === "query") {
			const { sortKeyCondition } = conditionOf<unknown>(sortKey, from === undefined ? bounds[1].slice(0, 2) : value("$.prefix")) as {
				sortKeyCondition?: SortKeyCondition;
			};
			ops[name] = { ...shape, op: "query", hashKey, ...(sortKeyCondition ? { sortKeyCondition } : {}), ...queryFields };
			lists.push(name);
		} else if (choice.kind === "forEachArray" && from !== undefined) {
			ops[name] = forEach({ from, path: "$.list" }, element("$.hk"), element("$.sk"), element("$.prefix"));
		} else if (choice.kind === "forEachList" && lists.length > 0) {
			const list = recent(lists, other);
			// The key of the item itself stays in its partition, and the key that it names can leave it.
			ops[name] = forEach({ from: list }, parent % 2 === 0 ? { ref: "hashKey" } : data("$.hk"), data("$.sk"), data("$.prefix"));
		} else if (choice.kind === "transactGet") {
			ops[name] = { ...shape, op: "transactGet", items: [{ hashKey, sortKey }] };
			return;
		} else {
			ops[name] = { ...shape, op: "get", hashKey, sortKey, ...read };
			gets.push(name);
			return;
		}
		if (ops[name].op === "forEach" && !choice.query) {
			lists.push(name);
		}
	});
	return ops;
}

/** The items that the graphs read. */
export const graphItems = () =>
	HASH_KEYS.flatMap((hashKey, h) =>
		SORT_KEYS.map((sortKey, s) => ({ operation: "put" as const, hashKey, sortKey, data: itemData(h, s) as never })),
	);

/** Puts `HOT` in a range tree with more than one partition, and the other hash keys in a split hash tree. */
export async function splitGraphTable(db: FokosDB): Promise<void> {
	await splitOverRange(db, HOT, [SORT_KEYS.at(-1)!]);
	await db.admin.repartition({ kind: "hash_split", target: { partitionLogicalName: "h.0" } });
	await Promise.all(HASH_KEYS.slice(1).map((hashKey) => waitForSplit(db, { hashKey })));
}

export const arbGraph = fc.array(arbOp, { minLength: 1, maxLength: 9 });
