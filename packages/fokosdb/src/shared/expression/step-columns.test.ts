import { runInDurableObject } from "cloudflare:test";
import { describe, expect, it } from "vitest";
import { testPartitionStub } from "../../../test/stub-helpers.js";
import { routingHashFor } from "../../../test/routing-hash.js";
import { kb } from "../../../test/partition-do/helpers.js";
import type { ConditionExpression, ExpressionValue, ProjectedWireRow, StepArray, StepColumn } from "../../protocol/fokosdb/expressions.js";
import type { DataKind } from "../../protocol/fokosdb/items.js";
import type { FokosDBPartitionDO } from "../../server/do-partition.js";
import { PartitionStore } from "../partition/partition-store.js";
import { EXPRESSION_LIMITS } from "./limits.js";
import { validateConditionExpression, validateProjectionExpression, validateStepColumns, validateUpdateExpression } from "./semantic.js";

const element = (path?: string): ExpressionValue => ({ ref: "element", ...(path === undefined ? {} : { path }) });
const data = (path?: string): ExpressionValue => ({ ref: "data", ...(path === undefined ? {} : { path }) });

/** Runs `read` over a store that holds one item, or no item when `item` is null. */
async function withItem<T>(
	item: { data: string | Uint8Array; kind: DataKind; ttlAt?: number } | null,
	read: (store: PartitionStore) => T,
): Promise<T> {
	const stub = testPartitionStub(`step-columns.${crypto.randomUUID()}`);
	return await runInDurableObject(stub, async (_instance: FokosDBPartitionDO, state: DurableObjectState) => {
		const store = new PartitionStore(state.storage);
		if (item !== null) {
			const { data, kind, ttlAt } = item;
			store.upsertItem({ routingHash: routingHashFor(kb("h")), hk: kb("h"), sk: kb("s"), data, kind, ttlAt: ttlAt ?? null, txOrderTs: 1 });
		}
		return read(store);
	});
}

const json = (value: unknown) => ({ data: JSON.stringify(value), kind: "json" as const });

const columnsOf = (item: Parameters<typeof withItem>[0], columns: StepColumn[]) =>
	withItem(item, (store) => store.getItemColumns(columns, routingHashFor(kb("h")), kb("h"), kb("s")).row?.projected);

function elementsOf(item: Parameters<typeof withItem>[0], array: StepArray, take = Infinity): Promise<ProjectedWireRow[]> {
	return withItem(item, (store) => {
		const rows: ProjectedWireRow[] = [];
		store.scanItemArray(array, routingHashFor(kb("h")), kb("h"), kb("s"), (row) => rows.push(row) < take);
		return rows;
	});
}

describe("the columns of a graph step read", () => {
	it.each([
		["an object", json({ a: 1 }), { json: '{"a":1}' }],
		["a json text scalar", json("text"), { json: '"text"' }],
		["a json number", json(5), { json: "5" }],
		["json null", json(null), { json: "null" }],
		["a text", { data: '{"a":1}', kind: "text" as const }, '{"a":1}'],
		["bytes", { data: new Uint8Array([0, 255]), kind: "bytes" as const }, new Uint8Array([0, 255])],
	])("gives the stored data of %s, with its kind", async (_name, item, expected) => {
		expect(await columnsOf(item, [{ storedData: true }])).toEqual([expected]);
	});

	it("gives values, the results of conditions, and no value when its condition is true", async () => {
		const flag: ConditionExpression = { op: "eq", args: [data("$.flag"), { val: true }] };
		const absent: ConditionExpression = { op: "eq", args: [data("$.absent"), { val: 1 }] };
		const overflow: ExpressionValue = { fn: "sqlite.abs", args: [data("$.min")] };
		const row = await columnsOf({ data: '{"flag":true,"k":"v","min":-9223372036854775808}', kind: "json", ttlAt: 5 }, [
			{ expr: data("$.k") },
			{ expr: data("$.k"), unless: flag },
			{ expr: data("$.k"), unless: absent },
			{ when: flag },
			{ when: absent },
			// The value does not run, so its error does not fail the read.
			{ expr: overflow, unless: flag },
			{ expr: { ref: "hashKey" } },
			{ expr: { ref: "sortKey" } },
			{ expr: { ref: "ttlAt" } },
			{ expr: { ref: "version" } },
		]);
		expect(row).toEqual(["v", undefined, "v", true, false, undefined, "h", "s", 5, 1]);
	});

	it("gives no row for an absent item", async () => {
		expect(await columnsOf(null, [{ storedData: true }, { when: { op: "not_exists", args: [{ ref: "data" }] } }])).toBeUndefined();
	});
});

describe("the elements of an array of an item", () => {
	const LIST = [{ id: "a", ok: true }, "text", '{"id":"no"}', 5, 1.5, true, false, null, ["x"], {}];
	const array = (columns: StepColumn[], extra: Partial<StepArray> = {}): StepArray => ({ path: "$.list", columns, ...extra });

	it("gives the value and the type of each element, in the order of the array", async () => {
		const rows = await elementsOf(
			json({ list: LIST, other: "o" }),
			array([{ expr: element() }, { expr: element("$.id") }, { expr: data("$.other") }]),
		);
		expect(rows).toEqual([
			[{ json: '{"id":"a","ok":true}' }, "a", "o"],
			["text", undefined, "o"],
			// A text that holds JSON stays a text, and has no path.
			['{"id":"no"}', undefined, "o"],
			[5, undefined, "o"],
			[1.5, undefined, "o"],
			[true, undefined, "o"],
			[false, undefined, "o"],
			[null, undefined, "o"],
			[{ json: '["x"]' }, undefined, "o"],
			[{ json: "{}" }, undefined, "o"],
		]);
	});

	it("reads the type of an element in a condition", async () => {
		const isTrue = (value: ExpressionValue): StepColumn => ({ when: { op: "eq", args: [value, { val: true }] } });
		const isOne = (value: ExpressionValue): StepColumn => ({ when: { op: "eq", args: [value, { val: 1 }] } });
		const rows = await elementsOf(
			json({ list: [true, 1, { ok: true }, { ok: 1 }] }),
			array([isTrue(element()), isOne(element()), isTrue(element("$.ok")), isOne(element("$.ok"))]),
		);
		expect(rows).toEqual([
			[true, false, false, false],
			[false, true, false, false],
			[false, false, true, false],
			[false, false, false, true],
		]);
	});

	it("keeps the order of a long array, and stops when the consumer has enough", async () => {
		const list = Array.from({ length: 300 }, (_, i) => `e${i}`);
		expect(await elementsOf(json({ list }), array([{ expr: element() }]))).toEqual(list.map((value) => [value]));
		expect(await elementsOf(json({ list }), array([{ expr: element() }]), 3)).toEqual([["e0"], ["e1"], ["e2"]]);
	});

	it("does not run a value of an element that its condition matches", async () => {
		const skip: ConditionExpression = { op: "exists", args: [{ ref: "element", path: "$.skip" }] };
		const rows = await elementsOf(
			{ data: '{"list":[{"skip":1,"n":-9223372036854775808},{"n":-4}]}', kind: "json" },
			array([{ when: skip }, { expr: { fn: "sqlite.abs", args: [element("$.n")] }, unless: skip }]),
		);
		expect(rows).toEqual([
			[true, undefined],
			[false, 4],
		]);
	});

	it.each([
		["an empty array", json({ list: [] })],
		["an object", json({ list: { a: 1 } })],
		["a scalar", json({ list: 5 })],
		["an absent path", json({})],
		["a text item", { data: '{"list":[1]}', kind: "text" as const }],
		["a bytes item", { data: new Uint8Array([1, 2]), kind: "bytes" as const }],
		["an absent item", null],
	])("gives no element for %s", async (_name, item) => {
		expect(await elementsOf(item, array([{ expr: element() }]))).toEqual([]);
	});

	it("gives no element when the condition over the item is true", async () => {
		const unless: ConditionExpression = { op: "exists", args: [{ ref: "data", path: "$.off" }] };
		expect(await elementsOf(json({ list: [1], off: 1 }), array([{ expr: element() }], { unless }))).toEqual([]);
		expect(await elementsOf(json({ list: [1] }), array([{ expr: element() }], { unless }))).toEqual([[1]]);
	});

	it("reads an array at a path with a quoted name and an index", async () => {
		const rows = await elementsOf(json({ deep: [{ "a.b": ["in"] }] }), { path: '$.deep[0]."a.b"', columns: [{ expr: element() }] });
		expect(rows).toEqual([["in"]]);
	});
});

describe("the validation of step columns", () => {
	it("refuses an element outside the elements of an array", () => {
		const outside = /element reference/;
		expect(() => validateStepColumns([{ expr: element("$.a") }])).toThrow(outside);
		expect(() => validateStepColumns([{ when: { op: "exists", args: [element("$.a")] } }])).toThrow(outside);
		expect(() => validateStepColumns([{ expr: element("$.a") }], { element: true })).not.toThrow();
		expect(() => validateProjectionExpression([{ expr: element("$.a"), as: "a" }])).toThrow(outside);
		expect(() => validateConditionExpression({ op: "exists", args: [element()] })).toThrow(outside);
		expect(() => validateUpdateExpression([{ action: "set", target: { ref: "data", path: "$.a" }, value: element() }])).toThrow(outside);
	});

	it("applies the limits to all the columns together", () => {
		const column = (i: number) => ({ expr: data(`$.p${i}`) });
		const columns = Array.from({ length: EXPRESSION_LIMITS.projectionEntries }, (_, i) => column(i));
		expect(() => validateStepColumns(columns)).not.toThrow();
		expect(() => validateStepColumns([...columns, column(-1)])).toThrow(/limit/);
		expect(() => validateStepColumns([])).toThrow(/at least one/);
	});

	it.each([
		["an unknown field", { expr: { val: 1 }, as: "a" }],
		["two kinds", { when: { op: "true" }, expr: { val: 1 } }],
		["a path that is not valid", { expr: { ref: "element", path: "a" } }],
		["no node", null],
	])("refuses a column with %s", (_name, column) => {
		expect(() => validateStepColumns([column], { element: true })).toThrow();
	});
});
