import { exports } from "cloudflare:workers";
import { describe, expect, it } from "vitest";

type Answer = Record<string, any>;

async function send(path: string, body: unknown, secret = "test-secret"): Promise<Response> {
	return await exports.default.fetch(`https://bridge.test/${path}`, {
		method: "POST",
		headers: { authorization: `Bearer ${secret}` },
		body: JSON.stringify(body),
	});
}

async function call(operation: string, body: unknown): Promise<Answer> {
	const response = await send(`v1/${operation}`, body);
	const answer = (await response.json()) as Answer;
	expect(response.status, JSON.stringify(answer)).toBe(200);
	return answer;
}

const key = (...text: string[]) => {
	const [hashKey, sortKey] = text.map((part) => new TextEncoder().encode(part).toBase64());
	return { hashKey, ...(sortKey === undefined ? {} : { sortKey }) };
};
const envelope = (item: object) => JSON.stringify({ i: item });
const program = (parts: object) =>
	JSON.stringify({ i: { condition: null, update: null, names: {}, values: {}, finished_item_sizing: false, ...parts } });
const path = (name: string) => ({ Path: [{ Attribute: name }] });
const exists = { Function: ["attribute_exists", [path("pk")]] };
const add = (name: string) => ({
	update: {
		key: { pk: { S: "a" } },
		actions: [{ Add: [path(name).Path, { Placeholder: "x" }] }],
		attribute_definitions: [],
		max_item_size_bytes: 409_600,
	},
	values: { x: { N: "1" } },
});
const write = { returnOld: true, returnNew: true };
const newTable = () => crypto.randomUUID();

describe("requests", () => {
	it("refuses a wrong secret, another protocol, and an unknown operation", async () => {
		expect((await send("v1/get", {}, "other")).status).toBe(401);
		expect((await send("v0/get", {})).status).toBe(400);
		expect((await send("v1/toString", {})).status).toBe(404);
		expect((await send("v1/get/x", {})).status).toBe(404);
	});

	it("gives the code of a FokosDB error", async () => {
		const response = await send("v1/get", { table: newTable(), ...key("k".repeat(2_049)) });
		expect(response.status).toBe(400);
		expect(await response.json()).toMatchObject({ error: { code: expect.any(String), retryable: false } });
	});
});

describe("write and get", () => {
	it("puts, reads, and deletes an item", async () => {
		const at = { table: newTable(), ...key("a", "1") };
		const [first, second] = [envelope({ n: { N: "1" } }), envelope({ n: { N: "2" } })];
		expect(await call("get", at)).toEqual({ item: null });
		expect(await call("write", { ...at, item: first, ...write })).toEqual({ result: "done", old: null, new: first });
		expect(await call("write", { ...at, item: second, ...write })).toEqual({ result: "done", old: first, new: second });
		expect(await call("get", at)).toEqual({ item: second });
		expect(await call("write", { ...at, ...write })).toEqual({ result: "done", old: second, new: null });
		expect(await call("write", { ...at, ...write })).toEqual({ result: "done", old: null, new: null });
		expect(await call("get", at)).toEqual({ item: null });
	});

	it("returns only what the request asks for", async () => {
		const at = { table: newTable(), ...key("a"), item: envelope({}) };
		await call("write", { ...at, returnOld: false, returnNew: false });
		expect(await call("write", { ...at, returnOld: false, returnNew: false })).toEqual({ result: "done", old: null, new: null });
	});

	it("writes nothing when the condition fails, and returns the item", async () => {
		const at = { table: newTable(), ...key("a"), program: program({ condition: exists }), returnOld: false, returnNew: false };
		const item = envelope({ pk: { S: "a" } });
		expect(await call("write", { ...at, item })).toEqual({ result: "condition_failed", old: null });
		expect(await call("get", at)).toEqual({ item: null });
		await call("write", { ...at, program: undefined, item });
		const absent = program({ condition: { Not: exists } });
		expect(await call("write", { ...at, program: absent })).toEqual({ result: "condition_failed", old: item });
		expect(await call("write", { ...at, item: envelope({ pk: { S: "a" }, n: { N: "1" } }) })).toMatchObject({ result: "done" });
	});

	it("runs an update, and reports a validation error", async () => {
		const at = { table: newTable(), ...key("a"), ...write };
		const item = envelope({ pk: { S: "a" }, s: { S: "text" } });
		await call("write", { ...at, item });
		expect(await call("write", { ...at, program: program(add("s")) })).toMatchObject({ result: "invalid", message: expect.any(String) });
		expect(await call("get", at)).toEqual({ item });
	});

	it("loses no update of one item", async () => {
		const at = { table: newTable(), ...key("a"), ...write };
		await Promise.all(Array.from({ length: 50 }, async () => await call("write", { ...at, program: program(add("n")) })));
		const { item } = await call("get", at);
		expect(JSON.parse(item)).toEqual({ i: { pk: { S: "a" }, n: { N: "50" } } });
	});
});

describe("query and scan", () => {
	const put = async (table: string, hashKey: string, sortKey: string, item: object = {}) =>
		await call("write", {
			table,
			...key(hashKey, sortKey),
			item: envelope({ s: { S: sortKey }, ...item }),
			returnOld: false,
			returnNew: false,
		});
	const names = ({ items }: Answer) => items.map((item: string) => JSON.parse(item).i.s.S);

	it("reads a range in the two directions, and tells if there are more items", async () => {
		const table = newTable();
		await Promise.all(["1", "2", "3", "4"].map(async (sortKey) => await put(table, "a", sortKey)));
		await put(table, "b", "5");
		const query = { table, hashKey: key("a").hashKey, forward: true, limit: null };
		const bound = (text: string, inclusive: boolean) => ({ value: key(text).hashKey, inclusive });

		const all = await call("query", query);
		expect([names(all), all.more]).toEqual([["1", "2", "3", "4"], false]);
		const range = await call("query", { ...query, lower: bound("1", false), upper: bound("4", true), forward: false });
		expect(names(range)).toEqual(["4", "3", "2"]);
		const three = await call("query", { ...query, limit: 3 });
		expect([names(three), three.more]).toEqual([["1", "2", "3"], true]);
		const four = await call("query", { ...query, limit: 4 });
		expect([names(four), four.more]).toEqual([["1", "2", "3", "4"], false]);
	});

	it("ends a page of large items before the limit", async () => {
		const table = newTable();
		const large = { t: { S: "x".repeat(900_000) } };
		await Promise.all(["1", "2", "3", "4", "5", "6"].map(async (sortKey) => await put(table, "a", sortKey, large)));
		const page = await call("query", { table, hashKey: key("a").hashKey, forward: true, limit: null });
		expect(page.more).toBe(true);
		expect(page.items.length).toBeLessThan(6);
	});

	it("scans each item one time, with a start key and with segments", async () => {
		const table = newTable();
		const wanted = Array.from({ length: 30 }, (_, i) => String(i).padStart(2, "0"));
		await Promise.all(wanted.map(async (name) => await put(table, name, name)));

		const scanAll = async (segment: object | null) => {
			const found: string[] = [];
			let start: object | null = null;
			for (;;) {
				const page = await call("scan", { table, start, segment, limit: 4 });
				found.push(...names(page));
				if (!page.more) return found;
				start = key(found.at(-1)!, found.at(-1)!);
			}
		};
		expect((await scanAll(null)).sort()).toEqual(wanted);

		const segments = await Promise.all([0, 1, 2].map(async (index) => await scanAll({ index, total: 3 })));
		expect(segments.flat().sort()).toEqual(wanted);
		const start = key(segments[0]![0]!, segments[0]![0]!);
		const inSegment = async (index: number) => (await call("in-segment", { table, start, segment: { index, total: 3 } })).inSegment;
		expect(await Promise.all([0, 1, 2].map(inSegment))).toEqual([true, false, false]);
	});
});

describe("cleanup", () => {
	it("lists the records of one catalog by age, and destroys a table with its record", async () => {
		const [catalog, table] = [newTable(), newTable()];
		const deleted = { table, accountId: "1", tableName: "users" };
		const at = { table, ...key("a") };
		await call("write", { ...at, item: envelope({}), returnOld: false, returnNew: false });
		await call("cleanup-add", { catalog, ...deleted });

		expect(await call("cleanup-list", { catalog, minAgeMs: 60_000 })).toEqual({ tables: [] });
		expect(await call("cleanup-list", { catalog: newTable(), minAgeMs: 0 })).toEqual({ tables: [] });
		expect(await call("cleanup-list", { catalog, minAgeMs: 0 })).toEqual({ tables: [deleted] });

		await call("destroy", { catalog, table });
		expect(await call("cleanup-list", { catalog, minAgeMs: 0 })).toEqual({ tables: [] });
		expect(await call("get", at)).toEqual({ item: null });
	});
});
