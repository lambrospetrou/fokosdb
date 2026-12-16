import { runInDurableObject } from "cloudflare:test";
import { beforeAll, describe, expect, it } from "vitest";
import type { FokosDBPartitionDO } from "../../server/do-partition.js";
import { testPartitionStub } from "../../../test/stub-helpers.js";
import type { JsonValue } from "../../protocol/fokosdb/json.js";
import { KeyCodec } from "../../sharding/key-codec.js";
import { PartitionStore } from "../partition/partition-store.js";
import type { DataKind } from "../../protocol/fokosdb/items.js";
import { compileConditionExpression } from "./compiler.js";
import { evaluateConditionPlan } from "./runtime.js";
import type { ConditionExpression, UpdateExpression } from "../../protocol/fokosdb/expressions.js";
import { routingHashFor } from "../../../test/routing-hash.js";

/** The routingHash of a hash key, as the partition stores it. */
const P = (hk: Parameters<typeof routingHashFor>[0]) => routingHashFor(hk);

/**
 * The showcase suite for condition expressions. Every case here is a happy-path example of how a
 * user writes a condition, evaluated against real items inside a real FokosDBPartitionDO. The suite has no
 * error cases on purpose: it is the single place to read to learn what the feature can express.
 */

type ShowcaseItem = {
	hashKey: string | Uint8Array;
	sortKey?: string | Uint8Array;
	data: string | Uint8Array | JsonValue;
	kind: DataKind;
	ttl?: number;
};

/** Base64 for a byte literal, the wire form of a `b64` value node. */
const bytes = (...values: number[]) => new Uint8Array(values).toBase64();

// A shipped order under a text hash key and a text sort key, with a TTL and deeply nested data.
const shippedOrder: ShowcaseItem = {
	hashKey: "customer#acme",
	sortKey: "order#2024-05-01",
	kind: "json",
	ttl: 2_000_000_000,
	data: {
		status: "shipped",
		quantity: 3,
		total: 149.5,
		currency: "EUR",
		balanceDelta: -12.5,
		discount: null,
		tags: ["priority", "gift"],
		contact: { email: "  Ops@ACME.example  ", country: "de" },
		shipping: { address: { city: "Berlin", zip: "10115" }, weightKg: 2.5 },
		history: [
			{ code: "created", at: 1 },
			{ code: "shipped", at: 2 },
		],
	},
};

// A second order under the same hash key, without a TTL. It shows how the same condition selects
// one order and rejects the other.
const pendingOrder: ShowcaseItem = {
	hashKey: "customer#acme",
	sortKey: "order#2024-06-15",
	kind: "json",
	data: {
		status: "pending",
		quantity: 1,
		total: 20,
		currency: "USD",
		tags: ["backorder"],
		contact: { email: "sales@globex.example", country: "us" },
		shipping: { address: { city: "Austin", zip: "73301" }, weightKg: 0.4 },
		history: [{ code: "created", at: 5 }],
	},
};

// Plain text data under a text hash key, with no sort key.
const note: ShowcaseItem = { hashKey: "customer#globex", kind: "text", data: "free-form note" };

// Binary hash key, binary sort key, and binary data — the same operators work on all three.
const binaryItem: ShowcaseItem = {
	hashKey: new Uint8Array([0x01, 0x0a]),
	sortKey: new Uint8Array([0x61, 0x62]),
	kind: "bytes",
	data: new Uint8Array([0xde, 0xad, 0xbe, 0xef]),
};

// An item whose JSON field holds a string that looks like a number or a boolean.
const stringLiteralItem: ShowcaseItem = {
	hashKey: "customer#acme",
	sortKey: "order#string-literal",
	kind: "json",
	data: { code: "5", enabled: "true" },
};

const partition = testPartitionStub(`expression-showcase.${crypto.randomUUID()}`);

beforeAll(async () => {
	await runInDurableObject(partition, (_instance: FokosDBPartitionDO, state: DurableObjectState) => {
		const store = new PartitionStore(state.storage);
		for (const item of [shippedOrder, pendingOrder, note, binaryItem, stringLiteralItem]) {
			store.upsertItem({
				routingHash: P(KeyCodec.encode(item.hashKey)),
				hk: KeyCodec.encode(item.hashKey),
				sk: KeyCodec.encodeOptional(item.sortKey),
				data: item.kind === "json" ? JSON.stringify(item.data) : (item.data as string | Uint8Array),
				kind: item.kind,
				ttlAt: item.ttl ?? null,
				txOrderTs: 1,
			});
		}
	});
});

/** Compiles the condition and evaluates it against one seeded item, exactly as a write path does. */
async function evaluate(item: ShowcaseItem, condition: ConditionExpression): Promise<boolean> {
	return await runInDurableObject(partition, (_instance: FokosDBPartitionDO, state: DurableObjectState) => {
		const result = evaluateConditionPlan(
			state.storage,
			compileConditionExpression(condition),
			KeyCodec.encode(item.hashKey),
			KeyCodec.encodeOptional(item.sortKey),
			P(KeyCodec.encode(item.hashKey)),
		);
		return result.conditionOk;
	});
}

type ShowcaseCase = {
	name: string;
	item: ShowcaseItem;
	condition: ConditionExpression;
	/** Defaults to true; only the contrast cases set it to false. */
	expected?: boolean;
};

function showcase(cases: readonly ShowcaseCase[]): void {
	it.each(cases)("$name", async ({ item, condition, expected = true }) => {
		expect(await evaluate(item, condition)).toBe(expected);
	});
}

describe("expression showcase: comparison operators", () => {
	showcase([
		{ name: "eq on the hash key", item: shippedOrder, condition: { op: "eq", args: [{ ref: "hashKey" }, { val: "customer#acme" }] } },
		{ name: "eq on the sort key", item: shippedOrder, condition: { op: "eq", args: [{ ref: "sortKey" }, { val: "order#2024-05-01" }] } },
		{
			name: "eq on a nested field",
			item: shippedOrder,
			condition: { op: "eq", args: [{ ref: "data", path: "$.shipping.address.city" }, { val: "Berlin" }] },
		},
		{
			name: "ne on a nested field",
			item: shippedOrder,
			condition: { op: "ne", args: [{ ref: "data", path: "$.status" }, { val: "cancelled" }] },
		},
		{
			name: "lt on a nested number",
			item: shippedOrder,
			condition: { op: "lt", args: [{ ref: "data", path: "$.shipping.weightKg" }, { val: 5 }] },
		},
		{
			name: "lte on a nested number",
			item: shippedOrder,
			condition: { op: "lte", args: [{ ref: "data", path: "$.quantity" }, { val: 3 }] },
		},
		{ name: "gt on a nested number", item: shippedOrder, condition: { op: "gt", args: [{ ref: "data", path: "$.total" }, { val: 100 }] } },
		{ name: "gte on the item version", item: shippedOrder, condition: { op: "gte", args: [{ ref: "version" }, { val: 1 }] } },
		{
			name: "between on a nested number",
			item: shippedOrder,
			condition: { op: "between", args: [{ ref: "data", path: "$.total" }, { val: 100 }, { val: 200 }] },
		},
		{
			name: "in on a nested field",
			item: shippedOrder,
			condition: { op: "in", args: [{ ref: "data", path: "$.currency" }, { val: "EUR" }, { val: "USD" }] },
		},
		{
			name: "in on the sort key",
			item: pendingOrder,
			condition: { op: "in", args: [{ ref: "sortKey" }, { val: "order#2024-05-01" }, { val: "order#2024-06-15" }] },
		},
		{
			name: "eq rejects the other order",
			item: pendingOrder,
			condition: { op: "eq", args: [{ ref: "data", path: "$.status" }, { val: "shipped" }] },
			expected: false,
		},
		{
			name: "eq on a string that looks like a number",
			item: stringLiteralItem,
			condition: { op: "eq", args: [{ ref: "data", path: "$.code" }, { val: "5" }] },
		},
		{
			name: "eq on a string that looks like a number does not match a real number",
			item: stringLiteralItem,
			condition: { op: "eq", args: [{ ref: "data", path: "$.code" }, { val: 5 }] },
			expected: false,
		},
		{
			name: "eq on a string that looks like a boolean",
			item: stringLiteralItem,
			condition: { op: "eq", args: [{ ref: "data", path: "$.enabled" }, { val: "true" }] },
		},
		{
			name: "eq on a string that looks like a boolean does not match a real boolean",
			item: stringLiteralItem,
			condition: { op: "eq", args: [{ ref: "data", path: "$.enabled" }, { val: true }] },
			expected: false,
		},
	]);
});

describe("expression showcase: existence and logical operators", () => {
	showcase([
		{ name: "exists on the TTL", item: shippedOrder, condition: { op: "exists", args: [{ ref: "ttlAt" }] } },
		{ name: "not_exists on an absent TTL", item: pendingOrder, condition: { op: "not_exists", args: [{ ref: "ttlAt" }] } },
		{ name: "not_exists on an absent sort key", item: note, condition: { op: "not_exists", args: [{ ref: "sortKey" }] } },
		{
			name: "exists on a nested field",
			item: shippedOrder,
			condition: { op: "exists", args: [{ ref: "data", path: "$.shipping.address.city" }] },
		},
		{
			name: "not_exists on an absent nested field",
			item: shippedOrder,
			condition: { op: "not_exists", args: [{ ref: "data", path: "$.coupon" }] },
		},
		{
			name: "and over two nested fields",
			item: shippedOrder,
			condition: {
				op: "and",
				args: [
					{ op: "eq", args: [{ ref: "data", path: "$.status" }, { val: "shipped" }] },
					{ op: "gt", args: [{ ref: "data", path: "$.total" }, { val: 100 }] },
				],
			},
		},
		{
			name: "or over two states",
			item: pendingOrder,
			condition: {
				op: "or",
				args: [
					{ op: "eq", args: [{ ref: "data", path: "$.status" }, { val: "pending" }] },
					{ op: "eq", args: [{ ref: "data", path: "$.status" }, { val: "shipped" }] },
				],
			},
		},
		{
			name: "and over a list with one condition",
			item: shippedOrder,
			condition: { op: "and", args: [{ op: "eq", args: [{ ref: "data", path: "$.status" }, { val: "shipped" }] }] },
		},
		{ name: "and over an empty list passes", item: shippedOrder, condition: { op: "and", args: [] } },
		{ name: "or over an empty list fails", item: shippedOrder, condition: { op: "or", args: [] }, expected: false },
		{
			name: "in with no choices fails",
			item: shippedOrder,
			condition: { op: "in", args: [{ ref: "data", path: "$.status" }] },
			expected: false,
		},
		{
			name: "not around a comparison",
			item: shippedOrder,
			condition: { op: "not", args: [{ op: "eq", args: [{ ref: "data", path: "$.status" }, { val: "cancelled" }] }] },
		},
	]);
});

describe("expression showcase: prefix, containment, size, and type", () => {
	showcase([
		{
			name: "begins_with on the sort key",
			item: shippedOrder,
			condition: { op: "begins_with", args: [{ ref: "sortKey" }, { val: "order#2024-05" }] },
		},
		{
			name: "begins_with on a nested field",
			item: shippedOrder,
			condition: { op: "begins_with", args: [{ ref: "data", path: "$.status" }, { val: "ship" }] },
		},
		{ name: "begins_with on text data", item: note, condition: { op: "begins_with", args: [{ ref: "data" }, { val: "free-form" }] } },
		{
			name: "contains a substring of a nested field",
			item: shippedOrder,
			condition: { op: "contains", args: [{ ref: "data", path: "$.contact.email" }, { val: "ACME" }] },
		},
		{
			name: "contains an element of a nested array",
			item: shippedOrder,
			condition: { op: "contains", args: [{ ref: "data", path: "$.tags" }, { val: "priority" }] },
		},
		{ name: "contains a substring of text data", item: note, condition: { op: "contains", args: [{ ref: "data" }, { val: "note" }] } },
		{
			name: "size counts array elements",
			item: shippedOrder,
			condition: { op: "eq", args: [{ fn: "size", args: [{ ref: "data", path: "$.tags" }] }, { val: 2 }] },
		},
		{
			name: "size counts object members",
			item: shippedOrder,
			condition: { op: "eq", args: [{ fn: "size", args: [{ ref: "data", path: "$.shipping.address" }] }, { val: 2 }] },
		},
		{
			name: "size counts text bytes",
			item: shippedOrder,
			condition: { op: "eq", args: [{ fn: "size", args: [{ ref: "data", path: "$.status" }] }, { val: 7 }] },
		},
		{
			name: "size counts text data bytes",
			item: note,
			condition: { op: "eq", args: [{ fn: "size", args: [{ ref: "data" }] }, { val: 14 }] },
		},
		{
			name: "attribute_type of a number",
			item: shippedOrder,
			condition: { op: "eq", args: [{ fn: "attribute_type", args: [{ ref: "data", path: "$.total" }] }, { val: "number" }] },
		},
		{
			name: "attribute_type of an array",
			item: shippedOrder,
			condition: { op: "eq", args: [{ fn: "attribute_type", args: [{ ref: "data", path: "$.tags" }] }, { val: "array" }] },
		},
		{
			name: "attribute_type of JSON null",
			item: shippedOrder,
			condition: { op: "eq", args: [{ fn: "attribute_type", args: [{ ref: "data", path: "$.discount" }] }, { val: "null" }] },
		},
		{
			name: "attribute_type of an absent field",
			item: shippedOrder,
			condition: { op: "eq", args: [{ fn: "attribute_type", args: [{ ref: "data", path: "$.coupon" }] }, { val: "missing" }] },
		},
		{
			name: "attribute_type of text data",
			item: note,
			condition: { op: "eq", args: [{ fn: "attribute_type", args: [{ ref: "data" }] }, { val: "text" }] },
		},
	]);
});

describe("expression showcase: text keys and byte keys", () => {
	showcase([
		{
			name: "a text hash key reports the text type",
			item: shippedOrder,
			condition: { op: "eq", args: [{ fn: "attribute_type", args: [{ ref: "hashKey" }] }, { val: "text" }] },
		},
		{
			name: "a byte hash key reports the bytes type",
			item: binaryItem,
			condition: { op: "eq", args: [{ fn: "attribute_type", args: [{ ref: "hashKey" }] }, { val: "bytes" }] },
		},
		{ name: "eq on a byte hash key", item: binaryItem, condition: { op: "eq", args: [{ ref: "hashKey" }, { b64: bytes(0x01, 0x0a) }] } },
		{ name: "eq on a byte sort key", item: binaryItem, condition: { op: "eq", args: [{ ref: "sortKey" }, { b64: bytes(0x61, 0x62) }] } },
		{
			name: "begins_with on a byte sort key",
			item: binaryItem,
			condition: { op: "begins_with", args: [{ ref: "sortKey" }, { b64: bytes(0x61) }] },
		},
		{
			name: "contains on a byte sort key",
			item: binaryItem,
			condition: { op: "contains", args: [{ ref: "sortKey" }, { b64: bytes(0x62) }] },
		},
		{
			name: "between on a byte sort key",
			item: binaryItem,
			condition: { op: "between", args: [{ ref: "sortKey" }, { b64: bytes(0x61) }, { b64: bytes(0x7a) }] },
		},
		{ name: "eq on byte data", item: binaryItem, condition: { op: "eq", args: [{ ref: "data" }, { b64: bytes(0xde, 0xad, 0xbe, 0xef) }] } },
		{
			name: "size counts data bytes",
			item: binaryItem,
			condition: { op: "eq", args: [{ fn: "size", args: [{ ref: "data" }] }, { val: 4 }] },
		},
		{
			name: "a byte literal never matches a text key",
			item: shippedOrder,
			condition: { op: "eq", args: [{ ref: "sortKey" }, { b64: bytes(0x61, 0x62) }] },
			expected: false,
		},
	]);
});

describe("expression showcase: SQLite scalar functions", () => {
	showcase([
		{
			name: "lower and trim normalize a nested email",
			item: shippedOrder,
			condition: {
				op: "eq",
				args: [
					{ fn: "sqlite.lower", args: [{ fn: "sqlite.trim", args: [{ ref: "data", path: "$.contact.email" }] }] },
					{ val: "ops@acme.example" },
				],
			},
		},
		{
			name: "upper on a nested field",
			item: shippedOrder,
			condition: { op: "eq", args: [{ fn: "sqlite.upper", args: [{ ref: "data", path: "$.contact.country" }] }, { val: "DE" }] },
		},
		{
			name: "upper on text data",
			item: note,
			condition: { op: "eq", args: [{ fn: "sqlite.upper", args: [{ ref: "data" }] }, { val: "FREE-FORM NOTE" }] },
		},
		{
			name: "length of a nested field",
			item: shippedOrder,
			condition: { op: "eq", args: [{ fn: "sqlite.length", args: [{ ref: "data", path: "$.status" }] }, { val: 7 }] },
		},
		{
			name: "substr of a nested field",
			item: shippedOrder,
			condition: {
				op: "eq",
				args: [{ fn: "sqlite.substr", args: [{ ref: "data", path: "$.status" }, { val: 1 }, { val: 4 }] }, { val: "ship" }],
			},
		},
		{
			name: "instr locates a substring",
			item: shippedOrder,
			condition: { op: "eq", args: [{ fn: "sqlite.instr", args: [{ ref: "data", path: "$.status" }, { val: "ship" }] }, { val: 1 }] },
		},
		{
			name: "replace rewrites a nested field",
			item: shippedOrder,
			condition: {
				op: "eq",
				args: [
					{ fn: "sqlite.replace", args: [{ ref: "data", path: "$.shipping.address.city" }, { val: "Berlin" }, { val: "BER" }] },
					{ val: "BER" },
				],
			},
		},
		{
			name: "concat joins two nested fields",
			item: shippedOrder,
			condition: {
				op: "eq",
				args: [
					{ fn: "sqlite.concat", args: [{ ref: "data", path: "$.contact.country" }, { val: "-" }, { ref: "data", path: "$.currency" }] },
					{ val: "de-EUR" },
				],
			},
		},
		{
			name: "abs of a negative nested number",
			item: shippedOrder,
			condition: { op: "eq", args: [{ fn: "sqlite.abs", args: [{ ref: "data", path: "$.balanceDelta" }] }, { val: 12.5 }] },
		},
		{
			name: "round of a nested number",
			item: shippedOrder,
			condition: { op: "eq", args: [{ fn: "sqlite.round", args: [{ ref: "data", path: "$.total" }] }, { val: 150 }] },
		},
		{
			name: "ceil of a nested number",
			item: shippedOrder,
			condition: { op: "eq", args: [{ fn: "sqlite.ceil", args: [{ ref: "data", path: "$.shipping.weightKg" }] }, { val: 3 }] },
		},
		{
			name: "mod of a nested number",
			item: shippedOrder,
			condition: { op: "eq", args: [{ fn: "sqlite.mod", args: [{ ref: "data", path: "$.quantity" }, { val: 2 }] }, { val: 1 }] },
		},
		{
			name: "coalesce supplies a default for an absent field",
			item: shippedOrder,
			condition: {
				op: "eq",
				args: [{ fn: "sqlite.coalesce", args: [{ ref: "data", path: "$.coupon" }, { val: "none" }] }, { val: "none" }],
			},
		},
		{
			name: "ifnull supplies a default for JSON null",
			item: shippedOrder,
			condition: { op: "eq", args: [{ fn: "sqlite.ifnull", args: [{ ref: "data", path: "$.discount" }, { val: 0 }] }, { val: 0 }] },
		},
		{
			name: "like matches a nested field against a pattern",
			item: shippedOrder,
			condition: { op: "eq", args: [{ fn: "sqlite.like", args: [{ val: "ship%" }, { ref: "data", path: "$.status" }] }, { val: 1 }] },
		},
		{
			name: "glob matches a nested field against a pattern",
			item: shippedOrder,
			condition: {
				op: "eq",
				args: [{ fn: "sqlite.glob", args: [{ val: "*115" }, { ref: "data", path: "$.shipping.address.zip" }] }, { val: 1 }],
			},
		},
		{
			name: "iif picks a branch from a like result",
			item: shippedOrder,
			condition: {
				op: "eq",
				args: [
					{
						fn: "sqlite.iif",
						args: [{ fn: "sqlite.like", args: [{ val: "ship%" }, { ref: "data", path: "$.status" }] }, { val: "fast" }, { val: "slow" }],
					},
					{ val: "fast" },
				],
			},
		},
		{
			name: "typeof reports the SQLite storage type",
			item: shippedOrder,
			condition: { op: "eq", args: [{ fn: "sqlite.typeof", args: [{ ref: "data", path: "$.status" }] }, { val: "text" }] },
		},
		{
			name: "hex renders byte data",
			item: binaryItem,
			condition: { op: "eq", args: [{ fn: "sqlite.hex", args: [{ ref: "data" }] }, { val: "DEADBEEF" }] },
		},
		{
			name: "hex renders a byte sort key",
			item: binaryItem,
			condition: { op: "eq", args: [{ fn: "sqlite.hex", args: [{ ref: "sortKey" }] }, { val: "6162" }] },
		},
		{
			name: "unhex builds a byte literal to match a byte key",
			item: binaryItem,
			condition: { op: "eq", args: [{ ref: "sortKey" }, { fn: "sqlite.unhex", args: [{ val: "6162" }] }] },
		},
	]);
});

describe("expression showcase: complex expressions", () => {
	showcase([
		{
			name: "normalized nested email, total band, and tag membership",
			item: shippedOrder,
			condition: {
				op: "and",
				args: [
					{
						op: "eq",
						args: [
							{ fn: "sqlite.lower", args: [{ fn: "sqlite.trim", args: [{ ref: "data", path: "$.contact.email" }] }] },
							{ val: "ops@acme.example" },
						],
					},
					{ op: "between", args: [{ ref: "data", path: "$.total" }, { val: 100 }, { val: 200 }] },
					{ op: "contains", args: [{ ref: "data", path: "$.tags" }, { val: "priority" }] },
				],
			},
		},
		{
			name: "normalized nested email, total band, and tag membership - rejected",
			item: pendingOrder,
			condition: {
				op: "and",
				args: [
					{
						op: "eq",
						args: [
							{ fn: "sqlite.lower", args: [{ fn: "sqlite.trim", args: [{ ref: "data", path: "$.contact.email" }] }] },
							{ val: "ops@acme.example" },
						],
					},
					{ op: "between", args: [{ ref: "data", path: "$.total" }, { val: 100 }, { val: 200 }] },
					{ op: "contains", args: [{ ref: "data", path: "$.tags" }, { val: "priority" }] },
				],
			},
			expected: false,
		},
		{
			name: "the last array element is reached and reformatted",
			item: shippedOrder,
			condition: {
				op: "eq",
				args: [{ fn: "sqlite.upper", args: [{ ref: "data", path: "$.history[#-1].code" }] }, { val: "SHIPPED" }],
			},
		},
		{
			name: "key structure and nested data in one expression",
			item: shippedOrder,
			condition: {
				op: "and",
				args: [
					{ op: "begins_with", args: [{ ref: "hashKey" }, { val: "customer#" }] },
					{ op: "eq", args: [{ fn: "sqlite.substr", args: [{ ref: "sortKey" }, { val: 7 }, { val: 4 }] }, { val: "2024" }] },
					{ op: "eq", args: [{ ref: "data", path: "$.shipping.address.city" }, { val: "Berlin" }] },
				],
			},
		},
		{
			name: "math functions over two nested numbers",
			item: shippedOrder,
			condition: {
				op: "and",
				args: [
					{ op: "lte", args: [{ fn: "sqlite.ceil", args: [{ ref: "data", path: "$.shipping.weightKg" }] }, { val: 3 }] },
					{ op: "eq", args: [{ fn: "sqlite.mod", args: [{ ref: "data", path: "$.quantity" }, { val: 2 }] }, { val: 1 }] },
				],
			},
		},
		{
			name: "absence guard, type guard, and a state allowlist",
			item: shippedOrder,
			condition: {
				op: "and",
				args: [
					{ op: "not_exists", args: [{ ref: "data", path: "$.cancelledAt" }] },
					{ op: "eq", args: [{ fn: "attribute_type", args: [{ ref: "data", path: "$.tags" }] }, { val: "array" }] },
					{ op: "in", args: [{ ref: "data", path: "$.status" }, { val: "shipped" }, { val: "delivered" }] },
					{ op: "gte", args: [{ ref: "version" }, { val: 1 }] },
				],
			},
		},
		{
			name: "an or branch nested under an and with a negated term",
			item: shippedOrder,
			condition: {
				op: "and",
				args: [
					{
						op: "or",
						args: [
							{ op: "eq", args: [{ ref: "data", path: "$.currency" }, { val: "EUR" }] },
							{ op: "eq", args: [{ ref: "data", path: "$.currency" }, { val: "USD" }] },
						],
					},
					{ op: "not", args: [{ op: "eq", args: [{ ref: "data", path: "$.tags[0]" }, { val: "backorder" }] }] },
				],
			},
		},
		{
			name: "an optimistic-lock guard on version and TTL",
			item: shippedOrder,
			condition: {
				op: "and",
				args: [
					{ op: "eq", args: [{ ref: "version" }, { val: 1 }] },
					{ op: "gt", args: [{ ref: "ttlAt" }, { val: 1_900_000_000 }] },
				],
			},
		},
		{
			name: "byte key, byte data, and a rendered hex digest together",
			item: binaryItem,
			condition: {
				op: "and",
				args: [
					{ op: "eq", args: [{ fn: "attribute_type", args: [{ ref: "hashKey" }] }, { val: "bytes" }] },
					{ op: "begins_with", args: [{ ref: "sortKey" }, { b64: bytes(0x61) }] },
					{ op: "eq", args: [{ fn: "sqlite.hex", args: [{ ref: "data" }] }, { val: "DEADBEEF" }] },
					{ op: "eq", args: [{ fn: "size", args: [{ ref: "data" }] }, { val: 4 }] },
				],
			},
		},
	]);
});

// ─── update expressions ─────────────────────────────────────────────────────────────────────────

/**
 * The showcase suite for update expressions. Every case seeds one fresh JSON item, applies one
 * update to it, and shows the stored document that comes back. As above, there are no error cases:
 * this is the place to read to learn what an update can express.
 */

/** The hash key of every update case. A case reads it back with a `hashKey` reference. */
const updateHashKey = "customer#update";

/** The document every update case starts from, unless the case needs another shape. */
const account = {
	status: "active",
	loginCount: 4,
	credit: 100,
	discount: null,
	profile: { name: "ada", country: "de" },
	tags: ["beta", "eu"],
	history: [{ code: "created" }, { code: "verified" }],
	tempToken: "t-9",
};

/** The account document without one member, which is what a `remove` of that member must give. */
function accountWithout(key: keyof typeof account): Record<string, JsonValue> {
	const { [key]: _removed, ...rest } = account;
	return rest;
}

/**
 * Seeds one item, applies the update through the single-shot write path, and reads the item back.
 * `before` of `undefined` seeds no item, which is how an update that creates one is shown.
 */
async function applyUpdate(before: JsonValue | undefined, update: UpdateExpression): Promise<JsonValue> {
	const hk = KeyCodec.encode(updateHashKey);
	const sk = KeyCodec.encode(`update#${crypto.randomUUID()}`);
	return await runInDurableObject(partition, (_instance: FokosDBPartitionDO, state: DurableObjectState) => {
		const store = new PartitionStore(state.storage);
		if (before !== undefined) {
			store.upsertItem({ routingHash: P(hk), hk, sk, data: JSON.stringify(before), kind: "json", ttlAt: null, txOrderTs: 1 });
		}
		store.updateItemSingleShot({ routingHash: P(hk), hk, sk, plan: update, txOrderTs: 2 });
		return JSON.parse(store.getItem(P(hk), hk, sk).row?.data as string) as JsonValue;
	});
}

type UpdateShowcaseCase = {
	name: string;
	/** The document before the update. Defaults to the account above. */
	before?: JsonValue;
	/** True when no item exists before the update, so the update creates one. */
	absent?: boolean;
	update: UpdateExpression;
	/** The complete document the update stores. */
	after: JsonValue;
};

function updateShowcase(cases: readonly UpdateShowcaseCase[]): void {
	it.each(cases)("$name", async ({ before = account, absent = false, update, after }) => {
		expect(await applyUpdate(absent ? undefined : before, update)).toEqual(after);
	});
}

describe("expression showcase: update actions", () => {
	updateShowcase([
		{
			name: "set replaces a top-level field",
			update: [{ action: "set", target: { ref: "data", path: "$.status" }, value: { val: "closed" } }],
			after: { ...account, status: "closed" },
		},
		{
			name: "set replaces a nested field",
			update: [{ action: "set", target: { ref: "data", path: "$.profile.country" }, value: { val: "fr" } }],
			after: { ...account, profile: { name: "ada", country: "fr" } },
		},
		{
			name: "set adds a member to an existing object",
			update: [{ action: "set", target: { ref: "data", path: "$.profile.tier" }, value: { val: "gold" } }],
			after: { ...account, profile: { name: "ada", country: "de", tier: "gold" } },
		},
		{
			name: "set writes one array element by index",
			update: [{ action: "set", target: { ref: "data", path: "$.tags[0]" }, value: { val: "ga" } }],
			after: { ...account, tags: ["ga", "eu"] },
		},
		{
			name: "set writes the last array element through a reverse index",
			update: [{ action: "set", target: { ref: "data", path: "$.history[#-1].code" }, value: { val: "shipped" } }],
			after: { ...account, history: [{ code: "created" }, { code: "shipped" }] },
		},
		{
			name: "set appends to an array through the append form",
			update: [{ action: "set", target: { ref: "data", path: "$.tags[#]" }, value: { val: "vip" } }],
			after: { ...account, tags: ["beta", "eu", "vip"] },
		},
		{
			name: "remove deletes a top-level field",
			update: [{ action: "remove", target: { ref: "data", path: "$.tempToken" } }],
			after: accountWithout("tempToken"),
		},
		{
			name: "remove deletes a nested field",
			update: [{ action: "remove", target: { ref: "data", path: "$.profile.country" } }],
			after: { ...account, profile: { name: "ada" } },
		},
		{
			name: "remove deletes one array element and closes the gap",
			update: [{ action: "remove", target: { ref: "data", path: "$.tags[0]" } }],
			after: { ...account, tags: ["eu"] },
		},
		{
			name: "remove of an absent path changes nothing",
			update: [{ action: "remove", target: { ref: "data", path: "$.coupon" } }],
			after: account,
		},
		{
			name: "one update carries many actions over many branches",
			update: [
				{ action: "set", target: { ref: "data", path: "$.status" }, value: { val: "closed" } },
				{ action: "set", target: { ref: "data", path: "$.profile.tier" }, value: { val: "gold" } },
				{ action: "set", target: { ref: "data", path: "$.tags[#]" }, value: { val: "vip" } },
				{ action: "remove", target: { ref: "data", path: "$.tempToken" } },
			],
			after: {
				...accountWithout("tempToken"),
				status: "closed",
				profile: { name: "ada", country: "de", tier: "gold" },
				tags: ["beta", "eu", "vip"],
			},
		},
	]);
});

/**
 * An update of an item that does not exist creates it, as DynamoDB does. The pre-image is then the
 * empty document, so the actions write into `{}` and every other rule stays the same: a `set` still
 * needs its parent, and a value still rejects a missing operand unless `if_not_exists` supplies one.
 * A caller that needs the item to exist adds a condition, which the write path evaluates before the
 * update — the transaction suite holds those cases, because a condition is part of the write path
 * and not of the expression engine.
 */
describe("expression showcase: update creates an absent item", () => {
	updateShowcase([
		{
			name: "set over no item creates it from the empty document",
			absent: true,
			update: [{ action: "set", target: { ref: "data", path: "$.status" }, value: { val: "new" } }],
			after: { status: "new" },
		},
		{
			name: "the counter form starts at its default when there is no item",
			absent: true,
			update: [
				{
					action: "set",
					target: { ref: "data", path: "$.visits" },
					value: {
						fn: "+",
						args: [{ fn: "if_not_exists", args: [{ ref: "data", path: "$.visits" }, { val: 0 }] }, { val: 1 }],
					},
				},
			],
			after: { visits: 1 },
		},
		{
			name: "many actions build a complete document over the empty one",
			absent: true,
			update: [
				{ action: "set", target: { ref: "data", path: "$.name" }, value: { val: "ada" } },
				{ action: "set", target: { ref: "data", path: "$.active" }, value: { val: true } },
				{ action: "remove", target: { ref: "data", path: "$.absent" } },
			],
			after: { name: "ada", active: true },
		},
		{
			name: "remove over no item creates the empty document",
			absent: true,
			update: [{ action: "remove", target: { ref: "data", path: "$.anything" } }],
			after: {},
		},
	]);
});

describe("expression showcase: update values", () => {
	updateShowcase([
		{
			name: "if_not_exists supplies a default for an absent field",
			update: [
				{
					action: "set",
					target: { ref: "data", path: "$.nickname" },
					value: { fn: "if_not_exists", args: [{ ref: "data", path: "$.nickname" }, { val: "anon" }] },
				},
			],
			after: { ...account, nickname: "anon" },
		},
		{
			name: "if_not_exists keeps the stored value of a present field",
			update: [
				{
					action: "set",
					target: { ref: "data", path: "$.status" },
					value: { fn: "if_not_exists", args: [{ ref: "data", path: "$.status" }, { val: "unknown" }] },
				},
			],
			after: account,
		},
		{
			name: "if_not_exists keeps a stored JSON null, which coalesce would replace",
			update: [
				{
					action: "set",
					target: { ref: "data", path: "$.discount" },
					value: { fn: "if_not_exists", args: [{ ref: "data", path: "$.discount" }, { val: 0 }] },
				},
			],
			after: account,
		},
		{
			name: "a counter increments with + over if_not_exists",
			update: [
				{
					action: "set",
					target: { ref: "data", path: "$.loginCount" },
					value: {
						fn: "+",
						args: [{ fn: "if_not_exists", args: [{ ref: "data", path: "$.loginCount" }, { val: 0 }] }, { val: 1 }],
					},
				},
			],
			after: { ...account, loginCount: 5 },
		},
		{
			name: "the same counter form starts an absent counter from its default",
			update: [
				{
					action: "set",
					target: { ref: "data", path: "$.visits" },
					value: {
						fn: "+",
						args: [{ fn: "if_not_exists", args: [{ ref: "data", path: "$.visits" }, { val: 0 }] }, { val: 1 }],
					},
				},
			],
			after: { ...account, visits: 1 },
		},
		{
			name: "- subtracts one stored field from another",
			update: [
				{
					action: "set",
					target: { ref: "data", path: "$.credit" },
					value: {
						fn: "-",
						args: [
							{ ref: "data", path: "$.credit" },
							{ ref: "data", path: "$.loginCount" },
						],
					},
				},
			],
			after: { ...account, credit: 96 },
		},
		{
			name: "* scales a stored number",
			update: [
				{
					action: "set",
					target: { ref: "data", path: "$.credit" },
					value: { fn: "*", args: [{ ref: "data", path: "$.credit" }, { val: 1.5 }] },
				},
			],
			after: { ...account, credit: 150 },
		},
		{
			name: "a multiplication by -1 negates a stored number",
			update: [
				{
					action: "set",
					target: { ref: "data", path: "$.credit" },
					value: { fn: "*", args: [{ val: -1 }, { ref: "data", path: "$.credit" }] },
				},
			],
			after: { ...account, credit: -100 },
		},
		{
			name: "a division is a multiplication by a reciprocal",
			update: [
				{
					action: "set",
					target: { ref: "data", path: "$.credit" },
					value: {
						fn: "*",
						args: [
							{ ref: "data", path: "$.credit" },
							{ fn: "sqlite.pow", args: [{ ref: "data", path: "$.loginCount" }, { val: -1 }] },
						],
					},
				},
			],
			after: { ...account, credit: 25 },
		},
		{
			name: "a SQLite function normalizes a field in place",
			update: [
				{
					action: "set",
					target: { ref: "data", path: "$.profile.name" },
					value: { fn: "sqlite.upper", args: [{ ref: "data", path: "$.profile.name" }] },
				},
			],
			after: { ...account, profile: { name: "ADA", country: "de" } },
		},
		{
			name: "concat builds a new member from two stored fields",
			update: [
				{
					action: "set",
					target: { ref: "data", path: "$.profile.slug" },
					value: {
						fn: "sqlite.concat",
						args: [{ ref: "data", path: "$.profile.country" }, { val: "-" }, { ref: "data", path: "$.profile.name" }],
					},
				},
			],
			after: { ...account, profile: { name: "ada", country: "de", slug: "de-ada" } },
		},
		{
			name: "round trims a computed number",
			update: [
				{
					action: "set",
					target: { ref: "data", path: "$.credit" },
					value: {
						fn: "sqlite.round",
						args: [{ fn: "*", args: [{ ref: "data", path: "$.credit" }, { val: 1.075 }] }, { val: 1 }],
					},
				},
			],
			after: { ...account, credit: 107.5 },
		},
		{
			name: "size stores the element count of an array",
			update: [
				{ action: "set", target: { ref: "data", path: "$.tagCount" }, value: { fn: "size", args: [{ ref: "data", path: "$.tags" }] } },
			],
			after: { ...account, tagCount: 2 },
		},
		{
			name: "attribute_type stores the type of a field",
			update: [
				{
					action: "set",
					target: { ref: "data", path: "$.discountType" },
					value: { fn: "attribute_type", args: [{ ref: "data", path: "$.discount" }] },
				},
			],
			after: { ...account, discountType: "null" },
		},
		{
			name: "a text hash key becomes a stored member",
			update: [{ action: "set", target: { ref: "data", path: "$.owner" }, value: { ref: "hashKey" } }],
			after: { ...account, owner: updateHashKey },
		},
		{
			name: "the item version of the pre-image becomes a stored member",
			update: [{ action: "set", target: { ref: "data", path: "$.rev" }, value: { ref: "version" } }],
			after: { ...account, rev: 1 },
		},
		{
			name: "a boolean literal stays a boolean, and a null literal stays a null",
			update: [
				{ action: "set", target: { ref: "data", path: "$.verified" }, value: { val: true } },
				{ action: "set", target: { ref: "data", path: "$.status" }, value: { val: null } },
			],
			after: { ...account, verified: true, status: null },
		},
	]);
});

describe("expression showcase: update order and the pre-image", () => {
	updateShowcase([
		{
			name: "every value reads the pre-image, never the result of an earlier action",
			before: { a: 1, b: 2, c: 3 },
			update: [
				{ action: "remove", target: { ref: "data", path: "$.a" } },
				{ action: "set", target: { ref: "data", path: "$.b" }, value: { ref: "data", path: "$.a" } },
				{ action: "set", target: { ref: "data", path: "$.c" }, value: { ref: "data", path: "$.b" } },
			],
			after: { b: 1, c: 2 },
		},
		{
			name: "two fields swap in one update, with no read and no retry",
			before: { a: 1, b: 2 },
			update: [
				{ action: "set", target: { ref: "data", path: "$.a" }, value: { ref: "data", path: "$.b" } },
				{ action: "set", target: { ref: "data", path: "$.b" }, value: { ref: "data", path: "$.a" } },
			],
			after: { a: 2, b: 1 },
		},
		{
			name: "two removals of array indexes remove the two elements the caller named",
			before: { r: ["c", "h", "n", "s", "x"] },
			update: [
				{ action: "remove", target: { ref: "data", path: "$.r[1]" } },
				{ action: "remove", target: { ref: "data", path: "$.r[2]" } },
			],
			after: { r: ["c", "s", "x"] },
		},
		{
			name: "the action order is significant: a set before a removal",
			before: { list: ["a", "b", "c"] },
			update: [
				{ action: "set", target: { ref: "data", path: "$.list[1]" }, value: { val: "z" } },
				{ action: "remove", target: { ref: "data", path: "$.list[0]" } },
			],
			after: { list: ["z", "c"] },
		},
		{
			name: "the action order is significant: the same two actions, reversed",
			before: { list: ["a", "b", "c"] },
			update: [
				{ action: "remove", target: { ref: "data", path: "$.list[0]" } },
				{ action: "set", target: { ref: "data", path: "$.list[1]" }, value: { val: "z" } },
			],
			after: { list: ["b", "z"] },
		},
	]);
});
