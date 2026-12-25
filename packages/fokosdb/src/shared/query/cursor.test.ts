import { describe, expect, it } from "vitest";
import { KeyCodec } from "../../sharding/key-codec.js";
import { computeCursorFingerprint } from "./cursor.js";

const queries = () => [
	{
		hashKey: KeyCodec.encode("hk"),
		interval: { lower: { value: KeyCodec.encode("a"), inclusive: true }, upper: { value: KeyCodec.encode("z"), inclusive: false } },
		direction: "asc" as const,
	},
];

describe("computeCursorFingerprint", () => {
	it("produces equal fingerprints for equal queries", () => {
		expect(computeCursorFingerprint(queries(), "query")).toBe(computeCursorFingerprint(queries(), "query"));
	});

	it("differs when the direction of a query differs", () => {
		const desc = queries().map((q) => ({ ...q, direction: "desc" as const }));
		expect(computeCursorFingerprint(desc, "query")).not.toBe(computeCursorFingerprint(queries(), "query"));
	});

	it("differs between a query and a delete of the same queries", () => {
		expect(computeCursorFingerprint(queries(), "delete")).not.toBe(computeCursorFingerprint(queries(), "query"));
	});

	// Callers hold the cursors of `queryItems`. A new value here makes each of them invalid.
	it("keeps the fingerprint of a query", () => {
		expect(computeCursorFingerprint(queries(), "query")).toBe(8491882262528484091n);
		const binaryKey = { hashKey: KeyCodec.encode(new Uint8Array([1, 2])), interval: null, direction: "desc" as const };
		expect(computeCursorFingerprint([...queries(), binaryKey], "query")).toBe(2830664449672505072n);
	});
});
