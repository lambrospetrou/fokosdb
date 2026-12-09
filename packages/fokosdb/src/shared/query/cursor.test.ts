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
		expect(computeCursorFingerprint(queries())).toBe(computeCursorFingerprint(queries()));
	});

	it("differs when the direction of a query differs", () => {
		const desc = queries().map((q) => ({ ...q, direction: "desc" as const }));
		expect(computeCursorFingerprint(desc)).not.toBe(computeCursorFingerprint(queries()));
	});
});
