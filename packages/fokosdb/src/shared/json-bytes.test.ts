import { describe, expect, it } from "vitest";
import { parseWithBytes, stringifyWithBytes } from "./json-bytes.js";

describe("stringifyWithBytes and parseWithBytes", () => {
	it("give back each Uint8Array at its path, also at the root", () => {
		const value = [
			{ outcome: "rejected", reason: { hashKey: new Uint8Array([1, 2]), item: { data: new Uint8Array([255]) } } },
			{ outcome: "passed" },
		];
		expect(parseWithBytes(stringifyWithBytes(value))).toEqual(value);
		expect(parseWithBytes(stringifyWithBytes(new Uint8Array([7])))).toEqual(new Uint8Array([7]));
	});

	it("keep an object with a $b64 field as an object", () => {
		const value = { hashKey: { $b64: "AQI" }, sortKey: "sk" };
		expect(parseWithBytes(stringifyWithBytes(value))).toEqual(value);
	});

	it("write no bytes list for a value with no Uint8Array", () => {
		expect(stringifyWithBytes([{ hashKey: "hk" }])).toBe('{"value":[{"hashKey":"hk"}]}');
	});

	it("refuse a text that is not a record of stringifyWithBytes", () => {
		expect(() => parseWithBytes("[]")).toThrow(expect.objectContaining({ code: "invariant_failed" }));
		expect(() => parseWithBytes('{"value":{},"bytes":[[["value","missing"],"AQ"]]}')).toThrow(
			expect.objectContaining({ code: "invariant_failed" }),
		);
	});
});
