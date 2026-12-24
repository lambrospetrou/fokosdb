import { describe, expect, it, vi } from "vitest";
import type { RangeBoundaryRestriction } from "../../protocol/fokosdb/policy.js";
import type { FokosCompositeKey, KeyBytes } from "../../protocol/sharding/keys.js";
import { KeyCodec } from "../../sharding/key-codec.js";
import { keyFamilyOf } from "./key-family.js";

const HK = KeyCodec.encode("h");
const NO_SK = KeyCodec.encodeOptional(undefined);
const byDelimiter = (delimiter: string | Uint8Array, depth: number) => keyFamilyOf({ kind: "delimiter", delimiter, depth })!;
const key = (sk: string | Uint8Array | undefined): FokosCompositeKey => ({ hk: HK, sk: KeyCodec.encodeOptional(sk) });
/** The bytes of a binary sort key with its tag. */
const tagged = (...bytes: number[]) => KeyCodec.encode(Uint8Array.from(bytes)) as KeyBytes;

describe("keyFamilyOf", () => {
	it.each([
		{ depth: 1, sk: "t1", start: "t1", end: "t1$" },
		{ depth: 1, sk: "t1#", start: "t1", end: "t1$" },
		{ depth: 1, sk: "t1#meta", start: "t1", end: "t1$" },
		{ depth: 1, sk: "t1#a#b", start: "t1", end: "t1$" },
		{ depth: 1, sk: "t10#meta", start: "t10", end: "t10$" },
		{ depth: 2, sk: "order#7", start: "order#7", end: "order#7$" },
		{ depth: 2, sk: "order#7#line#1", start: "order#7", end: "order#7$" },
		{ depth: 2, sk: "order#70", start: "order#70", end: "order#70$" },
		{ depth: 2, sk: "meta", start: "meta", end: "meta$" },
	])("gives the part before delimiter $depth of $sk", ({ depth, sk, start, end }) => {
		expect(byDelimiter("#", depth)(key(sk))).toEqual({ start: key(start), end: key(end) });
	});

	it("gives an interval that holds the parent and its children, and no key of another family", () => {
		const { start, end } = byDelimiter("#", 2)(key("order#7#line#1"));
		const inside = (sk: string) => KeyCodec.compareComposite(key(sk), start) >= 0 && KeyCodec.compareComposite(key(sk), end) < 0;
		expect(["order#7", "order#7#", "order#7#line#1", "order#7#z"].map(inside)).toEqual([true, true, true, true]);
		expect(["order#6#z", "order#70", "order#70#line#1", "order#8"].map(inside)).toEqual([false, false, false, false]);
	});

	it("finds a delimiter of more than one byte with no overlap", () => {
		// `a:::b` holds one `::` at 1. The `:` at 3 starts no second one.
		expect(byDelimiter("::", 1)(key("a:::b"))).toEqual({ start: key("a"), end: key("a:;") });
		expect(byDelimiter("::", 2)(key("a:::b")).start).toEqual(key("a:::b"));
		expect(byDelimiter("::", 2)(key("a::::b")).start).toEqual(key("a::"));
	});

	it("starts after the tag of a binary sort key", () => {
		expect(byDelimiter(Uint8Array.of(0, 0), 1)({ hk: HK, sk: tagged(7, 0, 0, 9) })).toEqual({
			start: { hk: HK, sk: tagged(7) },
			end: { hk: HK, sk: tagged(7, 0, 1) },
		});
		// The delimiter 0xFF is not the tag.
		expect(byDelimiter(Uint8Array.of(0xff), 1)({ hk: HK, sk: tagged(7, 0xff, 9) }).start.sk).toEqual(tagged(7));
	});

	it("gives a family to the item with no sort key", () => {
		expect(byDelimiter("#", 1)(key(undefined))).toEqual({ start: { hk: HK, sk: NO_SK }, end: key("$") });
		expect(byDelimiter("#", 1)(key("#a"))).toEqual({ start: { hk: HK, sk: NO_SK }, end: key("$") });
	});

	it("ends at the next hash key when no sort key can be above the family", () => {
		const family = byDelimiter(Uint8Array.of(0xff), 1)({ hk: HK, sk: tagged(0xff, 1) });
		expect(family).toEqual({ start: { hk: HK, sk: Uint8Array.of(0xff) }, end: { hk: KeyCodec.after(HK), sk: NO_SK } });
	});

	it("gives no function for an absent restriction, and also warns for an unknown kind and for no delimiter", () => {
		const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
		expect(keyFamilyOf(undefined)).toBeUndefined();
		expect(keyFamilyOf(null as never)).toBeUndefined();
		expect(warn).not.toHaveBeenCalled();
		expect(keyFamilyOf({ kind: "later" } as unknown as RangeBoundaryRestriction)).toBeUndefined();
		expect(warn).toHaveBeenLastCalledWith(expect.objectContaining({ kind: "later" }));
		expect(keyFamilyOf({ kind: "delimiter", delimiter: "", depth: 1 })).toBeUndefined();
		expect(keyFamilyOf({ kind: "delimiter", depth: 1 } as RangeBoundaryRestriction)).toBeUndefined();
		expect(warn).toHaveBeenCalledTimes(3);
	});
});
