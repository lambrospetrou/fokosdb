/**
 * The translation of a `sortKeyCondition` on a GSI sort key into an interval over the physical GSI sort
 * key. `E(k)` is the start of the entries of the GSI sort key `k`: `0xFF escape(k) 00 00`. `succ(E(k))`
 * is the end: `0xFF escape(k) 00 01`. Every entry of `k` sorts in `[E(k), succ(E(k)))`.
 */
import { KeyCodec } from "../../sharding/key-codec.js";
import type { KeyBytes } from "../../protocol/sharding/keys.js";
import type { SkInterval } from "../../protocol/fokosdb/items.js";
import type { SortKeyCondition } from "../types.js";
import { escapeKey } from "./sort-key.js";
import { normalizeSkInterval } from "../query/sort-key-interval.js";

function withSuffix(key: KeyBytes, last: number): KeyBytes {
	const escaped = escapeKey(key);
	const out = new Uint8Array(escaped.length + 2);
	out.set(escaped);
	out[escaped.length + 1] = last;
	return KeyCodec.encode(out);
}

const start = (key: KeyBytes) => withSuffix(key, 0x00);
const end = (key: KeyBytes) => withSuffix(key, 0x01);
const prefix = (key: KeyBytes) => KeyCodec.encode(escapeKey(key));

/**
 * The physical interval of a GSI query, which can be empty: the interval of the same condition on a table,
 * with each bound moved to the start or the end of the entries of its key. `encode` validates and encodes
 * each bound.
 */
export function gsiSkInterval(sort: SortKeyCondition | undefined, encode: (k: string | Uint8Array) => KeyBytes): SkInterval {
	const { lower, upper } = normalizeSkInterval(sort, encode);
	if (lower?.value.length === 0) {
		// The empty key is before every entry.
		return { lower };
	}
	// A prefix is not a whole key, so its bounds have no separator.
	const [before, after] = sort?.op === "begins_with" ? [prefix, prefix] : [start, end];
	return {
		lower: lower && { value: (lower.inclusive ? before : after)(lower.value), inclusive: true },
		upper: upper && { value: (upper.inclusive ? after : before)(upper.value), inclusive: false },
	};
}
