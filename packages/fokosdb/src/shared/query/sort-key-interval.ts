import { KeyCodec } from "../../sharding/key-codec.js";
import type { KeyBytes, RoutingHash } from "../../protocol/sharding/keys.js";
import type { SkInterval } from "../../protocol/fokosdb/items.js";
import type { SortKeyCondition } from "../types.js";
import { FokosValidationError, VALIDATION_CODES } from "../errors.js";
import { hashKeyInterval } from "../../sharding/storage-position.js";
import type { FokosStorageInterval } from "../../sharding/runtime-types.js";

/**
 * Normalize a public `SortKeyCondition` into a byte-space `SkInterval`, or `null` for an
 * unsatisfiable (empty) interval. The `encode` callback handles key encoding + size validation
 * (the interval module is agnostic to key-length policy).
 */
export function normalizeSkInterval(sort: SortKeyCondition | undefined, encode: (k: string | Uint8Array) => KeyBytes): SkInterval | null {
	if (sort === undefined) {
		return { lower: { value: KeyCodec.encodeOptional(undefined), inclusive: true } };
	}
	switch (sort.op) {
		case "eq": {
			const v = encode(sort.value);
			return { lower: { value: v, inclusive: true }, upper: { value: v, inclusive: true } };
		}
		case "gt":
			return { lower: { value: encode(sort.value), inclusive: false } };
		case "gte":
			return { lower: { value: encode(sort.value), inclusive: true } };
		case "lt":
			return { upper: { value: encode(sort.value), inclusive: false } };
		case "lte":
			return { upper: { value: encode(sort.value), inclusive: true } };
		case "between": {
			const lo = encode(sort.lower);
			const hi = encode(sort.upper);
			if (KeyCodec.compare(lo, hi) > 0) {
				return null;
			}
			return { lower: { value: lo, inclusive: true }, upper: { value: hi, inclusive: true } };
		}
		case "begins_with": {
			const prefix = sort.prefix;
			if ((typeof prefix === "string" && prefix.length === 0) || (prefix instanceof Uint8Array && prefix.byteLength === 0)) {
				return { lower: { value: KeyCodec.encodeOptional(undefined), inclusive: true } };
			}
			const p = encode(prefix);
			const succ = KeyCodec.successor(p);
			return { lower: { value: p, inclusive: true }, upper: succ ? { value: succ, inclusive: false } : undefined };
		}
		case "range": {
			const lo = sort.lower ? { value: encode(sort.lower.value), inclusive: sort.lower.inclusive } : undefined;
			const up = sort.upper ? { value: encode(sort.upper.value), inclusive: sort.upper.inclusive } : undefined;
			if (lo && up) {
				const cmp = KeyCodec.compare(lo.value, up.value);
				if (cmp > 0 || (cmp === 0 && (!lo.inclusive || !up.inclusive))) {
					return null;
				}
			}
			return { lower: lo, upper: up };
		}
	}
}

/**
 * The part of `interval` strictly after `key` in the read direction. It can be empty. Throws when `key` is
 * outside `interval`. A key that is equal to an exclusive bound is not outside.
 */
export function skIntervalAfter(interval: SkInterval, key: KeyBytes, direction: "asc" | "desc"): SkInterval {
	const { lower, upper } = interval;
	if ((lower && KeyCodec.compare(key, lower.value) < 0) || (upper && KeyCodec.compare(key, upper.value) > 0)) {
		throw new FokosValidationError(VALIDATION_CODES.query_start_key_outside_query, {
			message: "exclusiveStartKey is outside the sortKeyCondition of its query",
		});
	}
	const bound = { value: key, inclusive: false };
	return direction === "asc" ? { lower: bound, upper } : { lower, upper: bound };
}

/**
 * The bounds of `interval` as `[start, end)`. An inclusive bound becomes a half-open bound with
 * `KeyCodec.after`: no key is between `k` and `after(k)`. An absent bound is open.
 */
function halfOpenBounds({ lower, upper }: SkInterval): { start?: KeyBytes; end?: KeyBytes } {
	return {
		start: lower && (lower.inclusive ? lower.value : KeyCodec.after(lower.value)),
		end: upper && (upper.inclusive ? KeyCodec.after(upper.value) : upper.value),
	};
}

/** True when no sort key can be inside `interval`. A partition does not accept such an interval. */
export function isEmptySkInterval(interval: SkInterval): boolean {
	const { start = KeyCodec.encodeOptional(undefined), end } = halfOpenBounds(interval);
	return end !== undefined && KeyCodec.compare(start, end) >= 0;
}

/** The storage interval of the sort keys of `hashKey` inside `interval`. */
export function sortKeyStorageInterval(routingHash: RoutingHash, hashKey: KeyBytes, interval: SkInterval): FokosStorageInterval {
	const { start, end } = halfOpenBounds(interval);
	return hashKeyInterval(routingHash, hashKey, start, end);
}
