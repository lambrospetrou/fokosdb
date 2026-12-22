import type { RangeBoundaryRestriction } from "../../protocol/fokosdb/policy.js";
import type { FokosCompositeKey } from "../../protocol/sharding/keys.js";
import { KeyCodec } from "../../sharding/key-codec.js";

const encoder = new TextEncoder();

/**
 * A family: the items of one hash key whose sort keys belong together. It is the key interval
 * `[start, end)`, and not a name, so a search over ordered keys finds the two ends of a family.
 */
export type KeyFamily = { start: FokosCompositeKey; end: FokosCompositeKey };

/** Gives the family of an item. */
export type KeyFamilyOf = (item: FokosCompositeKey) => KeyFamily;

/**
 * The function that gives the family of an item under `restriction`. It is undefined when the
 * restriction is absent, has an unknown kind, for example a kind of a later release after a rollback,
 * or has no delimiter. It does not throw for these, because the split of the partition would then never finish.
 */
export function keyFamilyOf(restriction: RangeBoundaryRestriction | undefined): KeyFamilyOf | undefined {
	if (restriction === undefined) {
		return undefined;
	}
	const { kind, depth } = restriction;
	if (kind !== "delimiter" || !restriction.delimiter?.length) {
		console.warn({ message: "fokos/key-family: a range split ignores a boundary restriction that it cannot use", kind });
		return undefined;
	}
	const delimiter = typeof restriction.delimiter === "string" ? encoder.encode(restriction.delimiter) : restriction.delimiter;
	return ({ hk, sk }) => {
		// The part before the delimiter does not hold the delimiter, so `order#7` is in the family of
		// `order#7#line#1`. A sort key with fewer than `depth` delimiters is the start of its own family.
		const start = KeyCodec.asKeyBytes(sk.slice(0, prefixLength(sk, delimiter, depth)));
		const end = KeyCodec.successor(KeyCodec.asKeyBytes(new Uint8Array([...start, ...delimiter])));
		return {
			start: { hk, sk: start },
			// With no successor, the family has no end inside the hash key, so it ends at the next hash key.
			end: end === null ? { hk: KeyCodec.after(hk), sk: KeyCodec.encodeOptional(undefined) } : { hk, sk: end },
		};
	};
}

/** The length of the part of `sk` before delimiter number `depth`, or the length of `sk` when it has fewer delimiters. */
function prefixLength(sk: Uint8Array, delimiter: Uint8Array, depth: number): number {
	let found = 0;
	// 0xFF is the tag of a binary key, and not a byte of the public key. No text key starts with it.
	for (let at = sk[0] === 0xff ? 1 : 0; at + delimiter.length <= sk.length; at++) {
		let matched = 0;
		while (matched < delimiter.length && sk[at + matched] === delimiter[matched]) {
			matched++;
		}
		if (matched === delimiter.length) {
			if (++found === depth) {
				return at;
			}
			// The next delimiter starts after this one.
			at += matched - 1;
		}
	}
	return sk.length;
}
