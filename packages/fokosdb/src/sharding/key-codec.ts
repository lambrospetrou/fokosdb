/**
 * KeyCodec — the single owner of key bytes and key ordering.
 *
 * See docs/ideas/key-ordering-utf8-convergence.md (the SPEC) for the *why* and every decision
 * (0xFF-tag binary, [] for absent key, reject empty/lone-surrogate, never-compare-raw invariant),
 * and docs/agent-plans/key-codec-bytes-implementation.md for the cutover plan.
 *
 * The contract in one line: encode at entry, decode at exit, compare bytes in between. No other code
 * fabricates, compares, or synthesizes keys — comparisons/synthesis go ONLY through this module.
 *
 * `KeyBytes` is a branded `Uint8Array`: structurally a `Uint8Array`, but nominally distinct so a raw
 * `string`/`Uint8Array` cannot be passed where an encoded key is required. The ONLY producers are
 * `encode`/`encodeOptional` (real work) and `asKeyBytes` (trusted re-brand for already-encoded buffers
 * from RPC and BLOB reads — a zero-cost cast).
 */

import { hash32, hash64 } from "./hash-primitives.js";
import { FokosValidationError } from "../shared/errors.js";
import { SHARDING_VALIDATION_CODES } from "./errors.js";
import invariant from "../shared/invariant.js";
import type { FokosCompositeKey, KeyBytes } from "../protocol/sharding/keys.js";

// The 0xFF lead tags binary keys. UTF-8 never contains a 0xFF byte, so a string can never start with
// 0xFF and the tag is unambiguous without escaping. See SPEC "Type tagging".
const BINARY_TAG = 0xff;

// Stateless singletons: .encode()/.decode() each return a fresh buffer/string and hold no cross-call
// state, so sharing one instance is safe and saves a per-call allocation. (We never use the stateful
// encodeInto/streaming-decode modes.)
const textEncoder = new TextEncoder();
// `ignoreBOM` keeps a U+FEFF at the start of a key.
const textDecoder = new TextDecoder("utf-8", { fatal: false, ignoreBOM: true });

/**
 * Trusted, zero-cost re-brand of an already-encoded buffer to `KeyBytes`. No copy, no validation.
 * Used for RPC payloads (the brand is erased over the wire) and BLOB reads (canonical bytes from
 * storage). Never `.slice()`/`Uint8Array.from()` here — that would silently make it a copy. `encode`
 * is the only path that does real work.
 */
function asKeyBytes(bytes: Uint8Array): KeyBytes {
	return bytes as unknown as KeyBytes;
}

/**
 * Public key → canonical KeyBytes. Strings encode to raw UTF-8 (no tag); binary to `0xFF || rawBytes`.
 *
 * Validation (SPEC decisions): rejects empty string, empty `Uint8Array`, and any string that is not
 * well-formed UTF-16 (a lone/unpaired surrogate — `TextEncoder` would silently rewrite it to U+FFFD).
 * Absent keys never reach here; they come from `encodeOptional(undefined) → []`. So `encode` never
 * returns `[]`.
 */
function encode(key: string | Uint8Array): KeyBytes {
	if (typeof key === "string") {
		if (key.length === 0) {
			throw new FokosValidationError(SHARDING_VALIDATION_CODES.key_encode_empty, { message: "a key must not be an empty string" });
		}
		// isWellFormed() is false iff the string contains a lone surrogate (invalid UTF-16).
		if (!key.isWellFormed()) {
			throw new FokosValidationError(SHARDING_VALIDATION_CODES.key_not_well_formed_utf16, {
				message: "key string contains a lone surrogate (not well-formed UTF-16)",
			});
		}
		return asKeyBytes(textEncoder.encode(key));
	}
	if (!(key instanceof Uint8Array)) {
		// `set` below copies no byte of an `ArrayBuffer`, so all such keys of one length would be one key.
		throw new TypeError("a key must be a string or a Uint8Array");
	}
	if (key.byteLength === 0) {
		throw new FokosValidationError(SHARDING_VALIDATION_CODES.key_encode_empty, { message: "a key must not be an empty binary value" });
	}
	const out = new Uint8Array(key.byteLength + 1);
	out[0] = BINARY_TAG;
	out.set(key, 1);
	return asKeyBytes(out);
}

// The one shared instance of the absent sentinel. A frozen zero-length view cannot be mutated, so
// every caller can hold the same instance and no point read or range bound allocates one.
const EMPTY_KEY_BYTES: KeyBytes = Object.freeze(asKeyBytes(new Uint8Array(0)));

/**
 * Maps an optional public key to KeyBytes: `undefined` → `[]` (the absent sentinel, the global byte
 * minimum), anything else → `encode(key)`. This is the ONLY producer of `[]`.
 */
function encodeOptional(key: string | Uint8Array | undefined): KeyBytes {
	return key === undefined ? EMPTY_KEY_BYTES : encode(key);
}

/**
 * Canonical bytes → original-typed key. First byte `0xFF` ⇒ binary (the rest, untagged); else UTF-8.
 * `decode(encode(k)) === k` for every well-formed input. `decode([])` is `""` (the absent sentinel
 * never carries a meaningful decoded value; callers treat absent specially).
 *
 * A binary key decodes to a view over the input bytes, not a copy: the view shares the buffer with
 * `k`, so a write through either one is visible in the other.
 */
function decode(k: KeyBytes): string | Uint8Array {
	if (k.length > 0 && k[0] === BINARY_TAG) {
		return k.subarray(1);
	}
	return textDecoder.decode(k);
}

/** Unsigned byte compare (a memcmp). Produces the same total order as SQLite BLOB/memcmp. */
function compare(a: KeyBytes, b: KeyBytes): number {
	const minLen = Math.min(a.length, b.length);
	for (let i = 0; i < minLen; i++) {
		if (a[i] !== b[i]) {
			return a[i] - b[i];
		}
	}
	return a.length - b.length;
}

/**
 * `compare(a[aStart..aEnd), b[bStart..bEnd))` without a view object: a reader can compare two keys
 * that are stored inside larger buffers, or inside the same buffer.
 */
function compareSlices(a: Uint8Array, aStart: number, aEnd: number, b: Uint8Array, bStart: number, bEnd: number): number {
	const aLen = aEnd - aStart;
	const bLen = bEnd - bStart;
	const minLen = Math.min(aLen, bLen);
	for (let i = 0; i < minLen; i++) {
		if (a[aStart + i] !== b[bStart + i]) {
			return a[aStart + i] - b[bStart + i];
		}
	}
	return aLen - bLen;
}

/**
 * `compare(bytes[start..end), key)` without a view object: a reader can compare a key with a key that
 * is stored inside a larger buffer.
 */
function compareSlice(bytes: Uint8Array, start: number, end: number, key: KeyBytes): number {
	return compareSlices(bytes, start, end, key, 0, key.length);
}

/**
 * Increments the last byte below 0xFF and drops the bytes after it. Returns `null` when every byte
 * is 0xFF (or the input is empty): no byte string of this form is above the input.
 */
function incrementLastByte(bytes: Uint8Array): Uint8Array | null {
	for (let i = bytes.length - 1; i >= 0; i--) {
		if (bytes[i] < 0xff) {
			const out = bytes.slice(0, i + 1);
			out[i] += 1;
			return out;
		}
	}
	return null;
}

/**
 * The smallest key above `key` in byte order: `key` with one 0x00 byte at the end. No key is between
 * the two, so an inclusive bound `k` is the exclusive bound `after(k)`, and an exclusive lower bound
 * `k` is the inclusive lower bound `after(k)`.
 */
function after(key: KeyBytes): KeyBytes {
	const out = new Uint8Array(key.length + 1);
	out.set(key);
	return asKeyBytes(out);
}

/**
 * Prefix upper bound in byte space: the least key that is a strict upper bound of every key having
 * `prefix` as a prefix. Returns `null` (unbounded) when no such key exists — i.e. `prefix` is empty
 * or all `0xFF`. Used for `beginsWith` / prefix upper bounds.
 */
function successor(prefix: KeyBytes): KeyBytes | null {
	const out = incrementLastByte(prefix);
	return out === null ? null : asKeyBytes(out);
}

/**
 * Prefix upper bound in the public key space: the least public key that sorts after every key that
 * begins with `prefix`, in the same key type as `prefix`. The byte `successor` of a string prefix is
 * often not valid UTF-8, so it cannot be a string bound, and a binary bound sorts after every string.
 * This variant keeps the result in the type of the input so a caller can pass it back as a query bound.
 *
 * A string gets its last code point incremented. UTF-8 bytes sort in code-point order, so this is
 * the least valid string above the prefix, and no stored string key exists between it and the byte
 * successor. The surrogate range is skipped, and a last code point of U+10FFFF is dropped so the one
 * before it carries. Bytes get the same increment as `successor`, applied to the untagged public bytes.
 *
 * Returns `undefined` when no such key exists: an empty prefix, a string of only U+10FFFF, or bytes
 * of only 0xFF. A range that starts after such a prefix has no upper bound.
 */
function publicSuccessor(prefix: string | Uint8Array): string | Uint8Array | undefined {
	if (typeof prefix !== "string") {
		// `prefix` is untagged public bytes, not encoded KeyBytes, so it does not go through `successor`.
		// The result is the same key: the increment touches only the last byte below 0xFF, and the 0xFF
		// tag that `encode` adds in front is never that byte.
		return incrementLastByte(prefix) ?? undefined;
	}
	const codePoints = Array.from(prefix, (c) => c.codePointAt(0)!);
	for (let i = codePoints.length - 1; i >= 0; i--) {
		if (codePoints[i] >= 0x10ffff) {
			continue;
		}
		let next = codePoints[i] + 1;
		if (next >= 0xd800 && next <= 0xdfff) {
			next = 0xe000;
		}
		return String.fromCodePoint(...codePoints.slice(0, i), next);
	}
	return undefined;
}

/**
 * Byte-space shortest separator: the shortest `r` with `lo < r <= hi` in byte order (byte port of the
 * old UTF-16 `shortestSeparator`). Walk to the first differing byte `i` and return `hi[0..i+1]`; if
 * `lo` is a proper prefix of `hi`, return `hi[0..lo.length+1]`. Pre-condition: `compare(lo, hi) < 0`.
 * The only synthesis primitive that combines two keys; it never special-cases the `0xFF` tag.
 */
function shortestSeparator(lo: KeyBytes, hi: KeyBytes): KeyBytes {
	const minLen = Math.min(lo.length, hi.length);
	for (let i = 0; i < minLen; i++) {
		if (lo[i] !== hi[i]) {
			// hi[i] > lo[i] (pre-condition lo < hi), so hi[0..i+1] is the shortest prefix of hi exceeding lo.
			return asKeyBytes(hi.slice(0, i + 1));
		}
	}
	// lo is a proper prefix of hi; one extra byte makes the result exceed lo.
	return asKeyBytes(hi.slice(0, lo.length + 1));
}

/** The order of two composite keys: by `hk`, then by `sk`. */
function compareComposite(a: FokosCompositeKey, b: FokosCompositeKey): number {
	return compare(a.hk, b.hk) || compare(a.sk, b.sk);
}

/**
 * The shortest composite key above `prev` and at or below `cur`. The precondition is `prev < cur`.
 * With two hash keys, the separator is `(s, x'')`, with `s` the shortest key in `(prev.hk, cur.hk]`:
 * `x''` is the smallest sort key, so `(s, x'')` is above `prev` and at or below `cur`. With one hash
 * key, the separator keeps the hash key and separates the sort keys.
 */
function shortestCompositeSeparator(prev: FokosCompositeKey, cur: FokosCompositeKey): FokosCompositeKey {
	if (compare(prev.hk, cur.hk) !== 0) {
		return { hk: shortestSeparator(prev.hk, cur.hk), sk: EMPTY_KEY_BYTES };
	}
	return { hk: cur.hk, sk: shortestSeparator(prev.sk, cur.sk) };
}

/** A composite key for logs, as `pairForLog` renders an item key. */
function compositeForLog(key: FokosCompositeKey | null): string {
	return key === null ? "<unbounded>" : pairForLog(key.hk, key.sk);
}

/**
 * Human-readable rendering of a key for logs and error messages. Valid UTF-8
 * strings render as `"text"`; binary (0xFF-tagged) and the empty sentinel render as `b64:...`. Never
 * used for comparison or identity — display only. Raw `KeyBytes` must never print as a bare array.
 */
function keyForLog(k: KeyBytes): string {
	if (k.length === 0) {
		return "<empty>";
	}
	if (k[0] === BINARY_TAG) {
		return `b64:${k.toBase64({ alphabet: "base64url" })}`;
	}
	try {
		// fatal:true throws on invalid UTF-8, so the catch falls back to base64 and no U+FFFD reaches a log.
		// TODO: Return the decoded string directly, if the quoting adds nothing for the reader.
		return JSON.stringify(new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(k));
	} catch {
		return `b64:${k.toBase64({ alphabet: "base64url" })}`;
	}
}

/** Human-readable rendering of a (hashKey, sortKey) pair for logs and error messages. Display only. */
function pairForLog(hk: KeyBytes, sk: KeyBytes): string {
	return `hk=${keyForLog(hk)}, sk=${keyForLog(sk)}`;
}

/**
 * Stable, collision-free string identity for a single key, for use as a Map/Set key (a raw
 * `Uint8Array` can't be a Map key — it compares by reference).
 * We could use Base64 but it requires a copy of a string each time.
 */
function mapKey(k: KeyBytes): bigint {
	// This can lead to collisions though when using xxhash32, which can happen once we go couple tens of thousands of keys.
	// We use xxhash64 to get a bigint identity for the key, which is stable and has a very low collision probability.
	return hash64(k);
}

/**
 * The seed of `keyPairHash`. The first call makes it, and the isolate keeps it. A `KeyPairMap`
 * lives only in the memory of one call, so the seed does not have to be stable. A caller cannot
 * know the seed, so a caller cannot choose keys that go into one bucket.
 *
 * The module must not make the seed when it loads: Workers refuse to generate random values in
 * global scope, and the isolate then fails at startup.
 */
let keyPairSeed: number | undefined;

/** The bucket hash of a (hashKey, sortKey) pair in a `KeyPairMap`. It is not an identity. */
export function keyPairHash(hk: KeyBytes, sk: KeyBytes): number {
	keyPairSeed ??= crypto.getRandomValues(new Uint32Array(1))[0];
	return hash32(sk, hash32(hk, keyPairSeed));
}

/**
 * True IFF they are equal bytes.
 * It compares the lengths first, then the bytes from the last byte to the first,
 * since sort keys share the prefix and could be hundreds of bytes.
 */
function bytesEqual(a: Uint8Array, b: Uint8Array): boolean {
	if (a.length !== b.length) {
		return false;
	}
	for (let i = a.length - 1; i >= 0; i--) {
		if (a[i] !== b[i]) {
			return false;
		}
	}
	return true;
}

type KeyPairEntry<V> = { hashKey: KeyBytes; sortKey: KeyBytes; value: V };

/** Up to this number of entries in the array before using buckets, a `KeyPairMap` finds a key with a byte comparison of each entry. */
const KEY_PAIR_MAP_ARRAY_LIMIT = 8;

/**
 * A map from a (hashKey, sortKey) pair to a value. Two keys are the same entry only when the bytes
 * of their hash keys and of their sort keys are equal. A hash selects the bucket, and only a byte
 * comparison decides that two keys are equal.
 *
 * Up to 8 entries, it keeps the entries in an array. Above 8 entries, it also keeps a `Map` from
 * `keyPairHash` to the entries with that hash. The comparison checks the sort key first, because two
 * keys of one transaction usually have the same hash key and differ in the sort key. A map with a
 * hash key only uses the empty sort key.
 */
export class KeyPairMap<V> {
	#entries: KeyPairEntry<V>[] = [];
	#buckets: Map<number, KeyPairEntry<V>[]> | null = null;

	get size(): number {
		return this.#entries.length;
	}

	get(hashKey: KeyBytes, sortKey: KeyBytes): V | undefined {
		return this.#find(hashKey, sortKey)?.value;
	}

	has(hashKey: KeyBytes, sortKey: KeyBytes): boolean {
		return this.#find(hashKey, sortKey) !== undefined;
	}

	set(hashKey: KeyBytes, sortKey: KeyBytes, value: V): this {
		const found = this.#find(hashKey, sortKey);
		if (found) {
			found.value = value;
			return this;
		}
		const entry = { hashKey, sortKey, value };
		this.#entries.push(entry);
		if (this.#buckets !== null) {
			this.#addToBucket(entry);
		} else if (this.#entries.length > KEY_PAIR_MAP_ARRAY_LIMIT) {
			this.#buckets = new Map();
			for (const e of this.#entries) {
				this.#addToBucket(e);
			}
		}
		return this;
	}

	/** The entries in insertion order. */
	entries(): IterableIterator<Readonly<KeyPairEntry<V>>> {
		return this.#entries.values();
	}

	*values(): IterableIterator<V> {
		for (const e of this.#entries) {
			yield e.value;
		}
	}

	#find(hashKey: KeyBytes, sortKey: KeyBytes): KeyPairEntry<V> | undefined {
		const candidates = this.#buckets === null ? this.#entries : this.#buckets.get(keyPairHash(hashKey, sortKey));
		return candidates?.find((e) => bytesEqual(e.sortKey, sortKey) && bytesEqual(e.hashKey, hashKey));
	}

	#addToBucket(entry: KeyPairEntry<V>): void {
		const hash = keyPairHash(entry.hashKey, entry.sortKey);
		invariant(this.#buckets, "Buckets must be initialized before adding to them.");
		const bucket = this.#buckets.get(hash);
		if (bucket) {
			bucket.push(entry);
		} else {
			this.#buckets.set(hash, [entry]);
		}
	}
}

export const KeyCodec = {
	encode,
	encodeOptional,
	decode,
	compare,
	compareSlice,
	compareSlices,
	successor,
	after,
	publicSuccessor,
	shortestSeparator,
	compareComposite,
	shortestCompositeSeparator,
	compositeForLog,
	asKeyBytes,
	keyForLog,
	pairForLog,
	mapKey,
} as const;
