/**
 * Positions in the storage order `(routingHash, hk, sk)`. The sharding client and the runtime both use
 * this module, so it imports only modules that the client bundle already holds.
 */
import { asRoutingHash, compareRoutingHashes, routingHashOf, type RoutingHashSeedResolver } from "./hash-primitives.js";
import type { FokosCompositeKey, FokosStoragePosition, KeyBytes, RoutingHash } from "../protocol/sharding/keys.js";
import { KeyCodec } from "./key-codec.js";
import type { RouteKey } from "./repartition-types.js";
import type { FokosSpan, FokosStorageInterval, NormalizedPosition } from "./runtime-types.js";

/** The empty key: the minimum `hk` or `sk` of a position. */
export const NO_KEY = KeyCodec.encodeOptional(undefined);

/**
 * The position of a route key or of a storage key in the storage order. A route key costs one hash in
 * `shardGroup`. A storage key gets a length check on its `routingHash`, and an absent `hk` or `sk` gets
 * the empty key, which is the minimum.
 */
export function storagePositionOf(
	key: RouteKey | FokosStoragePosition,
	shardGroup: string,
	routingHashSeedResolver: RoutingHashSeedResolver,
): NormalizedPosition {
	if ("routingHash" in key) {
		return { routingHash: asRoutingHash(key.routingHash), hk: key.hk ?? NO_KEY, sk: key.sk ?? NO_KEY };
	}
	return { routingHash: routingHashOf(key.hashKey, shardGroup, routingHashSeedResolver), hk: key.hashKey, sk: key.sortKey };
}

/** The order of two positions in the storage order `(routingHash, hk, sk)`. An absent `hk` or `sk` is the empty key. */
export function compareStorageKeys(a: FokosStoragePosition, b: FokosStoragePosition): number {
	return (
		compareRoutingHashes(a.routingHash as RoutingHash, b.routingHash as RoutingHash) ||
		KeyCodec.compare(a.hk ?? NO_KEY, b.hk ?? NO_KEY) ||
		KeyCodec.compare(a.sk ?? NO_KEY, b.sk ?? NO_KEY)
	);
}

/** A half-open interval `[start, end)` of composite keys inside one routingHash. A null end has no upper bound. */
export type CompositeInterval = { start: FokosCompositeKey; end: FokosCompositeKey | null };

/** A sort-key interval `[start, end)` of one hash key. A null edge is unbounded. */
export type SkSegment = { start: KeyBytes | null; end: KeyBytes | null };

/**
 * The sort keys of `hashKey` inside the composite interval `[start, end)`, or null when no sort key of
 * `hashKey` is inside it. An edge of another hash key becomes unbounded, and the empty sort key as a
 * start is the unbounded start.
 */
export function projectOnHashKey(hashKey: KeyBytes, start: FokosCompositeKey | null, end: FokosCompositeKey | null): SkSegment | null {
	let skStart: KeyBytes | null = null;
	if (start !== null) {
		const cmp = KeyCodec.compare(start.hk, hashKey);
		if (cmp > 0) {
			return null;
		}
		if (cmp === 0 && start.sk.length > 0) {
			skStart = start.sk;
		}
	}
	let skEnd: KeyBytes | null = null;
	if (end !== null) {
		const cmp = KeyCodec.compare(end.hk, hashKey);
		if (cmp < 0) {
			return null;
		}
		if (cmp === 0) {
			// No sort key is below the empty sort key.
			if (end.sk.length === 0 || (skStart !== null && KeyCodec.compare(skStart, end.sk) >= 0)) {
				return null;
			}
			skEnd = end.sk;
		}
	}
	return { start: skStart, end: skEnd };
}

/**
 * The composite interval of the sort keys `[start, end)` of `hashKey`. An absent `start` is the empty
 * sort key, the minimum. An absent `end` is the end of the hash key: the next hash key in byte order,
 * `KeyCodec.after(hashKey)`, with the empty sort key.
 */
export function hashKeyCompositeInterval(hashKey: KeyBytes, start?: KeyBytes, end?: KeyBytes): CompositeInterval {
	return {
		start: { hk: hashKey, sk: start ?? NO_KEY },
		end: end === undefined ? { hk: KeyCodec.after(hashKey), sk: NO_KEY } : { hk: hashKey, sk: end },
	};
}

/**
 * The storage interval of the sort keys `[start, end)` of `hashKey`, whose routingHash is `routingHash`.
 * An absent bound is open. Use `KeyCodec.after` to make an inclusive bound half-open: no key is between
 * `k` and `after(k)`, so `sk <= u` is `sk < after(u)`, and `sk > l` is `sk >= after(l)`.
 */
export function hashKeyInterval(routingHash: RoutingHash, hashKey: KeyBytes, start?: KeyBytes, end?: KeyBytes): FokosStorageInterval {
	const interval = hashKeyCompositeInterval(hashKey, start, end);
	return { start: { routingHash, ...interval.start }, end: { routingHash, ...interval.end! } };
}

/**
 * The sort keys of `hashKey` inside a storage interval of its routingHash, as a half-open segment, or
 * null when no sort key of `hashKey` is inside it. A null bound is open. A host reads the part of a
 * visit for its own hash key with it.
 */
export function sortKeysOf(hashKey: KeyBytes, interval: FokosStorageInterval): SkSegment | null {
	const { start, end } = interval;
	const sameHash = end !== null && KeyCodec.compare(end.routingHash as KeyBytes, start.routingHash as KeyBytes) === 0;
	return projectOnHashKey(
		hashKey,
		{ hk: start.hk ?? NO_KEY, sk: start.sk ?? NO_KEY },
		sameHash ? { hk: end.hk ?? NO_KEY, sk: end.sk ?? NO_KEY } : null,
	);
}

/** The `item` span of a key. The span holds `key` itself, so a key with more fields makes no copy. */
export function itemSpan(key: RouteKey): FokosSpan {
	return { kind: "item", key };
}

/** The next routingHash in numeric order, or null after the last one. */
export function nextRoutingHash(routingHash: RoutingHash): RoutingHash | null {
	const next = routingHash.slice();
	for (let i = next.length - 1; i >= 0; i--) {
		if (next[i] < 0xff) {
			next[i] += 1;
			return next as RoutingHash;
		}
		next[i] = 0;
	}
	return null;
}

/** The first position after `pos`: no position is between the two. */
export function positionAfter(pos: FokosStoragePosition): FokosStoragePosition {
	return { routingHash: pos.routingHash, hk: pos.hk ?? NO_KEY, sk: KeyCodec.after(pos.sk ?? NO_KEY) };
}
