import type { KeyBytes } from "../protocol/sharding/keys.js";
import type { FokosLocalCall, FokosStorageInterval } from "../sharding/runtime-types.js";
import { compareStorageKeys, NO_KEY } from "../sharding/storage-position.js";

/**
 * True when one slice of the scope of `call` holds all of `interval`, which is an interval of the sort
 * keys of `hashKey`. The check of one key is not sufficient, because a range partition can own only a
 * part of the sort keys of a hash key.
 */
export function ownsInterval(
	call: Pick<FokosLocalCall, "owns" | "ownedSliceEnd">,
	hashKey: KeyBytes,
	{ start, end }: FokosStorageInterval,
): boolean {
	if (!call.owns({ hashKey, sortKey: start.sk ?? NO_KEY })) {
		return false;
	}
	const sliceEnd = call.ownedSliceEnd(start);
	return sliceEnd === null || (end !== null && compareStorageKeys(end, sliceEnd) <= 0);
}
