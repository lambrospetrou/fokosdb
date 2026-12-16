/**
 * The wire shapes of the materialization: the export of a base partition to `FokosDBMaterializationDO`
 * (`applyLatestImages`), and the write of `FokosDBMaterializationDO` to a GSI table (`gsiWriteEntries`).
 */
import type { KeyBytes } from "../sharding/keys.js";
import type { BatchFailure, DataKind } from "./items.js";
import type { WirePartitionMeta } from "./meta.js";

/**
 * One entry of a GSI write. `hashKey` is the GSI hash key and `sortKey` is the stored physical sort key
 * (`gsiItemSortKey`), so that the runtime routes the entry as any other item.
 */
export type GsiWriteEntry = { opIndex: number; hashKey: KeyBytes; sortKey: KeyBytes } & (
	| { op: "put"; data: string | Uint8Array; kind: DataKind; ttlAt?: number; baseRevision: number }
	| { op: "delete" }
);

/** An ancestor of the producer whose late calls the receiver must reject. */
export type GsiProducerFence = { ancestorId: string; minEpoch: number };

/** A write of one `FokosDBMaterializationDO` to a GSI table. Only `FokosDBMaterializationDO` sends it. */
export type GsiWriteEntriesRequest = {
	/** The `DurableObjectId` of the producer, as `DurableObjectId.toString()` gives it. */
	producerId: string;
	/** The epoch of the producer. A receiver that stored a higher epoch applies nothing. */
	epoch: number;
	ancestorFences: readonly GsiProducerFence[];
	items: GsiWriteEntry[];
};

export type GsiWriteEntriesResponse = {
	applied: Array<{ opIndex: number; partitionIndex: number }>;
	failed: BatchFailure[];
	partitions: WirePartitionMeta[];
};

/**
 * One image that a producer exports. A live image carries the stored representation of the base item
 * (a json item as its JSONB blob), so the store writes it unchanged. A delete carries no data.
 */
export type LatestImage =
	| {
			opIndex: number;
			hashKey: KeyBytes;
			sortKey: KeyBytes;
			revision: number;
			deleted: false;
			data: string | Uint8Array;
			kind: DataKind;
			ttlAt: number | null;
	  }
	| { opIndex: number; hashKey: KeyBytes; sortKey: KeyBytes; revision: number; deleted: true };

/** An ancestor that a split child names, so that each receiver rejects the late calls of that ancestor. */
export type AncestorFence = {
	/** The `DurableObjectId` of the ancestor, as `DurableObjectId.toString()` gives it. */
	ancestorId: string;
	minEpoch: number;
};

/** One export call of a base partition. Its items are the latest images of the changed base items. */
export type ApplyLatestImagesRequest = {
	/** The `DurableObjectId` of the sending base partition, as `DurableObjectId.toString()` gives it. */
	producerId: string;
	/** The export epoch of the producer. A receiver that stored a higher epoch applies nothing. */
	epoch: number;
	ancestorFences: readonly AncestorFence[];
	items: LatestImage[];
};

/**
 * The answer for each item, by its `opIndex`. An acknowledged item needs no new export at the revision
 * that the call carried: the receiver applied it now, applied it before, or holds a newer revision. A
 * failed item applied nothing, except an item that is `unknown`.
 */
export type ApplyLatestImagesResponse = {
	acknowledged: Array<{ opIndex: number; partitionIndex: number }>;
	failed: BatchFailure[];
	partitions: WirePartitionMeta[];
};
