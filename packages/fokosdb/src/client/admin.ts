/**
 * The types of `FokosDB.admin`, and the public form of the repartition status of a partition.
 */
import type { HashKey, SortKey } from "../protocol/fokosdb/items.js";
import type {
	FokosCopyChoice,
	FokosCopyMethod,
	FokosImportState,
	FokosRepartitionStatus,
	FokosTargetCopyState,
	RepartitionKind,
	RepartitionState,
	TargetInitialization,
} from "../protocol/sharding/control.js";
import type { FokosCompositeKey } from "../protocol/sharding/keys.js";
import { encodeRangeComponent } from "../sharding/partition-id.js";

/**
 * A partition by its ID, or a hash partition by its logical name, for example "h.3.1.0". `group` is
 * the shard group of the partition.
 */
export type PartitionTarget = ({ partitionId: string } | { partitionLogicalName: string }) & { group?: AdminShardGroup };

/** The partition of a key. When `expectedPartitionId` is set and the request gets to another partition, it does nothing. */
export type KeyTarget = { hashKey: HashKey; expectedPartitionId?: string };

/** The shard group of a target. Absent means "data". */
export type AdminShardGroup = "data" | "coordinators";

/**
 * One repartition to queue.
 *
 * - `hash_split`: split a hash partition. A key target is the hash leaf of the key.
 * - `key_promotion`: move the routingHash of the key to a range tree of its own.
 * - `range_split`: split a range partition. A key target is the partition that owns the item.
 *
 * `copy` replaces the `repartitionCopy` setting of the partition for this repartition. A partition that
 * cannot copy by snapshot uses `pages`.
 */
export type RepartitionRequest = (
	| { kind: "hash_split"; target: PartitionTarget | KeyTarget }
	| { kind: "key_promotion"; hashKey: HashKey }
	| { kind: "range_split"; target: { partitionId: string } | (KeyTarget & { sortKey?: SortKey }) }
) & { copy?: FokosCopyChoice };

/** The reason why a partition queued no repartition. Each reason is a valid state of the table, not an error. */
export type RepartitionRefusal =
	| "already_split"
	| "already_promoted"
	| "not_promoted"
	| "split_in_progress"
	| "promotion_in_progress"
	| "trim_in_progress"
	| "max_depth"
	| "fewer_items"
	| "not_supported"
	| "expected_partition_mismatch"
	| "partition_not_found";

/**
 * The answer of `repartition`. `partitionId` is the partition that the request got to. When a
 * repartition that exists caused a refusal, `repartitionId` and `state` identify it.
 */
export type RepartitionResult =
	| { queued: true; kind: RepartitionKind; partitionId: string; repartitionId: string; state: RepartitionState }
	| {
			queued: false;
			kind: RepartitionKind;
			partitionId: string;
			reason: RepartitionRefusal;
			repartitionId?: string;
			state?: RepartitionState;
	  };

/** A `{ hashKey }` target is the hash leaf of the key. A `{ hashKey, sortKey }` target is the partition that owns the item. */
export type StatusTarget = PartitionTarget | { hashKey: HashKey; sortKey?: SortKey };

/** One boundary of a range partition. */
export type RangeBoundary = {
	/** The form of the DO name. A person can read it. */
	hk: string;
	sk: string;
	/** The unpadded base64url text of the encoded key bytes. */
	hkBytes: string;
	skBytes: string;
};

export type RangeInterval = {
	kind: "range";
	/** Hex, the same form as the DO name. */
	routingHash: string;
	/** null is the unbounded edge (`~min` in the DO name). */
	start: RangeBoundary | null;
	/** null is the unbounded edge (`~max` in the DO name). */
	end: RangeBoundary | null;
};

/** The repartition state of one partition. It has no item data. */
export type RepartitionStatus =
	| {
			/** The partition of the explicit target does not exist. */
			exists: false;
			partitionId: string;
	  }
	| {
			exists: true;
			partitionId: string;
			doName: string;
			/** The logical name of a hash partition, for example "h.3.1.0". Absent for a range partition. */
			partitionLogicalName?: string;
			interval: { kind: "hash"; rootIndex: number; path: number[] } | RangeInterval;
			/** The `policyVersion` of the policy that the partition enforces. */
			policyVersion: number;
			depth: number;
			role: "owner" | "router";
			destroying: boolean;
			databaseSizeBytes: number;
			/** The size cap that the partition enforces with its stored policy, or 0 when it has no limit. */
			maxSizeBytes: number;
			import: null | { state: FokosImportState; copy: FokosCopyMethod; sourcePartitionId: string };
			/** Set while the partition deletes the rows of other partitions that a snapshot copy left. */
			trim: null | { startSizeBytes: number };
			split: null | {
				repartitionId: string;
				kind: "hash_split" | "range_split";
				state: RepartitionState;
				origin: "admin" | "auto";
				/** Null while the split is `queued`. */
				copy: FokosCopyMethod | null;
				queuedAt: number;
				children: {
					index: number;
					partitionId: string;
					initialization: TargetInitialization;
					copyState: FokosTargetCopyState;
					acknowledged: boolean;
				}[];
			};
			/** The count of key promotions in `queued`, `planned`, `copying`, or `cutover`. */
			unfinishedPromotions: number;
			/** Only for a `{ hashKey }` target: the promotion of the routingHash of the key, or null. */
			promotion?: null | {
				repartitionId: string;
				state: RepartitionState;
				origin: "admin" | "auto";
				/** Null while the promotion is `queued`. */
				copy: FokosCopyMethod | null;
				rangeRootPartitionId: string;
			};
	  };

/** `FokosDB.admin`: an on-demand repartition of one partition, and the repartition state of one partition. */
export type FokosDBAdmin = {
	/**
	 * Queues one repartition, and returns when the partition queued it. The repartition then continues in
	 * the background. For a split by key, give `expectedPartitionId`, or retry with the `partitionId` of
	 * the first answer: a second split by key can split a child of the first split.
	 */
	repartition(req: RepartitionRequest): Promise<RepartitionResult>;
	/** The repartition state of one partition. It reads no item. */
	repartitionStatus(target: StatusTarget): Promise<RepartitionStatus>;
};

/** The public form of the status of a partition. */
export function publicStatus(status: FokosRepartitionStatus): RepartitionStatus {
	const { ref, interval, import: imported, split, promotion, ...rest } = status;
	return {
		...rest,
		exists: true,
		partitionId: ref.partitionId,
		doName: ref.doName,
		...(interval.kind === "hash"
			? { partitionLogicalName: ["h", interval.rootIndex, ...interval.path].join("."), interval }
			: {
					interval: {
						kind: "range",
						routingHash: interval.routingHash.toHex(),
						start: rangeBoundary(interval.start),
						end: rangeBoundary(interval.end),
					},
				}),
		import: imported && { state: imported.state, copy: imported.copy, sourcePartitionId: imported.source.partitionId },
		split: split && {
			...split,
			children: split.children.map(({ ref: child, ...entry }) => ({ ...entry, partitionId: child.partitionId })),
		},
		...(promotion === undefined
			? {}
			: {
					promotion: promotion && {
						repartitionId: promotion.repartitionId,
						state: promotion.state,
						origin: promotion.origin,
						copy: promotion.copy,
						rangeRootPartitionId: promotion.rangeRoot.partitionId,
					},
				}),
	};
}

function rangeBoundary(boundary: FokosCompositeKey | null): RangeBoundary | null {
	return (
		boundary && {
			hk: encodeRangeComponent(boundary.hk),
			sk: encodeRangeComponent(boundary.sk),
			hkBytes: boundary.hk.toBase64({ alphabet: "base64url", omitPadding: true }),
			skBytes: boundary.sk.toBase64({ alphabet: "base64url", omitPadding: true }),
		}
	);
}
