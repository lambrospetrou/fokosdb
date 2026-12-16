/**
 * The RPC methods of an admin Durable Object, the answer of a topology read, and the event of a
 * repartition that a partition reports to it (`registerRepartition`). The encoded topology body has its
 * own format.
 */
import type { FokosSlice, RepartitionKind } from "./control.js";
import type { RoutingHash } from "./keys.js";
import type { FokosProtocolField } from "./level.js";

/** The answer of a topology read. `body` is the encoded body. 304: the body has the ETag that the caller gave. */
export type FokosTopologyRead = { status: 200; etag: string; body: Uint8Array } | { status: 304; etag: string };

export type FokosTopologyEvent = {
	schema: 1;
	/**
	 * `<source partition ID>/<repartition id>`. A repartition id is unique only inside its source
	 * partition. The keeper is idempotent by (shardGroup, id).
	 */
	id: string;
	kind: RepartitionKind;
	/**
	 * The shard group of the sender when it sends. The outbox row does not store it, so the report
	 * contains no name of the table.
	 */
	shardGroup: string;
	/**
	 * The immutable topology values of the shard group. The keeper cannot get `rootTreesN` from a
	 * partition ID, and a target count gives `hashSplitN` only for a hash split.
	 */
	rootTreesN: number;
	hashSplitN: number;
	sourcePartitionId: string;
	targets: Array<{ partitionId: string; slice: FokosSlice }>;
	/** `Date.now()` of the source when it wrote `completed`. */
	completedAt: number;
};

/** The RPC methods of an admin Durable Object. The first argument of each method carries the level of the sender. */
export type FokosTopologyAdminMethods = {
	/** `event` is a `FokosTopologyEvent` in its JSON form. The keeper checks it. */
	registerRepartition(args: FokosProtocolField, event: unknown): Promise<void>;
	resetShardGroup(args: FokosProtocolField, shardGroup: string): Promise<void>;
	getTopology(args: FokosProtocolField, shardGroup: string, ifNoneMatch?: string): Promise<FokosTopologyRead>;
	getRangeTopology(
		args: FokosProtocolField,
		shardGroup: string,
		routingHash: RoutingHash,
		ifNoneMatch?: string,
	): Promise<FokosTopologyRead>;
};

/** The RPC methods of an admin Durable Object that the entrypoint helper calls. */
export type FokosTopologyAdminRpc = Pick<FokosTopologyAdminMethods, "getTopology" | "getRangeTopology">;
