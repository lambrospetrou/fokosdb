/** The entries of the partitions that ran a request, as an answer carries them and as the client gives them. */
/** One partition that ran a request. */
export type PartitionMeta = {
	/** The DurableObjectId of the partition, 64 hex characters. */
	servedByActorId: string;
	/** The name of the partition. Absent when the client does not know it. */
	servedByActorName?: string;
	/** FOR DEBUGGING ONLY. The depth in the hash tree. Absent for a range partition, which has no hash depth. */
	hashDepth?: number;
	/** FOR DEBUGGING ONLY. The depth in the range tree. Absent for a hash partition, which has no range depth. */
	rangeDepth?: number;
	/** Absent when the partition did not answer, or when its answer carries no counts. */
	rowsRead?: number;
	/** Absent when the partition did not answer, or when its answer carries no counts. */
	rowsWritten?: number;
	/** Absent when the partition did not answer, or when its answer carries no counts. */
	databaseSize?: number;
};

/** The `meta` of every result and every error of a FokosDB method. */
export type FokosMeta<P extends PartitionMeta = PartitionMeta> = {
	/** The partition-to-partition forwards of the whole request. */
	forwardCount: number;
	/** One entry for each partition that ran the request. */
	partitions: P[];
	/** The transaction coordinator that answered. Present only on the coordinator path of `transactWriteItems`. */
	txCoordinator?: PartitionMeta;
};

/**
 * The entry that a partition writes about itself into its answer. It holds no name and no partition ID,
 * because both can hold the keys, so the size of an entry does not depend on the keys.
 */
export type WirePartitionMeta = {
	actorId: string;
	/** Absent in the entry that a range partition writes. */
	hashDepth?: number;
	/** Absent in the entry that a hash partition writes. */
	rangeDepth?: number;
	rowsRead?: number;
	rowsWritten?: number;
	databaseSize?: number;
};

export type OperationMetrics = {
	rowsRead: number;
	rowsWritten: number;
	databaseSize: number;
};
