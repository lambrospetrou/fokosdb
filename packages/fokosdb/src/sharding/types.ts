// Primitive types shared across the sharding modules.
// This file must not import from those modules, because that makes a circular dependency.

// PartitionNodeId is an opaque identifier for a partition node in the topology.
// It is only used within the topology logic and should not be interpreted by external code.
export type PartitionNodeId = string;

export type SplitType = "hash" | "range";
export type SplitStatus = "split_queued" | "split_started" | "split_completed";
