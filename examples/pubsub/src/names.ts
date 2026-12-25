/**
 * The names of the Durable Objects that are not in an elastic group. A name is the address of its data: do not
 * change the encoding.
 */
import { env } from "cloudflare:workers";
import type { SegmentId, ShardId } from "./types.js";

/** The root of an index, and so the root subscription shard of its group. */
export function rootOf(n0: number, index: number): number {
	return index % n0;
}

export const segmentName = (s: SegmentId) => `log/${s.topic}/${s.region}/${s.index}/${s.epoch}`;
export const shardName = (s: ShardId) => `sub/${s.topic}/${s.sub}/${s.region}/${s.index}`;
export const allocatorName = (topic: string, sub: string, k: number) => `alloc/${topic}/${sub}/${k}`;
export const statsName = (topic: string) => `stats/${topic}`;

export const segmentStub = (s: SegmentId) => env.LOG_SEGMENT_DO.getByName(segmentName(s));
export const shardStub = (s: ShardId) => env.SUB_SHARD_DO.getByName(shardName(s));
export const allocatorStub = (topic: string, sub: string, k: number) => env.SLOT_ALLOCATOR_DO.getByName(allocatorName(topic, sub, k));
export const statsStub = (topic: string) => env.STATS_DO.getByName(statsName(topic));
