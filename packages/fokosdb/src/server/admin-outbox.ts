/**
 * The admin outbox of the partitions and the coordinators. Only the Durable Objects import it, so the
 * client does not load the topology event codec.
 */
import { topologyAdminAddress, topologyAdminStub, type DataNamespaceKey } from "../shared/do-stubs.js";
import type { FokosNamespaceResolver } from "../shared/namespaces.js";
import type { FokosDBStubContext } from "../shared/partition-context.js";
import type { FokosAdminOutbox } from "../sharding/runtime-types.js";
import { topologyEventFromWire } from "../sharding/topology-encode.js";
import invariant from "../shared/invariant.js";
import { FOKOS_PROTOCOL_LEVEL } from "../protocol/sharding/level.js";

/**
 * The admin outbox of a partition or a coordinator of `ctx`, or undefined when the table has no
 * `nsAdminFp`. `binding` selects the namespace that holds the shard group of `ctx`, and `resolve` finds
 * the admin namespace.
 *
 * The outbox holds one event type now: the report of a completed repartition of this shard group.
 * - A `hash_split` goes to the admin of the shard group.
 * - A `key_promotion` goes to the admin of its routingHash, which stores the range root, and then
 *   to the admin of the shard group, which adds the routingHash to the promoted set.
 * - A `range_split` goes to the admin of its routingHash only.
 * Each keeper ignores a report that it has, so a retry that sends to both admins again is safe.
 */
export function adminOutboxFor(
	ctx: FokosDBStubContext,
	binding: DataNamespaceKey,
	resolve: FokosNamespaceResolver,
): FokosAdminOutbox | undefined {
	const address = topologyAdminAddress(ctx, binding);
	if (address === undefined) {
		return undefined;
	}
	return {
		send: async (entry) => {
			const event = topologyEventFromWire(entry.event);
			const slice = event.targets[0].slice;
			if (slice.kind !== "hash_child") {
				// `address` exists, so the table has `nsAdminFp`.
				const routingHashAddress = topologyAdminAddress(ctx, binding, slice.routingHash);
				invariant(routingHashAddress !== undefined, "routingHashAddress must exist");
				await topologyAdminStub(resolve, routingHashAddress, ctx.topology.shardGroup).registerRepartition(
					{ protocol: FOKOS_PROTOCOL_LEVEL },
					entry.event,
				);
			}
			if (event.kind !== "range_split") {
				await topologyAdminStub(resolve, address, ctx.topology.shardGroup).registerRepartition(
					{ protocol: FOKOS_PROTOCOL_LEVEL },
					entry.event,
				);
			}
		},
	};
}
