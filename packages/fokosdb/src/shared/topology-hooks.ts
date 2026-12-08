/**
 * The hooks that connect a table to its topology cache: the topology cache options of a client or a
 * runtime. A table with no `topologyEntrypoint` gets no topology cache. `server/topology-cache-memo.ts`
 * keeps the options of a Durable Object, and `server/admin-outbox.ts` has the admin outbox.
 */
import { exports } from "cloudflare:workers";
import type { FokosPlatform } from "./platform.js";
import type { FokosTopologyCacheOptions } from "../sharding/topology-cache.js";
import { topologyAdminAddress, type DataNamespaceKey, type TopologyAdminAddress } from "./do-stubs.js";
import invariant from "./invariant.js";
import type { FokosDBStubContext } from "./partition-context.js";

/** The refresh settings of a topology cache. Absent values take the defaults of the cache. */
export type TopologyRefreshSettings = { refreshMs?: number; refreshTimeoutMs?: number };

export type TopologyEntrypointFactory = (opts: { props: TopologyAdminAddress }) => Fetcher;

/**
 * The topology cache options of the shard group of `ctx`, or undefined when the table has no
 * `topologyEntrypoint` or no `nsAdminFp`. `binding` selects the namespace that holds the shard group.
 * The fetch calls the entrypoint through the `exports` of the Worker. A caller can make the options
 * for each request, so they compute the admin address only when they fetch.
 */
export function topologyCacheFor(
	ctx: FokosDBStubContext,
	binding: DataNamespaceKey,
	waitUntil: (promise: Promise<unknown>) => void,
	platform: FokosPlatform,
	settings: TopologyRefreshSettings = {},
): FokosTopologyCacheOptions | undefined {
	const { topologyEntrypoint, nsAdminFp } = ctx.policy;
	if (topologyEntrypoint === undefined || nsAdminFp === undefined) {
		return undefined;
	}
	return {
		fetch: async (path, signal, routingHash) => {
			const entrypoint = (exports as unknown as Record<string, TopologyEntrypointFactory | undefined>)[topologyEntrypoint];
			if (entrypoint === undefined) {
				throw new Error(`the Worker does not export the topology entrypoint ${topologyEntrypoint}`);
			}
			// A range topology is in the admin of its routingHash.
			const props = topologyAdminAddress(ctx, binding, routingHash);
			invariant(props !== undefined, "fokos/topology-hooks: a table with a topology entrypoint has an nsAdminFp");
			return await entrypoint({ props }).fetch(`http://fokos-topology${path}`, { signal });
		},
		waitUntil,
		platform,
		// These values give the admin address, so each admin has its own entries in the isolate cache. A
		// client and a Durable Object of the same shard group share them.
		scope: JSON.stringify([nsAdminFp, ctx.topology.jurisdiction ?? null, ctx.policy[binding], ctx.topology.shardGroup]),
		...(settings.refreshMs === undefined ? {} : { refreshMs: settings.refreshMs }),
		...(settings.refreshTimeoutMs === undefined ? {} : { refreshTimeoutMs: settings.refreshTimeoutMs }),
	};
}
