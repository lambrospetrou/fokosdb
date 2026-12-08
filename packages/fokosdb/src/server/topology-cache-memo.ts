/**
 * The topology cache options of a Durable Object. Only the Durable Objects import this module, so the
 * client does not load it.
 */
import type { FokosPlatform } from "../shared/platform.js";
import type { FokosTopologyCacheOptions } from "../sharding/topology-cache.js";
import type { DataNamespaceKey } from "../shared/do-stubs.js";
import type { FokosDBStubContext } from "../shared/partition-context.js";
import { topologyCacheFor, type TopologyRefreshSettings } from "../shared/topology-hooks.js";

/**
 * The topology cache options of a Durable Object, made again only when its policy or its settings
 * change. The runtime asks for them at each forward, and the same object keeps the cost low.
 */
export class TopologyCacheMemo {
	#policy: object | undefined;
	#settings: TopologyRefreshSettings = {};
	#options: FokosTopologyCacheOptions | undefined;

	/** `binding` selects the namespace that holds the shard group of the Durable Object. */
	constructor(
		private readonly waitUntil: (promise: Promise<unknown>) => void,
		private readonly binding: DataNamespaceKey,
		private readonly platform: FokosPlatform,
	) {}

	get(ctx: FokosDBStubContext, settings: TopologyRefreshSettings): FokosTopologyCacheOptions | undefined {
		if (
			ctx.policy !== this.#policy ||
			settings.refreshMs !== this.#settings.refreshMs ||
			settings.refreshTimeoutMs !== this.#settings.refreshTimeoutMs
		) {
			this.#policy = ctx.policy;
			this.#settings = settings;
			this.#options = topologyCacheFor(ctx, this.binding, this.waitUntil, this.platform, settings);
		}
		return this.#options;
	}
}
