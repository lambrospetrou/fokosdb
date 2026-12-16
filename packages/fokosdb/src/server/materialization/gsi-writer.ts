/**
 * The writer of the GSI tables of a `FokosDBMaterializationDO`. It holds one `FokosShardingClient` for each
 * GSI shard group, sends `gsiWriteEntries` to the owner partition of each entry, and maps each entry
 * to one outcome. It does not use `FokosDB`.
 */
import { itemSpan } from "../../sharding/storage-position.js";
import { classifyBatchFailure } from "../../shared/batch-failure.js";
import { gsiTableConfig } from "../../shared/partition-context.js";
import type { FokosDBPolicy, FokosDBRouteContext, FokosDBTableConfig } from "../../protocol/fokosdb/policy.js";
import { FokosShardingClient } from "../../sharding/client.js";
import type { RoutingHashSeedResolver } from "../../sharding/hash-primitives.js";
import type { FokosPlatform } from "../../shared/platform.js";
import type { FokosTopologyCacheOptions } from "../../sharding/topology-cache.js";
import type { PartitionOps } from "../do-partition.js";
import type { GsiWriteEntriesRequest } from "../../protocol/fokosdb/materialization.js";
import type { GsiEntryOutcome } from "./target-runner.js";
import type { GsiTargetDefinition } from "./targets.js";

export type GsiWriterDeps = {
	/** The table configuration of this materialization partition. */
	table: () => FokosDBTableConfig;
	stub: (ctx: FokosDBRouteContext, doName: string) => DurableObjectStub;
	/** The routingHash seed resolver of the host class. */
	routingHashSeedResolver: RoutingHashSeedResolver;
	platform: FokosPlatform;
	/** The topology cache options of a GSI table, or undefined when the table does not use the cache. */
	topologyCache: (table: FokosDBTableConfig) => FokosTopologyCacheOptions | undefined;
};

export class GsiWriter {
	readonly #deps: GsiWriterDeps;
	readonly #clients = new Map<string, { policyVersion: number; client: FokosShardingClient<FokosDBPolicy, PartitionOps> }>();

	constructor(deps: GsiWriterDeps) {
		this.#deps = deps;
	}

	/** One outcome for each entry, in order. No retry: the target runner retries with its own rules. */
	async write(target: GsiTargetDefinition, req: GsiWriteEntriesRequest): Promise<GsiEntryOutcome[]> {
		const client = this.#client(target.targetId);
		const out: Array<GsiEntryOutcome | undefined> = Array.from({ length: req.items.length });
		const parts = await client.fanOut("gsiWriteEntries", req.items.map(itemSpan), (at) => ({ ...req, items: at.map((i) => req.items[i]) }));
		for (const part of parts) {
			if (part.status === "fulfilled") {
				const { value } = part.value;
				for (const { opIndex } of value.applied) {
					out[opIndex] = { outcome: "applied" };
				}
				for (const failure of value.failed) {
					for (const opIndex of failure.opIndexes) {
						out[opIndex] = { outcome: failure.outcome, code: failure.code };
					}
				}
				continue;
			}
			const failure = classifyBatchFailure(part.reason, { write: true, local: false });
			for (const i of part.footprintIndexes) {
				out[i] = { outcome: failure.outcome, code: failure.code, wholeCall: true };
			}
		}
		return out.map((outcome) => outcome ?? { outcome: "unknown", code: "invariant_failed" });
	}

	#client(indexName: string): FokosShardingClient<FokosDBPolicy, PartitionOps> {
		const table = gsiTableConfig(this.#deps.table(), indexName);
		const cached = this.#clients.get(indexName);
		if (cached !== undefined && cached.policyVersion === table.policyVersion) {
			return cached.client;
		}
		const topologyCache = this.#deps.topologyCache(table);
		const client = new FokosShardingClient<FokosDBPolicy, PartitionOps>({
			...table,
			stub: this.#deps.stub,
			routingHashSeedResolver: this.#deps.routingHashSeedResolver,
			platform: this.#deps.platform,
			...(topologyCache === undefined ? {} : { topologyCache }),
		});
		this.#clients.set(indexName, { policyVersion: table.policyVersion, client });
		return client;
	}
}
