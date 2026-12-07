/**
 * The namespaces of the test Worker. A test selects a namespace by its `env` binding name, and gives
 * FokosDB the namespace object.
 */
import { env, exports } from "cloudflare:workers";
import type { FokosDBPartitionDO } from "../src/server/do-partition.js";
import type { FokosDBTransactionCoordinatorDO } from "../src/server/do-transaction-coordinator.js";
import type { FokosDBMaterializationDO } from "../src/server/materialization/do-materialization.js";
import { hostNamespaceResolver } from "../src/server/host-namespaces.js";
import type { AnyDurableObjectNamespace } from "../src/shared/namespaces.js";
import type { FokosDBNamespaces } from "../src/shared/partition-context.js";

export type PartitionNamespaceKey = {
	[K in keyof Env]: Env[K] extends DurableObjectNamespace<FokosDBPartitionDO> ? K : never;
}[keyof Env];

export type TransactionCoordinatorNamespaceKey = {
	[K in keyof Env]: Env[K] extends DurableObjectNamespace<FokosDBTransactionCoordinatorDO> ? K : never;
}[keyof Env];

export type MaterializationNamespaceKey = {
	[K in keyof Env]: Env[K] extends DurableObjectNamespace<FokosDBMaterializationDO> ? K : never;
}[keyof Env];

/** The namespaces of a table, from the `env` binding names. */
export function testNamespaces(
	ns: PartitionNamespaceKey = "PARTITION_DO",
	nsTx: TransactionCoordinatorNamespaceKey = "TRANSACTION_COORDINATOR_DO",
	nsMat?: MaterializationNamespaceKey,
	admin?: true,
): FokosDBNamespaces {
	return {
		partitions: env[ns],
		transactionCoordinators: env[nsTx],
		...(nsMat === undefined ? {} : { materializations: env[nsMat] }),
		...(admin === undefined ? {} : { admin: env.FOKOS_ADMIN_DO }),
	};
}

/**
 * A copy of `ns` that has `jurisdiction()`, which workerd does not implement. The IDs of a subnamespace
 * come from the jurisdiction and the name, so each jurisdiction has a different fingerprint. Use it
 * only to compute fingerprints: the copy cannot get a stub.
 */
export function withJurisdictions(ns: AnyDurableObjectNamespace): AnyDurableObjectNamespace {
	const namespaceOf = (idFromName: (name: string) => DurableObjectId) => ({ [Symbol.toStringTag]: "DurableObjectNamespace", idFromName });
	return {
		...namespaceOf((name) => ns.idFromName(name)),
		jurisdiction: (jurisdiction: DurableObjectJurisdiction) => namespaceOf((name) => ns.idFromName(`${jurisdiction}/${name}`)),
	} as unknown as AnyDurableObjectNamespace;
}

/** The resolver of a Durable Object of the test Worker, with no override. */
export const testResolver = hostNamespaceResolver(env, exports, () => undefined);
