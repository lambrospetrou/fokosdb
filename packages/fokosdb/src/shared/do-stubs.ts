/**
 * The one module that resolves a Durable Object namespace from a route context and that acquires a
 * stub from it. Every caller passes a context, never a namespace, so the jurisdiction of the table
 * applies at every resolution and no call site decides whether it is needed.
 *
 * The policy holds the fingerprint of each namespace. A `FokosNamespaceResolver` of the caller finds
 * the namespace: the client resolves from its options, and a Durable Object from its own `env` and
 * `ctx.exports`. Each helper below pins the type parameter of the namespace to the class of its role.
 *
 * The class imports are type-only, so this module carries no runtime dependency on the Durable
 * Object implementations and the client never pulls them into its bundle.
 */
import type { FokosDBPartitionDO } from "../server/do-partition.js";
import type { FokosDBTransactionCoordinatorDO } from "../server/do-transaction-coordinator.js";
import type { FokosDBMaterializationDO } from "../server/materialization/do-materialization.js";
import invariant from "./invariant.js";
import type { RoutingHash } from "../sharding/hash-primitives.js";
import type { FokosDBAutoAdminDO } from "../server/do-auto-admin.js";
import type { FokosNamespaceResolver, FokosNamespaceRole } from "./namespaces.js";
import { routingHashTopologyAdminName, topologyAdminName, type FokosDBStubContext } from "./partition-context.js";

/** The policy field that holds the fingerprint of a namespace that holds data of a table. */
export type DataNamespaceKey = "nsFp" | "nsTxFp" | "nsMatFp";

/**
 * The namespace of `role` whose fingerprint is `fingerprint`, with the jurisdiction applied, if any.
 * `shardGroup` is the shard group that the call addresses.
 */
function resolveNamespace<T extends Rpc.DurableObjectBranded>(
	resolve: FokosNamespaceResolver,
	role: FokosNamespaceRole,
	fingerprint: string | undefined,
	shardGroup: string,
	jurisdiction: DurableObjectJurisdiction | undefined,
): DurableObjectNamespace<T> {
	if (fingerprint === undefined) {
		invariant(false, `fokos/do-stubs: the table has no ${role} namespace`);
	}
	const ns = resolve(role, fingerprint, shardGroup, jurisdiction) as unknown as DurableObjectNamespace<T>;
	return jurisdiction === undefined ? ns : ns.jurisdiction(jurisdiction);
}

/** The partition namespace of the context, with its jurisdiction applied. */
export function partitionNamespace(resolve: FokosNamespaceResolver, ctx: FokosDBStubContext): DurableObjectNamespace<FokosDBPartitionDO> {
	return resolveNamespace(resolve, "partitions", ctx.policy.nsFp, ctx.topology.shardGroup, ctx.topology.jurisdiction);
}

/** The coordinator namespace of the context, with its jurisdiction applied. */
export function txCoordinatorNamespace(
	resolve: FokosNamespaceResolver,
	ctx: FokosDBStubContext,
): DurableObjectNamespace<FokosDBTransactionCoordinatorDO> {
	return resolveNamespace(resolve, "transactionCoordinators", ctx.policy.nsTxFp, ctx.topology.shardGroup, ctx.topology.jurisdiction);
}

/** The materialization namespace of the context, with its jurisdiction applied. Only a table with `nsMatFp` has one. */
export function materializationNamespace(
	resolve: FokosNamespaceResolver,
	ctx: FokosDBStubContext,
): DurableObjectNamespace<FokosDBMaterializationDO> {
	return resolveNamespace(resolve, "materializations", ctx.policy.nsMatFp, ctx.topology.shardGroup, ctx.topology.jurisdiction);
}

function stubOptions(ctx: FokosDBStubContext): DurableObjectNamespaceGetDurableObjectOptions | undefined {
	return ctx.policy.locationHint === undefined ? undefined : { locationHint: ctx.policy.locationHint };
}

export function partitionStub(
	resolve: FokosNamespaceResolver,
	ctx: FokosDBStubContext,
	id: DurableObjectId,
): DurableObjectStub<FokosDBPartitionDO> {
	return partitionNamespace(resolve, ctx).get(id, stubOptions(ctx));
}

export function partitionStubByName(
	resolve: FokosNamespaceResolver,
	ctx: FokosDBStubContext,
	doName: string,
): DurableObjectStub<FokosDBPartitionDO> {
	return partitionNamespace(resolve, ctx).getByName(doName, stubOptions(ctx));
}

export function materializationStubByName(
	resolve: FokosNamespaceResolver,
	ctx: FokosDBStubContext,
	doName: string,
): DurableObjectStub<FokosDBMaterializationDO> {
	return materializationNamespace(resolve, ctx).getByName(doName, stubOptions(ctx));
}

export function txCoordinatorStubByName(
	resolve: FokosNamespaceResolver,
	ctx: FokosDBStubContext,
	doName: string,
): DurableObjectStub<FokosDBTransactionCoordinatorDO> {
	return txCoordinatorNamespace(resolve, ctx).getByName(doName, stubOptions(ctx));
}

/**
 * The fields that a partition uses to reach a coordinator of its table. They come from the route
 * context of the partition, never from a coordinator context: the coordinators of a table use the
 * `nsTxFp` namespace and the jurisdiction of the table. `shardGroup` is the coordinator group.
 */
export type ParticipantCoordinatorAddress = {
	nsTxFp: string;
	jurisdiction?: DurableObjectJurisdiction;
	shardGroup: string;
};

/**
 * The stub of a coordinator that a partition calls back from a lock. The coordinator exists already,
 * so no location hint applies.
 */
export function txCoordinatorStubForParticipant(
	resolve: FokosNamespaceResolver,
	address: ParticipantCoordinatorAddress,
	doName: string,
): DurableObjectStub<FokosDBTransactionCoordinatorDO> {
	return resolveNamespace<FokosDBTransactionCoordinatorDO>(
		resolve,
		"transactionCoordinators",
		address.nsTxFp,
		address.shardGroup,
		address.jurisdiction,
	).getByName(doName);
}

/**
 * The stub of a push target: the service binding `binding` of the Worker env, or the Durable Object
 * `objectName` of the namespace binding `binding`. A push target is not a FokosDB class, so no
 * jurisdiction and no location hint of the table apply.
 *
 * Throws when the Worker env has no such binding, or when the stub has no function `method`. Each
 * property of a stub is a function, so the check finds only a binding of the wrong kind, for example
 * a namespace with no `objectName`. A method that the target does not implement fails at the call.
 */
export function pushTargetStub(
	env: Env,
	target: { binding: string; method: string; objectName?: string },
): Record<string, (batch: unknown) => Promise<unknown>> {
	const binding: unknown = (env as unknown as Record<string, unknown>)[target.binding];
	invariant(typeof binding === "object" && binding !== null, () => `fokos/do-stubs: the Worker env has no binding ${target.binding}`);
	let stub: unknown = binding;
	if (target.objectName !== undefined) {
		const ns = binding as Partial<DurableObjectNamespace>;
		invariant(typeof ns.getByName === "function", () => `fokos/do-stubs: the binding ${target.binding} is not a Durable Object namespace`);
		stub = ns.getByName(target.objectName);
	}
	invariant(
		typeof (stub as Record<string, unknown>)[target.method] === "function",
		() => `fokos/do-stubs: the binding ${target.binding} has no method ${target.method}`,
	);
	return stub as Record<string, (batch: unknown) => Promise<unknown>>;
}

/**
 * The admin Durable Object of one shard group: the fingerprint of the admin namespace, the jurisdiction
 * of the table, and the name. The `FokosDBTopologyCache` entrypoint receives it as its `ctx.props`.
 */
export type TopologyAdminAddress = {
	nsAdminFp: string;
	jurisdiction?: DurableObjectJurisdiction;
	name: string;
};

/**
 * The admin address of the shard group of `ctx`, or undefined when the table has no `nsAdminFp`.
 * `binding` selects the namespace that holds the shard group: `nsFp` for a partition or a GSI group,
 * `nsTxFp` for a coordinator group, and `nsMatFp` for a materialization group. With `routingHash`, it
 * is the address of the admin of that promoted routingHash, which holds its range topology.
 */
export function topologyAdminAddress(
	ctx: FokosDBStubContext,
	binding: DataNamespaceKey,
	routingHash?: RoutingHash,
): TopologyAdminAddress | undefined {
	const { nsAdminFp } = ctx.policy;
	if (nsAdminFp === undefined) {
		return undefined;
	}
	const { jurisdiction, shardGroup } = ctx.topology;
	const fp = ctx.policy[binding];
	invariant(fp !== undefined, () => `fokos/do-stubs: the table has no ${binding}`);
	const name = routingHash === undefined ? topologyAdminName(shardGroup, fp) : routingHashTopologyAdminName(shardGroup, fp, routingHash);
	return jurisdiction === undefined ? { nsAdminFp, name } : { nsAdminFp, jurisdiction, name };
}

/** The stub of the admin Durable Object of `address`, which holds the topology of `shardGroup`. */
export function topologyAdminStub(
	resolve: FokosNamespaceResolver,
	address: TopologyAdminAddress,
	shardGroup: string,
): DurableObjectStub<FokosDBAutoAdminDO> {
	return resolveNamespace<FokosDBAutoAdminDO>(resolve, "admin", address.nsAdminFp, shardGroup, address.jurisdiction).getByName(
		address.name,
	);
}
