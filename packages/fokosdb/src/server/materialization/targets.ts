/**
 * The target definitions of `FokosDBMaterializationDO`, the wire types of a push target, and the lookup
 * of the stub of a push target.
 */
import type { ExpressionValue, ProjectionExpression } from "../../protocol/fokosdb/expressions.js";
import invariant from "../../shared/invariant.js";
import { isValidTargetId } from "../../shared/partition-context.js";
import { analyzeExpressionValue, validateProjectionExpression } from "../../shared/expression/semantic.js";
import type { ReadItemValue } from "../../shared/types.js";
import type { HashKey, SortKey } from "../../protocol/fokosdb/items.js";

export type GsiTargetDefinition = {
	kind: "gsi";
	targetId: string;
	hashKey: ExpressionValue;
	sortKey?: ExpressionValue;
	projection?: readonly ProjectionExpression[];
};

export type PushSinkTargetDefinition = {
	kind: "push_sink";
	targetId: string;
	/**
	 * The name of a service binding (`WorkerEntrypoint`) or of a `DurableObjectNamespace`. By default, the
	 * materialization Durable Object reads `env[binding]` first, and then `ctx.exports[binding]`. When both
	 * have the name, it uses the one of `env` and logs a warning. `fokosPushTargetBinding()` can change it.
	 */
	binding: string;
	/** RPC method name that receives a `PushTargetBatch`. */
	method: string;
	/** Target DO name when `binding` is a `DurableObjectNamespace`. */
	objectName?: string;
};

export type FokosTargetDefinition = GsiTargetDefinition | PushSinkTargetDefinition;

export type PushTargetItem = {
	baseHashKey: HashKey;
	/** Absent when the base item has no sort key. */
	baseSortKey?: SortKey;
	revision: number;
	deleted: boolean;
	/** The complete item. Absent when `deleted` is true. */
	value?: ReadItemValue;
	/** Epoch UTC seconds. Absent when the item has no TTL or when `deleted` is true. */
	ttlAt?: number;
};

export type PushTargetBatch = {
	/** The name of the base table, with no `fokos.` shard group prefix. */
	tableName: string;
	/** The Durable Object jurisdiction of the base table. Absent when the table selects none. */
	jurisdiction?: DurableObjectJurisdiction;
	/**
	 * The location hint of the base table. Absent when the table has none. It is best-effort placement
	 * advice, and a new policy of the table can change it.
	 */
	locationHint?: DurableObjectLocationHint;
	/** The target that sends the batch. Each target has its own epoch and its own ancestor fences. */
	targetId: string;
	/** The `DurableObjectId` of the sending `FokosDBMaterializationDO`, as `DurableObjectId.toString()` gives it (hex). */
	producerId: string;
	epoch: number;
	ancestorFences: readonly { ancestorId: string; minEpoch: number }[];
	items: readonly PushTargetItem[];
};

/** One result for each item of the batch, in batch order. */
export type PushTargetResult = { outcome: "applied" } | { outcome: "retry"; code?: string } | { outcome: "rejected"; code: string };

/** The most GSI targets of one table. */
const MAX_GSI_TARGETS = 10;

/**
 * Throws when the target list is not valid. A `targetId` is not empty, has no `~`, and is unique.
 * The expressions of a GSI target are valid, and no projection value of a GSI target is only bytes.
 * Push projections are not supported yet.
 */
export function validateTargets(targets: readonly FokosTargetDefinition[]): void {
	const ids = new Set<string>();
	let gsiCount = 0;
	for (const target of targets) {
		invariant(
			isValidTargetId(target.targetId),
			() => `fokos/mat: the targetId ${JSON.stringify(target.targetId)} must be a non-empty string with no "~"`,
		);
		invariant(!ids.has(target.targetId), () => `fokos/mat: the targetId ${target.targetId} is not unique`);
		ids.add(target.targetId);
		switch (target.kind) {
			case "gsi":
				gsiCount += 1;
				invariant(gsiCount <= MAX_GSI_TARGETS, () => `fokos/mat: a table has at most ${MAX_GSI_TARGETS} GSI targets`);
				analyzeExpressionValue(target.hashKey, "projection");
				if (target.sortKey !== undefined) {
					analyzeExpressionValue(target.sortKey, "projection");
				}
				if (target.projection !== undefined) {
					validateProjectionExpression(target.projection, { jsonDocument: true });
				}
				break;
			case "push_sink":
				invariant(
					typeof target.binding === "string" && target.binding.length > 0,
					() => `fokos/mat: the push target ${target.targetId} has no binding`,
				);
				invariant(
					typeof target.method === "string" && target.method.length > 0,
					() => `fokos/mat: the push target ${target.targetId} has no method`,
				);
				invariant(
					target.objectName === undefined || (typeof target.objectName === "string" && target.objectName.length > 0),
					() => `fokos/mat: the objectName of the push target ${target.targetId} must be a non-empty string`,
				);
				invariant(
					!("projection" in target) || (target as { projection?: unknown }).projection === undefined,
					() => `fokos/mat: the push target ${target.targetId} has a projection, which is not supported yet`,
				);
				break;
			default:
				invariant(false, () => `fokos/mat: the target kind ${String((target as { kind?: unknown }).kind)} is not known`);
		}
	}
}

const warnedPushBindings = new Set<string>();

/**
 * The default object of the push target binding `binding`. The order is fixed: first `env[binding]`,
 * then `exports[binding]`, which is the `ctx.exports` of the Durable Object. When both have the name,
 * it uses the value of `env` and logs a warning one time for each name in the isolate.
 */
export function pushTargetBinding(env: object, exports: object | undefined, binding: string): unknown {
	const fromEnv = (env as Record<string, unknown>)[binding];
	const fromExports = (exports as Record<string, unknown> | undefined)?.[binding];
	if (fromEnv !== undefined && fromExports !== undefined && !warnedPushBindings.has(binding)) {
		warnedPushBindings.add(binding);
		console.warn({
			message: "fokos/mat: env and ctx.exports both have the push target binding, and FokosDB uses the one of env",
			binding,
		});
	}
	return fromEnv ?? fromExports;
}

/**
 * The stub of a push target, from `bound`, the object of the binding of `target`: a service binding,
 * or the Durable Object `objectName` of a namespace. A push target is not a FokosDB class, so no
 * jurisdiction and no location hint of the table apply.
 *
 * Throws when `bound` is not an object or a function (a `ctx.exports` value is a function), or when
 * the stub has no function `method`. Each property of a stub is a function, so the check finds only a
 * binding of the wrong kind, for example a namespace with no `objectName`. A method that the target
 * does not implement fails at the call.
 */
export function pushTargetStub(
	bound: unknown,
	target: { binding: string; method: string; objectName?: string },
): Record<string, (batch: unknown) => Promise<unknown>> {
	invariant(
		(typeof bound === "object" && bound !== null) || typeof bound === "function",
		() =>
			`fokos/mat: the Worker has no push target binding ${target.binding} in env or ctx.exports, or fokosPushTargetBinding() returned no object`,
	);
	let stub: unknown = bound;
	if (target.objectName !== undefined) {
		const ns = bound as Partial<DurableObjectNamespace>;
		invariant(typeof ns.getByName === "function", () => `fokos/mat: the binding ${target.binding} is not a Durable Object namespace`);
		stub = ns.getByName(target.objectName);
	}
	invariant(
		typeof (stub as Record<string, unknown>)[target.method] === "function",
		() => `fokos/mat: the binding ${target.binding} has no method ${target.method}`,
	);
	return stub as Record<string, (batch: unknown) => Promise<unknown>>;
}
