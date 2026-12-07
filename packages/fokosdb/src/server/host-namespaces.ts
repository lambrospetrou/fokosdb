/**
 * The namespace resolver of a Durable Object or an entrypoint of FokosDB. Only the server imports it.
 */
import invariant from "../shared/invariant.js";
import { tableNameOfShardGroup } from "../shared/partition-context.js";
import {
	isDurableObjectNamespace,
	namespaceFingerprint,
	type AnyDurableObjectNamespace,
	type FokosNamespaceRequest,
	type FokosNamespaceResolver,
} from "../shared/namespaces.js";

/**
 * The namespaces that the resolvers of this isolate found, by fingerprint. A fingerprint names one
 * namespace, so the answer of one host is correct for every host of the isolate. A new
 * `FokosDBTopologyCache` instance runs for each call, and it finds its namespace here with no search.
 * A namespace object is not bound to the request that read it.
 */
const isolateNamespaces = new Map<string, AnyDurableObjectNamespace>();

/**
 * A resolver that finds a namespace by its fingerprint. It asks `override` first. When `override`
 * returns undefined, it looks through the Durable Object namespaces of `env` and of `exports`. Each
 * answer must have the fingerprint of the request, so a wrong answer throws and never selects another
 * namespace. The answers go in `found`, which is the cache of the isolate unless a test gives its own.
 */
export function hostNamespaceResolver(
	env: object,
	exports: object,
	override: (req: FokosNamespaceRequest) => AnyDurableObjectNamespace | undefined,
	found: Map<string, AnyDurableObjectNamespace> = isolateNamespaces,
): FokosNamespaceResolver {
	return (role, fingerprint, shardGroup, jurisdiction) => {
		const known = found.get(fingerprint);
		if (known !== undefined) {
			return known;
		}
		const req: FokosNamespaceRequest = {
			role,
			tableName: tableNameOfShardGroup(shardGroup),
			shardGroup,
			fingerprint,
			...(jurisdiction === undefined ? {} : { jurisdiction }),
		};
		const answer = override(req);
		if (answer !== undefined) {
			invariant(
				isDurableObjectNamespace(answer) && namespaceFingerprint(answer, req.jurisdiction) === req.fingerprint,
				() =>
					`fokos/host-namespaces: fokosNamespace() returned a namespace that is not the ${req.role} namespace of the table ${req.tableName}`,
			);
			found.set(req.fingerprint, answer);
			return answer;
		}
		for (const source of [env, exports] as Array<Record<string, unknown>>) {
			for (const key in source) {
				const candidate = source[key];
				if (isDurableObjectNamespace(candidate) && namespaceFingerprint(candidate, req.jurisdiction) === req.fingerprint) {
					found.set(req.fingerprint, candidate);
					return candidate;
				}
			}
		}
		invariant(
			false,
			() =>
				`fokos/host-namespaces: the Worker has no ${req.role} namespace of the table ${req.tableName} (shard group ${req.shardGroup}, fingerprint ${req.fingerprint}) in env or ctx.exports`,
		);
	};
}
