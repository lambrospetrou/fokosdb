/**
 * The identity of a Durable Object namespace, and the request that resolves a namespace from it.
 *
 * A table stores the fingerprint of each of its namespaces, never a binding name. The fingerprint is a
 * property of the namespace: it is the same through each `env` binding and through `ctx.exports`.
 */
import invariant from "./invariant.js";

/**
 * The length of a namespace fingerprint: the base64url form, with no padding, of the 32 bytes of a
 * Durable Object ID. The alphabet has no "." and no "~".
 */
export const NAMESPACE_FINGERPRINT_LENGTH = 43;

/** A Durable Object namespace of any class. */
// oxlint-disable-next-line typescript/no-explicit-any
export type AnyDurableObjectNamespace = DurableObjectNamespace<any>;

/** The four namespaces of a table. */
export type FokosNamespaceRole = "partitions" | "transactionCoordinators" | "materializations" | "admin";

/**
 * What the `fokosNamespace()` override of a Durable Object class gets: the namespace of one role of one
 * table, with the fingerprint that identifies it.
 */
export type FokosNamespaceRequest = {
	readonly role: FokosNamespaceRole;
	readonly tableName: string;
	/**
	 * The shard group that the call addresses. For the `admin` role, it is the shard group whose
	 * topology the admin holds.
	 */
	readonly shardGroup: string;
	/** The jurisdiction of the table. The caller applies it to the namespace that the resolver returns. */
	readonly jurisdiction?: DurableObjectJurisdiction;
	/** The fingerprint of the namespace, with the jurisdiction applied. */
	readonly fingerprint: string;
};

/**
 * Returns the namespace of `role` whose fingerprint is `fingerprint`, with no jurisdiction applied.
 * Throws when it finds none. The fields are the fields of `FokosNamespaceRequest`, except the table
 * name. They are arguments, so a call with a known fingerprint makes no object.
 */
export type FokosNamespaceResolver = (
	role: FokosNamespaceRole,
	fingerprint: string,
	shardGroup: string,
	jurisdiction: DurableObjectJurisdiction | undefined,
) => AnyDurableObjectNamespace;

const accepted = new WeakSet<object>();

/**
 * True for a Durable Object namespace of `env` or of `ctx.exports`. The check reads the type tag of
 * the runtime object. It does not call a method, because a method call on a service binding or on a
 * `WorkerEntrypoint` export sends an RPC. The tag is a new string for each read, so the check keeps the
 * namespaces it accepted, and a client made for each request reads no tag again.
 */
export function isDurableObjectNamespace(value: unknown): value is AnyDurableObjectNamespace {
	if (typeof value !== "object" && typeof value !== "function") {
		return false;
	}
	if (value === null) {
		return false;
	}
	if (accepted.has(value)) {
		return true;
	}
	const tag = Object.prototype.toString.call(value);
	if (tag !== "[object DurableObjectNamespace]" && tag !== "[object LoopbackDurableObjectNamespace]") {
		return false;
	}
	accepted.add(value);
	return true;
}

const fingerprints = new WeakMap<object, Map<string, string>>();

/**
 * The fingerprint of `ns` in `jurisdiction`: the ID of one fixed name, in base64url with no padding.
 * Two namespaces give two different values, and a namespace that is deleted and made again gives a new
 * value. The value does not change in an isolate, so each isolate computes it one time for each object.
 */
export function namespaceFingerprint(ns: AnyDurableObjectNamespace, jurisdiction: DurableObjectJurisdiction | undefined): string {
	let byJurisdiction = fingerprints.get(ns);
	if (byJurisdiction === undefined) {
		byJurisdiction = new Map();
		fingerprints.set(ns, byJurisdiction);
	}
	const key = jurisdiction ?? "";
	let fp = byJurisdiction.get(key);
	if (fp === undefined) {
		const id = (jurisdiction === undefined ? ns : ns.jurisdiction(jurisdiction)).idFromName("fokos.fingerprint");
		fp = Uint8Array.fromHex(id.toString()).toBase64({ alphabet: "base64url", omitPadding: true });
		invariant(fp.length === NAMESPACE_FINGERPRINT_LENGTH, "fokos/namespaces: a Durable Object ID has 32 bytes");
		byJurisdiction.set(key, fp);
	}
	return fp;
}
