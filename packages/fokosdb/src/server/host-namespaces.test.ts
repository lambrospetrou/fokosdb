import { env, exports } from "cloudflare:workers";
import { describe, expect, it, vi } from "vitest";
import { invariantFailure } from "../../test/errors-matchers.js";
import { withJurisdictions } from "../../test/namespaces.js";
import { namespaceFingerprint, type AnyDurableObjectNamespace, type FokosNamespaceRequest } from "../shared/namespaces.js";
import { hostNamespaceResolver } from "./host-namespaces.js";

function request(ns: AnyDurableObjectNamespace, jurisdiction?: DurableObjectJurisdiction): FokosNamespaceRequest {
	return {
		role: "partitions",
		tableName: "users",
		shardGroup: "fokos.p.users",
		fingerprint: namespaceFingerprint(ns, jurisdiction),
		...(jurisdiction === undefined ? {} : { jurisdiction }),
	};
}
const none = () => undefined;

/** A resolver of `hostNamespaceResolver` with its own cache, called with the fields of a request. */
function resolverOf(
	env: object,
	exports: object,
	override: Parameters<typeof hostNamespaceResolver>[2],
	found = new Map<string, AnyDurableObjectNamespace>(),
) {
	const resolve = hostNamespaceResolver(env, exports, override, found);
	return (req: FokosNamespaceRequest) => resolve(req.role, req.fingerprint, req.shardGroup, req.jurisdiction);
}

describe("hostNamespaceResolver", () => {
	it("finds a namespace of env by its fingerprint", () => {
		const resolve = resolverOf(env, {}, none);
		const found = resolve(request(env.CUSTOM_PARTITION_DO));
		expect(namespaceFingerprint(found, undefined)).toBe(namespaceFingerprint(env.CUSTOM_PARTITION_DO, undefined));
	});

	it("finds a namespace that only ctx.exports has", () => {
		const resolve = resolverOf({}, exports, none);
		const found = resolve(request(env.CONTROLLED_PARTITION_DO));
		expect(namespaceFingerprint(found, undefined)).toBe(namespaceFingerprint(env.CONTROLLED_PARTITION_DO, undefined));
	});

	it("compares the fingerprint with the jurisdiction of the request applied", () => {
		const partitions = withJurisdictions(env.PARTITION_DO);
		const resolve = resolverOf({ OTHER: withJurisdictions(env.CUSTOM_PARTITION_DO), PARTITION_DO: partitions }, {}, none);
		const req = request(partitions, "eu");
		expect(req.fingerprint).not.toBe(namespaceFingerprint(partitions, undefined));
		expect(resolve(req)).toBe(partitions);
	});

	it("reads no property of a value that is not a namespace, so it sends no RPC", () => {
		const read: PropertyKey[] = [];
		const rpcStub = new Proxy(() => {}, {
			get: (_target, property) => {
				read.push(property);
				return () => {
					throw new Error("an RPC method ran");
				};
			},
		});
		const resolve = resolverOf({ SERVICE: rpcStub, PARTITION_DO: env.PARTITION_DO }, { Entrypoint: rpcStub }, none);
		resolve(request(env.PARTITION_DO));
		// The type check reads only the tag symbol, never a method name.
		expect(read.every((property) => typeof property === "symbol")).toBe(true);
	});

	it("throws when no namespace has the fingerprint", () => {
		const resolve = resolverOf({ PARTITION_DO: env.PARTITION_DO }, {}, none);
		expect(() => resolve(request(env.CUSTOM_PARTITION_DO))).toThrow(invariantFailure(/has no partitions namespace of the table users/));
	});

	it("uses the answer of the override, and does not look through env or ctx.exports", () => {
		const override = vi.fn(() => env.CUSTOM_PARTITION_DO);
		const resolve = resolverOf({}, {}, override);
		const req = request(env.CUSTOM_PARTITION_DO);
		expect(namespaceFingerprint(resolve(req), undefined)).toBe(req.fingerprint);
		expect(override).toHaveBeenCalledWith(req);
	});

	it("throws when the override answers a namespace with another fingerprint", () => {
		const resolve = resolverOf(env, exports, () => env.CUSTOM_PARTITION_DO);
		expect(() => resolve(request(env.PARTITION_DO))).toThrow(
			invariantFailure(/fokosNamespace\(\) returned a namespace that is not the partitions namespace/),
		);
	});

	it("resolves each fingerprint one time for all the resolvers that share a cache", () => {
		const override = vi.fn(none);
		const found = new Map<string, AnyDurableObjectNamespace>();
		const req = request(env.PARTITION_DO);
		const first = resolverOf(env, exports, override, found)(req);
		// A later host, for example a new entrypoint instance, has no namespace to look through.
		expect(resolverOf({}, {}, override, found)(req)).toBe(first);
		expect(override).toHaveBeenCalledTimes(1);
	});
});
