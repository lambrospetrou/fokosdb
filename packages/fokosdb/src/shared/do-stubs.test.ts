/**
 * The namespace accessors and the stub helpers over recorded namespace doubles. A double counts
 * every call, so a test proves which namespace a helper resolved and whether `jurisdiction()` ran.
 */
import { env } from "cloudflare:workers";
import { describe, expect, it, vi } from "vitest";
import type { AnyDurableObjectNamespace, FokosNamespaceRequest, FokosNamespaceResolver } from "./namespaces.js";
import { createTableConfig } from "./partition-context.js";
import { withJurisdictions } from "../../test/namespaces.js";
import {
	partitionNamespace,
	partitionStub,
	partitionStubByName,
	txCoordinatorNamespace,
	txCoordinatorStubByName,
	txCoordinatorStubForParticipant,
} from "./do-stubs.js";

function fakeNamespace() {
	return {
		jurisdiction: vi.fn(),
		getByName: vi.fn((name: string) => `stub-by-name:${name}`),
		get: vi.fn((id: unknown) => `stub-by-id:${String(id)}`),
	};
}

function makeEnv(jurisdiction?: DurableObjectJurisdiction, locationHint?: DurableObjectLocationHint) {
	const partitionNs = fakeNamespace();
	const coordinatorNs = fakeNamespace();
	const partitionSub = fakeNamespace();
	const coordinatorSub = fakeNamespace();
	partitionNs.jurisdiction.mockReturnValue(partitionSub);
	coordinatorNs.jurisdiction.mockReturnValue(coordinatorSub);
	// The policy holds the fingerprints of the real namespaces, and the resolver answers the doubles.
	const ctx = createTableConfig({
		table: { name: "do-stubs-test", rootTreesN: 1, hashSplitN: 2, jurisdiction },
		namespaces: {
			partitions: withJurisdictions(env.PARTITION_DO),
			transactionCoordinators: withJurisdictions(env.TRANSACTION_COORDINATOR_DO),
		},
		hashSplitConditions: { maxSizeMb: 100 },
		...(locationHint === undefined ? {} : { locationHint }),
	});
	const requests: Array<Omit<FokosNamespaceRequest, "tableName">> = [];
	const resolve: FokosNamespaceResolver = (role, fingerprint, shardGroup, jurisdiction) => {
		requests.push({ role, shardGroup, fingerprint, ...(jurisdiction === undefined ? {} : { jurisdiction }) });
		return (role === "partitions" ? partitionNs : coordinatorNs) as unknown as AnyDurableObjectNamespace;
	};
	return { resolve, requests, ctx, partitionNs, coordinatorNs, partitionSub, coordinatorSub };
}

const doId = { toString: () => "a-do-id" } as unknown as DurableObjectId;

describe("partitionNamespace", () => {
	it("returns the plain namespace and never calls jurisdiction() for a context that selects none", () => {
		const { resolve, ctx, partitionNs } = makeEnv();

		expect(partitionNamespace(resolve, ctx)).toBe(partitionNs);
		expect(partitionNs.jurisdiction).not.toHaveBeenCalled();
	});

	it("calls jurisdiction() once with the context value and returns the subnamespace", () => {
		const { resolve, ctx, partitionNs, partitionSub } = makeEnv("eu");

		expect(partitionNamespace(resolve, ctx)).toBe(partitionSub);
		expect(partitionNs.jurisdiction).toHaveBeenCalledTimes(1);
		expect(partitionNs.jurisdiction).toHaveBeenCalledWith("eu");
	});
});

describe("the namespace request", () => {
	it("names the role, the shard group, the fingerprint, and the jurisdiction of the context", () => {
		const { resolve, requests, ctx } = makeEnv("eu");

		partitionNamespace(resolve, ctx);
		txCoordinatorNamespace(resolve, ctx);
		expect(requests).toEqual([
			{
				role: "partitions",
				shardGroup: "fokos.p.do-stubs-test",
				fingerprint: ctx.policy.nsFp,
				jurisdiction: "eu",
			},
			{
				role: "transactionCoordinators",
				shardGroup: "fokos.p.do-stubs-test",
				fingerprint: ctx.policy.nsTxFp,
				jurisdiction: "eu",
			},
		]);
	});
});

describe("txCoordinatorNamespace", () => {
	it("resolves the coordinator namespace and not the partition namespace, for a context that selects none", () => {
		const { resolve, ctx, partitionNs, coordinatorNs } = makeEnv();

		expect(txCoordinatorNamespace(resolve, ctx)).toBe(coordinatorNs);
		expect(coordinatorNs.jurisdiction).not.toHaveBeenCalled();
		expect(partitionNs.jurisdiction).not.toHaveBeenCalled();
	});

	it("applies the jurisdiction to the coordinator namespace and not to the partition namespace", () => {
		const { resolve, ctx, partitionNs, coordinatorNs, coordinatorSub } = makeEnv("fedramp");

		expect(txCoordinatorNamespace(resolve, ctx)).toBe(coordinatorSub);
		expect(coordinatorNs.jurisdiction).toHaveBeenCalledTimes(1);
		expect(coordinatorNs.jurisdiction).toHaveBeenCalledWith("fedramp");
		expect(partitionNs.jurisdiction).not.toHaveBeenCalled();
	});
});

describe("stub helpers", () => {
	it.each([undefined, "eu" as const])(
		"partitionStubByName gets the stub on the resolved namespace only (jurisdiction: %s)",
		(jurisdiction) => {
			const { resolve, ctx, partitionNs, coordinatorNs, partitionSub, coordinatorSub } = makeEnv(jurisdiction);
			const target = jurisdiction === undefined ? partitionNs : partitionSub;

			expect(partitionStubByName(resolve, ctx, "p0")).toBe("stub-by-name:p0");
			expect(target.getByName).toHaveBeenCalledTimes(1);
			// No location hint is configured, so the options are undefined.
			expect(target.getByName).toHaveBeenCalledWith("p0", undefined);
			for (const other of [partitionNs, coordinatorNs, partitionSub, coordinatorSub]) {
				if (other !== target) {
					expect(other.getByName).not.toHaveBeenCalled();
				}
			}
		},
	);

	it.each([undefined, "eu" as const])("partitionStub gets the stub on the resolved namespace only (jurisdiction: %s)", (jurisdiction) => {
		const { resolve, ctx, partitionNs, coordinatorNs, partitionSub, coordinatorSub } = makeEnv(jurisdiction);
		const target = jurisdiction === undefined ? partitionNs : partitionSub;

		expect(partitionStub(resolve, ctx, doId)).toBe(`stub-by-id:${String(doId)}`);
		expect(target.get).toHaveBeenCalledTimes(1);
		expect(target.get).toHaveBeenCalledWith(doId, undefined);
		for (const other of [partitionNs, coordinatorNs, partitionSub, coordinatorSub]) {
			if (other !== target) {
				expect(other.get).not.toHaveBeenCalled();
			}
		}
	});

	it.each([undefined, "eu" as const])(
		"txCoordinatorStubByName gets the stub on the resolved coordinator namespace only (jurisdiction: %s)",
		(jurisdiction) => {
			const { resolve, ctx, partitionNs, coordinatorNs, partitionSub, coordinatorSub } = makeEnv(jurisdiction);
			const target = jurisdiction === undefined ? coordinatorNs : coordinatorSub;

			expect(txCoordinatorStubByName(resolve, ctx, "tc0")).toBe("stub-by-name:tc0");
			expect(target.getByName).toHaveBeenCalledTimes(1);
			expect(target.getByName).toHaveBeenCalledWith("tc0", undefined);
			for (const other of [partitionNs, coordinatorNs, partitionSub, coordinatorSub]) {
				if (other !== target) {
					expect(other.getByName).not.toHaveBeenCalled();
				}
			}
		},
	);

	it.each([undefined, "eu" as const])(
		"txCoordinatorStubForParticipant gets the stub on the coordinator namespace of the address only, with no options (jurisdiction: %s)",
		(jurisdiction) => {
			const { resolve, requests, ctx, partitionNs, coordinatorNs, partitionSub, coordinatorSub } = makeEnv();
			const target = jurisdiction === undefined ? coordinatorNs : coordinatorSub;
			const address = { nsTxFp: ctx.policy.nsTxFp, jurisdiction, shardGroup: `fokos.tc.do-stubs-test.${ctx.policy.nsFp}` };

			expect(txCoordinatorStubForParticipant(resolve, address, "tc0")).toBe("stub-by-name:tc0");
			expect(requests).toEqual([
				{
					role: "transactionCoordinators",
					shardGroup: address.shardGroup,
					fingerprint: ctx.policy.nsTxFp,
					...(jurisdiction === undefined ? {} : { jurisdiction }),
				},
			]);
			expect(target.getByName).toHaveBeenCalledTimes(1);
			expect(target.getByName).toHaveBeenCalledWith("tc0");
			if (jurisdiction !== undefined) {
				expect(coordinatorNs.jurisdiction).toHaveBeenCalledWith(jurisdiction);
			}
			for (const other of [partitionNs, coordinatorNs, partitionSub, coordinatorSub]) {
				if (other !== target) {
					expect(other.getByName).not.toHaveBeenCalled();
				}
			}
		},
	);

	it("stub helpers pass locationHint to get and getByName when configured", () => {
		const { resolve, ctx, partitionNs, coordinatorNs } = makeEnv(undefined, "weur");

		expect(partitionStubByName(resolve, ctx, "p0")).toBe("stub-by-name:p0");
		expect(partitionNs.getByName).toHaveBeenCalledWith("p0", { locationHint: "weur" });

		expect(partitionStub(resolve, ctx, doId)).toBe(`stub-by-id:${String(doId)}`);
		expect(partitionNs.get).toHaveBeenCalledWith(doId, { locationHint: "weur" });

		expect(txCoordinatorStubByName(resolve, ctx, "tc0")).toBe("stub-by-name:tc0");
		expect(coordinatorNs.getByName).toHaveBeenCalledWith("tc0", { locationHint: "weur" });
	});
});
