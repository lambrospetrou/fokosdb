import { runInDurableObject } from "cloudflare:test";
import { describe, it, vi } from "vitest";
import type { FokosDBPartitionDO } from "../../src/server/do-partition.js";
import type { FokosDBRouteContext } from "../../src/shared/partition-context.js";
import { FOKOS_KV_KEYS } from "../../src/sharding/sharding-store.js";
import { fokosErrorWith } from "../errors-matchers.js";
import { kb, makeStub } from "./helpers.js";
import { fokosOf } from "../fokos-of.js";

/** The same partition, with other split thresholds and another policy version. */
function withPolicy(ctx: FokosDBRouteContext, policyVersion: number, maxSizeMb: number): FokosDBRouteContext {
	return { ...ctx, policyVersion, policy: { ...ctx.policy, hashSplitConditions: { maxSizeMb } } };
}

describe("FokosDBPartitionDO - policy version", () => {
	it("stores a higher version, and ignores an equal or a lower one", async ({ expect }) => {
		const { ctx, stub, rpc } = makeStub({ policyVersion: 1, hashSplitConditions: { maxSizeMb: 100 } });
		const put = async (c: FokosDBRouteContext) =>
			await rpc.apiPutItem(c, { hashKey: kb("hk"), sortKey: kb("sk"), data: "v", kind: "text" });
		// Read the stored values WITHOUT a request, so the read does not write them.
		const stored = async () =>
			await runInDurableObject(stub, (instance: FokosDBPartitionDO, state) => ({
				maxSizeMb: fokosOf(instance).policy().hashSplitConditions.maxSizeMb,
				policyVersion: fokosOf(instance).routeContext().policyVersion,
				kv: state.storage.kv.get<{ policyVersion: number }>(FOKOS_KV_KEYS.POLICY)?.policyVersion,
			}));

		await put(ctx);
		expect(await stored()).toEqual({ maxSizeMb: 100, policyVersion: 1, kv: 1 });

		// An older client during a deploy.
		await put(withPolicy(ctx, 0, 50));
		expect(await stored()).toEqual({ maxSizeMb: 100, policyVersion: 1, kv: 1 });

		// The same version with other values. A peer forwards its stored values with this version.
		await put(withPolicy(ctx, 1, 70));
		expect(await stored()).toEqual({ maxSizeMb: 100, policyVersion: 1, kv: 1 });

		await put(withPolicy(ctx, 2, 30));
		expect(await stored()).toEqual({ maxSizeMb: 30, policyVersion: 2, kv: 2 });
	});

	it("logs a warning once for each stored version when an equal version has other values", async ({ expect }) => {
		const { ctx, rpc } = makeStub({ policyVersion: 1, hashSplitConditions: { maxSizeMb: 100 } });
		const put = async (c: FokosDBRouteContext) =>
			await rpc.apiPutItem(c, { hashKey: kb("hk"), sortKey: kb("sk"), data: "v", kind: "text" });
		await put(ctx);

		const lines: Record<string, unknown>[] = [];
		const warn = vi.spyOn(console, "warn").mockImplementation((line: unknown) => void lines.push(line as Record<string, unknown>));
		try {
			const conflicts = () => lines.filter((l) => String(l.message).includes("has the stored policyVersion and other options"));
			// Equal values: no warning.
			await put(ctx);
			expect(conflicts()).toHaveLength(0);

			const conflicting = withPolicy(ctx, 1, 70);
			await put(conflicting);
			await put(withPolicy(ctx, 1, 50));
			expect(conflicts()).toEqual([
				expect.objectContaining({
					policyVersion: 1,
					storedRangeConfig: ctx.rangeConfig,
					requestRangeConfig: conflicting.rangeConfig,
					storedPolicy: ctx.policy,
					requestPolicy: conflicting.policy,
				}),
			]);

			// A higher version replaces the values, and a conflict at that version logs again.
			await put(withPolicy(ctx, 2, 30));
			await put(withPolicy(ctx, 2, 40));
			expect(conflicts()).toEqual([
				expect.objectContaining({ policyVersion: 1 }),
				expect.objectContaining({
					policyVersion: 2,
					storedPolicy: expect.objectContaining({ hashSplitConditions: { maxSizeMb: 30 } }),
					requestPolicy: expect.objectContaining({ hashSplitConditions: { maxSizeMb: 40 } }),
				}),
			]);
		} finally {
			warn.mockRestore();
		}
	});

	it("rejects a request with a policy version that is not a non-negative integer", async ({ expect }) => {
		const { ctx, stub, rpc } = makeStub();
		const req = { hashKey: kb("hk"), sortKey: kb("sk"), data: "v", kind: "text" as const };
		await rpc.apiPutItem(ctx, req);

		// runInDurableObject keeps the caught rejection inside the execution context of the DO, so it does
		// not leak as an unhandled rejection at the worker level.
		await runInDurableObject(stub, async (instance: FokosDBPartitionDO) => {
			await expect(instance.apiPutItem(withPolicy(ctx, 1.5, 50), req)).rejects.toThrow(fokosErrorWith("partition_context_options_invalid"));
		});
	});
});
