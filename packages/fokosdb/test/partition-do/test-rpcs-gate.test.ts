import { runInDurableObject } from "cloudflare:test";
import { describe, expect, it } from "vitest";
import type { FokosDBPartitionDO } from "../../src/server/do-partition.js";
import { fokosErrorWith } from "../errors-matchers.js";
import { kb, makeStub } from "./helpers.js";

/** Sets `FOKOS_ENABLE_TEST_RPCS` on the env of one running instance. The vitest config sets it to true. */
async function setTestRpcs(stub: DurableObjectStub<FokosDBPartitionDO>, enabled: boolean): Promise<void> {
	await runInDurableObject(stub, (instance: FokosDBPartitionDO) => {
		const holder = instance as unknown as { env: Record<string, unknown> };
		holder.env = { ...holder.env, FOKOS_ENABLE_TEST_RPCS: enabled };
	});
}

describe("the test-only RPCs of FokosDBPartitionDO", () => {
	it("refuses status, promotedKeyStatus, and debugForcePromoteKey unless FOKOS_ENABLE_TEST_RPCS is true", async () => {
		const { ctx, stub, rpc } = makeStub();
		await rpc.status(ctx);
		await setTestRpcs(stub, false);
		try {
			await expect(rpc.status(ctx)).rejects.toThrow(fokosErrorWith("test_rpc_disabled", { operation: "status" }));
			await expect(rpc.promotedKeyStatus(ctx, { hashKey: kb("k") })).rejects.toThrow(
				fokosErrorWith("test_rpc_disabled", { operation: "promotedKeyStatus" }),
			);
			await expect(rpc.debugForcePromoteKey(ctx, { hashKey: kb("k") })).rejects.toThrow(
				fokosErrorWith("test_rpc_disabled", { operation: "debugForcePromoteKey" }),
			);
		} finally {
			await setTestRpcs(stub, true);
		}
		await expect(rpc.status(ctx)).resolves.toBeDefined();
	});
});
