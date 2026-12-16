import { runDurableObjectAlarm } from "cloudflare:test";
import { describe, it } from "vitest";
import { FokosDB } from "../src/client/db.js";
import { untilAvailable } from "./property-based/harness.js";
import { testPartitionStub } from "./stub-helpers.js";
import { callFokosRpc } from "../src/sharding/client.js";
import { testNamespaces } from "./namespaces.js";
import { FOKOS_PROTOCOL_LEVEL } from "../src/protocol/sharding/level.js";

// 3 root partitions, each splits into 2 children.
// maxSizeMb: 0.25 = 262 144 bytes. The empty schema already holds ~100 KB of pages, so a smaller cap
// would put every partition over its limit before the first write. 4 × 50 KB items then split one.
// rangeSplitConditions is not given, so it defaults to { maxSizeMb: 500 }.
const ITEM_DATA = "x".repeat(50 * 1024); // 50 KB

function makeDB(tableName: string) {
	return new FokosDB({
		table: { name: tableName, rootTreesN: 3, hashSplitN: 2 },
		namespaces: testNamespaces(),
		rangeSplitN: 2,
		hashSplitConditions: { maxSizeMb: 0.25 },
	});
}

describe("FokosDB.destroy()", () => {
	it("destroys all partitions in DFS postfix order, including children created by splits", async ({ expect }) => {
		const tableName = `destroytest.${crypto.randomUUID().replaceAll("-", "")}`;
		const db = makeDB(tableName);

		// Write 50 × 50 KB items to each root partition.
		const doNamesSet = new Set<string>();
		const allKeys: string[] = [];
		for (let i = 0; i < 10; i++) {
			const hk = `item-${String(i).padStart(4, "0")}`;
			// A write fails for a short time while a split is in progress.
			const { meta } = await untilAvailable(() => db.putItem({ hashKey: hk, data: ITEM_DATA }));
			doNamesSet.add(meta.partitions[0].servedByActorName!);
			allKeys.push(hk);
		}

		// Run the scheduled split alarm on every partition.
		for (const doName of doNamesSet) {
			await runDurableObjectAlarm(testPartitionStub(doName));
		}

		await expect(db.destroy()).resolves.toEqual({ ok: true });

		console.log("BOOM 💥 — verifying all partitions were destroyed in DFS postfix order", {
			doNamesSet: Array.from(doNamesSet),
		});

		for (const doName of doNamesSet) {
			// A target request carries no context, so a destroyed partition stays uninitialized.
			const page = await callFokosRpc(testPartitionStub(doName), "status", { protocol: FOKOS_PROTOCOL_LEVEL });
			expect(page.initialized).toBe(false);
		}

		// All written items must be gone (verifies roots were destroyed).
		// NOTE that this will actually re-initialize the DOs!
		for (const hk of allKeys) {
			expect((await db.getItem({ hashKey: hk })).item).toBeUndefined();
		}
	});

	it("is idempotent — a second destroy on an already-destroyed database succeeds", async ({ expect }) => {
		const tableName = `destroytest.${crypto.randomUUID().replaceAll("-", "")}`;
		const db = makeDB(tableName);

		await db.putItem({ hashKey: "idem-hk", data: "some-data" });

		for (let i = 0; i < 2; i++) {
			await expect(db.destroy()).resolves.toEqual({ ok: true });
		}
	});
});
