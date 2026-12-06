/**
 * Every FokosDB shard group has the same routingHash seed. The base, materialization, and GSI groups
 * of a table also have the same topology, so one key has the same position in each of their trees.
 */
import { env } from "cloudflare:workers";
import { runInDurableObject } from "cloudflare:test";
import { describe, expect, it, vi } from "vitest";
import { FokosDB, type FokosDBOptions } from "../../src/client/db.js";
import type { FokosDBMaterializationDO } from "../../src/server/materialization/do-materialization.js";
import type { FokosDBPartitionDO } from "../../src/server/do-partition.js";
import { materializationStubByName, partitionStubByName, tableFingerprint } from "../../src/shared/do-stubs.js";
import {
	createTableConfig,
	gsiTableConfig,
	materializationTableConfig,
	type FokosDBTableConfig,
} from "../../src/shared/partition-context.js";
import { FokosRouter } from "../../src/sharding/router.js";
import { KeyCodec } from "../../src/sharding/key-codec.js";
import type { FokosRouteContext } from "../../src/sharding/route-context.js";
import { TARGET_WAIT } from "../partition-do/helpers.js";
import { testRoutingHashSeedResolver } from "../routing-hash.js";

const ROOTS = 4;
const KEYS = Array.from({ length: 16 }, (_, i) => `key-${i}`);

function rootsOf(table: FokosDBTableConfig) {
	return new FokosRouter(table.topology, table.rangeConfig, table.policy, table.policyVersion, testRoutingHashSeedResolver).allRoots();
}

/** The hash keys of the rows in `column` of `table` in one Durable Object, in order. */
function hashKeysIn(state: DurableObjectState, table: string, column: string): string[] {
	return state.storage.sql
		.exec<{ hk: ArrayBuffer }>(`SELECT ${column} AS hk FROM ${table}`)
		.toArray()
		.map((row) => KeyCodec.decode(KeyCodec.asKeyBytes(new Uint8Array(row.hk))) as string)
		.sort();
}

async function partitionHashKeys(ctx: FokosRouteContext<FokosDBTableConfig["policy"]>): Promise<string[]> {
	return await runInDurableObject(partitionStubByName(env, ctx, ctx.doName), (_instance: FokosDBPartitionDO, state: DurableObjectState) =>
		hashKeysIn(state, "items", "hk"),
	);
}

async function materializationHashKeys(ctx: FokosRouteContext<FokosDBTableConfig["policy"]>): Promise<string[]> {
	return await runInDurableObject(
		materializationStubByName(env, ctx, ctx.doName),
		(_instance: FokosDBMaterializationDO, state: DurableObjectState) => hashKeysIn(state, "latest_items", "base_hk"),
	);
}

describe("one routingHash seed for the data groups of a table", () => {
	it("puts the keys of each base root in the root with the same index of the materialization group and of a key-aligned GSI", async () => {
		const options = {
			table: {
				name: `seedalign.${crypto.randomUUID()}`,
				ns: "PARTITION_DO",
				nsTx: "TRANSACTION_COORDINATOR_DO",
				nsMat: "KEY_ALIGNED_GSI_MATERIALIZATION_DO",
				rootTreesN: ROOTS,
				hashSplitN: 2,
			},
			captureChanges: true,
		} satisfies FokosDBOptions;
		const db = new FokosDB(options);
		for (const hashKey of KEYS) {
			await db.putItem({ hashKey, data: { n: 1 } });
		}

		const base = createTableConfig(options);
		const baseRoots = rootsOf(base);
		const matRoots = rootsOf(materializationTableConfig(base, tableFingerprint(env, baseRoots[0])));
		const gsiRoots = rootsOf(gsiTableConfig(base, "byKey"));
		const baseKeys = await Promise.all(baseRoots.map(partitionHashKeys));
		expect(baseKeys.flat().sort()).toEqual([...KEYS].sort());
		// More than one root holds keys, so a root of another index in a downstream group is a real fault.
		expect(baseKeys.filter((keys) => keys.length > 0).length).toBeGreaterThan(1);

		await vi.waitFor(async () => {
			expect(await Promise.all(matRoots.map(materializationHashKeys))).toEqual(baseKeys);
			// The GSI hash key is the base hash key, so each GSI entry has the hash key of its base item.
			expect(await Promise.all(gsiRoots.map(partitionHashKeys))).toEqual(baseKeys);
		}, TARGET_WAIT);
	});
});
