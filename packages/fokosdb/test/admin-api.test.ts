import { describe, expect, it } from "vitest";
import { FokosDB, type FokosDBOptions } from "../src/client/db.js";
import { KeyCodec } from "../src/sharding/key-codec.js";
import { encodeRangeComponent, PartitionIdHelper, resolveDescendantHashPartitionContext } from "../src/sharding/partition-id.js";
import { fokosErrorWith } from "./errors-matchers.js";
import { testNamespaces } from "./namespaces.js";
import { started } from "./partition-do/helpers.js";
import { makePartition, TestPartition } from "./partition-do/partition-harness.js";

/** The options of a client of the table `tableName`, with the same policy as `makePartition`. */
function options(tableName: string): FokosDBOptions {
	return {
		table: { name: tableName, rootTreesN: 1, hashSplitN: 2, coordinatorRootsN: 1 },
		namespaces: testNamespaces(),
		rangeSplitN: 2,
		hashSplitConditions: { maxSizeMb: 100 },
		rangeSplitConditions: { maxSizeMb: 500 },
	};
}

function table(): { db: FokosDB; root: TestPartition } {
	const tableName = `admin.${crypto.randomUUID()}`;
	return { db: new FokosDB(options(tableName)), root: makePartition({ tableName }) };
}

describe("FokosDB.admin", () => {
	it("splits a root by its logical name, and answers a partition that does not exist with no request to it", async () => {
		const { db, root } = table();
		const queued = await db.admin.repartition({ kind: "hash_split", target: { partitionLogicalName: "h.0" } });
		expect(queued).toEqual({
			queued: true,
			kind: "hash_split",
			partitionId: root.ctx.partitionId,
			repartitionId: expect.any(String),
			state: "queued",
		});
		await root.awaitSplitCompleted();
		const [, child] = root.hashChildren();

		const repartitionId = (queued as { repartitionId: string }).repartitionId;
		expect(await db.admin.repartitionStatus({ partitionId: root.ctx.partitionId })).toMatchObject({
			exists: true,
			partitionLogicalName: "h.0",
			role: "router",
			split: {
				repartitionId,
				origin: "admin",
				copy: "pages",
				children: root.hashChildren().map((c, index) => ({
					index,
					partitionId: c.ctx.partitionId,
					copyState: "none",
					acknowledged: true,
				})),
			},
		});
		expect(await db.admin.repartitionStatus({ partitionLogicalName: "h.0.1" })).toMatchObject({
			exists: true,
			partitionId: child.ctx.partitionId,
			doName: child.ctx.doName,
			partitionLogicalName: "h.0.1",
			interval: { kind: "hash", rootIndex: 0, path: [1] },
			depth: 1,
			role: "owner",
			import: null,
			trim: null,
			split: null,
		});

		// A key target with the partition ID of the first answer refuses after the split.
		expect(
			await db.admin.repartition({ kind: "hash_split", target: { hashKey: "k", expectedPartitionId: root.ctx.partitionId } }),
		).toMatchObject({ queued: false, reason: "expected_partition_mismatch" });

		const below = resolveDescendantHashPartitionContext(child.ctx, [0]);
		expect(await db.admin.repartitionStatus({ partitionLogicalName: "h.0.1.0" })).toEqual({
			exists: false,
			partitionId: below.partitionId,
		});
		expect(await db.admin.repartition({ kind: "hash_split", target: { partitionId: below.partitionId } })).toEqual({
			queued: false,
			kind: "hash_split",
			partitionId: below.partitionId,
			reason: "partition_not_found",
		});
		expect(await started(below.doName)).toBe(false);
	});

	it("refuses a target that is not valid, and sends no request", async () => {
		const { db, root } = table();
		const invalid = fokosErrorWith("admin_repartition_invalid");
		// The root, an index, or the depth is outside the topology, a number does not fit its byte, or the syntax is wrong.
		const tooDeep = "h.0" + ".0".repeat(65);
		for (const partitionLogicalName of ["h.1", "h.0.2", tooDeep, "h.0.256", "h.00", "h", "h.0.", "x.0"]) {
			await expect(db.admin.repartitionStatus({ partitionLogicalName })).rejects.toThrow(invalid);
		}
		for (const partitionId of ["zz", "0000", "02"]) {
			await expect(db.admin.repartitionStatus({ partitionId })).rejects.toThrow(invalid);
		}
		await expect(db.admin.repartition({ kind: "merge" } as never)).rejects.toThrow(invalid);
		await expect(db.admin.repartitionStatus({ hashKey: "" })).rejects.toThrow(fokosErrorWith("hash_key_empty"));
		expect(await started(root.ctx.doName)).toBe(false);
	});

	it("refuses a copy method that is not known", async () => {
		const { db, root } = table();
		const target = { partitionLogicalName: "h.0" };
		await expect(db.admin.repartition({ kind: "hash_split", target, copy: "fork" as never })).rejects.toThrow(
			fokosErrorWith("admin_repartition_invalid", { copy: "fork" }),
		);
		expect((await root.status()).split).toBeNull();
	});

	it("promotes a key, and gives its hash leaf and the range partitions of its items", async () => {
		const { db, root } = table();
		expect(await db.admin.repartition({ kind: "key_promotion", hashKey: "hot" })).toMatchObject({
			queued: true,
			kind: "key_promotion",
			partitionId: root.ctx.partitionId,
		});
		const rangeRoot = await root.awaitPromoted("hot");
		expect(await db.admin.repartitionStatus({ hashKey: "hot" })).toMatchObject({
			partitionId: root.ctx.partitionId,
			promotion: { state: "cleaned", origin: "admin", copy: "pages", rangeRootPartitionId: rangeRoot.ctx.partitionId },
		});
		const routingHash = PartitionIdHelper.rangeRoutingHash(rangeRoot.ctx.partitionId).toHex();
		const rangeRootStatus = await db.admin.repartitionStatus({ hashKey: "hot", sortKey: "a" });
		expect(rangeRootStatus).toMatchObject({
			partitionId: rangeRoot.ctx.partitionId,
			interval: { kind: "range", routingHash, start: null, end: null },
		});
		expect(rangeRootStatus).not.toHaveProperty("partitionLogicalName");

		// A binary sort key sorts after a string sort key, so the boundary between them is binary.
		const binary = new Uint8Array([1, 2, 3]);
		await db.putItem({ hashKey: "hot", sortKey: "a", data: "x" });
		await db.putItem({ hashKey: "hot", sortKey: binary, data: "x" });
		expect(await db.admin.repartition({ kind: "range_split", target: { hashKey: "hot" } })).toMatchObject({
			queued: true,
			partitionId: rangeRoot.ctx.partitionId,
		});
		await rangeRoot.awaitSplitCompleted();
		const status = await db.admin.repartitionStatus({ hashKey: "hot", sortKey: binary });
		if (!status.exists || status.interval.kind !== "range" || !status.interval.start) {
			throw new Error(`expected a range child with a start boundary: ${JSON.stringify(status)}`);
		}
		const decoded = PartitionIdHelper.decode(PartitionIdHelper.partitionIdToBytes(status.partitionId));
		if (decoded.schema !== PartitionIdHelper.SCHEMA_RANGE_V1 || !decoded.startBoundary) {
			throw new Error(`${status.partitionId}: not a range child with a start boundary`);
		}
		const { hk, sk } = decoded.startBoundary;
		expect(hk).toEqual(KeyCodec.encode("hot"));
		expect(status.interval.start).toEqual({
			hk: encodeRangeComponent(hk),
			sk: encodeRangeComponent(sk),
			hkBytes: hk.toBase64({ alphabet: "base64url", omitPadding: true }),
			skBytes: sk.toBase64({ alphabet: "base64url", omitPadding: true }),
		});
		expect(status.interval.start.hk).toBe("hot");
		expect(status.interval.start.sk.startsWith("~b")).toBe(true);
	});

	it("splits a coordinator root of the coordinator shard group, and refuses a target in a wrong shard group", async () => {
		const { db, root } = table();
		const queued = await db.admin.repartition({ kind: "hash_split", target: { group: "coordinators", partitionLogicalName: "h.0" } });
		expect(queued).toMatchObject({ queued: true, kind: "hash_split" });
		expect(await db.admin.repartitionStatus({ group: "coordinators", partitionId: queued.partitionId })).toMatchObject({
			exists: true,
			partitionLogicalName: "h.0",
			doName: expect.stringMatching(/^fokos\.tc\..*~h\.0$/),
			split: { kind: "hash_split", origin: "admin" },
		});
		// A key target in the coordinator shard group, or a shard group that is not known, would go to a
		// partition that the caller does not want.
		const invalid = fokosErrorWith("admin_repartition_invalid");
		const keyTarget = { kind: "hash_split", target: { group: "coordinators", hashKey: "k" } };
		await expect(db.admin.repartition(keyTarget as never)).rejects.toThrow(invalid);
		await expect(db.admin.repartitionStatus({ group: "coordinator", partitionLogicalName: "h.0" } as never)).rejects.toThrow(invalid);
		await expect(db.admin.repartitionStatus({ partitionLogicalName: ["h.0"] } as never)).rejects.toThrow(invalid);
		expect(await started(root.ctx.doName)).toBe(false);
	});
});
