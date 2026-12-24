import { env, exports } from "cloudflare:workers";
import { describe, expect, it } from "vitest";
import {
	assertFokosDBShardGroup,
	baseTableName,
	coordinatorShardGroup,
	createTableConfig,
	fokosDBRoutingHashSeedResolver,
	fokosDBRoutingHashSeedResolverOf,
	gsiShardGroup,
	gsiTableConfig,
	isValidRoutingHashBaseSeed,
	materializationShardGroup,
	materializationTableConfig,
	routingHashTopologyAdminName,
	tableNameOfShardGroup,
	topologyAdminName,
	type FokosTableIdentity,
	type FokosTableOptions,
} from "./partition-context.js";
import { structurallyEqual } from "../sharding/route-context.js";
import { asRoutingHash, GOLDEN_RATIO_BIGINT, hash64 } from "../sharding/hash-primitives.js";
import { FokosRouter } from "../sharding/router.js";
import { invariantFailure } from "../../test/errors-matchers.js";
import { KeyCodec } from "../sharding/key-codec.js";
import { testRoutingHashSeedResolver } from "../../test/routing-hash.js";
import { testNamespaces, withJurisdictions, type MaterializationNamespaceKey } from "../../test/namespaces.js";
import { namespaceFingerprint } from "./namespaces.js";

type FlatOptions = Partial<
	Omit<FokosTableIdentity, "name"> & Omit<FokosTableOptions, "table"> & { tableName: string; nsMat: MaterializationNamespaceKey }
>;

function makeOpts(overrides?: FlatOptions): FokosTableOptions {
	const { tableName, nsMat, rootTreesN, hashSplitN, jurisdiction, namespaces, ...rest } = overrides ?? {};
	return {
		table: {
			name: tableName ?? "testdb",
			rootTreesN: rootTreesN ?? 1,
			hashSplitN: hashSplitN ?? 4,
			...(jurisdiction === undefined ? {} : { jurisdiction }),
		},
		namespaces: namespaces ?? testNamespaces("PARTITION_DO", "TRANSACTION_COORDINATOR_DO", nsMat),
		hashSplitConditions: { maxSizeMb: 100 },
		...rest,
	};
}

describe("createTableConfig — rangeAncestorsConfig", () => {
	it("defaults to { fromRoot: 0, fromLeaf: 3 } when omitted", () => {
		const cfg = createTableConfig(makeOpts());
		expect(cfg.rangeConfig.rangeAncestors).toEqual({ fromRoot: 0, fromLeaf: 3 });
	});

	it("keeps an explicit rangeAncestorsConfig", () => {
		const cfg = createTableConfig(makeOpts({ rangeAncestorsConfig: { fromRoot: 1, fromLeaf: 3 } }));
		expect(cfg.rangeConfig.rangeAncestors).toEqual({ fromRoot: 1, fromLeaf: 3 });
	});

	it.each([
		{ fromRoot: -1, fromLeaf: 2 },
		{ fromRoot: 11, fromLeaf: 2 },
		{ fromRoot: 2, fromLeaf: -1 },
		{ fromRoot: 2, fromLeaf: 11 },
	])("rejects out-of-bounds config %j", (rangeAncestorsConfig) => {
		expect(() => createTableConfig(makeOpts({ rangeAncestorsConfig }))).toThrow();
	});

	it.each([
		{ fromRoot: 0, fromLeaf: 0 },
		{ fromRoot: 10, fromLeaf: 10 },
	])("accepts boundary values %j", (rangeAncestorsConfig) => {
		const cfg = createTableConfig(makeOpts({ rangeAncestorsConfig }));
		expect(cfg.rangeConfig.rangeAncestors).toEqual(rangeAncestorsConfig);
	});
});

describe("createTableConfig — the split of one table configuration", () => {
	it("puts the immutable fields in the topology and the FokosDB fields in the policy", () => {
		const namespaces = {
			partitions: withJurisdictions(env.PARTITION_DO),
			transactionCoordinators: withJurisdictions(env.TRANSACTION_COORDINATOR_DO),
		};
		const cfg = createTableConfig(makeOpts({ jurisdiction: "eu", locationHint: "weur", namespaces }));
		expect(cfg.topology).toEqual({ shardGroup: "fokos.p.testdb", rootTreesN: 1, hashSplitN: 4, jurisdiction: "eu" });
		expect(cfg.rangeConfig).toEqual({ rangeSplitN: 4, rangeAncestors: { fromRoot: 0, fromLeaf: 3 } });
		expect(cfg.policy).toEqual({
			nsFp: namespaceFingerprint(namespaces.partitions, "eu"),
			nsTxFp: namespaceFingerprint(namespaces.transactionCoordinators, "eu"),
			locationHint: "weur",
			hashSplitConditions: { maxSizeMb: 100 },
			rangeSplitConditions: { maxSizeMb: 500 },
		});
	});

	it("stores no jurisdiction and no location hint keys when neither is given", () => {
		const cfg = createTableConfig(makeOpts());
		expect("jurisdiction" in cfg.topology).toBe(false);
		expect("locationHint" in cfg.policy).toBe(false);
	});
});

describe("createTableConfig — the namespaces of a table", () => {
	it("stores the same fingerprint for a namespace from env and from ctx.exports", () => {
		const fromEnv = createTableConfig(makeOpts());
		const fromExports = createTableConfig(
			makeOpts({
				namespaces: { partitions: exports.FokosDBPartitionDO, transactionCoordinators: exports.FokosDBTransactionCoordinatorDO },
			}),
		);
		expect(fromExports.policy).toEqual(fromEnv.policy);
	});

	it("stores the fingerprint of each namespace, also of the optional ones", () => {
		const cfg = createTableConfig(
			makeOpts({ namespaces: testNamespaces("PARTITION_DO", "TRANSACTION_COORDINATOR_DO", "MATERIALIZATION_DO", true) }),
		);
		expect(cfg.policy).toMatchObject({
			nsFp: namespaceFingerprint(env.PARTITION_DO, undefined),
			nsTxFp: namespaceFingerprint(env.TRANSACTION_COORDINATOR_DO, undefined),
			nsMatFp: namespaceFingerprint(env.MATERIALIZATION_DO, undefined),
			nsAdminFp: namespaceFingerprint(env.FOKOS_ADMIN_DO, undefined),
		});
		expect(new Set([cfg.policy.nsFp, cfg.policy.nsTxFp, cfg.policy.nsMatFp, cfg.policy.nsAdminFp]).size).toBe(4);
	});

	it("rejects a value that is not a Durable Object namespace, and sends no RPC to find out", () => {
		const reject = (namespaces: unknown) => () =>
			createTableConfig(makeOpts({ namespaces: namespaces as FokosTableOptions["namespaces"] }));
		expect(reject({ transactionCoordinators: env.TRANSACTION_COORDINATOR_DO })).toThrow(
			/namespaces.partitions must be a Durable Object namespace/,
		);
		expect(reject({ partitions: "PARTITION_DO", transactionCoordinators: env.TRANSACTION_COORDINATOR_DO })).toThrow(
			/namespaces.partitions must be a Durable Object namespace/,
		);
		// A service binding and a WorkerEntrypoint export answer every method name with an RPC.
		expect(
			reject({
				partitions: env.PARTITION_DO,
				transactionCoordinators: (env as unknown as { FOKOS_SNAPSHOT_HOST: Fetcher }).FOKOS_SNAPSHOT_HOST,
			}),
		).toThrow(/namespaces.transactionCoordinators must be a Durable Object namespace/);
		expect(reject({ ...testNamespaces(), admin: exports.FokosDBTopologyCache })).toThrow(
			/namespaces.admin must be a Durable Object namespace/,
		);
	});

	it("needs the admin namespace for a topology entrypoint", () => {
		expect(() => createTableConfig(makeOpts({ topologyEntrypoint: "FokosDBTopologyCache" }))).toThrow(
			/topologyEntrypoint needs namespaces.admin/,
		);
	});
});

describe("createTableConfig — the shard groups of a table", () => {
	const FP = "f".repeat(43);

	it("names the partitions fokos.p.<tableName> and the coordinators fokos.tc.<tableName>.<fp>", () => {
		const cfg = createTableConfig(makeOpts({ tableName: "orders" }));
		expect(cfg.topology.shardGroup).toBe("fokos.p.orders");
		expect(coordinatorShardGroup(cfg.topology, FP)).toBe(`fokos.tc.orders.${FP}`);
		const hk = KeyCodec.encode("hk");
		const partitions = new FokosRouter(cfg.topology, cfg.rangeConfig, cfg.policy, undefined, testRoutingHashSeedResolver);
		expect(partitions.rootContext(hk).doName).toMatch(/^fokos\.p\.orders~h\.\d+$/);
		const coordinators = new FokosRouter(
			{ ...cfg.topology, shardGroup: coordinatorShardGroup(cfg.topology, FP) },
			cfg.rangeConfig,
			cfg.policy,
			undefined,
			testRoutingHashSeedResolver,
		);
		expect(coordinators.rootContext(hk).doName).toBe(`fokos.tc.orders.${FP}~h.0`);
	});

	it("names the materialization partitions fokos.m.<tableName>.<fp>, with the topology and the policy of the table", () => {
		const cfg = createTableConfig(makeOpts({ tableName: "orders", nsMat: "MATERIALIZATION_DO", captureChanges: true, rootTreesN: 3 }));
		expect(materializationShardGroup(cfg.topology, FP)).toBe(`fokos.m.orders.${FP}`);
		const mat = materializationTableConfig(cfg, FP);
		expect(mat).toEqual({ ...cfg, topology: { ...cfg.topology, shardGroup: `fokos.m.orders.${FP}` } });
		expect(mat.policy).toMatchObject({ nsMatFp: namespaceFingerprint(env.MATERIALIZATION_DO, undefined), captureChanges: true });
		expect(
			new FokosRouter(mat.topology, mat.rangeConfig, mat.policy, undefined, testRoutingHashSeedResolver).rootContext(KeyCodec.encode("hk"))
				.doName,
		).toMatch(new RegExp(`^fokos\\.m\\.orders\\.${FP}~h\\.\\d+$`));
	});

	it("needs the materialization namespace when captureChanges is true, and sends no capture field when it is false", () => {
		expect(() => createTableConfig(makeOpts({ captureChanges: true }))).toThrow(/namespaces.materializations must be provided/);
		expect(() => createTableConfig(makeOpts({ captureChanges: "yes" as never, nsMat: "MATERIALIZATION_DO" }))).toThrow(
			/captureChanges must be a boolean/,
		);
		expect(createTableConfig(makeOpts({ captureChanges: false })).policy).not.toHaveProperty("captureChanges");
	});

	it("gives each pair of table name and index name one GSI shard group, also when the names hold dots", () => {
		const groups = [
			["a.b", "c"],
			["a", "b.c"],
		].map(([name, index]) => gsiShardGroup(createTableConfig(makeOpts({ tableName: name })).topology, index));
		expect(groups).toEqual(["fokos.gsiv1.3.a.b.c", "fokos.gsiv1.1.a.b.c"]);
	});

	it("gives the partition, coordinator, materialization, and GSI groups of one table the same seed", () => {
		const cfg = createTableConfig(makeOpts({ tableName: "orders", nsMat: "MATERIALIZATION_DO", captureChanges: true }));
		const groups = [
			cfg.topology.shardGroup,
			coordinatorShardGroup(cfg.topology, FP),
			materializationTableConfig(cfg, FP).topology.shardGroup,
			gsiTableConfig(cfg, "byStatus").topology.shardGroup,
		];
		expect(new Set(groups).size).toBe(4);
		for (const resolver of [fokosDBRoutingHashSeedResolver, fokosDBRoutingHashSeedResolverOf("deployment-a")]) {
			expect(new Set(groups.map((group) => resolver(group))).size).toBe(1);
		}
	});

	it("reads the table name of each kind of shard group", () => {
		const cfg = createTableConfig(makeOpts({ tableName: "or.ders" }));
		for (const shardGroup of [
			cfg.topology.shardGroup,
			coordinatorShardGroup(cfg.topology, FP),
			materializationShardGroup(cfg.topology, FP),
			gsiShardGroup(cfg.topology, "by.status"),
		]) {
			expect(tableNameOfShardGroup(shardGroup)).toBe("or.ders");
		}
	});

	it("reads the table name of a materialization group with a fingerprint", () => {
		const cfg = createTableConfig(makeOpts({ tableName: "or.ders" }));
		const mat = materializationTableConfig(cfg, FP);
		expect(baseTableName(mat.topology)).toBe("or.ders");
		expect(gsiShardGroup(mat.topology, "byStatus")).toBe(gsiShardGroup(cfg.topology, "byStatus"));
	});

	it("names the admin Durable Object fokos.topo.<shard group without fokos.>~<fp>", () => {
		const cfg = createTableConfig(makeOpts({ tableName: "orders" }));
		const tx = "t".repeat(43);
		expect(topologyAdminName(cfg.topology.shardGroup, FP)).toBe(`fokos.topo.p.orders~${FP}`);
		expect(topologyAdminName(coordinatorShardGroup(cfg.topology, FP), tx)).toBe(`fokos.topo.tc.orders.${FP}~${tx}`);
		expect(() => topologyAdminName("orders", FP)).toThrow(/invariant_failed/);
		expect(() => topologyAdminName(cfg.topology.shardGroup, "short")).toThrow(/invariant_failed/);
	});

	it("names the admin Durable Object of a routingHash <admin name of the shard group>.rh.<16 hex>, one name for each set of values", () => {
		const shardGroup = createTableConfig(makeOpts({ tableName: "orders" })).topology.shardGroup;
		const a = asRoutingHash(Uint8Array.fromHex("00112233445566ff"));
		const b = asRoutingHash(Uint8Array.fromHex("00112233445566fe"));
		const other = "o".repeat(43);
		expect(routingHashTopologyAdminName(shardGroup, FP, a)).toBe(`fokos.topo.p.orders~${FP}.rh.00112233445566ff`);
		const names = [
			topologyAdminName(shardGroup, FP),
			topologyAdminName(shardGroup, other),
			routingHashTopologyAdminName(shardGroup, FP, a),
			routingHashTopologyAdminName(shardGroup, FP, b),
			routingHashTopologyAdminName(shardGroup, other, a),
			routingHashTopologyAdminName("fokos.p.orders.rh", FP, a),
		];
		expect(new Set(names).size).toBe(names.length);
		expect(() => routingHashTopologyAdminName(shardGroup, "short", a)).toThrow(/invariant_failed/);
	});
});

describe("fokosDBRoutingHashSeedResolver", () => {
	const FP_A = "a".repeat(43);
	const FP_B = "b".repeat(43);
	const KINDS = ["p", "tc", "m", "gsi"] as const;
	const groupsOf = (tableName: string, fp: string, indexName = "byStatus") => {
		const cfg = createTableConfig(makeOpts({ tableName }));
		return {
			p: cfg.topology.shardGroup,
			tc: coordinatorShardGroup(cfg.topology, fp),
			m: materializationShardGroup(cfg.topology, fp),
			gsi: gsiShardGroup(cfg.topology, indexName),
		};
	};

	it("pins the seed of every group with no routingHashBaseSeed", () => {
		const groups = groupsOf("orders", FP_A);
		for (const kind of KINDS) {
			expect(fokosDBRoutingHashSeedResolver(groups[kind])).toBe("000000009e3779b1");
		}
		expect(fokosDBRoutingHashSeedResolver(groups.p)).toBe(GOLDEN_RATIO_BIGINT.toString(16).padStart(16, "0"));
	});

	it("pins the seed of every group with a routingHashBaseSeed", () => {
		const groups = groupsOf("orders", FP_A);
		const resolver = fokosDBRoutingHashSeedResolverOf("deployment-a");
		for (const kind of KINDS) {
			expect(resolver(groups[kind])).toBe("756f40baa2e05d98");
		}
		expect(resolver(groups.p)).toBe(hash64("deployment-a", GOLDEN_RATIO_BIGINT).toString(16).padStart(16, "0"));
	});

	it("keeps the seed with no routingHashBaseSeed, and gives another seed for each value", () => {
		expect(fokosDBRoutingHashSeedResolverOf(undefined)).toBe(fokosDBRoutingHashSeedResolver);
		// One resolver for each value, so the clients of all requests share one seed cache.
		expect(fokosDBRoutingHashSeedResolverOf("deployment-a")).toBe(fokosDBRoutingHashSeedResolverOf("deployment-a"));
		const groups = groupsOf("orders", FP_A);
		const a = fokosDBRoutingHashSeedResolverOf("deployment-a");
		const b = fokosDBRoutingHashSeedResolverOf("deployment-b");
		for (const kind of KINDS) {
			expect(a(groups[kind])).not.toBe(fokosDBRoutingHashSeedResolver(groups[kind]));
			expect(a(groups[kind])).not.toBe(b(groups[kind]));
		}
	});

	it("accepts no routingHashBaseSeed or a string that is not empty", () => {
		expect(isValidRoutingHashBaseSeed(undefined)).toBe(true);
		expect(isValidRoutingHashBaseSeed("x")).toBe(true);
		expect(isValidRoutingHashBaseSeed("")).toBe(false);
		expect(isValidRoutingHashBaseSeed(42)).toBe(false);
		expect(isValidRoutingHashBaseSeed(null)).toBe(false);
	});

	it("gives other tables, namespaces, and GSIs the same seed", () => {
		const a = groupsOf("orders", FP_A);
		// A restore into another table or namespace of the deployment keeps the seed.
		const b = groupsOf("orders-restored", FP_B, "byOwner");
		const resolver = fokosDBRoutingHashSeedResolverOf("deployment-a");
		for (const kind of KINDS) {
			expect(a[kind]).not.toBe(b[kind]);
			expect(fokosDBRoutingHashSeedResolver(a[kind])).toBe(fokosDBRoutingHashSeedResolver(b[kind]));
			expect(resolver(a[kind])).toBe(resolver(b[kind]));
		}
	});

	it("accepts a dot in the table name or in the index name of a GSI group", () => {
		for (const [tableName, indexName] of [
			["a.b", "c"],
			["a", "b.c"],
		]) {
			const group = gsiShardGroup(createTableConfig(makeOpts({ tableName })).topology, indexName);
			expect(fokosDBRoutingHashSeedResolver(group)).toBe("000000009e3779b1");
		}
	});

	it("throws for a shard group of an unknown format", () => {
		const withBaseSeed = fokosDBRoutingHashSeedResolverOf("deployment-a");
		for (const group of [
			"orders",
			"fokos.",
			"fokos.x.orders",
			"fokos.topo.p.orders",
			"fokos.gsiv1.",
			"fokos.gsiv1.x.orders.i",
			"fokos.gsiv1.6.orders",
			"fokos.gsiv1.6.orders.",
			"fokos.gsiv1.6orders.i",
			"fokos.gsiv1.99999999999999999999.orders.i",
		]) {
			expect(() => assertFokosDBShardGroup(group), group).toThrow(invariantFailure(/shard group/));
			expect(() => fokosDBRoutingHashSeedResolver(group), group).toThrow(invariantFailure(/shard group/));
			expect(() => withBaseSeed(group), group).toThrow(invariantFailure(/shard group/));
		}
	});
});

describe("createTableConfig — defaults", () => {
	it("keeps a given rangeSplitN when rangeSplitConditions is omitted", () => {
		const cfg = createTableConfig(makeOpts({ rangeSplitN: 8 }));
		expect(cfg.rangeConfig.rangeSplitN).toBe(8);
		expect(cfg.policy.rangeSplitConditions).toEqual({ maxSizeMb: 500 });
	});

	it("defaults rangeSplitN when only rangeSplitConditions is given", () => {
		const cfg = createTableConfig(makeOpts({ rangeSplitConditions: { maxSizeMb: 200 } }));
		expect(cfg.rangeConfig.rangeSplitN).toBe(4);
		expect(cfg.policy.rangeSplitConditions).toEqual({ maxSizeMb: 200 });
	});

	it("defaults policyVersion to 0 and keeps a given value", () => {
		expect(createTableConfig(makeOpts()).policyVersion).toBe(0);
		expect(createTableConfig(makeOpts({ policyVersion: 7 })).policyVersion).toBe(7);
	});

	it("rejects a policyVersion that is negative or not an integer", () => {
		for (const policyVersion of [-1, 1.5, Number.NaN]) {
			expect(() => createTableConfig(makeOpts({ policyVersion }))).toThrow(
				expect.objectContaining({ code: "partition_context_options_invalid" }),
			);
		}
	});

	it("keeps a valid boundaryRestriction, and has no field without one", () => {
		const restrictions = [
			{ kind: "delimiter", delimiter: "#", depth: 1 },
			{ kind: "delimiter", delimiter: "é".repeat(8), depth: 255 },
			{ kind: "delimiter", delimiter: Uint8Array.of(0, 0), depth: 2 },
		] as const;
		for (const boundaryRestriction of restrictions) {
			const cfg = createTableConfig(makeOpts({ rangeSplitConditions: { maxSizeMb: 200, boundaryRestriction } }));
			expect(cfg.policy.rangeSplitConditions).toEqual({ maxSizeMb: 200, boundaryRestriction });
		}
		expect(createTableConfig(makeOpts()).policy.rangeSplitConditions).not.toHaveProperty("boundaryRestriction");
	});

	it.each([
		["kind", null],
		["kind", { kind: "prefix", delimiter: "#", depth: 1 }],
		["delimiter", { kind: "delimiter", depth: 1 }],
		["delimiter", { kind: "delimiter", delimiter: "", depth: 1 }],
		["delimiter", { kind: "delimiter", delimiter: new Uint8Array(), depth: 1 }],
		["delimiter", { kind: "delimiter", delimiter: "\ud800", depth: 1 }],
		["delimiter", { kind: "delimiter", delimiter: "é".repeat(9), depth: 1 }],
		["delimiter", { kind: "delimiter", delimiter: new Uint8Array(17), depth: 1 }],
		["delimiter", { kind: "delimiter", delimiter: ["#"], depth: 1 }],
		["depth", { kind: "delimiter", delimiter: "#" }],
		["depth", { kind: "delimiter", delimiter: "#", depth: 0 }],
		["depth", { kind: "delimiter", delimiter: "#", depth: 1.5 }],
		["depth", { kind: "delimiter", delimiter: "#", depth: 256 }],
		["depth", { kind: "delimiter", delimiter: "#", depth: "1" }],
	])("rejects a boundaryRestriction with an invalid %s: %j", (field, boundaryRestriction) => {
		expect(() =>
			createTableConfig(makeOpts({ rangeSplitConditions: { maxSizeMb: 200, boundaryRestriction: boundaryRestriction as never } })),
		).toThrow(
			expect.objectContaining({
				code: "partition_context_options_invalid",
				attributes: expect.objectContaining({ option: `rangeSplitConditions.boundaryRestriction.${field}` }),
			}),
		);
	});

	it("needs maxSizeMb with boundaryRestriction, and accepts 0 for no size limit", () => {
		const boundaryRestriction = { kind: "delimiter", delimiter: "#", depth: 1 } as const;
		// @ts-expect-error The type also needs maxSizeMb.
		expect(() => createTableConfig(makeOpts({ rangeSplitConditions: { boundaryRestriction } }))).toThrow(/maxSizeMb must be provided/);
		const cfg = createTableConfig(makeOpts({ rangeSplitConditions: { maxSizeMb: 0, boundaryRestriction } }));
		expect(cfg.policy.rangeSplitConditions).toEqual({ maxSizeMb: 0, boundaryRestriction });
		expect(createTableConfig(makeOpts({ rangeSplitConditions: {} })).policy.rangeSplitConditions).toEqual({});
	});

	it("copies a delimiter that is a view of a large buffer, so a request does not carry the buffer", () => {
		const delimiter = new Uint8Array(64 * 1024).fill(7).subarray(100, 102);
		const cfg = createTableConfig(
			makeOpts({ rangeSplitConditions: { maxSizeMb: 200, boundaryRestriction: { kind: "delimiter", delimiter, depth: 1 } } }),
		);
		const stored = cfg.policy.rangeSplitConditions.boundaryRestriction!.delimiter as Uint8Array;
		expect(stored).toEqual(Uint8Array.of(7, 7));
		expect(stored.buffer.byteLength).toBe(2);
	});

	it("gives the boundaryRestriction to the base table only", () => {
		const boundaryRestriction = { kind: "delimiter", delimiter: "#", depth: 1 } as const;
		const cfg = createTableConfig(makeOpts({ nsMat: "MATERIALIZATION_DO", rangeSplitConditions: { maxSizeMb: 200, boundaryRestriction } }));
		const mat = materializationTableConfig(cfg, "f".repeat(43));
		// The client makes the GSI configuration from the base table, and a materialization partition makes it from its own.
		for (const derived of [mat, gsiTableConfig(cfg, "byStatus"), gsiTableConfig(mat, "byStatus")]) {
			expect(derived.policy.rangeSplitConditions).toStrictEqual({ maxSizeMb: 200 });
		}
		expect(cfg.policy.rangeSplitConditions).toEqual({ maxSizeMb: 200, boundaryRestriction });
	});

	it("does not change the options object of the caller", () => {
		const opts = makeOpts({ hashSplitN: 8 });
		// A namespace cannot be cloned, so the copy keeps the same namespace objects.
		const before = { ...structuredClone({ ...opts, namespaces: undefined }), namespaces: { ...opts.namespaces } };
		createTableConfig(opts);
		expect(opts).toEqual(before);
	});
});

describe("structurallyEqual over the mutable parts", () => {
	it("treats equal range configs as equal and different ones as unequal", () => {
		const a = createTableConfig(makeOpts({ rangeAncestorsConfig: { fromRoot: 2, fromLeaf: 2 } }));
		const b = createTableConfig(makeOpts({ rangeAncestorsConfig: { fromRoot: 2, fromLeaf: 2 } }));
		const c = createTableConfig(makeOpts({ rangeAncestorsConfig: { fromRoot: 1, fromLeaf: 2 } }));
		expect(structurallyEqual(a.rangeConfig, b.rangeConfig)).toBe(true);
		expect(structurallyEqual(a.rangeConfig, c.rangeConfig)).toBe(false);
	});

	it("compares the location hint inside the policy", () => {
		const weur = createTableConfig(makeOpts({ locationHint: "weur" }));
		const weur2 = createTableConfig(makeOpts({ locationHint: "weur" }));
		const eeur = createTableConfig(makeOpts({ locationHint: "eeur" }));
		const none = createTableConfig(makeOpts());
		expect(structurallyEqual(weur.policy, weur2.policy)).toBe(true);
		expect(structurallyEqual(weur.policy, eeur.policy)).toBe(false);
		expect(structurallyEqual(weur.policy, none.policy)).toBe(false);
	});

	it("treats an undefined key as absent", () => {
		expect(structurallyEqual({ a: 1, b: undefined }, { a: 1 })).toBe(true);
		expect(structurallyEqual({ a: 1 }, { a: 1, b: null })).toBe(false);
		expect(structurallyEqual([1, { x: [2] }], [1, { x: [2] }])).toBe(true);
		expect(structurallyEqual([1, 2], [2, 1])).toBe(false);
	});
});

describe("createTableConfig option errors", () => {
	it.each([
		["rootTreesN", { rootTreesN: 0 }, 0],
		["hashSplitN", { hashSplitN: 1 }, 1],
		["table.name", { tableName: "fokos.mine" }, "fokos.mine"],
		["table.name", { tableName: "" }, ""],
		["shardGroup", { tableName: "a~b" }, "fokos.p.a~b"],
		["hashSplitConditions.maxSizeMb", { hashSplitConditions: { maxSizeMb: -1 } }, -1],
		["hashSplitConditions.maxSizeMb", { hashSplitConditions: { maxSizeMb: Number.NaN } }, Number.NaN],
		["rangeSplitConditions.maxSizeMb", { rangeSplitConditions: { maxSizeMb: Number.NaN } }, Number.NaN],
		["rangeSplitConditions.maxSizeMb", { rangeSplitConditions: { maxSizeMb: Number.POSITIVE_INFINITY } }, Number.POSITIVE_INFINITY],
		["rangeSplitConditions.maxSizeMb", { rangeSplitConditions: { maxSizeMb: "500" as never } }, "500"],
		["rootTreesN", { rootTreesN: Number.NaN }, Number.NaN],
		["rangeSplitN", { rangeSplitN: Number.NaN }, Number.NaN],
		["rangeAncestors.fromRoot", { rangeAncestorsConfig: { fromRoot: Number.NaN, fromLeaf: 3 } }, Number.NaN],
		["policyVersion", { policyVersion: Number.NaN }, Number.NaN],
		["limits.maxHashKeyBytes", { limits: { maxHashKeyBytes: Number.NaN } }, Number.NaN],
		["rangeAncestors.fromLeaf", { rangeAncestorsConfig: { fromRoot: 0, fromLeaf: 11 } }, 11],
	])("reports an invalid %s as partition_context_options_invalid", (option, overrides, value) => {
		expect(() => createTableConfig(makeOpts(overrides))).toThrow(
			expect.objectContaining({
				_tag: "FokosValidationError",
				code: "partition_context_options_invalid",
				origin: "caller",
				attributes: { option, value },
			}),
		);
	});
});

describe("createTableConfig — limits", () => {
	it("omits limits from the policy when the table overrides nothing", () => {
		expect(createTableConfig(makeOpts()).policy).not.toHaveProperty("limits");
		expect(createTableConfig(makeOpts({ limits: {} })).policy).not.toHaveProperty("limits");
		expect(createTableConfig(makeOpts({ limits: { maxHashKeyBytes: undefined } })).policy).not.toHaveProperty("limits");
	});

	it("keeps only the known overrides, and keeps an override that is equal to the default", () => {
		const limits = { maxHashKeyBytes: 1_024, maxFutureBytes: 7 } as FokosTableOptions["limits"];
		expect(createTableConfig(makeOpts({ limits })).policy.limits).toEqual({ maxHashKeyBytes: 1_024 });
	});

	it("refuses a limit that is not valid", () => {
		expect(() => createTableConfig(makeOpts({ limits: { maxSortKeyBytes: 0 } }))).toThrow(
			expect.objectContaining({ code: "partition_context_options_invalid", attributes: { option: "limits.maxSortKeyBytes", value: 0 } }),
		);
	});
});
