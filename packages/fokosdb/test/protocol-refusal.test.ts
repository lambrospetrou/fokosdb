/**
 * Each RPC surface refuses a request whose level is outside the window, or that has no level, with
 * `protocol_version_unsupported`. The refusal comes before every other check, and it changes nothing in
 * the storage of the receiver.
 */
import { runInDurableObject } from "cloudflare:test";
import { env } from "cloudflare:workers";
import { describe, expect, it } from "vitest";
import { FOKOS_PROTOCOL_LEVEL, FOKOS_PROTOCOL_MIN } from "../src/protocol/sharding/level.js";
import type { FokosShardingAction } from "../src/protocol/sharding/control.js";
import type { FokosDBRouteContext } from "../src/protocol/fokosdb/policy.js";
import { fokosErrorWith } from "./errors-matchers.js";
import { kb, makeStub, materializationOf } from "./partition-do/helpers.js";
import { testCoordinatorContext, testCoordinatorStubByName } from "./stub-helpers.js";

const ACTIONS: FokosShardingAction[] = [
	"init",
	"startImport",
	"migrationPull",
	"migrationAck",
	"executeLocal",
	"requestRepartition",
	"repartitionStatus",
	"status",
	"promotions",
	"prepareDestroy",
	"destroy",
];

/** A level outside the window, and no level. */
const BAD_LEVELS = [
	{ name: "protocol: 99", field: { protocol: 99 }, senderLevel: 99 },
	{ name: "no protocol", field: {}, senderLevel: null },
] as const;

type BadField = (typeof BAD_LEVELS)[number]["field"];
type Calls = Record<string, (field: BadField) => Promise<unknown>>;

/** `ctx` with the level of `field` in place of its own level. */
function withLevel(ctx: FokosDBRouteContext, field: BadField): never {
	const { protocol: _, ...rest } = ctx;
	return { ...rest, ...field } as never;
}

/** One call for each sharding control action, with only the level in the request. */
function controlCalls(stub: { fokosRpc(action: FokosShardingAction, req: never): Promise<unknown> }): Calls {
	return Object.fromEntries(ACTIONS.map((action) => [`fokosRpc.${action}`, (field: BadField) => stub.fokosRpc(action, field as never)]));
}

/** The rows of each table and each key-value entry of the storage of a Durable Object. */
function storageOf(state: DurableObjectState) {
	const tables = state.storage.sql
		.exec<{ name: string }>(
			"SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE '_cf_%' AND name NOT LIKE 'sqlite_%' ORDER BY name",
		)
		.toArray()
		.map((row) => row.name);
	return {
		tables: Object.fromEntries(tables.map((name) => [name, state.storage.sql.exec(`SELECT * FROM "${name}"`).toArray()])),
		kv: [...state.storage.kv.list()],
	};
}

/** Sends each call with each bad level, expects the refusal, and expects the same storage before and after. */
async function expectRefusals(stub: DurableObjectStub, calls: Calls): Promise<void> {
	const before = await runInDurableObject(stub, (_instance: unknown, state: DurableObjectState) => storageOf(state));
	for (const level of BAD_LEVELS) {
		for (const [name, call] of Object.entries(calls)) {
			// A stub call answers a promise that starts a pipelined call for each property read, so the test awaits it first.
			await expect((async () => await call(level.field))(), `${name} with ${level.name}`).rejects.toThrow(
				fokosErrorWith("protocol_version_unsupported", {
					senderLevel: level.senderLevel,
					receiverLevel: FOKOS_PROTOCOL_LEVEL,
					min: FOKOS_PROTOCOL_MIN,
					max: FOKOS_PROTOCOL_LEVEL + 1,
				}),
			);
		}
	}
	const after = await runInDurableObject(stub, (_instance: unknown, state: DurableObjectState) => storageOf(state));
	expect(after).toEqual(before);
}

describe("the refusal of a request at a level outside the window", () => {
	it("refuses each method of a partition, and the item stays", async () => {
		const { ctx, stub, rpc } = makeStub();
		await rpc.apiPutItem(ctx, { hashKey: kb("k"), sortKey: kb("s"), data: "v1", kind: "text" });
		const at = (field: BadField) => withLevel(ctx, field);
		const req = { hashKey: kb("k"), sortKey: kb("s"), data: "v2", kind: "text" } as never;
		await expectRefusals(stub, {
			apiPutItem: (f) => stub.apiPutItem(at(f), req),
			apiGetItem: (f) => stub.apiGetItem(at(f), req),
			apiDeleteItem: (f) => stub.apiDeleteItem(at(f), req),
			apiUpdateItem: (f) => stub.apiUpdateItem(at(f), req),
			apiQueryItems: (f) => stub.apiQueryItems(at(f), req),
			apiScanItems: (f) => stub.apiScanItems(at(f), req),
			apiBatchGetItems: (f) => stub.apiBatchGetItems(at(f), req),
			apiBatchWriteItems: (f) => stub.apiBatchWriteItems(at(f), req),
			apiCustom: (f) => stub.apiCustom(at(f), { name: "unknown" } as never),
			gsiWriteEntries: (f) => stub.gsiWriteEntries(at(f), req),
			txPrepare: (f) => stub.txPrepare(at(f), req),
			txCommit: (f) => stub.txCommit(at(f), req),
			txCancel: (f) => stub.txCancel(at(f), req),
			txReadForTransaction: (f) => stub.txReadForTransaction(at(f), req),
			txReadSnapshot: (f) => stub.txReadSnapshot(at(f), req),
			txExecuteSingleShot: (f) => stub.txExecuteSingleShot(at(f), req),
			adminForceResolveTransaction: (f) => stub.adminForceResolveTransaction(at(f), req),
			debugForcePromoteKey: (f) => stub.debugForcePromoteKey(at(f), req),
			status: (f) => stub.status(at(f)),
			promotedKeyStatus: (f) => stub.promotedKeyStatus(at(f), req),
			...controlCalls(stub as never),
		});
		expect(await rpc.apiGetItem(ctx, { hashKey: kb("k"), sortKey: kb("s") })).toMatchObject({ found: true, item: { data: "v1" } });
	});

	it("refuses a request to a partition that has no identity, before its identity check", async () => {
		const { ctx } = makeStub();
		const stub = env.PARTITION_DO.getByName(`no-identity-${crypto.randomUUID()}`);
		await expectRefusals(stub, {
			apiGetItem: (f) => stub.apiGetItem(withLevel(ctx, f), { hashKey: kb("k"), sortKey: kb("s") }),
			...controlCalls(stub as never),
		});
	});

	it("refuses each method of a coordinator", async () => {
		const ctx = testCoordinatorContext();
		const stub = testCoordinatorStubByName(ctx.doName);
		await expectRefusals(stub, {
			initiateWrite: (f) => stub.initiateWrite(withLevel(ctx, f), {} as never),
			recoverTransaction: (f) => stub.recoverTransaction(withLevel(ctx, f), {} as never),
			recoverTransactionForParticipant: (f) => stub.recoverTransactionForParticipant({ idempotencyToken: "t", ...f } as never),
			...controlCalls(stub as never),
		});
	});

	it("refuses each method of a materialization partition", async () => {
		const { ctx } = makeStub({ captureChanges: true });
		const stub = materializationOf(ctx, "k");
		await expectRefusals(stub, {
			applyLatestImages: (f) => stub.applyLatestImages(withLevel(ctx, f), {} as never),
			fokosGsiTargetIds: (f) => stub.fokosGsiTargetIds(f as never),
			...controlCalls(stub as never),
		});
	});

	it("refuses each method of an admin Durable Object", async () => {
		const stub = env.FOKOS_ADMIN_DO.getByName(`admin-${crypto.randomUUID()}`);
		await expectRefusals(stub, {
			registerRepartition: (f) => stub.registerRepartition(f as never, {}),
			resetShardGroup: (f) => stub.resetShardGroup(f as never, "group"),
			getTopology: (f) => stub.getTopology(f as never, "group"),
			getRangeTopology: (f) => stub.getRangeTopology(f as never, "group", "0" as never),
		});
	});
});
