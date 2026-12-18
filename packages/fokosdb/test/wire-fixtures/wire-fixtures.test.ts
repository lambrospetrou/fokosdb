/**
 * The frozen messages of each protocol level. This release must send the messages of its own level
 * exactly, and it must read the messages of each level of its window.
 *
 * A fixture is JSON. `{ "$bytes": "<hex>" }` is a Uint8Array. The wildcards `"<string>"` and `"<number>"`
 * hold a value that each deploy or each call sets, for example a namespace fingerprint or a transaction ID.
 * A fixture never changes after the release of its level.
 */
import { env } from "cloudflare:workers";
import { describe, expect, it } from "vitest";
import { FOKOS_PROTOCOL_LEVEL, FOKOS_PROTOCOL_MIN } from "../../src/protocol/sharding/level.js";
import { FokosError, FokosUnavailableError } from "../../src/shared/errors.js";
import { createTableConfig } from "../../src/shared/partition-context.js";
import { namespaceFingerprint } from "../../src/shared/namespaces.js";
import { FokosRouter } from "../../src/sharding/router.js";
import { checkProtocolLevel } from "../../src/sharding/protocol-level.js";
import { kb } from "../partition-do/helpers.js";
import { testRoutingHashSeedResolver } from "../routing-hash.js";
import { testPartitionStub } from "../stub-helpers.js";
import { controlledPartition, makeDB, txCalls } from "../transactions/tx-helpers.js";
import routeContext1 from "./level-1/route-context.json" with { type: "json" };
import putItem1 from "./level-1/put-item.json" with { type: "json" };
import getItem1 from "./level-1/get-item.json" with { type: "json" };
import txPrepare1 from "./level-1/tx-prepare.json" with { type: "json" };
import txCommit1 from "./level-1/tx-commit.json" with { type: "json" };
import refusal1 from "./level-1/protocol-version-unsupported.json" with { type: "json" };

type Json = null | boolean | number | string | Json[] | { [key: string]: Json };
type Exchange = { request: Json; answer: Json };
type LevelFixtures = {
	routeContext: Json;
	putItem: Exchange;
	getItem: Exchange;
	txPrepare: Exchange;
	txCommit: Exchange;
	refusal: Json;
};

/** The fixtures of each level. A release that raises the level adds the fixtures of the new level here. */
const FIXTURES: Record<number, LevelFixtures> = {
	1: { routeContext: routeContext1, putItem: putItem1, getItem: getItem1, txPrepare: txPrepare1, txCommit: txCommit1, refusal: refusal1 },
};

const isObject = (value: unknown): value is { [key: string]: Json } => typeof value === "object" && value !== null && !Array.isArray(value);

/** The message of `fixture`, with each Uint8Array decoded and each wildcard set to the value of `fill`. */
function fromFixture(fixture: Json, fill: { string: unknown; number: unknown }): unknown {
	if (fixture === "<string>") {
		return fill.string;
	}
	if (fixture === "<number>") {
		return fill.number;
	}
	if (Array.isArray(fixture)) {
		return fixture.map((value) => fromFixture(value, fill));
	}
	if (isObject(fixture)) {
		if (typeof fixture.$bytes === "string") {
			return Uint8Array.fromHex(fixture.$bytes);
		}
		return Object.fromEntries(Object.entries(fixture).map(([key, value]) => [key, fromFixture(value, fill)]));
	}
	return fixture;
}

/** The wildcards as matchers, so that `toEqual` accepts any value of their type. */
const MATCHERS = { string: expect.any(String), number: expect.any(Number) };

/** Expects that `message` is the message of `fixture`. */
function expectMessage(message: unknown, fixture: Json): void {
	expect(message).toEqual(fromFixture(fixture, MATCHERS));
}

describe("the messages of this release", () => {
	const own = FIXTURES[FOKOS_PROTOCOL_LEVEL];

	it("has the fixtures of its own level", () => {
		expect(own).toBeDefined();
	});

	it("sends the route context and the item requests of its own level", async () => {
		const db = makeDB({ tableName: "wire-fixture", rootTreesN: 1, controlled: true });
		const key = { hashKey: "alice", sortKey: "s1" };
		await db.putItem({ ...key, data: { v: 1 } });
		await db.getItem(key);

		const table = createTableConfig(db.options());
		const router = new FokosRouter(table.topology, table.rangeConfig, table.policy, table.policyVersion, testRoutingHashSeedResolver);
		expectMessage(router.rootContext(kb("alice")), own.routeContext);
		expectMessage(await txCalls(db, [key], "apiPutItem"), [own.putItem.request]);
		expectMessage(await txCalls(db, [key], "apiGetItem"), [own.getItem.request]);
		expect(await controlledPartition(db, key).testTxLevels("apiGetItem")).toEqual([FOKOS_PROTOCOL_LEVEL]);
	});

	it("sends the transaction requests of its own level", async () => {
		const db = makeDB({ tableName: "wire-fixture-tx", rootTreesN: 1, controlled: true, singlePartitionFastPath: false });
		const key = { hashKey: "bob", sortKey: "s1" };
		await db.transactWriteItems({ clientRequestToken: "wire-fixture-token", items: [{ ...key, operation: "put", data: { v: 2 } }] });

		expectMessage(await txCalls(db, [key], "txPrepare"), [own.txPrepare.request]);
		expectMessage(await txCalls(db, [key], "txCommit"), [own.txCommit.request]);
	});

	it("sends the refusal of its own level", () => {
		let refusal: unknown;
		try {
			checkProtocolLevel({ protocol: 99 });
		} catch (error) {
			refusal = error;
		}
		expectMessage(FokosError.toWire(refusal), own.refusal);
	});
});

describe.each(Object.keys(FIXTURES).map(Number))("the messages of level %i", (level) => {
	const fixtures = FIXTURES[level];

	it("are in the window of this release", () => {
		expect(level).toBeGreaterThanOrEqual(FOKOS_PROTOCOL_MIN);
		expect(level).toBeLessThanOrEqual(FOKOS_PROTOCOL_LEVEL + 1);
	});

	it("are read by a partition, which answers the answers of the fixtures", async () => {
		const fill = { string: "wire-fixture", number: Date.now() * 1000 };
		const ctx = fromFixture(fixtures.routeContext, fill) as { doName: string; policy: Record<string, unknown> };
		// The fingerprints name the namespaces of the partition that reads the fixtures.
		ctx.policy.nsFp = namespaceFingerprint(env.PARTITION_DO, undefined);
		ctx.policy.nsTxFp = namespaceFingerprint(env.TRANSACTION_COORDINATOR_DO, undefined);
		const stub = testPartitionStub(ctx.doName);
		const send = async (op: "apiPutItem" | "apiGetItem" | "txPrepare" | "txCommit", exchange: Exchange) => {
			const answer: unknown = await (stub[op] as (ctx: unknown, req: unknown) => Promise<unknown>)(
				ctx,
				fromFixture(exchange.request, fill),
			);
			expectMessage(answer, exchange.answer);
		};

		await send("apiPutItem", fixtures.putItem);
		await send("apiGetItem", fixtures.getItem);
		await send("txPrepare", fixtures.txPrepare);
		await send("txCommit", fixtures.txCommit);
	});

	it("has a refusal that this release reads", () => {
		const error = FokosError.fromWire(
			fromFixture(fixtures.refusal, { string: "e_hd3uu8_00000000000000000000000000000000", number: 0 }) as never,
		);
		expect(error).toBeInstanceOf(FokosUnavailableError);
		expect(error).toMatchObject({ code: "protocol_version_unsupported", retryable: true });
	});
});
