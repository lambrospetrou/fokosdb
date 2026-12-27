import { env } from "cloudflare:workers";
import { describe, expect, it } from "vitest";
import { FokosDB } from "../src/client/db.js";
import { conditionTree } from "../src/shared/expression/test-fixtures.js";
import { isFokosDBError } from "../src/shared/errors-operations.js";
import { testCoordinatorRef, testPartitionStub } from "./stub-helpers.js";
import { openedRpc } from "./partition-do/helpers.js";
import { CORE_INTERNAL_CODES, FokosConflictError, FokosError, FokosInternalError, FokosUnprocessableError } from "../src/shared/errors.js";
import { isFokosAnyError } from "../src/shared/errors-operations.js";
import { KeyCodec } from "../src/sharding/key-codec.js";
import { testNamespaces } from "./namespaces.js";
import type { FokosDBNamespaces } from "../src/shared/partition-context.js";
import { MAX_ITEM_BYTES } from "../src/shared/transaction-limits.js";
import { controlledPartition, makeDB, partitionRouter } from "./transactions/tx-helpers.js";
import { FOKOS_PROTOCOL_LEVEL } from "../src/protocol/sharding/level.js";

/**
 * The errors a partition raises reach the caller of FokosDB as FokosErrors with their codes, and every
 * error that leaves FokosDB is a FokosError.
 */

async function errorOf(call: () => Promise<unknown>): Promise<FokosError> {
	try {
		await call();
	} catch (e) {
		expect(FokosError.is(e), String(e)).toBe(true);
		return e as FokosError;
	}
	throw new Error("the call did not throw");
}

describe("the errors of a partition, through the public API", () => {
	it.each([
		{ operation: "put", data: "held", kind: "text" },
		{ operation: "check", condition: conditionTree({ op: "not_exists", args: [{ ref: "hashKey" }] }) },
	] as const)("reports a write to an item that the $operation of a transaction holds as item_locked_by_transaction", async (held) => {
		const db = makeDB();
		const key = { hashKey: `locked-${crypto.randomUUID()}`, sortKey: "s" };
		const hashKey = KeyCodec.encode(key.hashKey);
		const sortKey = KeyCodec.encode(key.sortKey);
		const partitionContext = partitionRouter(db).rootContext(hashKey);
		const rpc = openedRpc(testPartitionStub(partitionContext.doName));
		const transactionId = crypto.randomUUID().replaceAll("-", "");
		await rpc.txPrepare(partitionContext, {
			transactionId,
			coordinator: testCoordinatorRef(),
			transactionTimestamp: Date.now(),
			items: [{ opIndex: 0, hashKey, sortKey, ...held }],
		});

		// The error carries the routing meta of the partition, without its internal routing state, as a result does.
		const { forwardCount, partitions } = (await db.getItem(key)).meta;
		const { rowsRead: _r, rowsWritten: _w, databaseSize: _d, ...entry } = partitions[0];
		for (const call of [
			() => db.putItem({ ...key, data: "blocked" }),
			() => db.deleteItem(key),
			() => db.updateItem({ ...key, update: [{ action: "set", target: { ref: "data", path: "$.v" }, value: { val: "blocked" } }] }),
		]) {
			const err = await errorOf(call);
			expect(isFokosDBError(err) && err.meta).toEqual({ forwardCount, partitions: [entry] });
			expect(FokosConflictError.is(err)).toBe(true);
			expect(err).toMatchObject({
				code: "item_locked_by_transaction",
				origin: "caller",
				httpStatusHint: 409,
				attributes: { transactionId, ...key },
			});
			// The transaction id is an internal identifier, so it stays out of the message.
			expect(err.message).not.toContain(transactionId);
		}

		await rpc.txCancel(partitionContext, { transactionId, items: [{ hashKey, sortKey }] });
		await expect(db.putItem({ ...key, data: "free" })).resolves.toMatchObject({ version: 1 });
	});

	it("reports an item that the store measures over the cap as item_too_large, an unprocessable item", async () => {
		const db = makeDB();
		const hashKey = `over-row-${crypto.randomUUID()}`;

		const err = await errorOf(() => db.putItem({ hashKey, data: new Uint8Array(MAX_ITEM_BYTES) }));

		expect(FokosUnprocessableError.is(err)).toBe(true);
		expect(err).toMatchObject({ code: "item_too_large", origin: "caller", httpStatusHint: 422, attributes: { hashKey } });
	});

	it("wraps an error that a partition does not classify as foreign_error, and keeps it as the cause", async () => {
		const db = makeDB();
		const hashKey = KeyCodec.encode("malformed");
		const partitionContext = partitionRouter(db).rootContext(hashKey);
		const rpc = openedRpc(testPartitionStub(partitionContext.doName));

		// A partition context with only a protocol level fails inside the partition with a plain TypeError.
		const err = await errorOf(() =>
			rpc.apiGetItem({ protocol: FOKOS_PROTOCOL_LEVEL } as never, { hashKey, sortKey: KeyCodec.encodeOptional(undefined) }),
		);

		expect(err).toMatchObject({ _tag: "FokosInternalError", code: "foreign_error" });
		expect(err.cause).toBeInstanceOf(Error);
	});

	it("rejects a context with a jurisdiction on a partition with none as partition_context_mismatch", async () => {
		const db = makeDB();
		const hashKey = KeyCodec.encode("k");
		const sortKey = KeyCodec.encodeOptional(undefined);
		const partitionContext = partitionRouter(db).rootContext(hashKey);
		const rpc = openedRpc(testPartitionStub(partitionContext.doName));

		const mismatchedCtx = {
			...partitionContext,
			topology: { ...partitionContext.topology, jurisdiction: "eu" as DurableObjectJurisdiction },
		};
		const err = await errorOf(() => rpc.apiGetItem(mismatchedCtx, { hashKey, sortKey }));

		expect(FokosInternalError.is(err)).toBe(true);
		expect(err).toMatchObject({ code: "partition_context_mismatch" });
	});

	// The runtime marks a transient fault `retryable`, also when the request already ran on the Durable
	// Object. The error copies the marker, and the caller decides if its write is safe to send again.
	it.each(["putItem", "deleteItem", "updateItem"] as const)(
		"copies the runtime marker retryable of a transient fault of %s, also after the write applied",
		async (api) => {
			const db = makeDB({ controlled: true });
			const key = { hashKey: `lost-reply-${crypto.randomUUID()}`, sortKey: "s" };
			await db.putItem({ ...key, data: { v: "v1" } });
			const op = ({ putItem: "apiPutItem", deleteItem: "apiDeleteItem", updateItem: "apiUpdateItem" } as const)[api];
			await controlledPartition(db, key).testTxResponse(op, {
				error: "Network connection lost.",
				afterWork: true,
				fault: { retryable: true },
				times: 1,
			});

			const err = await errorOf(() =>
				api === "putItem"
					? db.putItem({ ...key, data: { v: "v2" } })
					: api === "deleteItem"
						? db.deleteItem(key)
						: db.updateItem({ ...key, update: [{ action: "set", target: { ref: "data", path: "$.v" }, value: { val: "v2" } }] }),
			);

			expect(FokosError.isCode(err, CORE_INTERNAL_CODES.foreign_error)).toBe(true);
			expect(err).toMatchObject({ retryable: true, attributes: { retryable: true } });
			// The write applied before the fault, so a second send applies it again.
			const { item } = await db.getItem(key);
			expect(item?.data).toEqual(api === "deleteItem" ? undefined : { v: "v2" });
		},
	);
});

/** An admin namespace with a fingerprint, whose `getByName` throws a fault from outside the library. */
function brokenAdminNamespace(): NonNullable<FokosDBNamespaces["admin"]> {
	const namespace = {
		[Symbol.toStringTag]: "DurableObjectNamespace",
		idFromName: (name: string) => env.FOKOS_ADMIN_DO.idFromName(name),
		getByName: () => {
			throw new TypeError("a fault outside the library");
		},
	};
	return namespace as unknown as NonNullable<FokosDBNamespaces["admin"]>;
}

describe("the public methods of FokosDB", () => {
	it("wrap an error from outside the library as foreign_error", async () => {
		const db = new FokosDB({
			table: { name: `unbound.${crypto.randomUUID()}`, rootTreesN: 1, hashSplitN: 2 },
			// The destroy resets the topology last, and gets a stub of this namespace there.
			namespaces: { ...testNamespaces(), admin: brokenAdminNamespace() },
			hashSplitConditions: { maxSizeMb: 100 },
		});

		const err = await errorOf(() => db.destroy());

		expect(FokosInternalError.is(err)).toBe(true);
		expect(isFokosAnyError(err)).toBe(true);
		expect(err).toMatchObject({ code: "foreign_error", origin: "internal", httpStatusHint: 500 });
		expect(err.cause).toBeInstanceOf(TypeError);
	});
});

describe("the FokosDB constructor", () => {
	const table = { name: "unbound", rootTreesN: 1, hashSplitN: 2 };
	const namespaces = testNamespaces();

	it("refuses a table with no partition or coordinator namespace", () => {
		const noPartitions = { transactionCoordinators: namespaces.transactionCoordinators } as typeof namespaces;
		expect(() => new FokosDB({ table, namespaces: noPartitions })).toThrow(/namespaces.partitions must be a Durable Object namespace/);
		const noCoordinators = { partitions: namespaces.partitions } as typeof namespaces;
		expect(() => new FokosDB({ table, namespaces: noCoordinators })).toThrow(
			/namespaces.transactionCoordinators must be a Durable Object namespace/,
		);
	});

	it("refuses a namespace option that holds a binding of another kind", () => {
		const variable = { ...namespaces, partitions: env.FOKOS_SHOULD_FETCH_COLO_INFO as unknown as typeof namespaces.partitions };
		expect(() => new FokosDB({ table, namespaces: variable })).toThrow(/namespaces.partitions must be a Durable Object namespace/);
		const service = {
			...namespaces,
			transactionCoordinators: (env as unknown as { FOKOS_SNAPSHOT_HOST: Fetcher })
				.FOKOS_SNAPSHOT_HOST as unknown as typeof namespaces.transactionCoordinators,
		};
		expect(() => new FokosDB({ table, namespaces: service })).toThrow(
			/namespaces.transactionCoordinators must be a Durable Object namespace/,
		);
	});
});
