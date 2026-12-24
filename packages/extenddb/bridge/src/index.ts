import { env } from "cloudflare:workers";
import { FokosDB, FokosError } from "fokosdb/client";
import { FokosDBAutoAdminDO, FokosDBPartitionDO, FokosDBTransactionCoordinatorDO } from "fokosdb/server";
import { envelopeOf, itemOperations, type ItemOps, type WriteRequest, type WriteResult } from "./items.js";

export class BridgePartitionDO extends FokosDBPartitionDO {
	protected fokosCustomOperations() {
		return itemOperations;
	}
}
export class BridgeTransactionCoordinatorDO extends FokosDBTransactionCoordinatorDO {}
export class BridgeAdminDO extends FokosDBAutoAdminDO {}
export { FokosDBTopologyCache } from "fokosdb/server";

/** The version of the requests and the answers. */
const PROTOCOL = "v1";

/** The table of the records of the bridge. The name of each other table is a UUID. */
const CONTROL_TABLE = "extenddb-control";

/** A page ends when its items have this many characters, or more. ExtendDB returns at most 1 MB in one page. */
const PAGE_CHARACTERS = 4 * 1024 * 1024;

const MAX_CACHED_TABLES = 1_000;
const tables = new Map<string, FokosDB<ItemOps>>();

function tableOf(name: string): FokosDB<ItemOps> {
	let table = tables.get(name);
	if (table === undefined) {
		table = new FokosDB<ItemOps>({
			// `rootTreesN` and `hashSplitN` must never change, because they decide where an item is.
			table: { name, rootTreesN: 10, hashSplitN: 4 },
			namespaces: {
				partitions: env.PARTITION_DO,
				transactionCoordinators: env.TRANSACTION_COORDINATOR_DO,
				admin: env.ADMIN_DO,
			},
			topologyEntrypoint: "FokosDBTopologyCache",
			// The limits of DynamoDB, and the one byte that FokosDB adds to a binary key.
			limits: { maxHashKeyBytes: 2_049, maxSortKeyBytes: 1_025 },
		});
		if (tables.size >= MAX_CACHED_TABLES) {
			tables.clear();
		}
		tables.set(name, table);
	}
	return table;
}

/** A key of an item. Each part is base64. A key of the bridge is a string, so it is never equal to one. */
type Key = { hashKey: string; sortKey?: string };
type Bound = { value: string; inclusive: boolean };
type Segment = { index: number; total: number };
type Page = { items: string[]; more: boolean };
type Deleted = { table: string; accountId: string; tableName: string };

const bytes = (text: string) => Uint8Array.fromBase64(text);
const keyOf = ({ hashKey, sortKey }: Key) => ({
	hashKey: bytes(hashKey),
	...(sortKey === undefined ? {} : { sortKey: bytes(sortKey) }),
});
const boundOf = ({ value, inclusive }: Bound) => ({ value: bytes(value), inclusive });
const segmentOf = ({ index, total }: Segment) => ({ segment: index, totalSegments: total });

type FokosPage = { items: { kind: string; data?: unknown }[]; cursor?: string | null };

/**
 * Reads pages until it has `limit` items, enough characters, or no more items. It reads one item more
 * than the limit, so `more` is false on the last page.
 */
async function readPage(limit: number | null, read: (limit: number, cursor: string | undefined) => Promise<FokosPage>): Promise<Page> {
	const maximum = limit ?? Infinity;
	const items: string[] = [];
	let characters = 0;
	let cursor: string | undefined;
	do {
		const page = await read(Math.min(maximum + 1 - items.length, 1_000), cursor);
		for (const item of page.items) {
			const envelope = envelopeOf(item)!;
			items.push(envelope);
			characters += envelope.length;
		}
		cursor = page.cursor ?? undefined;
	} while (cursor !== undefined && items.length <= maximum && characters < PAGE_CHARACTERS);
	return { items: items.slice(0, maximum), more: cursor !== undefined || items.length > maximum };
}

const cleanupKey = (catalog: string) => `cleanup#${catalog}`;

const operations = {
	async write({ table, hashKey, sortKey, ...request }: { table: string } & Key & WriteRequest): Promise<WriteResult> {
		const { value } = await tableOf(table).callPartition({ operation: "writeItem", ...keyOf({ hashKey, sortKey }), request });
		return value;
	},

	async get({ table, ...key }: { table: string } & Key): Promise<{ item: string | null }> {
		const { item } = await tableOf(table).getItem(keyOf(key));
		return { item: envelopeOf(item) };
	},

	async query(request: {
		table: string;
		hashKey: string;
		lower?: Bound;
		upper?: Bound;
		forward: boolean;
		limit: number | null;
	}): Promise<Page> {
		const { lower, upper } = request;
		const range = {
			op: "range" as const,
			...(lower === undefined ? {} : { lower: boundOf(lower) }),
			...(upper === undefined ? {} : { upper: boundOf(upper) }),
		};
		const query = {
			hashKey: bytes(request.hashKey),
			scanIndexForward: request.forward,
			...(lower === undefined && upper === undefined ? {} : { sortKeyCondition: range }),
		};
		return await readPage(
			request.limit,
			async (limit, cursor) => await tableOf(request.table).queryItems({ queries: [query], limit, cursor }),
		);
	},

	async scan(request: { table: string; start: Key | null; segment: Segment | null; limit: number | null }): Promise<Page> {
		const { start, segment } = request;
		return await readPage(
			request.limit,
			async (limit, cursor) =>
				await tableOf(request.table).scanItems({
					limit,
					cursor,
					...(segment === null ? {} : segmentOf(segment)),
					...(start === null || cursor !== undefined ? {} : { exclusiveStartKey: keyOf(start) }),
				}),
		);
	},

	/** Tells if a Scan of the segment can start at the key. */
	async "in-segment"({ table, start, segment }: { table: string; start: Key; segment: Segment }): Promise<{ inSegment: boolean }> {
		try {
			await tableOf(table).scanItems({ limit: 1, exclusiveStartKey: keyOf(start), ...segmentOf(segment) });
			return { inSegment: true };
		} catch (error) {
			if (FokosError.is(error) && error.code === "scan_start_key_outside_segment") {
				return { inSegment: false };
			}
			throw error;
		}
	},

	async "cleanup-add"({ catalog, ...deleted }: { catalog: string } & Deleted): Promise<object> {
		const data = JSON.stringify({ ...deleted, addedAt: Date.now() });
		await tableOf(CONTROL_TABLE).putItem({ hashKey: cleanupKey(catalog), sortKey: deleted.table, data });
		return {};
	},

	async "cleanup-list"({ catalog, minAgeMs }: { catalog: string; minAgeMs: number }): Promise<{ tables: Deleted[] }> {
		const { items } = await readPage(
			null,
			async (limit, cursor) => await tableOf(CONTROL_TABLE).queryItems({ queries: [{ hashKey: cleanupKey(catalog) }], limit, cursor }),
		);
		const records = items.map((item) => JSON.parse(item) as Deleted & { addedAt: number });
		return {
			tables: records
				.filter(({ addedAt }) => addedAt <= Date.now() - minAgeMs)
				.map(({ table, accountId, tableName }) => ({ table, accountId, tableName })),
		};
	},

	async destroy({ catalog, table }: { catalog: string; table: string }): Promise<object> {
		await tableOf(table).destroy();
		tables.delete(table);
		await tableOf(CONTROL_TABLE).deleteItem({ hashKey: cleanupKey(catalog), sortKey: table });
		return {};
	},
};

function failure(status: number, code: string, message: string, retryable = false): Response {
	return Response.json({ error: { code, message, retryable } }, { status });
}

async function isAuthorized(request: Request): Promise<boolean> {
	const secret: string | undefined = env.BRIDGE_SECRET;
	if (!secret) {
		return false;
	}
	// The digests have one length, so the comparison does not show the length of the secret.
	const digest = async (text: string) => await crypto.subtle.digest("SHA-256", new TextEncoder().encode(text));
	const [given, expected] = await Promise.all([digest(request.headers.get("authorization") ?? ""), digest(`Bearer ${secret}`)]);
	return crypto.subtle.timingSafeEqual(given, expected);
}

export default {
	async fetch(request): Promise<Response> {
		if (!(await isAuthorized(request))) {
			return failure(401, "unauthorized", "the secret is not correct");
		}
		const [, protocol, operation, ...rest] = new URL(request.url).pathname.split("/");
		if (protocol !== PROTOCOL) {
			return failure(400, "protocol_not_supported", `this bridge has the protocol ${PROTOCOL}`);
		}
		if (request.method !== "POST" || rest.length > 0 || operation === undefined || !Object.hasOwn(operations, operation)) {
			return failure(404, "operation_unknown", `${request.method} ${operation}`);
		}
		const run = operations[operation as keyof typeof operations] as (body: unknown) => Promise<object>;
		try {
			return Response.json(await run(await request.json()));
		} catch (error) {
			console.error({ message: "a bridge operation failed", operation, error: String(error), errorProps: error });
			return FokosError.is(error)
				? failure(error.httpStatusHint, error.code, error.message, error.retryable)
				: failure(500, "internal", String(error));
		}
	},
} satisfies ExportedHandler<Env>;
