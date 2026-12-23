import { SQLSchemaMigration, SQLSchemaMigrations } from "durable-utils/sql-migrations";
import {
	DATA_KINDS,
	type DataKind,
	type ItemImageRead,
	type QuerySelect,
	type QueryWireItem,
	type ScanCursor,
	type SqlMetrics,
} from "../../protocol/fokosdb/items.js";
import { KeyCodec } from "../../sharding/key-codec.js";
import type { FokosCompositeKey, KeyBytes, RoutingHash } from "../../protocol/sharding/keys.js";
import { asRoutingHash } from "../../sharding/hash-primitives.js";
import invariant from "../invariant.js";
import { exists, one, tryOne } from "../sql-cursor.js";
import {
	composeQueryStatement,
	composeUpdateWriteStatement,
	UPDATE_MAX_TRAILING_BINDING_COUNT,
	UPDATE_STORED_TTL_SQL,
	type CompiledQueryPlan,
	type CompiledUpdatePlan,
} from "../expression/plan.js";
import type {
	ConditionExpression,
	ProjectedWireRow,
	ProjectionExpression,
	QueryExpressions,
	UpdateExpression,
} from "../../protocol/fokosdb/expressions.js";
import { conditionPlanOf, projectionPlanOf, queryPlanOf, updatePlanOf } from "../expression/request-plans.js";
import { materializedPlanBindings } from "../expression/bindings.js";
import { decodeProjectedRow } from "../expression/projection.js";
import {
	evaluateConditionPlan,
	probeUpdatePlan,
	readProjectedItem,
	type ConditionEvaluationResult,
	type ProjectedReadResult,
	type UpdateProbeResult,
} from "../expression/runtime.js";
import { MAX_ITEM_BYTES, TX_ORDER_TS_UNITS_PER_MS, decodeItemKeys } from "../transaction-limits.js";
import { FokosUnprocessableError, UNPROCESSABLE_CODES } from "../errors.js";
import { withExpressionErrors } from "../errors-operations.js";
import { itemBytesExpr, itemDataExpr, JSON_KIND_CODE } from "./item-bytes.js";
import { factsAggregateSql, factsOfRow, itemFacts, ITEMS_MODEL, type ItemFacts, type ItemFactsRow } from "./item-size.js";
import { RANGE_BUCKET_MIN_ITEMS, ItemStats, type ItemSource } from "./item-stats.js";
import type { TransactionOperationType } from "../../protocol/fokosdb/transactions.js";
import type { FokosInspectItem, FokosInspectLock } from "../../protocol/fokosdb/inspect.js";
import type { FokosStorageInterval } from "../../sharding/runtime-types.js";

// Public-read data projection: json rows decode to JSON text; bytes/text pass through untouched.
const DATA_SELECT_DECODED = `CASE WHEN data_kind = ${JSON_KIND_CODE} THEN json(data) ELSE data END AS data`;

/**
 * The statement-local parameters that follow an update plan's own.
 *
 * `?1` and `?2` are the keys, and the plan owns up to `completeBindingCount`; a statement appends its
 * parameters after that. This numbers them in call order and collects their values in the same order,
 * so the SQL and the bound list cannot drift apart, and a statement that needs one parameter fewer
 * simply asks for one fewer. The widest tail any statement builds sets
 * `UPDATE_MAX_TRAILING_BINDING_COUNT`, which the compiler charges to every update plan.
 *
 * BIND a value that changes between calls; interpolate one that does not. Workers SQLite keeps a
 * prepared statement for each distinct SQL string, so a literal that varies per call compiles a new
 * statement every time. Measured over 2000 runs of one 826-byte UPDATE in the Workers runtime: 56 ms
 * with a bound parameter, 52 ms with a constant literal, and 169 ms with a literal that changed each
 * run. That is why the TTL and the timestamps bind, while the json kind code is interpolated. A
 * compiled document expression varies per update EXPRESSION and not per call, so it keeps its
 * statement across the calls that repeat it.
 */
class StatementTail {
	readonly #offset: number;
	readonly #planBindings: readonly unknown[];
	readonly #values: unknown[] = [];

	constructor(plan: CompiledUpdatePlan) {
		this.#offset = plan.completeBindingCount;
		this.#planBindings = materializedPlanBindings(plan);
	}

	/** Reserves the next parameter for `value` and returns its `?N` reference. */
	param(value: unknown): string {
		// The compiler charges UPDATE_MAX_TRAILING_BINDING_COUNT to EVERY update plan, so a statement
		// that binds a wider tail has silently lowered the budget for every update expression, and the
		// plans already compiled against the old number can overflow the cap on this statement alone.
		invariant(
			this.#values.length < UPDATE_MAX_TRAILING_BINDING_COUNT,
			`fokos/partition-store: statement tail exceeds UPDATE_MAX_TRAILING_BINDING_COUNT (${UPDATE_MAX_TRAILING_BINDING_COUNT})`,
		);
		return `?${this.#offset + this.#values.push(value)}`;
	}

	/** The complete bound list: the keys and the routingHash, then the plan's parameters, then this statement's own. */
	bindings(hk: KeyBytes, sk: KeyBytes, routingHash: RoutingHash): unknown[] {
		// A statement that embeds only documentSql still binds every plan parameter, so a parameter that
		// only applicableSql uses is a gap in the numbering. SQLite counts the parameters of a statement
		// by the HIGHEST index it references, so the count matches this list only while the tail reaches
		// past completeBindingCount. With an empty tail the highest index is whatever documentSql happens
		// to use, and the statement would be given more values than it has parameters.
		invariant(this.#values.length > 0, "fokos/partition-store: an update statement needs at least one tail parameter");
		return [hk, sk, routingHash, ...this.#planBindings, ...this.#values];
	}
}

/**
 * The size guard that every user write statement carries is an INVARIANT, not a decision.
 *
 * Both transactional write paths measure the row in their check pass, with the same SQL the write
 * uses, and reject there — before anything is written. Only the non-transactional `putItem` has no
 * earlier pass and can legitimately reach this. Raising, rather than reporting zero rows to every
 * caller, keeps that asymmetry in one place: `putItem` lets the error reach its caller, and anywhere
 * else the throw rolls back the storage transaction the write runs inside, which is what an
 * unreachable state deserves.
 */
function throwItemTooLarge(hk: KeyBytes, sk: KeyBytes): never {
	throw new FokosUnprocessableError(UNPROCESSABLE_CODES.item_too_large, {
		message: `stored item exceeds ${MAX_ITEM_BYTES / 1024 / 1024} MiB`,
		attributes: decodeItemKeys(hk, sk),
	});
}

/**
 * PartitionStore owns ALL SQL on the partition's data tables: items, pending_transactions,
 * deletion_metadata and the materialization outbox, plus their schema migrations and the row-size
 * estimators. No other class touches these tables. The item facts of each routingHash belong to
 * `itemStats`, which this store updates in the transaction of each item write. The `fokos_` tables
 * belong to `FokosShardingStore`, and no statement here may name one.
 *
 * Design rules:
 * - Single-purpose methods named for intent; raw SQL is fine because it lives only here.
 * - The CALLER composes multi-statement atomicity with `transactionSync`. The store does not decide
 *   the transaction boundaries.
 * - Row-reading methods return already-converted data (`string | Uint8Array`, never ArrayBuffer).
 * - A method that feeds the RPC `meta` returns `{ rowsRead, rowsWritten }` for the statements named
 *   in its own doc, and for no others.
 */

// ---------------------------------------------------------------------------
// Row, cursor, and snapshot types
// ---------------------------------------------------------------------------

// hk/sk are canonical KeyBytes everywhere in the store: they bind to SQLite BLOB columns and compare
// by memcmp (the same total order as KeyCodec.compare). The ONLY producer of KeyBytes is KeyCodec.

/** One stored item with its timestamps. A migration copies the timestamps to the target. */
export type StoredItem = QueryWireItem & {
	last_read_ts: number;
	last_write_ts: number;
};

/**
 * The brand of ItemLinkId. It exists only for the TypeScript type checker.
 *
 * `declare const` tells TypeScript that a constant with this name exists, but it does not create one.
 * The compiled JavaScript does not contain it. The type `unique symbol` makes the property key
 * different from all other keys. This file does not export the constant, so no other module can use
 * the key. KeyBytes in key-codec.ts uses the same method.
 */
declare const ITEM_LINK_ID_BRAND: unique symbol;

/**
 * The value of the `items.item_id` column. It links an item to its rows in other tables.
 *
 * ItemLinkId is a branded type:
 * - At run time, the value is a normal JavaScript number.
 * - At compile time, the type also has the property `[ITEM_LINK_ID_BRAND]`. No real value has this
 *   property. Thus, TypeScript does not accept a plain `number` where the code needs an ItemLinkId.
 * - The brand does not change the value. Workers RPC sends the number, and the MigratedItem type at
 *   the receiver gives the brand back.
 *
 * Rules:
 * - Only PartitionStore creates an ItemLinkId. It reads the value from the `items` table, and the row
 *   type of the query gives the value the brand.
 * - Other code only moves the value. The migration is the only user: the parent reads a MigratedItem,
 *   RPC sends it to the child, and the child gives it to insertItemIfAbsent.
 * - Do NOT cast a number to ItemLinkId (`as ItemLinkId`) outside PartitionStore. Tests that stand in
 *   for a parent partition are the only exception.
 * - Do NOT use the value to identify an item outside PartitionStore. The brand cannot stop code that
 *   reads the value as a number, so code review must enforce this rule.
 */
export type ItemLinkId = number & { readonly [ITEM_LINK_ID_BRAND]: true };

/**
 * A stored item as migration copies it: the item, its routingHash, and its link id. Query results
 * never carry the id.
 */
export type MigratedItem = StoredItem & { routingHash: RoutingHash; item_id: ItemLinkId };

/** The facts of one transaction that are the same for each of its locks: one `pending_tx_info` row. */
export type PendingTxInfo = {
	transaction_id: string;
	transaction_ts: number;
	/**
	 * The JSON `CoordinatorRef` of the coordinator that drives the transaction.
	 *
	 * FIXME: the reference stores the full DO name of the coordinator. The name contains the table name
	 * and the namespace fingerprint, so a restore into a new table or a new namespace must rewrite it.
	 * A partition stores no DO name of a partition, because it makes the name from the shard group and
	 * the partition ID. Decide the stored form of the coordinator when cross-table transactions are
	 * designed: a coordinator of a cross-table transaction is not always in the coordinator group of the
	 * table of this partition, so the reference must give the group, or a value that gives it.
	 */
	coordinator_json: string;
	created_at: number;
	guarded_at: number | null;
	/** The earliest time at which the stale-transaction job asks the coordinator about this transaction. */
	next_recovery_at: number;
};

/**
 * The operation list of one lock row: the `[opIndex, operation]` pairs of the operations of its item,
 * in `opIndex` order. Commit applies one store write for each pair.
 */
export type OpList = Array<[opIndex: number, operation: TransactionOperationType]>;

const OP_LIST_OPERATIONS: ReadonlySet<string> = new Set<TransactionOperationType>(["put", "update", "delete", "check"]);

/**
 * Reads the `op_list` column of a lock row. The value comes from storage, so this checks its form:
 * an array of pairs, each opIndex an integer, and each operation one of the four operations.
 */
function parseOpList(json: string): OpList {
	const list: unknown = JSON.parse(json);
	invariant(Array.isArray(list) && list.length > 0, "fokos/partition-store: op_list is not a non-empty array");
	for (const entry of list) {
		invariant(
			Array.isArray(entry) && entry.length === 2 && Number.isInteger(entry[0]) && OP_LIST_OPERATIONS.has(entry[1]),
			"fokos/partition-store: op_list holds an entry that is not an [opIndex, operation] pair",
		);
	}
	return list as OpList;
}

/** One lock and the facts of its transaction, as prepare writes them and as migration copies them. */
export type PendingTxItem = PendingTxInfo & {
	/** The routingHash of `hk`. */
	routingHash: RoutingHash;
	hk: KeyBytes;
	sk: KeyBytes;
	/**
	 * The last operation of the sequence that is not a `check`, or `check` when every operation is a
	 * `check`. A transactional read reads it. Commit reads `op_list`.
	 */
	operation: string;
	// data and its kind are absent together: null when the sequence has no put or update.
	// Otherwise the data that the item has after the last write of its sequence.
	data: string | Uint8Array | null;
	kind: DataKind | null;
	ttl_epoch_utc_seconds: number | null;
	op_list: OpList;
};

/** The stored data of one item, as a write of the same item stores it again unchanged. */
export type StoredItemData = { data: string | Uint8Array; kind: DataKind; ttl_epoch_utc_seconds: number | null };

/** One stale transaction, with what the recovery job needs to reach its coordinator and to set its next attempt. */
export type StalePendingTx = Pick<PendingTxInfo, "transaction_id" | "coordinator_json" | "created_at">;

/** A position of a migration read in the storage order `(routingHash, hk, sk)`. */
export type StorageCursor = { routingHash: RoutingHash; hk: KeyBytes; sk: KeyBytes };

export type PendingTransactionCursor = StorageCursor & { transaction_id: string };

/** The last row that a TTL sweep chunk read, in the order of `idx_items_ttl`. */
export type TtlScanPosition = { ttlAt: number; routingHash: RoutingHash; hk: KeyBytes; sk: KeyBytes };

/**
 * One sweep chunk reads at most this many candidates for each row that it can delete. The bound keeps a
 * chunk short when the copies of a moved key come first in the order.
 */
const TTL_SCAN_ROWS_PER_DELETED_ROW = 10;

/** One key of a lock row, as the transaction paths hold it, with the routingHash of its hash key. */
export type PendingTxKey = { routingHash: RoutingHash; hashKey: KeyBytes; sortKey: KeyBytes };

/** A half-open interval of the storage order `(routingHash, hk, sk)`: the rows of one migration read. */
export type KeyRange = FokosStorageInterval;

/** One `materialization_outbox` row as a migration page carries it. The target gives it a new `outbox_id`. */
export type MigratedOutboxRow = { routingHash: RoutingHash; hk: KeyBytes; sk: KeyBytes; revision: number; is_deleted: 0 | 1 };

/** One due `materialization_outbox` row, as the export claim reads it. */
export type DueOutboxRow = {
	routingHash: RoutingHash;
	hk: KeyBytes;
	sk: KeyBytes;
	revision: number;
	isDeleted: boolean;
	isLocalOnly: boolean;
};

/** An ancestor whose late export calls a receiver must reject, with the lowest epoch that it may still send. */
export type ExportFence = { ancestorId: string; minEpoch: number };

/** The highest epoch that a receiver stored for one producer. */
export type ProducerFence = { producerId: string; epoch: number };

/** The stored representation of a live item for its export: a json item is its JSONB blob. */
export type ExportItemImage = { v: number; data: string | Uint8Array; kind: DataKind; ttlAt: number | null; itemBytes: number };

/** The bounds of one sort-key range scan of the items table under a single hash key. */
export type RangeScanBounds = {
	/** The routingHash of `hk`. */
	routingHash: RoutingHash;
	hk: KeyBytes;
	lower: KeyBytes;
	lowerInclusive: boolean;
	upper: KeyBytes | null;
	upperInclusive: boolean;
	cursor: ScanCursor | null;
	direction: "asc" | "desc";
};

/**
 * Receives one candidate of a queryItems leaf scan or of a scan step, and returns `false` to stop the
 * scan. `hk` is the hash key of the candidate: a scan step reads rows of many hash keys. `matched`
 * is false when the plan's filter rejected the candidate. `decodePayload` builds the payload of a
 * matched candidate on demand: the complete item when the request has no projection, the projected
 * wire row when it has one. It must be called at most once per candidate, only for a matched
 * candidate of a `"projection"` selection, and only before the consumer returns.
 */
export type QueryCandidateConsumer = (
	hk: KeyBytes,
	sk: KeyBytes,
	itemBytes: number,
	matched: boolean,
	decodePayload: () => QueryWireItem | ProjectedWireRow,
) => boolean;

// ---------------------------------------------------------------------------
// Pure helpers
// ---------------------------------------------------------------------------

// Boundary synthesis lives in KeyCodec.shortestSeparator (byte space), keeping JS-side splits and
// SQLite BLOB scans on the same total order.

/**
 * SQLite returns BLOB key columns as ArrayBuffer (or Uint8Array). Materialize them as KeyBytes via a
 * trusted re-brand — they were written as canonical bytes, so this is the asKeyBytes path (no copy of
 * a Uint8Array; a thin view over an ArrayBuffer). Every store row-reading method funnels hk/sk here.
 */
function fromSqlKey(value: ArrayBuffer | Uint8Array): KeyBytes {
	return KeyCodec.asKeyBytes(value instanceof Uint8Array ? value : new Uint8Array(value));
}

// Maps the on-disk integer `data_kind` code back to its string discriminant. The SELECTs cast the
// column to number; index math (never a lookup table) keeps it drift-proof with DATA_KINDS.
function kindFromCode(code: number): DataKind {
	const kind = DATA_KINDS[code];
	invariant(kind !== undefined, `fokos/partition-store: unknown data_kind code`);
	return kind;
}

// pending_transactions/tc_items rows for delete/check ops carry no data, so their data_kind is NULL —
// kind and data are absent together. `null` code ⇒ `null` kind; a real code maps through kindFromCode.
function kindFromNullableCode(code: number | null): DataKind | null {
	return code === null ? null : kindFromCode(code);
}
function codeFromNullableKind(kind: DataKind | null): number | null {
	if (kind === null) {
		return null;
	}
	const code = DATA_KINDS.indexOf(kind);
	invariant(code !== -1, `fokos/partition-store: unknown data kind`);
	return code;
}

export function estimatePendingTxBytes(row: PendingTxItem): number {
	const dataSize = row.data == null ? 0 : typeof row.data === "string" ? row.data.length * 2 : row.data.byteLength;
	return (
		row.routingHash.byteLength +
		row.hk.byteLength +
		row.sk.byteLength +
		32 +
		8 +
		8 +
		8 +
		dataSize +
		row.coordinator_json.length * 2 +
		row.op_list.length * 16 +
		64
	);
}

/**
 * SQLite returns BLOB columns as ArrayBuffer; the public API speaks `string | Uint8Array`.
 * Every store row-reading method funnels data columns through this.
 */
export function fromSqlData(value: string | ArrayBuffer): string | Uint8Array;
export function fromSqlData(value: string | ArrayBuffer | null): string | Uint8Array | null;
export function fromSqlData(value: string | ArrayBuffer | null): string | Uint8Array | null {
	if (value === null) {
		return null;
	}
	return typeof value === "string" ? value : new Uint8Array(value);
}

/** The `WHERE` conditions and their bound values of one sort-key range scan, in the order the SQL text names them. */
function rangeScanConditions(opts: RangeScanBounds): { conds: string[]; params: unknown[] } {
	const conds: string[] = ["routing_hash = ?", "hk = ?"];
	const params: unknown[] = [opts.routingHash, opts.hk];

	if (opts.direction === "asc") {
		// Near-bound (start): cursor wins; else use lower bound.
		if (opts.cursor) {
			conds.push(opts.cursor.inclusive ? "sk >= ?" : "sk > ?");
			params.push(opts.cursor.sk);
		} else {
			conds.push(opts.lowerInclusive ? "sk >= ?" : "sk > ?");
			params.push(opts.lower);
		}
		// Far-bound (end): upper.
		if (opts.upper !== null) {
			conds.push(opts.upperInclusive ? "sk <= ?" : "sk < ?");
			params.push(opts.upper);
		}
	} else {
		// Near-bound (start descending): cursor wins; else use upper bound.
		if (opts.cursor) {
			conds.push(opts.cursor.inclusive ? "sk <= ?" : "sk < ?");
			params.push(opts.cursor.sk);
		} else if (opts.upper !== null) {
			conds.push(opts.upperInclusive ? "sk <= ?" : "sk < ?");
			params.push(opts.upper);
		}
		// Far-bound (end descending): lower. Skip the condition when it's the zero-length
		// sentinel with inclusive=true — that matches all keys and adds nothing to the query.
		if (opts.lower.byteLength > 0 || !opts.lowerInclusive) {
			conds.push(opts.lowerInclusive ? "sk >= ?" : "sk > ?");
			params.push(opts.lower);
		}
	}

	return { conds, params };
}

/**
 * The SQL of one queryItems leaf scan. Without a plan, the count selection reads only `sk` and
 * `item_bytes` from the primary key, which stops before `data`. The projection selection reads the complete item with json
 * decoded to text. `limit` binds as given.
 *
 * With a plan the statement is the composed query statement, which gives every scan parameter an
 * explicit number from `?2`. The bound values therefore start with the pool parameter `?1`, which is
 * bound always. The materializer returns the text `[]` when the plan has no descriptor.
 */
export function queryScanStatement(opts: RangeScanBounds & { limit: number; select: QuerySelect; plan: CompiledQueryPlan | null }): {
	sql: string;
	params: unknown[];
} {
	const { conds, params } = rangeScanConditions(opts);
	if (opts.plan !== null) {
		return {
			sql: composeQueryStatement(opts.plan, { select: opts.select, direction: opts.direction, scanConditions: conds }),
			params: [...materializedPlanBindings(opts.plan, "pool"), ...params, opts.limit],
		};
	}
	const order = `ORDER BY sk ${opts.direction === "asc" ? "ASC" : "DESC"} LIMIT ?`;
	const sql =
		opts.select === "count"
			? `SELECT sk, item_bytes FROM items WHERE ${conds.join(" AND ")} ${order}`
			: `SELECT hk, sk, item_bytes, ${DATA_SELECT_DECODED}, data_kind, ttl_epoch_utc_seconds, v FROM items WHERE ${conds.join(" AND ")} ${order}`;
	return { sql, params: [...params, opts.limit] };
}

/**
 * The SQL of one scan step: the items that `conds` select, in the storage order, with the hash key of each
 * row as `key_hk`. The selections and the plan are those of `queryScanStatement`.
 */
function storageScanStatement(opts: {
	conds: string[];
	params: unknown[];
	limit: number;
	select: QuerySelect;
	plan: CompiledQueryPlan | null;
}): {
	sql: string;
	params: unknown[];
} {
	const { conds, params } = opts;
	if (opts.plan !== null) {
		return {
			sql: composeQueryStatement(opts.plan, { select: opts.select, direction: "asc", scanConditions: conds, storageOrder: true }),
			params: [...materializedPlanBindings(opts.plan, "pool"), ...params, opts.limit],
		};
	}
	const columns = opts.select === "count" ? "" : `, ${DATA_SELECT_DECODED}, data_kind, ttl_epoch_utc_seconds, v`;
	return {
		sql: `SELECT hk AS key_hk, sk, item_bytes${columns} FROM items WHERE ${conds.join(" AND ")} ORDER BY routing_hash, hk, sk LIMIT ?`,
		params: [...params, opts.limit],
	};
}

/**
 * The `WHERE` terms of the items of `routingHash` in the composite interval `[start, end)` of the key
 * columns `keys` (for example `"hk, sk"`). A null edge is unbounded. The table must have a
 * `routing_hash` column. `keys` is a fixed column list, never user input.
 */
export function compositeSliceTerms(
	keys: string,
	routingHash: RoutingHash,
	start: FokosCompositeKey | null,
	end: FokosCompositeKey | null,
): { conds: string; params: unknown[] } {
	const conds = ["routing_hash = ?"];
	const params: unknown[] = [routingHash];
	if (start !== null) {
		conds.push(`(${keys}) >= (?, ?)`);
		params.push(start.hk, start.sk);
	}
	if (end !== null) {
		conds.push(`(${keys}) < (?, ?)`);
		params.push(end.hk, end.sk);
	}
	return { conds: conds.join(" AND "), params };
}

/** The select list that sums the facts of `items` rows. The model does not change, so it is built one time. */
const ITEMS_FACTS_SQL = factsAggregateSql(ITEMS_MODEL);

/** The bound key of a storage position. An absent `hk` or `sk` is the empty key, the minimum. */
const NO_KEY = KeyCodec.encodeOptional(undefined);

/**
 * The `WHERE` terms of one migration page over `interval`, strictly after `cursor`, for a table whose
 * key starts with `columns` (the routingHash, `hk`, `sk`, and then the cursor columns that follow).
 *
 * The cursor replaces the lower bound of the interval. Do NOT add both: SQLite can then seek on the
 * lower bound and check each row after it, and each page starts again at the start of the interval.
 * The upper bound stays.
 *
 * Each bound MUST stay a row-value comparison. Do NOT rewrite one as `a > ? OR (a = ? AND ...)`:
 * SQLite cannot seek on that form, and a full pass becomes quadratic. Row values are correct only
 * because each key column is NOT NULL. A NULL makes the comparison NULL, and the read drops rows
 * with no error.
 */
export function intervalTerms(
	columns: readonly string[],
	interval: KeyRange,
	cursor: readonly unknown[] | null,
): { conds: string[]; params: unknown[] } {
	const key = (n: number) => `(${columns.slice(0, n).join(", ")})`;
	const marks = (n: number) => `(${Array.from({ length: n }, () => "?").join(", ")})`;
	const bound = (k: { routingHash: Uint8Array; hk?: KeyBytes; sk?: KeyBytes }) => [k.routingHash, k.hk ?? NO_KEY, k.sk ?? NO_KEY];
	const conds: string[] = [];
	const params: unknown[] = [];
	if (cursor !== null) {
		conds.push(`${key(cursor.length)} > ${marks(cursor.length)}`);
		params.push(...cursor);
	} else {
		conds.push(`${key(3)} >= ${marks(3)}`);
		params.push(...bound(interval.start));
	}
	if (interval.end !== null) {
		conds.push(`${key(3)} < ${marks(3)}`);
		params.push(...bound(interval.end));
	}
	return { conds, params };
}

const ITEM_KEY_COLUMNS = ["routing_hash", "hk", "sk"] as const;

/**
 * The SQL of one migration page of `items` over `interval`, in storage order, strictly after
 * `cursor`. A migration read returns json rows as the raw JSONB blob (no `json()` decode), so the
 * target inserts it unchanged. The rules of `intervalTerms` apply.
 */
export function itemsPageStatement(cursor: StorageCursor | null, limit: number, interval: KeyRange): { sql: string; params: unknown[] } {
	const { conds, params } = intervalTerms(ITEM_KEY_COLUMNS, interval, cursor && [cursor.routingHash, cursor.hk, cursor.sk]);
	return {
		sql: `SELECT routing_hash, item_id, hk, sk, data, data_kind, ttl_epoch_utc_seconds, v, last_read_ts, last_write_ts FROM items
		       WHERE ${conds.join(" AND ")} ORDER BY routing_hash, hk, sk LIMIT ?`,
		params: [...params, limit],
	};
}

/**
 * The SQL of one migration page of `materialization_outbox` over `interval`, in storage order,
 * strictly after `cursor`. The rules of `intervalTerms` apply.
 */
export function outboxPageStatement(cursor: StorageCursor | null, limit: number, interval: KeyRange): { sql: string; params: unknown[] } {
	const { conds, params } = intervalTerms(ITEM_KEY_COLUMNS, interval, cursor && [cursor.routingHash, cursor.hk, cursor.sk]);
	return {
		sql: `SELECT routing_hash, hk, sk, revision, is_deleted FROM materialization_outbox
		       WHERE ${conds.join(" AND ")} ORDER BY routing_hash, hk, sk LIMIT ?`,
		params: [...params, limit],
	};
}

/**
 * The SQL of one migration page of `pending_transactions` over `interval`, in
 * `(routing_hash, hk, sk, transaction_id)` order, strictly after `cursor`. The cursor keeps all
 * four columns: two locks on one key can be on the two sides of a page boundary. The rules of
 * `intervalTerms` apply.
 *
 * Each row carries the `pending_tx_info` row of its transaction, so the target can write both from one
 * page. A transaction whose locks span pages sends its row again, and the insert merges it.
 */
export function pendingTxPageStatement(
	cursor: PendingTransactionCursor | null,
	limit: number,
	interval: KeyRange,
): { sql: string; params: unknown[] } {
	const { conds, params } = intervalTerms(
		["p.routing_hash", "p.hk", "p.sk", "p.transaction_id"],
		interval,
		cursor && [cursor.routingHash, cursor.hk, cursor.sk, cursor.transaction_id],
	);
	return {
		sql: `SELECT p.routing_hash, p.hk, p.sk, p.transaction_id, p.operation, p.op_list, p.data, p.data_kind, p.ttl_epoch_utc_seconds,
		             t.transaction_ts, t.coordinator_json, t.created_at, t.guarded_at, t.next_recovery_at
		        FROM pending_transactions p JOIN pending_tx_info t ON t.transaction_id = p.transaction_id
		       WHERE ${conds.join(" AND ")} ORDER BY p.routing_hash, p.hk, p.sk, p.transaction_id LIMIT ?`,
		params: [...params, limit],
	};
}

// ---------------------------------------------------------------------------
// Schema migrations
// ---------------------------------------------------------------------------

const sqlMigrations: SQLSchemaMigration[] = [
	{
		idMonotonicInc: 1,
		description: "Create items table",
		// Column `data`:
		// - The type is ANY, so SQLite keeps the storage class of each value: TEXT for text, BLOB for bytes,
		//   and BLOB for json (the SQLite JSONB binary format).
		// - JSONB and bytes are both BLOB values. `data_kind` tells the three kinds apart.
		// - `data` is the last column. SQLite reads a record from the start until it has all the columns
		//   that the query needs. Thus, a query that reads only metadata columns does not read the
		//   overflow pages of a large `data` value.
		//
		// Table type:
		// - This is a WITHOUT ROWID table on `(routing_hash, hk, sk)`. The rows are in the primary-key
		//   B-tree, so the table pages are in storage order. The rows of one hash child, and the rows of
		//   one promoted routingHash, are then one key range, and a delete of that range frees whole
		//   pages. A rowid table keeps its pages in insert order, and no delete of a key range frees them.
		// - The cost: a WITHOUT ROWID table keeps its rows in an index B-tree. On a 4 KiB page, the inline
		//   payload limit of an index B-tree is approximately 1002 bytes. Each row above that limit gets
		//   its own overflow pages, and no other row can use the free space on them. Measured on Durable
		//   Object storage: below about 900 bytes of data, 1.34 to 1.41 physical bytes for each logical
		//   byte (a rowid table used 1.52 to 2.23); at 1 KB to 2 KB of data, 2.3 to 4.4 (a rowid table
		//   used 1.42 to 1.45).
		// - The record stores the primary-key columns first and the other columns in declared order, so
		//   `data` stays last (see above).
		//
		// Item key:
		// - `routing_hash` is the routingHash of `hk`, which the runtime gives
		//   (`routingHashForKey`). The store treats it as opaque bytes. It is not an item identity: two hash
		//   keys can have one routingHash, and `hk` and `sk` keep the items apart.
		// - The key columns have an explicit NOT NULL, because the row-value reads need it.
		//
		// Column `item_id`:
		// - `item_id` links an item to its rows in other tables. Only PartitionStore uses it (see ItemLinkId).
		// - A table that links to an item must name its link column `item_id` too.
		// - The counter in `item_id_counter` assigns it (`#nextItemId`). The high-water mark `hwm` only
		//   increases, so a deleted id never comes back. Ids are local to a partition, and gaps are allowed.
		// - `idx_items_item_id` makes the ids unique. Migration copies `item_id` without change, and a
		//   copied item whose id another item holds fails the insert. A child partition receives items
		//   only from its parent, where the ids are unique, and it raises its mark above each copied id.
		// - Keep this index, although no statement reads through it. A table that links to an item by
		//   `item_id` needs it to find the item, and the creation of an index on a large partition can fail.
		// - Do NOT send `item_id` through the API, in cursors, or in transaction rows.
		//
		// Column `item_bytes`:
		// - The exact size of the item: the encoded bytes of the stored data, of `hk`, and of `sk`, from
		//   octet_length (UTF-8 bytes for TEXT, and blob bytes for BLOB and JSONB). The item limit, the query
		//   budget, and the export budget use it. The storage estimate of promotion and range splits prices
		//   the facts of `item_stats`, which `itemStats` keeps from this value.
		// - It is a normal column, NOT a generated column: the size checks before a write need the same
		//   SQL expression anyway, and a change of a generated expression needs a table rebuild.
		// - Each writer calculates the value with itemBytesExpr. Thus, SQLite measures the stored value,
		//   and JavaScript does not estimate it.
		// - It is before `data`, so a size read stops before `data` and reads no overflow page.
		//
		// No index repeats the table order. The size reads, the counts, and the split scans read the
		// primary key, which is in storage order and holds each column before `data`.
		//
		// Index `idx_items_ttl`:
		// - It declares the primary-key columns after the TTL, so the sweep seeks on its row-value cursor.
		//   A WITHOUT ROWID index stores each primary-key column one time, so the entries are the same as
		//   with the TTL alone.
		//
		// Table `item_id_counter`: one row (id = 1). Every `item_id` below `hwm` is reserved.
		sql: `
            CREATE TABLE IF NOT EXISTS items (
                routing_hash    BLOB    NOT NULL,
                hk                    BLOB    NOT NULL,
                sk                    BLOB    NOT NULL DEFAULT x'',
                item_id               INTEGER NOT NULL,
                data_kind             INTEGER NOT NULL DEFAULT 0,
                v                     INTEGER NOT NULL,
                last_read_ts          INTEGER NOT NULL DEFAULT 0,
                last_write_ts         INTEGER NOT NULL DEFAULT 0,
                ttl_epoch_utc_seconds INTEGER,
                item_bytes            INTEGER NOT NULL,
                data                  ANY     NOT NULL,

                PRIMARY KEY (routing_hash, hk, sk)
            ) WITHOUT ROWID, STRICT;

            CREATE UNIQUE INDEX IF NOT EXISTS idx_items_item_id ON items (item_id);
            CREATE INDEX IF NOT EXISTS idx_items_ttl ON items (ttl_epoch_utc_seconds, routing_hash, hk, sk)
                WHERE ttl_epoch_utc_seconds IS NOT NULL;

            CREATE TABLE IF NOT EXISTS item_id_counter (
                id  INTEGER PRIMARY KEY CHECK (id = 1),
                hwm INTEGER NOT NULL
            ) STRICT;
            INSERT OR IGNORE INTO item_id_counter (id, hwm) VALUES (1, 1);`,
	},
	{
		idMonotonicInc: 2,
		description: "Create transaction support tables",
		// A transaction has one `pending_tx_info` row and one `pending_transactions` row for each key that it
		// locks here. The facts that are the same for each key of the transaction are stored one time.
		// A `pending_tx_info` row stays while a lock row of its transaction stays, copies of a moved key
		// included, and the statement that deletes the last lock row also deletes it.
		//
		// `pending_tx_info_due` holds only the unguarded transactions. The stale-transaction job reads its
		// deadline and its batch from this index, one entry for each transaction. Each attempt moves
		// `next_recovery_at` forward, so a lock that stays does not keep the deadline in the past.
		//
		// pending_transactions is a rowid table on purpose. Its rows hold data, and its rows are
		// temporary, so the contiguous order of `items` does not pay for its cost here.
		// WITHOUT ROWID stores rows in an index B-tree with a ~1002-byte inline payload limit on a 4 KiB
		// page, so every row whose `data` exceeds that takes a private overflow page it cannot share.
		// Measured on Durable Object storage, 2000 rows of 1500-byte data against 3.00 MB logical:
		// 9.41 MB WITHOUT ROWID (3.1x) against 4.20 MB as a rowid table (1.4x). `PRIMARY KEY
		// (routing_hash, hk, sk, transaction_id)` still enforces uniqueness through
		// sqlite_autoindex_pending_transactions_1, and the key columns keep their explicit NOT NULL
		// because a rowid table does NOT imply it from the primary key.
		//
		// pending_transactions_transaction_id exists because `transaction_id` is the LAST primary key
		// column and so cannot be seeked on its own. Every whole-transaction operation filters by it:
		// listPendingTxItems, and the delete of the `pending_tx_info` row. listPendingTxItems runs on every
		// commit, so without this index the cost of committing ONE transaction is O(all pending rows in
		// the partition). A per-key statement, deletePendingTxKeys, seeks the primary key instead.
		//
		// Its key carries (routing_hash, hk, sk) EXPLICITLY. A rowid table appends only the rowid to
		// an index entry, so a key of `transaction_id` alone would make the existence test of the last lock
		// row and the key list of a commit read the table.
		sql: `
            CREATE TABLE IF NOT EXISTS pending_tx_info (
                transaction_id   TEXT    NOT NULL PRIMARY KEY,
                transaction_ts   INTEGER NOT NULL,
                created_at       INTEGER NOT NULL,
                coordinator_json TEXT    NOT NULL,
                guarded_at       INTEGER,
                next_recovery_at INTEGER NOT NULL
            ) STRICT;

            CREATE INDEX IF NOT EXISTS pending_tx_info_due ON pending_tx_info (next_recovery_at) WHERE guarded_at IS NULL;

            CREATE TABLE IF NOT EXISTS pending_transactions (
                routing_hash    BLOB    NOT NULL,
                hk                    BLOB    NOT NULL,
                sk                    BLOB    NOT NULL DEFAULT x'',
                transaction_id        TEXT    NOT NULL,
                operation             TEXT    NOT NULL,
                -- JSON array of the [opIndex, operation] pairs of the item, in opIndex order.
                op_list               TEXT    NOT NULL,
                data_kind             INTEGER, -- NULL when the sequence has no put or update; set otherwise
                ttl_epoch_utc_seconds INTEGER,
                data                  ANY,

                PRIMARY KEY (routing_hash, hk, sk, transaction_id)
            ) STRICT;

            CREATE INDEX IF NOT EXISTS pending_transactions_transaction_id
                ON pending_transactions (transaction_id, routing_hash, hk, sk);

            -- deletion_metadata: one row (id = 1) with the delete values of the whole partition. The values stay after the
            -- delete of an item row, so they describe keys that have no row.
            --
            -- max_delete_tx_order_ts : the highest transaction order timestamp of a delete or of a TTL expiry, and at least
            --                          the last_read_ts of each removed row. A committed transactional check on an absent
            --                          item also raises it, because no row can hold that read. The prepare of an absent item rejects a
            --                          transaction timestamp that is not greater than this value. A new item row starts with
            --                          last_read_ts and last_write_ts at least this value. Thus the timestamp watermark of a
            --                          key never goes down, and a late prepare of a committed transaction gets a conflict.
            -- max_deleted_v          : the highest delete revision of the partition. A delete or a TTL expiry of an item row
            --                          at v has the delete revision v + 1. A new item row starts at max_deleted_v + 1, so
            --                          the revisions of a key (each v and each delete revision) always increase, also after
            --                          a delete and a recreate. A read transaction compares this value for an item that is
            --                          absent in both phases. A read compares v for an item that is found in both phases.
            CREATE TABLE IF NOT EXISTS deletion_metadata (
                id                     INTEGER PRIMARY KEY CHECK (id = 1),
                max_delete_tx_order_ts INTEGER NOT NULL DEFAULT 0,
                max_deleted_v          INTEGER NOT NULL DEFAULT 0
            ) STRICT;
            INSERT OR IGNORE INTO deletion_metadata (id, max_delete_tx_order_ts, max_deleted_v) VALUES (1, 0, 0);`,
	},
	{
		idMonotonicInc: 3,
		description: "Create the materialization outbox",
		// One row for each changed item that the export has not sent yet. It holds the key and the
		// revision, never the data: the export reads the data from `items`. A newer change of the item
		// updates the same row, so many writes before one export cost one row.
		//
		// - `revision` is the `v` of the item, or the delete revision `v + 1` when `is_deleted = 1`.
		// - `is_local_only = 1` means that no receiver can hold a revision of the key. A delete of such a
		//   row removes it, and nothing is sent. The value changes only from 1 to 0.
		// - A writer must keep `outbox_id`: use `INSERT ... ON CONFLICT (routing_hash, hk, sk) DO UPDATE`,
		//   never `INSERT OR REPLACE`.
		// - A rowid table, because the keys can be some kilobytes (see the items table).
		sql: `
            CREATE TABLE IF NOT EXISTS materialization_outbox (
                outbox_id          INTEGER PRIMARY KEY,
                routing_hash BLOB    NOT NULL,
                hk                 BLOB    NOT NULL,
                sk                 BLOB    NOT NULL DEFAULT x'',
                revision           INTEGER NOT NULL,
                is_deleted         INTEGER NOT NULL,
                is_local_only      INTEGER NOT NULL DEFAULT 0,
                next_attempt_at    INTEGER NOT NULL DEFAULT 0,
                UNIQUE (routing_hash, hk, sk)
            ) STRICT;

            CREATE INDEX IF NOT EXISTS idx_materialization_outbox_due ON materialization_outbox (next_attempt_at, outbox_id);

            -- The export epoch of this partition, and whether an export call can be in flight. A restart
            -- with is_call_open = 1 raises the epoch before the next call, because a call of the old
            -- instance can still apply.
            CREATE TABLE IF NOT EXISTS materialization_export_state (
                id           INTEGER PRIMARY KEY CHECK (id = 1),
                epoch        INTEGER NOT NULL DEFAULT 1,
                is_call_open INTEGER NOT NULL DEFAULT 0
            ) STRICT;
            INSERT OR IGNORE INTO materialization_export_state (id, epoch, is_call_open) VALUES (1, 1, 0);

            -- The ancestors whose late export calls (applyLatestImages) a receiver must reject. A split
            -- child stores them when its outbox stream ends, and each export call carries them while any
            -- outbox row with outbox_id <= until_id remains. All rows have the same until_id.
            --
            -- ancestor_id : the DurableObjectId (hex) of the ancestor: the split source, or an ancestor
            --               of the source whose fence the source still had.
            -- min_epoch   : the lowest export epoch of the ancestor that a receiver still accepts. A call
            --               of the ancestor with a lower epoch applies nothing.
            -- until_id    : the highest outbox_id of the rows that the child copied. Those rows are the
            --               inherited work, the only rows that a late call of the ancestor can still change.
            CREATE TABLE IF NOT EXISTS ancestor_fences (
                ancestor_id TEXT    PRIMARY KEY,
                min_epoch   INTEGER NOT NULL,
                until_id    INTEGER NOT NULL
            ) WITHOUT ROWID, STRICT;`,
	},
	{
		idMonotonicInc: 4,
		description: "Create the producer fences",
		// The highest epoch of each producer that writes to this partition with gsiWriteEntries. A call
		// with a lower epoch applies nothing. A row is never deleted: an absent row has the epoch 0, and
		// a late call of that producer would then apply.
		sql: `
            CREATE TABLE IF NOT EXISTS producer_fences (
                producer_id TEXT    PRIMARY KEY,
                epoch       INTEGER NOT NULL
            ) WITHOUT ROWID, STRICT;`,
	},
];

// ---------------------------------------------------------------------------
// The store
// ---------------------------------------------------------------------------

export type PartitionStoreOptions = {
	/**
	 * True when each item change writes a `materialization_outbox` row in the transaction of the change.
	 * Read at each write. Default: false.
	 */
	captureChanges?: () => boolean;
	/** Called after a write adds or changes an outbox row that the export must send. The write is not committed yet. */
	onChangeCaptured?: () => void;
	/** True on a GSI table, so that a query compiles `{ ref: "sortKey" }` against the physical GSI sort key. Default: false. */
	gsiSortKey?: () => boolean;
	/**
	 * The promotion floor of the current policy, or null when the partition has no promotion. The store
	 * reads it at each fact write, because the policy can change. `ItemStatsOptions.promotionFloor` gives
	 * the rules. Default: null.
	 */
	promotionFloor?: () => number | null;
	/**
	 * True when the partition is a range leaf, and false when it is a hash leaf. The store reads it at each
	 * fact write, because the identity of the partition is not known when the store starts. It selects how
	 * `item_stats` keeps the buckets (`ItemStats`). Default: false.
	 */
	isRangeLeaf?: () => boolean;
	/** The bucket size `K` of a range leaf: a bucket holds `K` to `2K` items. A test sets a small value. Default: `RANGE_BUCKET_MIN_ITEMS`. */
	rangeBucketMinItems?: number;
	/** The parameters of each log message of the store, for example the name of the partition. */
	logParams?: () => Record<string, unknown>;
};

/** The count of item ids that one reservation of `item_id_counter` takes. */
const ITEM_ID_BLOCK = 1024;

export class PartitionStore implements ItemSource {
	/** The item facts of each routingHash. */
	readonly itemStats: ItemStats;
	#storage: DurableObjectStorage;
	#migrations: SQLSchemaMigrations;
	#captureChanges: () => boolean;
	#gsiSortKey: () => boolean;
	#onChangeCaptured: () => void;
	/**
	 * The reserved block of item ids `[#nextId, #idLimit)`. Both are 0 until the first reservation, and
	 * an ingest sets both to 0 again. A rollback restores the values from before its transaction
	 * (`transactionSync`), so memory never uses a block that storage did not commit.
	 */
	#nextId = 0;
	#idLimit = 0;

	#isRangeLeaf: () => boolean;

	constructor(storage: DurableObjectStorage, opts: PartitionStoreOptions = {}) {
		this.#storage = storage;
		this.#isRangeLeaf = opts.isRangeLeaf ?? (() => false);
		this.itemStats = new ItemStats(storage, {
			items: this,
			model: ITEMS_MODEL,
			promotionFloor: opts.promotionFloor ?? (() => null),
			isRangeLeaf: this.#isRangeLeaf,
			rangeBucketMinItems: opts.rangeBucketMinItems ?? RANGE_BUCKET_MIN_ITEMS,
			logName: "fokos/partition",
			logParams: opts.logParams ?? (() => ({})),
		});
		this.#captureChanges = opts.captureChanges ?? (() => false);
		this.#gsiSortKey = opts.gsiSortKey ?? (() => false);
		this.#onChangeCaptured = opts.onChangeCaptured ?? (() => {});
		this.#migrations = new SQLSchemaMigrations({
			migrations: sqlMigrations,
			doStorage: storage,
			keyNameTrackingLastMigrationID: "__fokosdb/partition/sql_schema_version",
		});
	}

	runMigrations(): void {
		this.#migrations.runAllSync();
		this.itemStats.runMigrations();
	}

	get databaseSize(): number {
		return this.#storage.sql.databaseSize;
	}

	/**
	 * Atomicity passthrough: multi-statement invariants (e.g. commitLocal's keyset checks,
	 * migration metadata ingestion) are composed by the caller around store calls.
	 *
	 * A write that creates an item can reserve a block of item ids inside `fn`. When `fn` throws, the
	 * storage transaction rolls the reservation back, so this restores the block from before `fn`.
	 * Every write that can create an item must run in this method or outside any storage transaction,
	 * never inside another `transactionSync` of the same storage.
	 */
	transactionSync<T>(fn: () => T): T {
		const nextId = this.#nextId;
		const idLimit = this.#idLimit;
		try {
			return this.#storage.transactionSync(fn);
		} catch (error) {
			this.#nextId = nextId;
			this.#idLimit = idLimit;
			throw error;
		}
	}

	/**
	 * The `item_id` of a new row. It reserves a block of `ITEM_ID_BLOCK` ids when the block in memory is
	 * used up: one row written for each block. See `transactionSync` for the rollback rule.
	 */
	#nextItemId(): number {
		if (this.#nextId === this.#idLimit) {
			const { hwm } = one(
				this.#storage.sql.exec<{ hwm: number }>(`UPDATE item_id_counter SET hwm = hwm + ?1 WHERE id = 1 RETURNING hwm`, ITEM_ID_BLOCK),
			);
			this.#nextId = hwm - ITEM_ID_BLOCK;
			this.#idLimit = hwm;
		}
		return this.#nextId++;
	}

	/**
	 * Raises the high-water mark of the item ids above `maxItemId`, after a migration ingest copied rows
	 * with their ids. Memory drops its block, so the next new row reserves above every copied id. The
	 * drop is safe also when the ingest rolls back: the next reservation reads the mark again.
	 */
	raiseItemIdMark(maxItemId: number): void {
		this.#storage.sql.exec(`UPDATE item_id_counter SET hwm = ?1 WHERE id = 1 AND hwm < ?1`, maxItemId + 1);
		this.#nextId = 0;
		this.#idLimit = 0;
	}

	// ─── items ──────────────────────────────────────────────────────────────

	/** Metrics cover the single SELECT (what the DO surfaced in read meta). */
	getItem(
		routingHash: RoutingHash,
		hk: KeyBytes,
		sk: KeyBytes,
	): {
		row?: {
			data: string | Uint8Array;
			kind: DataKind;
			ttl_epoch_utc_seconds: number | null;
			v: number;
			last_read_ts: number;
			last_write_ts: number;
		};
		rowsRead: number;
		rowsWritten: number;
	} {
		const res = this.#storage.sql.exec<{
			data: string | ArrayBuffer;
			data_kind: number;
			ttl_epoch_utc_seconds: number | null;
			v: number;
			last_read_ts: number;
			last_write_ts: number;
		}>(
			`SELECT ${DATA_SELECT_DECODED}, data_kind, ttl_epoch_utc_seconds, v, last_read_ts, last_write_ts FROM items WHERE routing_hash = ? AND hk = ? AND sk = ? LIMIT 1`,
			routingHash,
			hk,
			sk,
		);
		const row = tryOne(res);
		if (!row) {
			return { row: undefined, rowsRead: res.rowsRead, rowsWritten: res.rowsWritten };
		}
		const { data_kind, ...rest } = row; // data_kind → the readable `kind`; don't leak the raw code
		return {
			row: { ...rest, data: fromSqlData(row.data), kind: kindFromCode(data_kind) },
			rowsRead: res.rowsRead,
			rowsWritten: res.rowsWritten,
		};
	}

	/**
	 * Secondary read run only after a failed condition on an existing row when the caller
	 * asked for an image.
	 */
	getItemImage(routingHash: RoutingHash, hk: KeyBytes, sk: KeyBytes): ItemImageRead {
		const res = this.#storage.sql.exec<{
			data: string | ArrayBuffer;
			data_kind: number;
			v: number;
			ttl_epoch_utc_seconds: number | null;
			image_bytes: number;
		}>(
			`SELECT ${DATA_SELECT_DECODED}, data_kind, v, ttl_epoch_utc_seconds, octet_length(CASE WHEN data_kind = ${JSON_KIND_CODE} THEN json(data) ELSE data END) AS image_bytes FROM items WHERE routing_hash = ? AND hk = ? AND sk = ? LIMIT 1`,
			routingHash,
			hk,
			sk,
		);
		const row = tryOne(res);
		if (!row) {
			return { row: undefined, rowsRead: res.rowsRead, rowsWritten: res.rowsWritten };
		}
		return {
			row: {
				data: fromSqlData(row.data),
				kind: kindFromCode(row.data_kind),
				version: row.v,
				...(row.ttl_epoch_utc_seconds != null ? { ttlAt: row.ttl_epoch_utc_seconds } : {}),
				imageBytes: row.image_bytes,
			},
			rowsRead: res.rowsRead,
			rowsWritten: res.rowsWritten,
		};
	}

	/** Lightweight existence and timestamp read for an unconditional transaction prepare. */
	getItemStamp(
		routingHash: RoutingHash,
		hk: KeyBytes,
		sk: KeyBytes,
	): {
		row?: { last_read_ts: number; last_write_ts: number };
		rowsRead: number;
		rowsWritten: number;
	} {
		const res = this.#storage.sql.exec<{ last_read_ts: number; last_write_ts: number }>(
			`SELECT last_read_ts, last_write_ts FROM items WHERE routing_hash = ? AND hk = ? AND sk = ? LIMIT 1`,
			routingHash,
			hk,
			sk,
		);
		const row = tryOne(res);
		return { row, rowsRead: res.rowsRead, rowsWritten: res.rowsWritten };
	}

	// Each method below that takes an expression compiles a tree before its statement runs. A tree that
	// does not compile throws before the method reads or writes a row.

	evaluateCondition(condition: ConditionExpression, routingHash: RoutingHash, hk: KeyBytes, sk: KeyBytes): ConditionEvaluationResult {
		return withExpressionErrors(() => evaluateConditionPlan(this.#storage, conditionPlanOf(condition), hk, sk, routingHash));
	}

	getItemProjected(projection: readonly ProjectionExpression[], routingHash: RoutingHash, hk: KeyBytes, sk: KeyBytes): ProjectedReadResult {
		return withExpressionErrors(() => readProjectedItem(this.#storage, projectionPlanOf(projection), hk, sk, routingHash));
	}

	probeUpdate(update: UpdateExpression, routingHash: RoutingHash, hk: KeyBytes, sk: KeyBytes): UpdateProbeResult {
		return withExpressionErrors(() => probeUpdatePlan(this.#storage, updatePlanOf(update), hk, sk, routingHash));
	}

	/** The plan of an update that a write statement runs. */
	#updatePlan(update: UpdateExpression): CompiledUpdatePlan {
		return withExpressionErrors(() => updatePlanOf(update));
	}

	/**
	 * The facts of the stored row, or undefined when the row is absent. One primary-key seek, which
	 * stops before `data`. `upsertItem` and `updateItemSingleShot` subtract these facts from the bucket of
	 * the routingHash and add the new facts. The presence of the row also tells whether the write creates it.
	 *
	 * Do NOT replace this read with `AFTER INSERT/UPDATE/DELETE` triggers on items that maintain
	 * item_stats. A trigger fires for EVERY writer of items, including the two that do their fact
	 * accounting in bulk: insertItemIfAbsent (migration ingest, one bucket write per routingHash per
	 * page) and deleteItemsBatchForRoutingHash (cleanup of a routingHash that has no bucket). It would
	 * add one row WRITE per row on those paths to save one row READ here.
	 */
	#oldFacts(routingHash: RoutingHash, hk: KeyBytes, sk: KeyBytes): ItemFacts | undefined {
		const row = tryOne(
			this.#storage.sql.exec<{ item_bytes: number; ttl_epoch_utc_seconds: number | null }>(
				`SELECT item_bytes, ttl_epoch_utc_seconds FROM items WHERE routing_hash = ? AND hk = ? AND sk = ?`,
				routingHash,
				hk,
				sk,
			),
		);
		return row && this.#facts(hk, sk, row.item_bytes, row.ttl_epoch_utc_seconds);
	}

	/** The facts of one item of `items`. */
	#facts(hk: KeyBytes, sk: KeyBytes, itemBytes: number, ttlAt: number | null): ItemFacts {
		return itemFacts(this.itemStats.model, { itemBytes, keyBytes: hk.byteLength + sk.byteLength, indexed: ttlAt !== null });
	}

	/**
	 * The exact `item_bytes` that `upsertItem` would store for this value, measured by SQLite over
	 * the same expression the write uses. It reads no row: the statement has no FROM clause, so the
	 * cost is the encode that the write would pay anyway.
	 *
	 * Both transactional write paths call it in their CHECK pass. A write that cannot fit is then
	 * rejected before anything is written, which is what keeps the size guard below unreachable on a
	 * two-phase commit — the pass that is not allowed to fail.
	 */
	measureItemBytes(opts: { hk: KeyBytes; sk: KeyBytes; data: string | Uint8Array; kind: DataKind }): number {
		const dataExpr = itemDataExpr(opts.kind, opts.data, "?3");
		return this.#storage.sql
			.exec<{ item_bytes: number }>(`SELECT ${itemBytesExpr(dataExpr, "?1", "?2")} AS item_bytes`, opts.hk, opts.sk, opts.data)
			.one().item_bytes;
	}

	/**
	 * `measureItemBytes` and the item timestamps of `getItemStamp` in one statement. A prepare calls
	 * it for a put that has no condition, because the timestamp check needs the stamps of that item.
	 * It reads at most one row, as `getItemStamp` does.
	 *
	 * The statement must return a row also for an absent item, because the size is always necessary.
	 * A plain SELECT returns no row for an absent item. An aggregate with no GROUP BY always returns
	 * one row. `MAX` makes the statement an aggregate, and it does not choose between rows: the WHERE
	 * clause names the primary key, so at most one row matches, and `MAX` returns its value. For an
	 * absent item, `present` is 0 and both stamps are NULL.
	 */
	measureItemBytesWithStamp(opts: { routingHash: RoutingHash; hk: KeyBytes; sk: KeyBytes; data: string | Uint8Array; kind: DataKind }): {
		itemBytes: number;
		itemPresent: boolean;
		lastReadTs: number | null;
		lastWriteTs: number | null;
		rowsRead: number;
	} {
		const dataExpr = itemDataExpr(opts.kind, opts.data, "?3");
		const res = this.#storage.sql.exec<{
			item_bytes: number;
			present: number;
			last_read_ts: number | null;
			last_write_ts: number | null;
		}>(
			`SELECT ${itemBytesExpr(dataExpr, "?1", "?2")} AS item_bytes, COUNT(*) AS present,
			        MAX(last_read_ts) AS last_read_ts, MAX(last_write_ts) AS last_write_ts
			   FROM items WHERE routing_hash = ?4 AND hk = ?1 AND sk = ?2`,
			opts.hk,
			opts.sk,
			opts.data,
			opts.routingHash,
		);
		const row = res.one();
		return {
			itemBytes: row.item_bytes,
			itemPresent: row.present > 0,
			lastReadTs: row.last_read_ts,
			lastWriteTs: row.last_write_ts,
			rowsRead: res.rowsRead,
		};
	}

	/**
	 * The items upsert with its item_stats bookkeeping — the single definition used by BOTH the
	 * non-transactional putItem and the transactional commit apply. Returns the new item version and
	 * the rounded estimate of the routingHash after the write (feeds promotion checks), or 0 when it
	 * has no bucket or when the facts of the item did not change. Throws when the row would exceed MAX_ITEM_BYTES, which writes nothing — see
	 * throwItemTooLarge. Metrics cover ONLY the items upsert statement (the old-facts read and the
	 * item_stats write are not counted).
	 */
	upsertItem(opts: {
		/** The routingHash of `hk`. */
		routingHash: RoutingHash;
		hk: KeyBytes;
		sk: KeyBytes;
		/** json ⇒ JSON text from a client put, or a raw JSONB blob from a commit apply. */
		data: string | Uint8Array;
		kind: DataKind;
		ttlAt: number | null;
		/** The transaction order timestamp a content mutation stamps on the item: both watermarks advance to it. */
		txOrderTs: number;
	}): {
		version: number;
		keyEstBytes: number;
		rowsRead: number;
		rowsWritten: number;
	} {
		const old = this.#oldFacts(opts.routingHash, opts.hk, opts.sk);
		// An overwrite keeps its id, and the insert branch does not run for it, so it binds -1, which no
		// row holds.
		const itemId = old === undefined ? this.#nextItemId() : -1;

		// data binds at ?6 because item_bytes must measure this same expression.
		const dataExpr = itemDataExpr(opts.kind, opts.data, "?6");

		// INVARIANT: last_read_ts and last_write_ts are monotonic per item — neither must ever move
		// backwards.
		//
		// `prepare` accepts a transaction only when its timestamp is above the item's read watermark
		// (transaction-participant.ts), so a lower value here would let an already-superseded
		// transaction commit over newer data. The two writers disagree on whose clock they read: a
		// non-transactional put stamps this partition's clock, while a committed transaction stamps
		// its coordinator's, which prepare accepts up to `maxClockSkewMs` ahead. MAX is what
		// reconciles them.
		//
		// MAX also cannot drift ahead of the wall clock: it only ever keeps the larger of two values
		// that already exist. Do NOT turn it into an increment (`MAX(last_write_ts + 1, ?)`) —
		// that would run the timestamps forward under sustained writes.
		//
		// bumpItemReadTs applies the same rule to the read watermark alone, for the transactional
		// "check" operation.
		//
		// A new row starts at max_deleted_v + 1 with its stamps at least max_delete_tx_order_ts, so its v
		// and its timestamp watermark never go below those of an earlier, deleted row of the key. The
		// conflict branch uses ?5 and not `excluded`, because `excluded` holds the stamps of the insert
		// branch, which include the partition delete timestamp.
		const writeRes = this.#storage.sql.exec<{ v: number; item_bytes: number }>(
			`INSERT INTO items (routing_hash, hk, sk, item_id, data_kind, ttl_epoch_utc_seconds, v, last_read_ts, last_write_ts, item_bytes, data)
			 SELECT ?8, ?1, ?2, ?9, ?3, ?4, d.max_deleted_v + 1, MAX(?5, d.max_delete_tx_order_ts), MAX(?5, d.max_delete_tx_order_ts),
			        ${itemBytesExpr(dataExpr, "?1", "?2")}, ${dataExpr}
			   FROM deletion_metadata AS d
			  WHERE d.id = 1 AND ${itemBytesExpr(dataExpr, "?1", "?2")} <= ?7
			 ON CONFLICT(routing_hash, hk, sk) DO UPDATE SET
			   data = excluded.data,
			   data_kind = excluded.data_kind,
			   ttl_epoch_utc_seconds = excluded.ttl_epoch_utc_seconds,
			   item_bytes = excluded.item_bytes,
			   v = v + 1,
			   last_read_ts = MAX(last_read_ts, ?5),
			   last_write_ts = MAX(last_write_ts, ?5)
			 RETURNING v, item_bytes`,
			opts.hk,
			opts.sk,
			DATA_KINDS.indexOf(opts.kind),
			opts.ttlAt,
			opts.txOrderTs,
			opts.data,
			MAX_ITEM_BYTES,
			opts.routingHash,
			itemId,
		);
		const rows = writeRes.toArray();
		if (rows.length === 0) {
			throwItemTooLarge(opts.hk, opts.sk);
		}
		const version = rows[0].v;
		invariant(
			typeof version === "number" && Number.isInteger(version) && version >= 1,
			`fokos/partition-store.upsertItem: unexpected version value: ${version}`,
		);
		this.#captureWrite(opts.routingHash, opts.hk, opts.sk, version, old === undefined);
		// Exact stored size, measured by SQLite in the statement above.
		const newFacts = this.#facts(opts.hk, opts.sk, rows[0].item_bytes, opts.ttlAt);
		const keyEstBytes = this.itemStats.change(opts.routingHash, opts.hk, opts.sk, old ?? null, newFacts) ?? 0;

		return { version, keyEstBytes, rowsRead: writeRes.rowsRead, rowsWritten: writeRes.rowsWritten };
	}

	/**
	 * Deletes an item, keeping the deletion metadata and the item facts consistent.
	 * `bumpTxOrderTsAlways` gives the transactional-delete behavior: it advances the transaction order watermark
	 * even when the row was already absent. The non-transactional path updates them only
	 * when the statement deleted a row. `max_deleted_v` advances only when a row was removed, because
	 * an absent row has no `v`; `max_delete_tx_order_ts` also advances for an absent row when
	 * `bumpTxOrderTsAlways`. The metrics cover the DELETE statement ONLY.
	 *
	 * The delete of a row at `v` has the revision `deleteVersion = v + 1`, and `max_deleted_v` goes
	 * to at least that value. The next row of the key starts at `max_deleted_v + 1`, so each
	 * revision of a key is above all earlier revisions. `deleteVersion` is absent when no row was
	 * removed.
	 */
	deleteItem(opts: { routingHash: RoutingHash; hk: KeyBytes; sk: KeyBytes; txOrderTs: number; bumpTxOrderTsAlways?: boolean }): {
		deleted: boolean;
		deleteVersion?: number;
		rowsRead: number;
		rowsWritten: number;
	} {
		// One read gives the facts and the values that the deletion metadata records. The DELETE runs in
		// the same synchronous call, so it removes this same row. Do not move the read into a RETURNING
		// clause of the DELETE: RETURNING adds one row read to each delete, also when no row exists.
		const before = tryOne(
			this.#storage.sql.exec<{ item_bytes: number; ttl_epoch_utc_seconds: number | null; v: number; last_read_ts: number }>(
				`SELECT item_bytes, ttl_epoch_utc_seconds, v, last_read_ts FROM items WHERE routing_hash = ? AND hk = ? AND sk = ?`,
				opts.routingHash,
				opts.hk,
				opts.sk,
			),
		);

		const writeRes = this.#storage.sql.exec(
			`DELETE FROM items WHERE routing_hash = ? AND hk = ? AND sk = ?`,
			opts.routingHash,
			opts.hk,
			opts.sk,
		);
		const deleted = writeRes.rowsWritten > 0;
		let deleteVersion: number | undefined;
		if (deleted) {
			invariant(before !== undefined, "fokos/partition-store.deleteItem: the DELETE removed a row that the read before it did not find");
			deleteVersion = before.v + 1;
			this.#raiseDeletionMetadata(Math.max(opts.txOrderTs, before.last_read_ts), deleteVersion);
			this.#captureDelete(opts.routingHash, opts.hk, opts.sk, deleteVersion);
			this.itemStats.change(
				opts.routingHash,
				opts.hk,
				opts.sk,
				this.#facts(opts.hk, opts.sk, before.item_bytes, before.ttl_epoch_utc_seconds),
				null,
			);
		} else if (opts.bumpTxOrderTsAlways) {
			this.bumpMaxDeleteTxOrderTs(opts.txOrderTs);
		}
		return { deleted, deleteVersion, rowsRead: writeRes.rowsRead, rowsWritten: writeRes.rowsWritten };
	}

	/**
	 * Records a new revision of a present item in the outbox, in the transaction of the write. `created`
	 * is true when the write made the row. A new row of an item that no receiver can hold yet is local
	 * only. An existing outbox row keeps its `outbox_id` and its `is_local_only`: a row that is not
	 * local only holds a delete or a revision that a receiver can have.
	 */
	#captureWrite(routingHash: RoutingHash, hk: KeyBytes, sk: KeyBytes, revision: number, created: boolean): void {
		if (!this.#captureChanges()) {
			return;
		}
		this.#upsertOutboxRow(routingHash, hk, sk, revision, { deleted: false, newRowLocalOnly: created });
		this.#onChangeCaptured();
	}

	/**
	 * Records the delete of a present item at `deleteVersion`, in the transaction of the delete. When no
	 * receiver can hold a revision of the key, the delete removes the outbox row and nothing is sent.
	 * Otherwise the row becomes a tombstone and keeps its `outbox_id`.
	 */
	#captureDelete(routingHash: RoutingHash, hk: KeyBytes, sk: KeyBytes, deleteVersion: number): void {
		if (!this.#captureChanges()) {
			return;
		}
		const sql = this.#storage.sql;
		if (
			exists(
				sql.exec(
					`DELETE FROM materialization_outbox WHERE routing_hash = ? AND hk = ? AND sk = ? AND is_local_only = 1 RETURNING 1`,
					routingHash,
					hk,
					sk,
				),
			)
		) {
			this.#dropDoneExportFences();
			return;
		}
		this.#upsertOutboxRow(routingHash, hk, sk, deleteVersion, { deleted: true, newRowLocalOnly: false });
		this.#onChangeCaptured();
	}

	/**
	 * Writes the outbox row of a key at `revision`, due now: a new row, or the new revision of an
	 * existing row, which keeps its `outbox_id`. An existing row keeps `is_local_only`, except that a
	 * delete clears it.
	 *
	 * The `SET` does not name `next_attempt_at`. SQLite rewrites the due index when the `SET` names one
	 * of its columns, also when the value does not change, and that is one more billed row on each
	 * write. The row is due already in normal operation, so only a deferred row gets a second statement.
	 */
	#upsertOutboxRow(
		routingHash: RoutingHash,
		hk: KeyBytes,
		sk: KeyBytes,
		revision: number,
		opts: { deleted: boolean; newRowLocalOnly: boolean },
	): void {
		const sql = this.#storage.sql;
		const { next_attempt_at } = one(
			sql.exec<{ next_attempt_at: number }>(
				`INSERT INTO materialization_outbox (routing_hash, hk, sk, revision, is_deleted, is_local_only, next_attempt_at)
				 VALUES (?6, ?1, ?2, ?3, ?4, ?5, 0)
				 ON CONFLICT (routing_hash, hk, sk) DO UPDATE SET revision = excluded.revision, is_deleted = excluded.is_deleted${opts.deleted ? ", is_local_only = 0" : ""}
				 RETURNING next_attempt_at`,
				hk,
				sk,
				revision,
				opts.deleted ? 1 : 0,
				opts.newRowLocalOnly ? 1 : 0,
				routingHash,
			),
		);
		if (next_attempt_at !== 0) {
			sql.exec(`UPDATE materialization_outbox SET next_attempt_at = 0 WHERE routing_hash = ? AND hk = ? AND sk = ?`, routingHash, hk, sk);
		}
	}

	/**
	 * Deletes one bounded chunk of expired, unlocked items and updates all deletion bookkeeping in the
	 * same storage transaction. The victim scan uses only metadata columns and never reads item data.
	 *
	 * The scan reads the candidates in `(ttl_epoch_utc_seconds, routing_hash, hk, sk)` order after
	 * `after`, and deletes only the candidates that `owns` accepts. It stops at `limit` owned rows or at
	 * `limit * TTL_SCAN_ROWS_PER_DELETED_ROW` candidates. A copy of a moved key stays until the cleanup of
	 * the source deletes it, because the new owner must pull the row and write its delete itself. The
	 * caller gives `resumeAfter`, the last row that the chunk read, as `after` of the next chunk. Thus the
	 * scan reads each copy one time and reaches the owned rows after the copies. `resumeAfter` is null when
	 * the scan read all expired rows. A lock row, owned or a copy, keeps its item.
	 *
	 * Each owned candidate goes with one primary-key DELETE. One statement for all of them cannot bind
	 * more than 33 keys (100 parameters), and `json_each` cannot carry a BLOB.
	 */
	deleteExpiredItems(
		nowSeconds: number,
		limit: number,
		owns: (row: { hk: KeyBytes; sk: KeyBytes }) => boolean,
		after: TtlScanPosition | null = null,
	): { deletedRows: number; deletedBytes: number; resumeAfter: TtlScanPosition | null } {
		return this.transactionSync(() => {
			const sql = this.#storage.sql;
			const scanLimit = limit * TTL_SCAN_ROWS_PER_DELETED_ROW;
			const owned: TtlScanPosition[] = [];
			let scanned = 0;
			let last: TtlScanPosition | null = null;
			for (const candidate of sql.exec<{ ttl: number; routing_hash: ArrayBuffer; hk: ArrayBuffer; sk: ArrayBuffer }>(
				`SELECT i.ttl_epoch_utc_seconds AS ttl, i.routing_hash, i.hk, i.sk FROM items i INDEXED BY idx_items_ttl
				  WHERE i.ttl_epoch_utc_seconds IS NOT NULL
				    AND i.ttl_epoch_utc_seconds <= ?1
				    ${after ? "AND (i.ttl_epoch_utc_seconds, i.routing_hash, i.hk, i.sk) > (?3, ?4, ?5, ?6)" : ""}
				    AND NOT EXISTS (SELECT 1 FROM pending_transactions p
				                     WHERE p.routing_hash = i.routing_hash AND p.hk = i.hk AND p.sk = i.sk)
				  ORDER BY i.ttl_epoch_utc_seconds, i.routing_hash, i.hk, i.sk
				  LIMIT ?2`,
				nowSeconds,
				scanLimit,
				...(after ? [after.ttlAt, after.routingHash, after.hk, after.sk] : []),
			)) {
				scanned++;
				last = {
					ttlAt: candidate.ttl,
					routingHash: asRoutingHash(new Uint8Array(candidate.routing_hash)),
					hk: fromSqlKey(candidate.hk),
					sk: fromSqlKey(candidate.sk),
				};
				if (owns(last)) {
					owned.push(last);
					if (owned.length === limit) {
						break;
					}
				}
			}
			// A scan that stopped before its limit with fewer than `limit` owned rows read all expired rows.
			const resumeAfter = owned.length === limit || scanned === scanLimit ? last : null;

			let deletedRows = 0;
			let deletedBytes = 0;
			let maxDeleteTxOrderTs = 0;
			let maxDeletedV = 0;
			// The facts of the deleted rows. Each bucket gets one write for the chunk.
			const deletedFacts: Array<{ routingHash: RoutingHash; hk: KeyBytes; sk: KeyBytes; facts: ItemFacts }> = [];
			for (const key of owned) {
				const row = tryOne(
					sql.exec<{ item_bytes: number; ttl_epoch_utc_seconds: number; v: number; last_read_ts: number }>(
						`DELETE FROM items WHERE routing_hash = ? AND hk = ? AND sk = ?
						 RETURNING item_bytes, ttl_epoch_utc_seconds, v, last_read_ts`,
						key.routingHash,
						key.hk,
						key.sk,
					),
				);
				if (!row) {
					continue;
				}
				deletedRows++;
				deletedBytes += row.item_bytes;
				maxDeleteTxOrderTs = Math.max(maxDeleteTxOrderTs, row.ttl_epoch_utc_seconds * 1000 * TX_ORDER_TS_UNITS_PER_MS, row.last_read_ts);
				// The expiry of a row at v has the delete revision v + 1, the same as a user delete.
				maxDeletedV = Math.max(maxDeletedV, row.v + 1);
				this.#captureDelete(key.routingHash, key.hk, key.sk, row.v + 1);
				deletedFacts.push({ ...key, facts: this.#facts(key.hk, key.sk, row.item_bytes, row.ttl_epoch_utc_seconds) });
			}
			this.itemStats.subtractRows(deletedFacts);
			// The logical delete of an expired row happened at its expiry. The sweep records the removed
			// rows the same as a user delete, so a later create of the key starts above their delete
			// revisions and their stamps.
			if (deletedRows > 0) {
				this.#raiseDeletionMetadata(maxDeleteTxOrderTs, maxDeletedV);
			}

			return { deletedRows, deletedBytes, resumeAfter };
		});
	}

	/**
	 * The transactional "check" operation: advances only the item's read watermark. An absent item has
	 * no row to hold it, and `itemPresent` is then false.
	 */
	bumpItemReadTs(routingHash: RoutingHash, hk: KeyBytes, sk: KeyBytes, ts: number): { itemPresent: boolean } {
		const res = this.#storage.sql.exec(
			`UPDATE items SET last_read_ts = MAX(last_read_ts, ?) WHERE routing_hash = ? AND hk = ? AND sk = ?`,
			ts,
			routingHash,
			hk,
			sk,
		);
		return { itemPresent: res.rowsWritten > 0 };
	}

	/**
	 * Migration ingestion: keeps an existing row rather than replacing it. A migrating partition refuses
	 * every write with 503 while it imports, so no user write can have arrived yet.
	 * Keeping the row is the safer form on a retry: when a crash followed a written batch, the retry
	 * keeps those rows instead of writing them again.
	 *
	 * The conflict target MUST stay `(routing_hash, hk, sk)`. Do NOT use `INSERT OR IGNORE`: it
	 * also ignores a conflict on `item_id`, which would drop a copied item without an error. With the
	 * explicit target, a retried row is skipped, and an `item_id` that another item already holds fails
	 * the statement. The caller raises the item-id mark after the page (`raiseItemIdMark`).
	 *
	 * It returns the facts of the row that it inserted, so the caller adds them to `item_stats` in the
	 * same transaction, or undefined for a skipped row, because a retry must not count a row twice.
	 * Maintaining the facts page by page is what removes the unbounded whole-table rebuild at the end
	 * of an import.
	 */
	insertItemIfAbsent(item: MigratedItem): ItemFacts | undefined {
		// Migration copies the stored representation verbatim: for json rows `item.data` is the raw
		// JSONB blob, bound directly (no jsonb() re-encode). data binds last (?9) so item_bytes can
		// measure the same parameter.
		const row = tryOne(
			this.#storage.sql.exec<{ item_bytes: number }>(
				`INSERT INTO items (routing_hash, item_id, hk, sk, data_kind, ttl_epoch_utc_seconds, v, last_read_ts, last_write_ts, item_bytes, data)
			 VALUES (?10, ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ${itemBytesExpr("?9", "?2", "?3")}, ?9)
			 ON CONFLICT (routing_hash, hk, sk) DO NOTHING
			 RETURNING item_bytes`,
				item.item_id,
				item.hk,
				item.sk,
				DATA_KINDS.indexOf(item.kind),
				item.ttl_epoch_utc_seconds ?? null,
				item.v,
				item.last_read_ts,
				item.last_write_ts,
				item.data,
				item.routingHash,
			),
		);
		return row && this.#facts(item.hk, item.sk, row.item_bytes, item.ttl_epoch_utc_seconds ?? null);
	}

	hasItemsForRoutingHash(routingHash: RoutingHash): boolean {
		return exists(this.#storage.sql.exec(`SELECT 1 FROM items WHERE routing_hash = ? LIMIT 1`, routingHash));
	}

	/**
	 * One hash key of the first routingHash of `table`, and whether another routingHash follows it. Two
	 * seeks of the primary key, which leads with `routing_hash`. The second seek starts past every row of the first routingHash, so the cost
	 * does not depend on the row count.
	 */
	probeRoutingHashes(table: "items" | "pending_transactions"): { first: KeyBytes; more: boolean } | null {
		const sql = this.#storage.sql;
		const first = tryOne(
			sql.exec<{ routing_hash: ArrayBuffer; hk: ArrayBuffer }>(`SELECT routing_hash, hk FROM ${table} ORDER BY routing_hash, hk LIMIT 1`),
		);
		if (!first) {
			return null;
		}
		return {
			first: fromSqlKey(first.hk),
			more: exists(sql.exec(`SELECT 1 FROM ${table} WHERE routing_hash > ? LIMIT 1`, first.routing_hash)),
		};
	}

	/**
	 * The items of `routingHash` in the composite interval `[start, end)` of `(hk, sk)`, in that order (or
	 * in reverse order for `desc`), each with its size facts. A null edge is unbounded. The generator reads
	 * one row each time the caller asks for the next row. The read seeks the primary key for each bound
	 * shape and each order, and it stops before `data` in each row.
	 */
	*compositeKeyFacts(
		routingHash: RoutingHash,
		start: FokosCompositeKey | null,
		end: FokosCompositeKey | null,
		order: "asc" | "desc" = "asc",
	): Generator<{ hk: KeyBytes; sk: KeyBytes; itemBytes: number; indexed: boolean }> {
		const { conds, params } = compositeSliceTerms("hk, sk", routingHash, start, end);
		for (const row of this.#storage.sql.exec<{ hk: ArrayBuffer; sk: ArrayBuffer; item_bytes: number; indexed: number }>(
			`SELECT hk, sk, item_bytes, ttl_epoch_utc_seconds IS NOT NULL AS indexed FROM items WHERE ${conds} ORDER BY hk ${order}, sk ${order}`,
			...params,
		)) {
			yield { hk: fromSqlKey(row.hk), sk: fromSqlKey(row.sk), itemBytes: row.item_bytes, indexed: row.indexed === 1 };
		}
	}

	/** The count of the items of `routingHash` in `[start, end)`, at most `limit`. It reads at most `limit` rows of the primary key. */
	countItems(routingHash: RoutingHash, start: FokosCompositeKey | null, end: FokosCompositeKey | null, limit: number): number {
		const { conds, params } = compositeSliceTerms("hk, sk", routingHash, start, end);
		return one(
			this.#storage.sql.exec<{ n: number }>(`SELECT COUNT(*) AS n FROM (SELECT 1 FROM items WHERE ${conds} LIMIT ?)`, ...params, limit),
		).n;
	}

	/**
	 * The sum of the facts of the items of `routingHash` in `[start, end)`. With `limit`, it sums at most
	 * the first `limit` items. The read seeks the primary key and stops before `data` in each row.
	 */
	countFacts(routingHash: RoutingHash, start: FokosCompositeKey | null, end: FokosCompositeKey | null, limit?: number): ItemFacts {
		const { conds, params } = compositeSliceTerms("hk, sk", routingHash, start, end);
		const limited = limit === undefined ? "" : "ORDER BY hk, sk LIMIT ?";
		return factsOfRow(
			one(
				this.#storage.sql.exec<ItemFactsRow>(
					`SELECT ${ITEMS_FACTS_SQL}
					   FROM (SELECT hk, sk, item_bytes, ttl_epoch_utc_seconds IS NOT NULL AS indexed FROM items WHERE ${conds} ${limited})`,
					...params,
					...(limit === undefined ? [] : [limit]),
				),
			),
		);
	}

	/**
	 * The key of the item at `offset` in `[start, end)` of `routingHash`, in key order. It seeks the
	 * primary key at `start` and then reads `offset + 1` rows, because `OFFSET` steps over each row.
	 */
	itemAt(
		routingHash: RoutingHash,
		start: FokosCompositeKey | null,
		end: FokosCompositeKey | null,
		offset: number,
	): FokosCompositeKey | undefined {
		const { conds, params } = compositeSliceTerms("hk, sk", routingHash, start, end);
		const row = tryOne(
			this.#storage.sql.exec<{ hk: ArrayBuffer; sk: ArrayBuffer }>(
				`SELECT hk, sk FROM items WHERE ${conds} ORDER BY hk, sk LIMIT 1 OFFSET ?`,
				...params,
				offset,
			),
		);
		return row && { hk: fromSqlKey(row.hk), sk: fromSqlKey(row.sk) };
	}

	/** The hash key of the first item of `routingHash`, or undefined when it has no item. One primary-key seek. */
	firstHashKey(routingHash: RoutingHash): KeyBytes | undefined {
		const row = tryOne(
			this.#storage.sql.exec<{ hk: ArrayBuffer }>(`SELECT hk FROM items WHERE routing_hash = ? ORDER BY hk, sk LIMIT 1`, routingHash),
		);
		return row && fromSqlKey(row.hk);
	}

	/**
	 * Promotion GC: deletes up to `limit` rows of a promoted routingHash per call (bounded work per cycle).
	 * The rows of one routingHash are one key range of the primary key, so the delete is contiguous.
	 */
	deleteItemsBatchForRoutingHash(routingHash: RoutingHash, limit: number): void {
		this.#storage.sql.exec(
			`DELETE FROM items WHERE (routing_hash, hk, sk) IN
			    (SELECT routing_hash, hk, sk FROM items WHERE routing_hash = ?1 ORDER BY hk, sk LIMIT ?2)`,
			routingHash,
			limit,
		);
	}

	/**
	 * Deletes the first rows of `interval`, which another partition owns, and subtracts their facts. It stops
	 * after `maxRows` rows, or after the row that reaches `maxBytes` of item bytes. `done` is true when no row
	 * of the interval is left.
	 *
	 * It captures no change and raises no deletion metadata, because the items still exist on their owner. It
	 * finds the last row of the chunk first, so that one range delete frees whole pages.
	 */
	deleteForeignItems(interval: KeyRange, maxRows: number, maxBytes: number): { rows: number; bytes: number; done: boolean } {
		const sql = this.#storage.sql;
		const all = intervalTerms(ITEM_KEY_COLUMNS, interval, null);
		let rows = 0;
		let bytes = 0;
		let last: { routing_hash: ArrayBuffer; hk: ArrayBuffer; sk: ArrayBuffer } | undefined;
		for (const row of sql.exec<{ routing_hash: ArrayBuffer; hk: ArrayBuffer; sk: ArrayBuffer; item_bytes: number }>(
			`SELECT routing_hash, hk, sk, item_bytes FROM items WHERE ${all.conds.join(" AND ")} ORDER BY routing_hash, hk, sk LIMIT ?`,
			...all.params,
			maxRows,
		)) {
			rows++;
			bytes += row.item_bytes;
			last = row;
			if (bytes >= maxBytes) {
				break;
			}
		}
		if (last === undefined) {
			return { rows, bytes, done: true };
		}
		const start = intervalTerms(ITEM_KEY_COLUMNS, { start: interval.start, end: null }, null);
		const deleted = sql.exec<{
			routing_hash: ArrayBuffer;
			hk: ArrayBuffer;
			sk: ArrayBuffer;
			item_bytes: number;
			ttl_epoch_utc_seconds: number | null;
		}>(
			`DELETE FROM items WHERE ${start.conds.join(" AND ")} AND (routing_hash, hk, sk) <= (?, ?, ?)
			 RETURNING routing_hash, hk, sk, item_bytes, ttl_epoch_utc_seconds`,
			...start.params,
			last.routing_hash,
			last.hk,
			last.sk,
		);
		const facts = (row: { item_bytes: number; ttl_epoch_utc_seconds: number | null }, hk: KeyBytes, sk: KeyBytes) =>
			this.#facts(hk, sk, row.item_bytes, row.ttl_epoch_utc_seconds);
		const keyed = function* () {
			for (const row of deleted) {
				const hk = fromSqlKey(row.hk);
				const sk = fromSqlKey(row.sk);
				yield { routingHash: asRoutingHash(new Uint8Array(row.routing_hash)), hk, sk, facts: facts(row, hk, sk) };
			}
		};
		this.itemStats.subtractRows(keyed());
		return { rows, bytes, done: rows < maxRows && bytes < maxBytes };
	}

	/**
	 * Pages `items` with the statement of `itemsPageStatement`. The generator reads and decodes one row
	 * each time the caller asks for the next row, so a caller that stops early reads no payload past
	 * its stop. Read it in one synchronous block, and do not write to `items` while it is open.
	 */
	*queryItemsPage(cursor: StorageCursor | null, limit: number, interval: KeyRange): Generator<MigratedItem> {
		type Row = {
			routing_hash: ArrayBuffer;
			item_id: ItemLinkId;
			hk: ArrayBuffer;
			sk: ArrayBuffer;
			data: string | ArrayBuffer;
			data_kind: number;
			ttl_epoch_utc_seconds: number | null;
			v: number;
			last_read_ts: number;
			last_write_ts: number;
		};
		const { sql, params } = itemsPageStatement(cursor, limit, interval);
		for (const { data_kind, routing_hash, ...row } of this.#storage.sql.exec<Row>(sql, ...params)) {
			yield {
				...row,
				routingHash: asRoutingHash(new Uint8Array(routing_hash)),
				hk: fromSqlKey(row.hk),
				sk: fromSqlKey(row.sk),
				data: fromSqlData(row.data),
				kind: kindFromCode(data_kind),
			};
		}
	}

	/**
	 * Runs one queryItems leaf scan in scan order and hands every candidate to `consumer`, which stops
	 * the scan by returning `false`. The loop allocates nothing per row on its own: the payload of a
	 * candidate is built only when the consumer calls `decodePayload`, after its budgets admitted the
	 * candidate. The returned metrics are the physical reads of the statement up to the stop. A plan
	 * statement selects `matched` plus the gated columns its mode needs.
	 */
	scanQueryPage(
		opts: RangeScanBounds & { limit: number; select: QuerySelect; plan: QueryExpressions | null },
		consumer: QueryCandidateConsumer,
	): SqlMetrics {
		const plan = this.#queryPlan(opts.plan);
		const { sql, params } = queryScanStatement({ ...opts, plan });
		const hk = opts.hk;
		return this.#feedCandidates(sql, params, opts.select, plan, () => hk, consumer);
	}

	/**
	 * Reads the items of a storage interval in the storage order `(routing_hash, hk, sk)`, and gives each
	 * row to `consumer` as `scanQueryPage` does. `startInclusive` false starts after `interval.start`, which
	 * must then hold `hk` and `sk`. `limit` binds as given.
	 */
	scanStoragePage(
		opts: { interval: KeyRange; startInclusive: boolean; limit: number; select: QuerySelect; plan: QueryExpressions | null },
		consumer: QueryCandidateConsumer,
	): SqlMetrics {
		const plan = this.#queryPlan(opts.plan);
		const { start } = opts.interval;
		const after = opts.startInclusive ? null : [start.routingHash, start.hk ?? NO_KEY, start.sk ?? NO_KEY];
		const { sql, params } = storageScanStatement({
			...intervalTerms(ITEM_KEY_COLUMNS, opts.interval, after),
			limit: opts.limit,
			select: opts.select,
			plan,
		});
		return this.#feedCandidates(sql, params, opts.select, plan, (row) => fromSqlKey(row.key_hk as ArrayBuffer), consumer);
	}

	#queryPlan(query: QueryExpressions | null): CompiledQueryPlan | null {
		return query === null ? null : withExpressionErrors(() => queryPlanOf(query, this.#gsiSortKey()));
	}

	/** Runs a candidate statement and gives each row to `consumer` until it returns false. */
	#feedCandidates(
		sql: string,
		params: unknown[],
		select: QuerySelect,
		plan: CompiledQueryPlan | null,
		hkOf: (row: Record<string, SqlStorageValue>) => KeyBytes,
		consumer: QueryCandidateConsumer,
	): SqlMetrics {
		const cursor = this.#storage.sql.exec<Record<string, SqlStorageValue>>(sql, ...params);
		const entryCount = plan?.projection?.names.length ?? 0;
		// The mode is fixed per request. A count scan carries no payload, a complete-item scan carries
		// the item, and a projected scan carries the projected row. A payload exists on a matched row only.
		const mode: "none" | "item" | "projected" = select !== "projection" ? "none" : plan?.projection ? "projected" : "item";

		// One closure for the whole scan reads the row the loop is on, so a consumer that never asks for
		// a payload (count mode, a rejected candidate, a full budget) costs no allocation per row. The row
		// is set only while the consumer runs, so a call after the consumer returns fails.
		let current: Record<string, SqlStorageValue> | undefined;
		let currentHk: KeyBytes | undefined;
		let currentSk: KeyBytes | undefined;
		const decodePayload = (): QueryWireItem | ProjectedWireRow => {
			invariant(
				current !== undefined && currentHk !== undefined && currentSk !== undefined,
				"fokos/partition-store.scanQueryPage: decodePayload is valid only while the consumer runs",
			);
			invariant(mode !== "none", "fokos/partition-store.scanQueryPage: a count scan has no payload to decode");
			const row = current;
			if (mode === "projected") {
				return decodeProjectedRow(row, entryCount);
			}
			return {
				hk: currentHk,
				sk: currentSk,
				data: fromSqlData(row.data as string | ArrayBuffer),
				kind: kindFromCode(row.data_kind as number),
				ttl_epoch_utc_seconds: row.ttl_epoch_utc_seconds as number | null,
				v: row.v as number,
			};
		};

		for (const row of cursor) {
			current = row;
			currentHk = hkOf(row);
			currentSk = fromSqlKey(row.sk as ArrayBuffer);
			// Without a plan the statement yields no `matched` column; every candidate matches.
			const matched = plan === null ? true : row.matched === 1;
			const more = consumer(currentHk, currentSk, row.item_bytes as number, matched, decodePayload);
			current = currentHk = currentSk = undefined;
			if (!more) {
				break;
			}
		}
		return { rowsRead: cursor.rowsRead, rowsWritten: cursor.rowsWritten };
	}

	// ─── pending_transactions ───────────────────────────────────────────────

	pendingLockFor(routingHash: RoutingHash, hk: KeyBytes, sk: KeyBytes): { transaction_id: string; operation: string } | undefined {
		return tryOne(
			this.#storage.sql.exec<{
				transaction_id: string;
				operation: string;
			}>(
				`SELECT transaction_id, operation FROM pending_transactions WHERE routing_hash = ? AND hk = ? AND sk = ? LIMIT 1`,
				routingHash,
				hk,
				sk,
			),
		);
	}

	/**
	 * Writes the `pending_tx_info` row of a transaction, or merges `tx` into the row that exists. A merge
	 * keeps a guard and the earlier next attempt, and writes nothing when neither changes. Each
	 * lock insert calls it, so a migration page that repeats the row of a transaction is safe.
	 */
	#upsertPendingTx(tx: PendingTxInfo): void {
		this.#storage.sql.exec(
			`INSERT INTO pending_tx_info (transaction_id, transaction_ts, created_at, coordinator_json, guarded_at, next_recovery_at)
			 VALUES (?, ?, ?, ?, ?, ?)
			 ON CONFLICT (transaction_id) DO UPDATE SET
			   guarded_at = COALESCE(guarded_at, excluded.guarded_at),
			   next_recovery_at = MIN(next_recovery_at, excluded.next_recovery_at)
			 WHERE (guarded_at IS NULL AND excluded.guarded_at IS NOT NULL) OR excluded.next_recovery_at < next_recovery_at`,
			tx.transaction_id,
			tx.transaction_ts,
			tx.created_at,
			tx.coordinator_json,
			tx.guarded_at,
			tx.next_recovery_at,
		);
	}

	/**
	 * Idempotent lock insertion — used by prepare and by migration ingestion of parent locks. Returns
	 * false when a lock row of the key and the transaction exists already.
	 */
	insertPendingLock(row: PendingTxItem): boolean {
		this.#upsertPendingTx(row);
		const res = this.#storage.sql.exec(
			// pending_transactions is never queried by JSON path, so a put's json data is stored raw, as
			// the client's JSON text; the data_kind tag lets commit reconstruct the kind for upsertItem.
			// An update's row instead holds JSONB, which insertPendingUpdateLock explains.
			`INSERT OR IGNORE INTO pending_transactions (routing_hash, hk, sk, transaction_id, operation, op_list, data, data_kind, ttl_epoch_utc_seconds)
			 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			row.routingHash,
			row.hk,
			row.sk,
			row.transaction_id,
			row.operation,
			JSON.stringify(row.op_list),
			row.data,
			codeFromNullableKind(row.kind),
			row.ttl_epoch_utc_seconds,
		);
		return res.rowsWritten > 0;
	}

	/**
	 * The stored data, kind, and TTL of one item, or undefined when the item is absent. A json item
	 * returns its raw JSONB blob, not JSON text: `upsertItem` binds the blob verbatim, so a write of the
	 * returned value stores the same bytes. `getItemImage` decodes JSONB to text, and a JSONB to text to
	 * JSONB round trip is not size-stable (see `insertPendingUpdateLock`).
	 */
	readItemData(routingHash: RoutingHash, hk: KeyBytes, sk: KeyBytes): StoredItemData | undefined {
		const row = tryOne(
			this.#storage.sql.exec<{ data: string | ArrayBuffer; data_kind: number; ttl_epoch_utc_seconds: number | null }>(
				`SELECT data, data_kind, ttl_epoch_utc_seconds FROM items WHERE routing_hash = ? AND hk = ? AND sk = ? LIMIT 1`,
				routingHash,
				hk,
				sk,
			),
		);
		return row && { data: fromSqlData(row.data), kind: kindFromCode(row.data_kind), ttl_epoch_utc_seconds: row.ttl_epoch_utc_seconds };
	}

	/**
	 * Locks an item and materializes the complete new document into its pending row, so that commit
	 * applies a payload that is already a plain put.
	 *
	 * The source is a LEFT JOIN, not a plain scan of `items`: an update of an absent item creates it,
	 * so the statement must write a lock for a key that has no row yet. A prepare that accepted an
	 * item and wrote no lock would make commit find an empty key set and report success for a write
	 * it never applied.
	 *
	 * The row stores the raw JSONB blob, NOT `json(...)` text. A JSONB-to-text-to-JSONB round trip is
	 * not size-stable: `jsonb_set` keeps a string element unescaped, while re-parsing the rendered
	 * text bakes the escapes into the blob, so `{"k":"he said \"hi\""}` grows by 4 bytes. Storing the
	 * blob makes the bytes that `probeUpdate` measured at prepare the exact bytes commit writes.
	 */
	insertPendingUpdateLock(opts: {
		routingHash: RoutingHash;
		hk: KeyBytes;
		sk: KeyBytes;
		tx: PendingTxInfo;
		plan: UpdateExpression;
		ttlAt?: number;
		opList: OpList;
	}): {
		rowsRead: number;
		rowsWritten: number;
	} {
		const plan = this.#updatePlan(opts.plan);
		this.#upsertPendingTx(opts.tx);
		const tail = new StatementTail(plan);
		const transactionIdParam = tail.param(opts.tx.transaction_id);
		const opListParam = tail.param(JSON.stringify(opts.opList));
		// The TTL of the pre-image survives unless the plan or the operation sets one. WHICH branch
		// applies is known here, so the statement carries the branch it needs instead of testing a flag at
		// run time. A literal VALUE still binds — see StatementTail for why a per-call value must not be
		// interpolated.
		const ttlExpr = this.#updateTtlSql(plan, opts.ttlAt, tail);

		const res = this.#storage.sql.exec(
			`INSERT OR IGNORE INTO pending_transactions (routing_hash, hk, sk, transaction_id, operation, op_list, data_kind, ttl_epoch_utc_seconds, data)
			SELECT ?3, ?1, ?2, ${transactionIdParam}, 'update', ${opListParam}, ${JSON_KIND_CODE}, ${ttlExpr}, ${plan.documentSql}
			FROM (VALUES (1)) LEFT JOIN items AS i ON i.routing_hash = ?3 AND i.hk = ?1 AND i.sk = ?2`,
			...tail.bindings(opts.hk, opts.sk, opts.routingHash),
		);
		return { rowsRead: res.rowsRead, rowsWritten: res.rowsWritten };
	}

	/**
	 * Applies an update in one statement, and creates the item when it is absent — the same answer
	 * DynamoDB gives, with the empty document as the pre-image the actions write into. A caller that
	 * needs the item to exist says so with a condition, which prepare evaluates before this runs.
	 *
	 * Throws when the new document would exceed MAX_ITEM_BYTES — see throwItemTooLarge.
	 */
	updateItemSingleShot(opts: {
		routingHash: RoutingHash;
		hk: KeyBytes;
		sk: KeyBytes;
		plan: UpdateExpression;
		ttlAt?: number;
		txOrderTs: number;
	}): {
		version: number;
		keyEstBytes: number;
		rowsRead: number;
		rowsWritten: number;
	} {
		const plan = this.#updatePlan(opts.plan);
		// The size guard is the only cause of a statement that writes no row, which is what lets it
		// report that one cause.
		const old = this.#oldFacts(opts.routingHash, opts.hk, opts.sk);
		const tail = new StatementTail(plan);
		const txOrderTsParam = tail.param(opts.txOrderTs);
		// WHICH TTL branch applies is known here, so the statement carries the branch it needs instead
		// of testing a flag at run time. A literal value still binds.
		const ttlSql = this.#updateTtlSql(plan, opts.ttlAt, tail);
		// The rules of the id of a new row are the same as in upsertItem.
		const itemIdParam = tail.param(old === undefined ? this.#nextItemId() : -1);
		const limitParam = tail.param(MAX_ITEM_BYTES);

		// The start values of a new row follow the same rules, for the same reason, as upsertItem.
		const writeRes = this.#storage.sql.exec<{ v: number; item_bytes: number; ttl_epoch_utc_seconds: number | null }>(
			composeUpdateWriteStatement(plan, { txOrderTsParam, ttlSql, itemIdParam, limitParam }),
			...tail.bindings(opts.hk, opts.sk, opts.routingHash),
		);
		const rows = writeRes.toArray();
		if (rows.length === 0) {
			throwItemTooLarge(opts.hk, opts.sk);
		}
		const version = rows[0].v;
		invariant(
			typeof version === "number" && Number.isInteger(version) && version >= 1,
			`fokos/partition-store.updateItemSingleShot: unexpected version value: ${version}`,
		);
		this.#captureWrite(opts.routingHash, opts.hk, opts.sk, version, old === undefined);
		const newFacts = this.#facts(opts.hk, opts.sk, rows[0].item_bytes, rows[0].ttl_epoch_utc_seconds);
		const keyEstBytes = this.itemStats.change(opts.routingHash, opts.hk, opts.sk, old ?? null, newFacts) ?? 0;

		return {
			version,
			keyEstBytes,
			rowsRead: writeRes.rowsRead,
			rowsWritten: writeRes.rowsWritten,
		};
	}

	/**
	 * The TTL fragment of a statement that runs an update plan: the TTL value of the plan, the `ttlAt`
	 * field of the operation, or the TTL of the pre-image. `hasTwoTtlSources` finds a plan
	 * value and a field together before any statement runs.
	 */
	#updateTtlSql(plan: CompiledUpdatePlan, ttlAt: number | undefined, tail: StatementTail): string {
		invariant(plan.ttlSql === undefined || ttlAt === undefined, "fokos/partition-store: an update sets ttlAt in its plan and in its field");
		if (plan.ttlSql !== undefined) {
			return plan.ttlSql;
		}
		return ttlAt === undefined ? UPDATE_STORED_TTL_SQL : tail.param(ttlAt);
	}

	/** Does this partition hold any pending lock? */
	hasAnyPendingTx(): boolean {
		return this.#storage.sql.exec(`SELECT 1 FROM pending_transactions LIMIT 1`).toArray().length > 0;
	}

	/**
	 * The earliest next attempt of an unguarded transaction, or null when there is none. The scheduler
	 * reads it as the deadline of the stale-transaction job. One seek of `pending_tx_info_due`.
	 *
	 * A transaction whose locks here are only copies of a moved key also counts. Its attempt finds no
	 * owned row and moves the time forward, so it costs one attempt per interval and does not keep the
	 * deadline in the past.
	 */
	earliestPendingTxRecoveryAt(): number | null {
		return (
			tryOne(
				this.#storage.sql.exec<{ next_recovery_at: number }>(
					`SELECT next_recovery_at FROM pending_tx_info WHERE guarded_at IS NULL ORDER BY next_recovery_at LIMIT 1`,
				),
			)?.next_recovery_at ?? null
		);
	}

	/** The keys that one transaction locks here. It reads only `pending_transactions_transaction_id`. */
	listPendingTxKeys(transactionId: string): { routingHash: RoutingHash; hk: KeyBytes; sk: KeyBytes }[] {
		return this.#storage.sql
			.exec<{ routing_hash: ArrayBuffer; hk: ArrayBuffer; sk: ArrayBuffer }>(
				`SELECT routing_hash, hk, sk FROM pending_transactions WHERE transaction_id = ?`,
				transactionId,
			)
			.toArray()
			.map((r) => ({ routingHash: asRoutingHash(new Uint8Array(r.routing_hash)), hk: fromSqlKey(r.hk), sk: fromSqlKey(r.sk) }));
	}

	/**
	 * The locked items of one transaction, data converted, each with the facts of its transaction.
	 * Commit, stale recovery and forced resolution read it. One seek of `pending_tx_info` and one range of
	 * `pending_transactions_transaction_id`.
	 */
	listPendingTxItems(transactionId: string): Omit<PendingTxItem, "transaction_id" | "coordinator_json">[] {
		const tx = tryOne(
			this.#storage.sql.exec<{ transaction_ts: number; created_at: number; guarded_at: number | null; next_recovery_at: number }>(
				`SELECT transaction_ts, created_at, guarded_at, next_recovery_at FROM pending_tx_info WHERE transaction_id = ?`,
				transactionId,
			),
		);
		if (!tx) {
			return [];
		}
		const cursor = this.#storage.sql.exec<{
			routing_hash: ArrayBuffer;
			hk: ArrayBuffer;
			sk: ArrayBuffer;
			operation: string;
			op_list: string;
			data: string | ArrayBuffer | null;
			data_kind: number | null;
			ttl_epoch_utc_seconds: number | null;
		}>(
			`SELECT routing_hash, hk, sk, operation, op_list, data, data_kind, ttl_epoch_utc_seconds
			   FROM pending_transactions WHERE transaction_id = ?`,
			transactionId,
		);
		const items: Omit<PendingTxItem, "transaction_id" | "coordinator_json">[] = [];
		for (const row of cursor) {
			items.push({
				transaction_ts: tx.transaction_ts,
				created_at: tx.created_at,
				guarded_at: tx.guarded_at,
				next_recovery_at: tx.next_recovery_at,
				routingHash: asRoutingHash(new Uint8Array(row.routing_hash)),
				hk: fromSqlKey(row.hk),
				sk: fromSqlKey(row.sk),
				operation: row.operation,
				op_list: parseOpList(row.op_list),
				data: fromSqlData(row.data),
				kind: kindFromNullableCode(row.data_kind),
				ttl_epoch_utc_seconds: row.ttl_epoch_utc_seconds,
			});
		}
		return items;
	}

	/**
	 * The unguarded transactions whose next attempt is at or before `dueAt`, earliest first, at most
	 * `limit` of them. One range of `pending_tx_info_due`, one entry for each transaction. The caller
	 * moves the next attempt of each one forward, so a transaction that stays does not block the others.
	 */
	listStalePendingTx(dueAt: number, limit: number): StalePendingTx[] {
		return this.#storage.sql
			.exec<StalePendingTx>(
				`SELECT transaction_id, coordinator_json, created_at FROM pending_tx_info
				  WHERE guarded_at IS NULL AND next_recovery_at <= ? ORDER BY next_recovery_at LIMIT ?`,
				dueAt,
				limit,
			)
			.toArray();
	}

	/** Sets the next attempt of one transaction. */
	deferPendingTxRecovery(transactionId: string, nextRecoveryAt: number): void {
		this.#storage.sql.exec(`UPDATE pending_tx_info SET next_recovery_at = ? WHERE transaction_id = ?`, nextRecoveryAt, transactionId);
	}

	/**
	 * Quarantines one transaction, and answers whether it changed the row. The guard applies to each
	 * lock of the transaction here, copies of a moved key included. The migration carries it to the
	 * new owner of a moved key. This is correct because the cause of a guard, a coordinator that
	 * answers `not_found` for a lock older than the idempotency window, is the same for each key.
	 */
	guardPendingTx(transactionId: string, guardedAt: number): boolean {
		return (
			this.#storage.sql.exec(
				`UPDATE pending_tx_info SET guarded_at = ? WHERE transaction_id = ? AND guarded_at IS NULL`,
				guardedAt,
				transactionId,
			).rowsWritten > 0
		);
	}

	/** Deletes the `pending_tx_info` row of a transaction that has no lock row left. */
	#deletePendingTxIfUnlocked(transactionId: string): void {
		this.#storage.sql.exec(
			`DELETE FROM pending_tx_info WHERE transaction_id = ?1
			   AND NOT EXISTS (SELECT 1 FROM pending_transactions WHERE transaction_id = ?1)`,
			transactionId,
		);
	}

	/**
	 * Releases the locks of one transaction under `keys`, one statement per key. A transaction can hold
	 * up to MAX_ITEMS_PER_REQUEST keys here, and one statement binds at most 100 parameters.
	 *
	 * Do not delete by transaction id alone. That delete also removes the copies of a key that a
	 * promotion moved away, and the source must keep them until the new owner acknowledges its import.
	 */
	deletePendingTxKeys(transactionId: string, keys: readonly PendingTxKey[]): void {
		for (const key of keys) {
			this.#storage.sql.exec(
				`DELETE FROM pending_transactions WHERE routing_hash = ? AND hk = ? AND sk = ? AND transaction_id = ?`,
				key.routingHash,
				key.hashKey,
				key.sortKey,
				transactionId,
			);
		}
		this.#deletePendingTxIfUnlocked(transactionId);
	}

	/**
	 * Deletes the lock copies that a completed repartition left here, until it deletes `maxRows` rows
	 * or no copy remains. With `routingHash`, the copies are the rows of that routingHash (a promotion).
	 * With null, every lock row is a copy (a split). Returns true when no copy remains.
	 *
	 * One statement deletes all copies of one transaction, so a transaction never keeps only a part of
	 * its copies. A transaction has at most MAX_ITEMS_PER_REQUEST rows, thus one call can delete up to
	 * `MAX_ITEMS_PER_REQUEST - 1` rows more than `maxRows`.
	 */
	deletePendingTxCopiesBatch(routingHash: RoutingHash | null, maxRows: number): boolean {
		const sql = this.#storage.sql;
		let deleted = 0;
		while (deleted < maxRows) {
			const next = tryOne(
				routingHash === null
					? sql.exec<{ transaction_id: string }>(`SELECT transaction_id FROM pending_transactions LIMIT 1`)
					: sql.exec<{ transaction_id: string }>(
							`SELECT transaction_id FROM pending_transactions WHERE routing_hash = ? LIMIT 1`,
							routingHash,
						),
			);
			if (!next) {
				return true;
			}
			const rows =
				routingHash === null
					? sql.exec(`DELETE FROM pending_transactions WHERE transaction_id = ? RETURNING 1`, next.transaction_id)
					: sql.exec(
							`DELETE FROM pending_transactions WHERE transaction_id = ? AND routing_hash = ? RETURNING 1`,
							next.transaction_id,
							routingHash,
						);
			deleted += rows.toArray().length;
			this.#deletePendingTxIfUnlocked(next.transaction_id);
		}
		return false;
	}

	/**
	 * Pages `pending_transactions` with the statement of `pendingTxPageStatement`. The generator reads
	 * one row at a time, as queryItemsPage does, with the same rules for the caller. Do not write to
	 * `pending_transactions` or `pending_tx_info` while it is open.
	 */
	*queryPendingTxPage(cursor: PendingTransactionCursor | null, limit: number, interval: KeyRange): Generator<PendingTxItem> {
		type Row = Omit<PendingTxItem, "routingHash" | "hk" | "sk" | "data" | "kind" | "op_list"> & {
			routing_hash: ArrayBuffer;
			hk: ArrayBuffer;
			sk: ArrayBuffer;
			op_list: string;
			data: string | ArrayBuffer | null;
			data_kind: number | null;
		};
		const { sql, params } = pendingTxPageStatement(cursor, limit, interval);
		for (const { data_kind, routing_hash, ...row } of this.#storage.sql.exec<Row>(sql, ...params)) {
			yield {
				...row,
				routingHash: asRoutingHash(new Uint8Array(routing_hash)),
				hk: fromSqlKey(row.hk),
				sk: fromSqlKey(row.sk),
				op_list: parseOpList(row.op_list),
				data: fromSqlData(row.data),
				kind: kindFromNullableCode(data_kind),
			};
		}
	}

	// ─── the inspection view ────────────────────────────────────────────────

	/**
	 * One page of the committed items, in storage order, after `after`. `key` keeps the items of one
	 * hash key. The page holds at most `limit` items, and it stops after the item that reaches
	 * `maxBytes` of item bytes. `next` is the position of the last item when more items can follow.
	 */
	inspectItems(
		after: StorageCursor | null,
		key: { routingHash: RoutingHash; hk: KeyBytes } | undefined,
		limit: number,
		maxBytes: number,
	): { items: FokosInspectItem[]; next: StorageCursor | null } {
		const conds: string[] = [];
		const params: (Uint8Array | number)[] = [];
		if (after !== null) {
			conds.push("(routing_hash, hk, sk) > (?, ?, ?)");
			params.push(after.routingHash, after.hk, after.sk);
		}
		if (key !== undefined) {
			conds.push("routing_hash = ? AND hk = ?");
			params.push(key.routingHash, key.hk);
		}
		const rows = this.#storage.sql.exec<{
			routing_hash: ArrayBuffer;
			hk: ArrayBuffer;
			sk: ArrayBuffer;
			v: number;
			data_kind: number;
			ttl_epoch_utc_seconds: number | null;
			item_bytes: number;
			data: string | ArrayBuffer;
		}>(
			`SELECT routing_hash, hk, sk, v, data_kind, ttl_epoch_utc_seconds, item_bytes, ${DATA_SELECT_DECODED} FROM items
			  ${conds.length > 0 ? `WHERE ${conds.join(" AND ")}` : ""} ORDER BY routing_hash, hk, sk LIMIT ?`,
			...params,
			limit + 1,
		);
		const items: FokosInspectItem[] = [];
		let last: StorageCursor | null = null;
		let bytes = 0;
		for (const row of rows) {
			if (items.length === limit || bytes >= maxBytes) {
				return { items, next: last };
			}
			last = { routingHash: asRoutingHash(new Uint8Array(row.routing_hash)), hk: fromSqlKey(row.hk), sk: fromSqlKey(row.sk) };
			bytes += row.item_bytes;
			items.push({
				hashKey: last.hk,
				sortKey: last.sk,
				version: row.v,
				kind: kindFromCode(row.data_kind),
				data: fromSqlData(row.data),
				...(row.ttl_epoch_utc_seconds === null ? {} : { expiresAt: row.ttl_epoch_utc_seconds }),
			});
		}
		return { items, next: null };
	}

	/**
	 * One page of the locks, in the order `(routingHash, hk, sk, transactionId)`, after `after`, each with
	 * the `pending_tx_info` row of its transaction or null. `key` keeps the locks of one hash key, and
	 * `transactionId` the locks of one transaction. `next` is the position of the last lock when more
	 * locks can follow.
	 */
	inspectLocks(
		after: (StorageCursor & { transactionId: string }) | null,
		key: { routingHash: RoutingHash; hk: KeyBytes } | undefined,
		transactionId: string | undefined,
		limit: number,
	): { locks: FokosInspectLock[]; next: (StorageCursor & { transactionId: string }) | null } {
		const conds: string[] = [];
		const params: (Uint8Array | number | string)[] = [];
		if (after !== null) {
			conds.push("(p.routing_hash, p.hk, p.sk, p.transaction_id) > (?, ?, ?, ?)");
			params.push(after.routingHash, after.hk, after.sk, after.transactionId);
		}
		if (key !== undefined) {
			conds.push("p.routing_hash = ? AND p.hk = ?");
			params.push(key.routingHash, key.hk);
		}
		if (transactionId !== undefined) {
			conds.push("p.transaction_id = ?");
			params.push(transactionId);
		}
		const rows = this.#storage.sql
			.exec<{
				routing_hash: ArrayBuffer;
				hk: ArrayBuffer;
				sk: ArrayBuffer;
				transaction_id: string;
				operation: string;
				coordinator_json: string | null;
				created_at: number;
				guarded_at: number | null;
				next_recovery_at: number;
			}>(
				`SELECT p.routing_hash, p.hk, p.sk, p.transaction_id, p.operation,
				        t.coordinator_json, t.created_at, t.guarded_at, t.next_recovery_at
				   FROM pending_transactions p LEFT JOIN pending_tx_info t ON t.transaction_id = p.transaction_id
				  ${conds.length > 0 ? `WHERE ${conds.join(" AND ")}` : ""}
				  ORDER BY p.routing_hash, p.hk, p.sk, p.transaction_id LIMIT ?`,
				...params,
				limit + 1,
			)
			.toArray();
		const page = rows.slice(0, limit);
		const last = page.at(-1);
		return {
			locks: page.map((row) => ({
				transactionId: row.transaction_id,
				hashKey: fromSqlKey(row.hk),
				sortKey: fromSqlKey(row.sk),
				operation: row.operation,
				transaction:
					row.coordinator_json === null
						? null
						: {
								...coordinatorOfLock(row.coordinator_json),
								createdAt: row.created_at,
								nextRecoveryAt: row.next_recovery_at,
								guardedAt: row.guarded_at,
							},
			})),
			next:
				rows.length > limit && last
					? {
							routingHash: asRoutingHash(new Uint8Array(last.routing_hash)),
							hk: fromSqlKey(last.hk),
							sk: fromSqlKey(last.sk),
							transactionId: last.transaction_id,
						}
					: null,
		};
	}

	/**
	 * The broken rules of the item facts, for `fokosInspect`: the rules of `ItemStats.selfCheck`, and on a
	 * range leaf, each routingHash of `owned` with items has a bucket. A range leaf can hold rows outside its
	 * interval from a snapshot of a hash leaf, which can have no bucket for them. It writes nothing.
	 */
	statsSelfCheck(owned: KeyRange): string[] {
		const violations = this.itemStats.selfCheck();
		const { conds, params } = intervalTerms(ITEM_KEY_COLUMNS, owned, null);
		const unbucketed = this.#storage.sql
			.exec<{ routing_hash: ArrayBuffer }>(
				`SELECT DISTINCT routing_hash FROM items i
				  WHERE ${conds.join(" AND ")} AND NOT EXISTS (SELECT 1 FROM item_stats s WHERE s.routing_hash = i.routing_hash)`,
				...params,
			)
			.toArray();
		// A hash leaf can keep no bucket for a routingHash. A partition with items has an identity, so the
		// leaf kind can be read here.
		if (unbucketed.length > 0 && this.#isRangeLeaf()) {
			for (const { routing_hash } of unbucketed) {
				violations.push(`item_stats: routingHash ${new Uint8Array(routing_hash).toHex()} has items and no bucket on a range leaf`);
			}
		}
		return violations;
	}

	/**
	 * The broken rules of the lock tables, for `fokosInspect`: each lock row has the `pending_tx_info` row
	 * of its transaction, and each `pending_tx_info` row has at least one lock row. It reads each row of
	 * both tables one time.
	 */
	lockSelfCheck(): string[] {
		const violations: string[] = [];
		for (const { transaction_id } of this.#storage.sql.exec<{ transaction_id: string }>(
			`SELECT DISTINCT p.transaction_id FROM pending_transactions p
			  WHERE NOT EXISTS (SELECT 1 FROM pending_tx_info t WHERE t.transaction_id = p.transaction_id)`,
		)) {
			violations.push(`pending_transactions: the locks of transaction ${transaction_id} have no pending_tx_info row`);
		}
		for (const { transaction_id } of this.#storage.sql.exec<{ transaction_id: string }>(
			`SELECT t.transaction_id FROM pending_tx_info t
			  WHERE NOT EXISTS (SELECT 1 FROM pending_transactions p WHERE p.transaction_id = t.transaction_id)`,
		)) {
			violations.push(`pending_tx_info: transaction ${transaction_id} has no lock row`);
		}
		return violations;
	}

	// ─── materialization_outbox migration ───────────────────────────────────

	/** Pages `materialization_outbox` with the statement of `outboxPageStatement`. The rules of `queryItemsPage` apply. */
	*queryOutboxPage(cursor: StorageCursor | null, limit: number, interval: KeyRange): Generator<MigratedOutboxRow> {
		const { sql, params } = outboxPageStatement(cursor, limit, interval);
		for (const row of this.#storage.sql.exec<{
			routing_hash: ArrayBuffer;
			hk: ArrayBuffer;
			sk: ArrayBuffer;
			revision: number;
			is_deleted: 0 | 1;
		}>(sql, ...params)) {
			yield {
				routingHash: asRoutingHash(new Uint8Array(row.routing_hash)),
				hk: fromSqlKey(row.hk),
				sk: fromSqlKey(row.sk),
				revision: row.revision,
				is_deleted: row.is_deleted,
			};
		}
	}

	/**
	 * Inserts a migrated outbox row. An export call of the source can be in flight at the cutover, so
	 * a receiver can hold the revision: the row is never local only, and it is due now. A row that a
	 * retried page inserted already stays.
	 */
	insertMigratedOutboxRow(row: MigratedOutboxRow): void {
		this.#storage.sql.exec(
			`INSERT INTO materialization_outbox (routing_hash, hk, sk, revision, is_deleted, is_local_only, next_attempt_at)
			 VALUES (?, ?, ?, ?, ?, 0, 0)
			 ON CONFLICT (routing_hash, hk, sk) DO NOTHING`,
			row.routingHash,
			row.hk,
			row.sk,
			row.revision,
			row.is_deleted,
		);
	}

	/** Changes an outbox row that a snapshot copied from the source to the form of `insertMigratedOutboxRow`. */
	resetCopiedOutboxRow(routingHash: RoutingHash, hk: KeyBytes, sk: KeyBytes): void {
		this.#storage.sql.exec(
			`UPDATE materialization_outbox SET is_local_only = 0, next_attempt_at = 0
			  WHERE routing_hash = ? AND hk = ? AND sk = ? AND (is_local_only != 0 OR next_attempt_at != 0)`,
			routingHash,
			hk,
			sk,
		);
	}

	/** Deletes an outbox row that a snapshot copied from the source, for a key of another partition. */
	deleteCopiedOutboxRow(routingHash: RoutingHash, hk: KeyBytes, sk: KeyBytes): void {
		this.#storage.sql.exec(`DELETE FROM materialization_outbox WHERE routing_hash = ? AND hk = ? AND sk = ?`, routingHash, hk, sk);
	}

	/**
	 * Deletes up to `maxRows` outbox copies after a repartition: the rows of `routingHash`, or all rows when
	 * `routingHash` is null. Returns true when no copy is left.
	 */
	deleteOutboxCopiesBatch(routingHash: RoutingHash | null, maxRows: number): boolean {
		const sql = this.#storage.sql;
		if (routingHash === null) {
			sql.exec(`DELETE FROM materialization_outbox WHERE outbox_id IN (SELECT outbox_id FROM materialization_outbox LIMIT ?)`, maxRows);
			this.#dropDoneExportFences();
			return !exists(sql.exec(`SELECT 1 FROM materialization_outbox LIMIT 1`));
		}
		sql.exec(
			`DELETE FROM materialization_outbox WHERE outbox_id IN
			   (SELECT outbox_id FROM materialization_outbox WHERE routing_hash = ? LIMIT ?)`,
			routingHash,
			maxRows,
		);
		this.#dropDoneExportFences();
		return !exists(sql.exec(`SELECT 1 FROM materialization_outbox WHERE routing_hash = ? LIMIT 1`, routingHash));
	}

	// ─── materialization export ─────────────────────────────────────────────

	/**
	 * Up to `limit` outbox rows that are due at `now`, in the order of `idx_materialization_outbox_due`.
	 * It reads every row before it returns, because the export claim writes to the outbox while it
	 * walks the rows, and a write must not change an index that an open cursor reads.
	 */
	dueOutboxRows(now: number, limit: number): DueOutboxRow[] {
		const rows: DueOutboxRow[] = [];
		for (const row of this.#storage.sql.exec<{
			routing_hash: ArrayBuffer;
			hk: ArrayBuffer;
			sk: ArrayBuffer;
			revision: number;
			is_deleted: number;
			is_local_only: number;
		}>(
			`SELECT routing_hash, hk, sk, revision, is_deleted, is_local_only FROM materialization_outbox INDEXED BY idx_materialization_outbox_due
			  WHERE next_attempt_at <= ? ORDER BY next_attempt_at, outbox_id LIMIT ?`,
			now,
			limit,
		)) {
			rows.push({
				routingHash: asRoutingHash(new Uint8Array(row.routing_hash)),
				hk: fromSqlKey(row.hk),
				sk: fromSqlKey(row.sk),
				revision: row.revision,
				isDeleted: row.is_deleted === 1,
				isLocalOnly: row.is_local_only === 1,
			});
		}
		return rows;
	}

	/** The earliest `next_attempt_at` of the outbox, or null when the outbox is empty. One seek of the due index. */
	earliestOutboxAttemptAt(): number | null {
		return (
			tryOne(
				this.#storage.sql.exec<{ next_attempt_at: number }>(
					`SELECT next_attempt_at FROM materialization_outbox INDEXED BY idx_materialization_outbox_due ORDER BY next_attempt_at LIMIT 1`,
				),
			)?.next_attempt_at ?? null
		);
	}

	/** A claimed row is no longer local only: a receiver can hold its revision from now on. */
	markOutboxRowExported(routingHash: RoutingHash, hk: KeyBytes, sk: KeyBytes): void {
		this.#storage.sql.exec(
			`UPDATE materialization_outbox SET is_local_only = 0 WHERE routing_hash = ? AND hk = ? AND sk = ? AND is_local_only = 1`,
			routingHash,
			hk,
			sk,
		);
	}

	/**
	 * Moves the next attempt of an outbox row to `at`, when the row still holds `revision`. A newer write
	 * made the row due again, and a delay must not push it back.
	 */
	deferOutboxRow(routingHash: RoutingHash, hk: KeyBytes, sk: KeyBytes, revision: number, at: number): void {
		this.#storage.sql.exec(
			`UPDATE materialization_outbox SET next_attempt_at = ? WHERE routing_hash = ? AND hk = ? AND sk = ? AND revision = ?`,
			at,
			routingHash,
			hk,
			sk,
			revision,
		);
	}

	/**
	 * Deletes an outbox row when it still holds `revision`: the receiver acknowledged that revision. A
	 * newer write changed the revision, so its row stays and the export sends it.
	 */
	deleteOutboxRow(routingHash: RoutingHash, hk: KeyBytes, sk: KeyBytes, revision: number): void {
		if (
			exists(
				this.#storage.sql.exec(
					`DELETE FROM materialization_outbox WHERE routing_hash = ? AND hk = ? AND sk = ? AND revision = ? RETURNING 1`,
					routingHash,
					hk,
					sk,
					revision,
				),
			)
		) {
			this.#dropDoneExportFences();
		}
	}

	/** Deletes an outbox row with any revision, after the export found that it does not match its item. */
	discardOutboxRow(routingHash: RoutingHash, hk: KeyBytes, sk: KeyBytes): void {
		this.#storage.sql.exec(`DELETE FROM materialization_outbox WHERE routing_hash = ? AND hk = ? AND sk = ?`, routingHash, hk, sk);
		this.#dropDoneExportFences();
	}

	/** The stored representation of a live item for its export, or undefined when the item is absent. */
	exportItemImage(routingHash: RoutingHash, hk: KeyBytes, sk: KeyBytes): ExportItemImage | undefined {
		const row = tryOne(
			this.#storage.sql.exec<{
				v: number;
				data: string | ArrayBuffer;
				data_kind: number;
				ttl_epoch_utc_seconds: number | null;
				item_bytes: number;
			}>(
				`SELECT v, data_kind, ttl_epoch_utc_seconds, item_bytes, data FROM items WHERE routing_hash = ? AND hk = ? AND sk = ?`,
				routingHash,
				hk,
				sk,
			),
		);
		if (!row) {
			return undefined;
		}
		return {
			v: row.v,
			data: typeof row.data === "string" ? row.data : new Uint8Array(row.data),
			kind: DATA_KINDS[row.data_kind],
			ttlAt: row.ttl_epoch_utc_seconds,
			itemBytes: row.item_bytes,
		};
	}

	exportState(): { epoch: number; isCallOpen: boolean } {
		const row = one(
			this.#storage.sql.exec<{ epoch: number; is_call_open: number }>(
				`SELECT epoch, is_call_open FROM materialization_export_state WHERE id = 1`,
			),
		);
		return { epoch: row.epoch, isCallOpen: row.is_call_open === 1 };
	}

	/** Raises the export epoch by 1 and returns the new epoch. */
	raiseExportEpoch(): number {
		return this.updateExportState({ raiseEpoch: true });
	}

	/**
	 * Changes the export state in one statement, so a raise and a change of `is_call_open` together
	 * write one row. It writes nothing when nothing changes. Returns the epoch after the change.
	 */
	updateExportState(change: { raiseEpoch?: boolean; callOpen?: boolean }): number {
		const sql = this.#storage.sql;
		const sets = [
			...(change.raiseEpoch ? ["epoch = epoch + 1"] : []),
			...(change.callOpen === undefined ? [] : [`is_call_open = ${change.callOpen ? 1 : 0}`]),
		];
		if (sets.length === 0) {
			return this.exportState().epoch;
		}
		return one(sql.exec<{ epoch: number }>(`UPDATE materialization_export_state SET ${sets.join(", ")} WHERE id = 1 RETURNING epoch`))
			.epoch;
	}

	/** The fences that each export call carries. Empty in normal operation. */
	exportFences(): ExportFence[] {
		const fences: ExportFence[] = [];
		for (const row of this.#storage.sql.exec<{ ancestor_id: string; min_epoch: number }>(
			`SELECT ancestor_id, min_epoch FROM ancestor_fences`,
		)) {
			fences.push({ ancestorId: row.ancestor_id, minEpoch: row.min_epoch });
		}
		return fences;
	}

	/**
	 * Deletes the export fences when no outbox row of the inherited work is left. Each statement that
	 * deletes an outbox row runs it in the same transaction. With no fence row, it reads an empty range.
	 */
	#dropDoneExportFences(): void {
		this.#storage.sql.exec(
			`DELETE FROM ancestor_fences
			  WHERE NOT EXISTS (SELECT 1 FROM materialization_outbox WHERE outbox_id <= ancestor_fences.until_id)`,
		);
	}

	/**
	 * Stores the export fences of a split target at the end of its outbox stream: its source at the
	 * epoch `epoch`, and each export fence of the source. They cover the copied rows, which are the rows
	 * up to `MAX(outbox_id)`, because the target takes no write while it imports. A target with no
	 * copied row has no inherited work and stores no fence.
	 */
	importExportFences(sourceId: string, epoch: number, inherited: readonly ExportFence[]): void {
		const sql = this.#storage.sql;
		const untilId = one(sql.exec<{ until_id: number | null }>(`SELECT MAX(outbox_id) AS until_id FROM materialization_outbox`)).until_id;
		if (untilId === null) {
			return;
		}
		for (const fence of [...inherited, { ancestorId: sourceId, minEpoch: epoch }]) {
			sql.exec(
				`INSERT INTO ancestor_fences (ancestor_id, min_epoch, until_id) VALUES (?1, ?2, ?3)
				 ON CONFLICT (ancestor_id) DO UPDATE SET min_epoch = MAX(min_epoch, excluded.min_epoch), until_id = excluded.until_id`,
				fence.ancestorId,
				fence.minEpoch,
				untilId,
			);
		}
	}

	/**
	 * Replaces the export state that a snapshot copied from the source with the state of a new target: its own
	 * first epoch, and the export fences for the copied outbox rows. The caller deletes the outbox rows of
	 * other partitions first.
	 */
	replaceCopiedExportState(sourceId: string): void {
		const { epoch } = this.exportState();
		const inherited = this.exportFences();
		this.#storage.sql.exec(`DELETE FROM ancestor_fences`);
		this.#storage.sql.exec(`UPDATE materialization_export_state SET epoch = 1, is_call_open = 0 WHERE id = 1`);
		this.importExportFences(sourceId, epoch, inherited);
	}

	// ─── deletion_metadata ──────────────────────────────────────────────────

	getMaxDeleteTxOrderTs(): number {
		return (
			tryOne(
				this.#storage.sql.exec<{ max_delete_tx_order_ts: number }>(`SELECT max_delete_tx_order_ts FROM deletion_metadata WHERE id = 1`),
			)?.max_delete_tx_order_ts ?? 0
		);
	}

	/**
	 * The single definition of the deletion transaction-order-watermark update. The value only goes up,
	 * and a call that does not raise it writes no row.
	 */
	bumpMaxDeleteTxOrderTs(ts: number): { rowsWritten: number } {
		const res = this.#storage.sql.exec(
			`UPDATE deletion_metadata SET max_delete_tx_order_ts = ?1 WHERE id = 1 AND max_delete_tx_order_ts < ?1`,
			ts,
		);
		return { rowsWritten: res.rowsWritten };
	}

	/**
	 * Raises both deletion-metadata values with MAX in one statement. After a delete, `maxDeleteTxOrderTs`
	 * is the highest of the delete timestamps and of the `last_read_ts` of the removed rows, and
	 * `maxDeletedV` is the highest delete revision (`v + 1`) of the removed rows.
	 */
	#raiseDeletionMetadata(maxDeleteTxOrderTs: number, maxDeletedV: number): void {
		this.#storage.sql.exec(
			`UPDATE deletion_metadata SET max_delete_tx_order_ts = MAX(max_delete_tx_order_ts, ?), max_deleted_v = MAX(max_deleted_v, ?) WHERE id = 1`,
			maxDeleteTxOrderTs,
			maxDeletedV,
		);
	}

	/** The `max_deleted_v` that a transactional read reports for an absent item. */
	getMaxDeletedV(): number {
		return (
			tryOne(this.#storage.sql.exec<{ max_deleted_v: number }>(`SELECT max_deleted_v FROM deletion_metadata WHERE id = 1`))
				?.max_deleted_v ?? 0
		);
	}

	/** Both deletion-metadata values in one read: each `pending_tx` migration page carries them. */
	getDeletionMetadata(): { maxDeleteTxOrderTs: number; maxDeletedV: number } {
		const row = tryOne(
			this.#storage.sql.exec<{
				max_delete_tx_order_ts: number;
				max_deleted_v: number;
			}>(`SELECT max_delete_tx_order_ts, max_deleted_v FROM deletion_metadata WHERE id = 1`),
		);
		return { maxDeleteTxOrderTs: row?.max_delete_tx_order_ts ?? 0, maxDeletedV: row?.max_deleted_v ?? 0 };
	}

	/** Migration ingest: idempotent, merges both values with MAX. */
	mergeDeletionMetadata(meta: { maxDeleteTxOrderTs: number; maxDeletedV: number }): void {
		this.#raiseDeletionMetadata(meta.maxDeleteTxOrderTs, meta.maxDeletedV);
	}

	// ─── producer_fences ────────────────────────────────────────────────────

	/** The stored epoch of a producer, or 0 when the producer never called. */
	producerEpoch(producerId: string): number {
		return (
			tryOne(this.#storage.sql.exec<{ epoch: number }>(`SELECT epoch FROM producer_fences WHERE producer_id = ?`, producerId))?.epoch ?? 0
		);
	}

	/**
	 * Raises the stored epoch of a producer to `epoch` when `epoch` is higher. It never lowers it. Keep
	 * the `WHERE` of the update: without it, the update writes the row also when the value does not change.
	 */
	raiseProducerEpoch(producerId: string, epoch: number): void {
		this.#storage.sql.exec(
			`INSERT INTO producer_fences (producer_id, epoch) VALUES (?, ?)
			 ON CONFLICT (producer_id) DO UPDATE SET epoch = excluded.epoch WHERE excluded.epoch > producer_fences.epoch`,
			producerId,
			epoch,
		);
	}

	/** One migration page of `producer_fences`, in `producer_id` order, strictly after `after`. */
	producerFencesAfter(after: string | null, limit: number): ProducerFence[] {
		const fences: ProducerFence[] = [];
		for (const row of this.#storage.sql.exec<{ producer_id: string; epoch: number }>(
			`SELECT producer_id, epoch FROM producer_fences WHERE producer_id > ?1 ORDER BY producer_id LIMIT ?2`,
			after ?? "",
			limit,
		)) {
			fences.push({ producerId: row.producer_id, epoch: row.epoch });
		}
		return fences;
	}
}

/** The coordinator of a lock. A reference that cannot be read gives nulls, so that the view still shows the lock. */
function coordinatorOfLock(json: string): { coordinator: string | null; idempotencyToken: string | null } {
	try {
		const ref = JSON.parse(json) as { doName?: unknown; idempotencyToken?: unknown };
		return {
			coordinator: typeof ref.doName === "string" ? ref.doName : null,
			idempotencyToken: typeof ref.idempotencyToken === "string" ? ref.idempotencyToken : null,
		};
	} catch {
		return { coordinator: null, idempotencyToken: null };
	}
}
