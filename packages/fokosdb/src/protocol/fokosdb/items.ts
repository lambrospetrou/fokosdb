/**
 * The wire shapes of the item operations of `FokosDBPartitionDO`: the single-item operations, the batch
 * operations, the custom operations, the query, and the scan. Also the keys, the item data, and the
 * condition image that the other wire shapes and the public API use.
 */
import type { FokosStoragePosition, KeyBytes } from "../sharding/keys.js";
import type { ConditionExpression, ProjectedWireRow, ProjectionExpression, QueryExpressions, UpdateExpression } from "./expressions.js";
import type { JsonValue } from "./json.js";
import type { OperationMetrics, WirePartitionMeta } from "./meta.js";
import type { RejectionReasonEncoded } from "./transactions.js";

// ─── keys and item data ───────────────────────────────────────────────────────

/**
 * Empty by default, so `HashKey`/`SortKey` below are `string | Uint8Array` for every caller. An
 * application that only ever uses one of the two can narrow both across its whole codebase — every
 * FokosDB method, and every type this package exports that carries a key — by augmenting this
 * interface once, via TypeScript module augmentation on the client entry point:
 *
 * ```ts
 * import "fokosdb/client";
 *
 * declare module "fokosdb/client" {
 *   interface FokosTypeOverrides {
 *     HashKey: string;
 *     SortKey: string;
 *   }
 * }
 * ```
 *
 * The `import` line is not optional: without it, this file has no top-level import/export, so
 * TypeScript treats the `declare module` block as a brand new ambient module instead of an
 * augmentation of the real one — silently replacing every other export of "fokosdb/client" with
 * nothing but this interface.
 *
 * This is a compile-time narrowing only: `putItem`/`getItem`/etc. still accept and validate
 * `string | Uint8Array` at runtime regardless of this interface.
 */
export interface FokosTypeOverrides {}

export type HashKey = FokosTypeOverrides extends { HashKey: infer H } ? H : string | Uint8Array;

export type SortKey = FokosTypeOverrides extends { SortKey: infer S } ? S : string | Uint8Array;

// ONE source of truth: the array. The on-disk `data_kind` column stores the compact integer code =
// the array index; the TS/public discriminant is the readable string literal. Both lookups are index
// math (`DATA_KINDS.indexOf(kind)` / `DATA_KINDS[code]`), so nothing can drift.
//
// ATTENTION: NEVER change the order of this array. The index is the on-disk code, so reordering would break existing data.
export const DATA_KINDS = ["bytes", "text", "json"] as const; // index = on-disk code

export type DataKind = (typeof DATA_KINDS)[number]; // "bytes" | "text" | "json"

/**
 * "all_old" returns the item image when the condition fails. In a `transactWriteItems` with
 * "ordered_per_item" mode, the image can show the state that the earlier operations of the same
 * transaction left. The transaction cancelled, so that state never committed.
 */
export type ReturnValuesOnConditionCheckFailure = "none" | "all_old";

/** What a `putItem` or `deleteItem` that succeeds returns in `item`: nothing, or the old item. */
export type ReturnValues = "none" | "all_old";

/** What an `updateItem` that succeeds returns in `item`: nothing, the old item, or the new item. */
export type UpdateReturnValues = "none" | "all_old" | "all_new";

export type ConditionCheckImageOf<D> = {
	hashKey: HashKey;
	sortKey?: SortKey;
	data: D;
	kind: DataKind;
	version: number;
	/** Epoch UTC seconds. Absent when the item has no expiry instant. */
	ttlAt?: number;
};

/** Wire variant. json data is JSON text, which db.ts parses once at the public boundary. */
export type ConditionCheckImageEncoded = ConditionCheckImageOf<string | Uint8Array>;

/** Public variant, surfaced by db.ts. */
export type ConditionCheckImage = ConditionCheckImageOf<string | Uint8Array | JsonValue>;

/** The selection of a queryItems page: materialized items, or the matched count only. */
export type QuerySelect = "projection" | "count";

// ─── batch failures ───────────────────────────────────────────────────────────

/**
 * `code` is the code of a FokosDB error, or `response_too_large` when the item did not fit in
 * `maxResponseBytes`. The set of codes is open: narrow a known error code with `FOKOS_DB_CODES`.
 */
export type BatchUnprocessedCode = string;

/** One error that stopped one or more items. */
export type BatchFailure = {
	outcome: "rejected" | "unprocessed" | "unknown";
	code: BatchUnprocessedCode;
	/** Absent only for `response_too_large`, which is no error. */
	error_id?: string;
	/** Absent when no partition answered. */
	partitionIndex?: number;
	opIndexes: number[];
	/** Only for `condition_failed`, which stops one operation. `reason.item` is the old image. */
	reason?: RejectionReasonEncoded;
	/** The byte length of the image in `reason.item`, which `applyBatchImageCap` adds up. */
	imageBytes?: number;
	itemOmitted?: "response_too_large";
};

// ─── rows and cursors of a query and a scan ───────────────────────────────────

/**
 * A resume position of a range read inside one hash key. `hk` and `sk` are encoded keys. With
 * `inclusive: true`, the read starts at `sk`. Without it, the read starts after `sk` in the read direction.
 */
export type FokosRangeCursor = { hk: KeyBytes; sk: KeyBytes; inclusive?: boolean };

/** Byte-space sort-key interval. Both ends are optional (absent = unbounded). */
export type SkInterval = {
	lower?: { value: KeyBytes; inclusive: boolean };
	upper?: { value: KeyBytes; inclusive: boolean };
};

export type SqlMetrics = { rowsRead: number; rowsWritten: number };

/** The answer of `PartitionStore.getItemImage`. `row` is absent when the item is absent. `imageBytes` is the byte length of `data`. */
export type ItemImageRead = SqlMetrics & {
	row?: { data: string | Uint8Array; kind: DataKind; version: number; ttlAt?: number; imageBytes: number };
};

/** One item of a query or scan answer. It has no timestamps, because the client does not read them. */
export type QueryWireItem = {
	hk: KeyBytes;
	sk: KeyBytes;
	// Public reads decode json to JSON text; migration reads carry the raw JSONB blob (Uint8Array).
	data: string | Uint8Array;
	kind: DataKind;
	ttl_epoch_utc_seconds: number | null;
	v: number;
};

/** A position of a query scan inside one hash key. */
export type ScanCursor = FokosRangeCursor;

// ─── item RPC types ───────────────────────────────────────────────────────────

/**
 * Wire types for the item RPCs (db.ts → FokosDBPartitionDO). Keys are canonical KeyBytes, encoded at the
 * db.ts entry, and `sortKey` is always present — the empty KeyBytes ([]) is the absent sentinel.
 * This matches the transaction and query RPCs, so every key crossing into a DO has one form.
 *
 * No response carries a key: `db.ts` answers with the caller's own keys, which are the only ones the
 * caller can recognise. No response carries a routing fact either: the envelope around it does. Each
 * response carries the entry of the partition that ran it, with its counts.
 */
export type ItemRpcKeys = { hashKey: KeyBytes; sortKey: KeyBytes };

/** The entry of the one partition that ran an item RPC. */
export type ItemRpcPartitions = [WirePartitionMeta & OperationMetrics];

export type PutItemRpcRequest = ItemRpcKeys & {
	/** Encoded at the db.ts boundary (json ⇒ JSON text). */
	data: string | Uint8Array;
	kind: DataKind;
	ttlAt?: number;
	condition?: ConditionExpression;
	returnValuesOnConditionCheckFailure?: ReturnValuesOnConditionCheckFailure;
	returnValues?: ReturnValues;
};

/**
 * The old item or the new item of a write that asked for it in `returnValues`: the row that the
 * partition read before or after the write. It has no keys, because db.ts has them, and db.ts drops
 * `imageBytes`.
 */
export type WriteImageItem = NonNullable<ItemImageRead["row"]>;

export type PutItemRpcResponse =
	| { outcome: "ok"; version: number; old?: WriteImageItem; partitions: ItemRpcPartitions }
	| { outcome: "rejected"; reason: RejectionReasonEncoded; partitions: ItemRpcPartitions };

export type DeleteItemRpcRequest = ItemRpcKeys & {
	condition?: ConditionExpression;
	returnValuesOnConditionCheckFailure?: ReturnValuesOnConditionCheckFailure;
	returnValues?: ReturnValues;
};

export type DeleteItemRpcResponse =
	| { outcome: "ok"; deleted: boolean; old?: WriteImageItem; partitions: ItemRpcPartitions }
	| { outcome: "rejected"; reason: RejectionReasonEncoded; partitions: ItemRpcPartitions };

export type UpdateItemRpcRequest = ItemRpcKeys & {
	update: UpdateExpression;
	ttlAt?: number;
	condition?: ConditionExpression;
	returnValuesOnConditionCheckFailure?: ReturnValuesOnConditionCheckFailure;
	returnValues?: UpdateReturnValues;
};

/** At most one of `old` and `new` is present: the image that `returnValues` asked for. */
export type UpdateItemRpcResponse =
	| { outcome: "ok"; version: number; old?: WriteImageItem; new?: WriteImageItem; partitions: ItemRpcPartitions }
	| { outcome: "rejected"; reason: RejectionReasonEncoded; partitions: ItemRpcPartitions };

export type GetItemRpcRequest = ItemRpcKeys & { projection?: readonly ProjectionExpression[] };

// json data is JSON text here; db.ts parses it once at the public boundary. The type is free of the
// recursive JsonValue so the Workers-RPC type machinery does not instantiate infinitely deep.
//
// A projected read carries only the positional row, because the public result of a projection is
// only its record.
export type GetItemRpcItem =
	| { data: string | Uint8Array; kind: DataKind; ttlAt?: number; version: number }
	| { projected: ProjectedWireRow };

export type GetItemRpcResponse =
	| { found: true; item: GetItemRpcItem; partitions: ItemRpcPartitions }
	| { found: false; partitions: ItemRpcPartitions };

// ─── batch item RPC types ─────────────────────────────────────────────────────

/**
 * Wire types for the batch item RPCs. Each item carries its `opIndex`, the position of the item in the
 * batch, and every answer names its items by `opIndex` and carries no key: `db.ts` builds the public
 * results from its own request. An answer lists its partitions as a `group` answer does, and each
 * `partitionIndex` points into that list.
 */
export type BatchGetItemsRpcRequest = {
	items: Array<{ opIndex: number; hashKey: KeyBytes; sortKey: KeyBytes; projection?: readonly ProjectionExpression[] }>;
	/** The projection of each item that has no projection of its own. */
	projection?: readonly ProjectionExpression[];
	/** The `maxResponseBytes` of the batch. Every part gets the same value. */
	maxResponseBytes: number;
};

export type BatchGetItemsRpcResponse = {
	/** `bytes` is the estimate of the size of `item`, which `fitBatchResponse` adds up. */
	found: Array<{ opIndex: number; item: GetItemRpcItem; bytes: number; partitionIndex: number }>;
	notFound: Array<{ opIndex: number; partitionIndex: number }>;
	failed: BatchFailure[];
	partitions: WirePartitionMeta[];
};

export type BatchWriteRpcItem = {
	opIndex: number;
	hashKey: KeyBytes;
	sortKey: KeyBytes;
	condition?: ConditionExpression;
	returnValuesOnConditionCheckFailure?: ReturnValuesOnConditionCheckFailure;
} & ({ operation: "put"; data: string | Uint8Array; kind: DataKind; ttlAt?: number } | { operation: "delete" });

export type BatchWriteItemsRpcRequest = { items: BatchWriteRpcItem[] };

export type BatchWriteItemsRpcResponse = {
	appliedPuts: Array<{ opIndex: number; version: number; partitionIndex: number }>;
	appliedDeletes: Array<{ opIndex: number; deleted: boolean; partitionIndex: number }>;
	failed: BatchFailure[];
	partitions: WirePartitionMeta[];
};

// ─── custom operation RPC types ───────────────────────────────────────────────

/** The route key of a custom operation, encoded. The partition that owns the key runs the handler. */
export type CustomOperationRoute = { kind: "key"; hashKey: KeyBytes; sortKey: KeyBytes };

/** The RPC request of `apiCustom`. `req` is the request of the handler, in the format of the application. */
export type CustomOperationRpcRequest = { name: string; route: CustomOperationRoute; req: unknown };

/** The RPC response of `apiCustom`: the value of the handler, and the meta of the partition that ran it. */
export type CustomOperationRpcResponse = { value: unknown; partitions: ItemRpcPartitions };

// ─── query and scan RPC types ─────────────────────────────────────────────────

export type QueryItemsRpcRequest = {
	hashKey: KeyBytes;
	interval: SkInterval;
	direction: "asc" | "desc";
	remainingEvaluatedItems: number;
	remainingEvaluatedBytes: number;
	remainingResponseBytes: number;
	/** Leaf partitions this request may still visit before it stops with a boundary cursor. Bounds the cross-DO fan-out of one page. */
	remainingPartitionVisits: number;
	/** True until any leaf of the page materialized an item. Lets the first item of a page exceed the response budget. */
	allowOversizedFirstItem: boolean;
	cursor: ScanCursor | null;
	select: QuerySelect;
	/** The filter and the projection, as expression trees, or null for a request with neither. */
	plan: QueryExpressions | null;
};

/** The entry of one leaf scan, with its counts. `itemCount` is the number of items of the response that the leaf gave. */
export type LeafMetrics = WirePartitionMeta & OperationMetrics & { itemCount: number };

export type QueryItemsRpcResponse = {
	/** One shape per request: complete items, or positional projected rows. The client narrows by the plan it sent. */
	items: Array<QueryWireItem | ProjectedWireRow>;
	/** Matched items in this response. */
	count: number;
	/** Evaluated items in this response. */
	scannedCount: number;
	/** Stored bytes of the evaluated items, charged to the evaluated-byte budget. */
	evaluatedBytes: number;
	/** Estimated RPC bytes of the materialized items, charged to the response-byte budget. */
	responseBytes: number;
	/** SQL result rows that the leaf scans consumed in JavaScript. */
	rowsReturned: number;
	/** The last candidate that entered the logical page, or null when none did. */
	lastEvaluatedCursor: ScanCursor | null;
	nextCursor: ScanCursor | null;
	/**
	 * Leaf-only: hash leaves and non-split range partitions that scanned rows, in visit order. The items of
	 * a leaf are one contiguous block of `items`. Routers appear in the envelope only.
	 */
	partitions: LeafMetrics[];
};

/** Deletes the items of one hash key in `interval` that match `filter`. The budgets count the evaluated items, as in a query. */
export type DeleteItemsByQueryRpcRequest = {
	hashKey: KeyBytes;
	interval: SkInterval;
	direction: "asc" | "desc";
	remainingEvaluatedItems: number;
	remainingEvaluatedBytes: number;
	/** Leaf partitions this request may still visit before it stops with a boundary cursor. */
	remainingPartitionVisits: number;
	cursor: ScanCursor | null;
	/** The filter as an expression tree, or null to delete each item of the interval. */
	filter: ConditionExpression | null;
};

export type DeleteItemsByQueryRpcResponse = {
	deletedCount: number;
	/** Evaluated items in this response, deleted or not. */
	scannedCount: number;
	/** Stored bytes of the evaluated items, charged to the evaluated-byte budget. */
	evaluatedBytes: number;
	/** Where the next request continues, or null at the end of the interval. A limit, a lock, or an error of a later partition sets it. */
	nextCursor: ScanCursor | null;
	/** Leaf-only, as in a query: the partitions that ran the scan of a visit, in visit order. */
	partitions: Array<WirePartitionMeta & OperationMetrics>;
};

/** A scan of the storage interval `[start, end)`, which crosses routingHashes. */
export type ScanItemsRpcRequest = {
	/** The first position of the scan, inclusive. The position after a key is `(routingHash, hk, KeyCodec.after(sk))`. */
	start: FokosStoragePosition;
	/** The end of the scan, exclusive: the end of the segment or of the root of `start`. Null at the end of the table. */
	end: FokosStoragePosition | null;
	remainingEvaluatedItems: number;
	remainingEvaluatedBytes: number;
	remainingResponseBytes: number;
	remainingPartitionVisits: number;
	allowOversizedFirstItem: boolean;
	select: QuerySelect;
	plan: QueryExpressions | null;
};

export type ScanItemsRpcResponse = {
	items: Array<QueryWireItem | ProjectedWireRow>;
	count: number;
	scannedCount: number;
	/** Stored bytes of the evaluated items, charged to the evaluated-byte budget. */
	evaluatedBytes: number;
	/** Estimated RPC bytes of the materialized items, charged to the response-byte budget. */
	responseBytes: number;
	rowsReturned: number;
	/** The entry of the partition that read the slice. */
	partitions: LeafMetrics[];
	/** The key of the last row that the scan evaluated. Null when it evaluated no row. */
	lastEvaluated: { hk: KeyBytes; sk: KeyBytes } | null;
	/**
	 * The position where the scan continues, inclusive, or null when it read the whole interval. A budget,
	 * the visit budget, or the limit of a plan stops the scan before the end of the interval.
	 */
	next: FokosStoragePosition | null;
	/**
	 * True when a budget or the visit budget stopped the scan at `next`: the page ends there. False when
	 * the scan read the whole interval, or when the limit of a plan stopped it and the page continues.
	 * A row that does not fit the remaining bytes stops the scan, and leaves the budget not exhausted.
	 */
	budgetStopped: boolean;
};
