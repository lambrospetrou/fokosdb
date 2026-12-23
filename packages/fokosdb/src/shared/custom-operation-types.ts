/**
 * The types of the custom operations of a partition class. The application lists its operations in one
 * type, and the Worker and the partition class both import that type as a type only.
 */
import type { BatchGetItemsOptions, BatchGetItemsResult, BatchWriteItemsOptions, BatchWriteItemsResult } from "./batch-api-types.js";
import type {
	DeleteItemOptions,
	SinglePartitionMeta,
	DeleteItemResult,
	GetItemOptions,
	GetItemProjectedOptions,
	GetItemProjectedResult,
	GetItemResult,
	PutItemOptions,
	PutItemResult,
	QueryItemsOptions,
	QueryItemsProjectedOptions,
	QueryItemsProjectedResult,
	QueryItemsResult,
	ReadItem,
	UpdateItemOptions,
	UpdateItemResult,
} from "./types.js";
import type { HashKey, SortKey } from "../protocol/fokosdb/items.js";

/**
 * The request type and the result type of each custom operation, by operation name. Declare it one
 * time, and give it to the partition class (`FokosCustomOperations<Ops>`) and to the client
 * (`new FokosDB<Ops>(options)`):
 *
 * ```ts
 * type AppOps = {
 *   incrementCounter: { req: { by: number }; res: { value: number } };
 * };
 * ```
 *
 * `req` and `res` travel over Workers RPC, so each must be data that structured clone can copy.
 */
export type FokosCustomOperationSpec = Record<string, { req: unknown; res: unknown }>;

/** A result of the local API: the result of the client method, without `meta`. */
type Local<R> = R extends unknown ? Omit<R, "meta"> : never;

/**
 * The read methods of the local API (`opCtx.local`). Each one has the options of the client method of
 * the same name, runs synchronously, and returns the result of the client method without `meta`. Each
 * key must be in the scope of the call (see `FokosCustomOperationContext`), else the method throws
 * `custom_operation_key_not_owned`.
 */
export interface FokosLocalItemsReader {
	getItem<T = never>(opts: GetItemProjectedOptions): Local<GetItemProjectedResult<T>>;
	getItem<T = never>(opts: GetItemOptions & { projection?: undefined }): Local<GetItemResult<T>>;
	getItem<T = never>(opts: GetItemOptions): Local<GetItemResult<T> | GetItemProjectedResult<T>>;
	batchGetItems<Ts extends readonly unknown[] = never[]>(opts: NoInfer<BatchGetItemsOptions<Ts>>): Local<BatchGetItemsResult<Ts>>;
	/**
	 * One page. Each query must start in the scope of the call and end in it: clip the sort key condition
	 * with `ownedSortKeyEnd`. A query that goes past the end of the scope throws, so a page never hides
	 * the rows of another partition. For the same options, the cursor is the cursor of `db.queryItems`,
	 * so a handler can return it, and the caller can continue the page with the client.
	 */
	queryItems<T = never>(opts: QueryItemsProjectedOptions): Local<QueryItemsProjectedResult<T>>;
	queryItems<T = never>(opts: QueryItemsOptions & { projection?: undefined }): Local<QueryItemsResult<T>>;
	queryItems<T = never>(opts: QueryItemsOptions): Local<QueryItemsResult<T> | QueryItemsProjectedResult<T>>;
}

/**
 * The read and write methods of the local API. A write that throws writes nothing: for example, a failed
 * condition, a lock of a transaction, or a partition over its size limit. The handler can catch the
 * error and go on, and its other writes commit when it returns. To roll back the whole call, throw.
 */
export interface FokosLocalItemsAPI extends FokosLocalItemsReader {
	putItem<T = never>(opts: PutItemOptions): Local<PutItemResult<T>>;
	deleteItem<T = never>(opts: DeleteItemOptions): Local<DeleteItemResult<T>>;
	updateItem<T = never>(opts: UpdateItemOptions & { returnValues: "all_new" }): Local<UpdateItemResult<T> & { item: ReadItem<T> }>;
	updateItem<T = never>(opts: UpdateItemOptions): Local<UpdateItemResult<T>>;
	/** Each operation gets its own result, as in the client method. */
	batchWriteItems(opts: BatchWriteItemsOptions): Local<BatchWriteItemsResult>;
}

/**
 * The second argument of a handler (`opCtx`): the route key, the local API, and the checks of the scope.
 *
 * The scope of the call is the set of keys that the partition that runs the handler owns. It always
 * holds the route key, and usually each sort key of its hash key. A very large hash key gets range
 * partitions of its own, and then the scope holds only a range of its sort keys. The scope can also
 * hold other hash keys, but their hash decides which ones, so do not depend on them. Thus, use the route
 * key for the items that one call must change, and check each other key with `owns`.
 *
 * The handler must not keep `opCtx`: each method throws after the handler returns.
 */
export type FokosCustomOperationContext<L> = {
	/** The name of the custom operation. */
	readonly name: string;
	/** The route key, as the client gave it to `callPartition`. The scope always holds it. */
	readonly routeKey: { hashKey: HashKey; sortKey?: SortKey };
	/** The local API. A read-only operation gets `FokosLocalItemsReader`. */
	readonly local: L;
	/** True when the key is in the scope of the call, so that the local API can read and write it. */
	owns(key: { hashKey: HashKey; sortKey?: SortKey }): boolean;
	/**
	 * The first sort key of `hashKey`, after `sortKey`, that the call does not serve. `null` when the call
	 * serves each sort key of `hashKey` from `sortKey` to the end. Throws `custom_operation_key_not_owned`
	 * when the call does not serve `{ hashKey, sortKey }`. Use it to clip a query to the scope:
	 *
	 * ```ts
	 * const { hashKey, sortKey } = opCtx.routeKey;
	 * const end = opCtx.ownedSortKeyEnd(opCtx.routeKey);
	 * const page = opCtx.local.queryItems({
	 *   queries: [{
	 *     hashKey,
	 *     sortKeyCondition: {
	 *       op: "range",
	 *       ...(sortKey === undefined ? {} : { lower: { value: sortKey, inclusive: true } }),
	 *       ...(end === null ? {} : { upper: { value: end.sortKey, inclusive: false } }),
	 *     },
	 *   }],
	 * });
	 * ```
	 */
	ownedSortKeyEnd(key: { hashKey: HashKey; sortKey?: SortKey }): { sortKey: SortKey } | null;
};

/**
 * One custom operation: its handler, and whether it writes. The client calls it with
 * `db.callPartition`, and the partition that owns the route key runs `handle` synchronously, in one
 * storage transaction. The value that `handle` returns goes back to the client. When `handle` throws,
 * none of its writes apply, and the client gets the error.
 *
 * `readOnly: true` gives the handler only the read methods. While a split copies the rows of its
 * partition to the new partitions, a read-only operation still runs, on the rows of the partition that
 * splits. A write operation waits: the partition answers `partition_migrating` before the handler runs,
 * and the client sends the call again.
 */
export type FokosCustomOperation<Req, Res> =
	| { readOnly: true; handle(req: Req, opCtx: FokosCustomOperationContext<FokosLocalItemsReader>): Res }
	| { readOnly: false; handle(req: Req, opCtx: FokosCustomOperationContext<FokosLocalItemsAPI>): Res };

/** The return type of `fokosCustomOperations()` of a partition class: one handler for each operation of `Ops`. */
export type FokosCustomOperations<Ops extends FokosCustomOperationSpec> = {
	[K in keyof Ops & string]: FokosCustomOperation<Ops[K]["req"], Ops[K]["res"]>;
};

/** The options of `callPartition`: the operation, its route key, and its request. */
export type CallPartitionOptions<Ops extends FokosCustomOperationSpec, K extends keyof Ops & string> = {
	/** The name of the custom operation. */
	operation: K;
	/**
	 * The route key. The client routes it as `getItem` routes its key, and the handler gets it as
	 * `opCtx.routeKey`. No item has to exist at the route key.
	 */
	hashKey: HashKey;
	sortKey?: SortKey;
	/** The value that the handler gets as `req`. */
	request: Ops[K]["req"];
};

/** The result of `callPartition`: the value that the handler returned, and the partition that ran it. */
export type CallPartitionResult<Res> = { value: Res; meta: SinglePartitionMeta };

/**
 * The argument of `fokosTrimStep()` of a partition class. `C` is the type of the cursor, which must be data
 * that structured clone can copy.
 */
export type FokosTrimStep<C> = {
	/** The cursor that the last step returned. Null in the first step. */
	readonly cursor: C | null;
	/** The number of rows that one step must not exceed. */
	readonly maxRows: number;
	/**
	 * True when this partition owns the key. Give the route key of the operation that wrote the row, with its
	 * sort key when it had one: a very large hash key gets range partitions of its own, and each one owns a range
	 * of its sort keys. With no sort key, only the first one of them answers true. It throws for an invalid key.
	 * A BLOB column gives an `ArrayBuffer`, so make a `Uint8Array` from it first.
	 */
	readonly owns: (key: { hashKey: HashKey; sortKey?: SortKey }) => boolean;
};
