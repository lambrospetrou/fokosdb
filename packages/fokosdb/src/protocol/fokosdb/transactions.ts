/**
 * The 2PC wire: what `db.ts`, the FokosDBTransactionCoordinatorDO and the FokosDBPartitionDO participants send each
 * other. The caller-facing shapes are in `shared/transaction-api-types.ts`, which builds on this module.
 */
import type { KeyBytes } from "../sharding/keys.js";
import type { ConditionExpression, ProjectedWireRow, ProjectionExpression, UpdateExpression } from "./expressions.js";
import type {
	ConditionCheckImage,
	ConditionCheckImageEncoded,
	DataKind,
	HashKey,
	ReturnValuesOnConditionCheckFailure,
	SortKey,
} from "./items.js";
import type { FokosMeta, WirePartitionMeta } from "./meta.js";
import type { FokosDBTableConfig } from "./policy.js";

// ─── Shared primitives ────────────────────────────────────────────────────────

// Transaction order timestamp: the clock in milliseconds * TX_ORDER_TS_UNITS_PER_MS (see txOrderTimestampNow in shared/transaction-limits.ts).
export type TransactionTimestamp = number;

/**
 * The partitions that ran one transaction request, which every answer of a partition carries. A local
 * handler lists itself only. A merge appends the lists of its parts.
 */
export type TransactionPartitionsAnswer = { partitions: WirePartitionMeta[] };

/** The `meta` of the participant answers that one request to the coordinator got. The client adds `txCoordinator`. */
export type ParticipantsMeta = Omit<FokosMeta, "txCoordinator">;

// ─── Transaction identity ─────────────────────────────────────────────────────

/** Internal per-attempt identifier. Always a UUID, never reused across retries. */
export type TransactionId = string;

/** External idempotency key. = clientRequestToken when provided, else transactionId. */
export type IdempotencyToken = string;

// ─── Rejection reasons ────────────────────────────────────────────────────────

// Result/OUT type: keys are decoded to the public form (string for UTF-8, Uint8Array for binary) by
// the producing participant, so rejections are user-readable and JSON-serializable for the TC.
export type RejectionReasonOf<I = ConditionCheckImage> =
	| { code: "condition_failed"; hashKey: HashKey; sortKey?: SortKey; item?: I }
	| { code: "timestamp_conflict"; hashKey: HashKey; sortKey?: SortKey }
	| {
			code: "pending_conflict";
			hashKey: HashKey;
			sortKey?: SortKey;
			conflictingTransactionId: TransactionId;
	  }
	/** The transaction timestamp is too far ahead of the clock of the partition that owns the operation. */
	| {
			code: "clock_skew";
			hashKey: HashKey;
			sortKey?: SortKey;
			/** Both timestamps are in the transaction order unit: the partition wall clock and the transaction timestamp. */
			serverTimestampMicros: number;
			transactionTimestampMicros: number;
	  }
	| { code: "update_not_applicable"; hashKey: HashKey; sortKey?: SortKey }
	/**
	 * A `set` value evaluated to bytes for this item, and a JSON document cannot hold bytes. It is one
	 * cause of an inapplicable update, reported on its own because the caller can act on it: a key
	 * reference is a valid update value for a text key and not for a binary one, and a SQLite function
	 * can return a blob for one item and text for the next.
	 */
	| { code: "update_value_is_bytes"; hashKey: HashKey; sortKey?: SortKey }
	/**
	 * A `set` value of `ttlAt` evaluated to a value that is not a whole number greater than zero for
	 * this item. A missing value is `update_not_applicable`.
	 */
	| { code: "update_ttl_invalid"; hashKey: HashKey; sortKey?: SortKey }
	| { code: "item_too_large"; hashKey: HashKey; sortKey?: SortKey };

export type TransactWriteExecutionMode = "standard" | "ordered_per_item";

// ─── FokosDBPartitionDO — Prepare ────────────────────────────────────────────────────

export type TransactionOperationType = "put" | "delete" | "check" | "update";

/**
 * The key half of a wire-IN item (db.ts/TC → FokosDBPartitionDO): canonical KeyBytes, with sortKey always
 * present — the empty KeyBytes ([]) is the absent sentinel. This is all the routing needs, so the
 * operations that only have to REACH the owning partition (cancel, read) carry this and nothing else.
 */
export type TransactionItemKey = {
	hashKey: KeyBytes;
	sortKey: KeyBytes;
};

// Wire-IN type (db.ts/TC → FokosDBPartitionDO): keys are canonical KeyBytes (encoded at the db.ts entry).
// sortKey is always present — the empty KeyBytes ([]) is the absent sentinel.
export type TransactionItem = TransactionItemKey & {
	/**
	 * Position of this operation in the caller's request. Every result carries it back, so a node
	 * that owns a subset of the operations still merges by request order and never by arrival order.
	 */
	opIndex: number;
	operation: TransactionOperationType;
	/** Required for "put". Already encoded (JSON stringified at the db.ts boundary), so string | Uint8Array. */
	data?: Uint8Array | string;
	/** Data kind discriminant; present for "put" (json ⇒ data is JSON text). */
	kind?: DataKind;
	/** Epoch UTC seconds. Present only for a put that has an expiry instant. */
	ttlAt?: number;
	/** Optional for put and delete; required for check. */
	condition?: ConditionExpression;
	/** The update expression; present for "update". */
	update?: UpdateExpression;
	returnValuesOnConditionCheckFailure?: ReturnValuesOnConditionCheckFailure;
};

/** The version of the `CoordinatorRef` shape that this code writes and reads. */
export const COORDINATOR_REF_VERSION = 1;

/**
 * What a participant needs to call the coordinator of a transaction back. The partition stores it as
 * one JSON value in `pending_transactions`, and the stale-recovery job calls
 * `recoverTransactionForParticipant` with it. A new field needs no schema change. A change that an
 * older reader cannot read increments `v`.
 *
 * The reference has no namespace and no jurisdiction. The coordinators of a table use the `nsTxFp`
 * namespace and the jurisdiction of the table, so the partition uses its own values. The coordinator
 * loads its route context from its own storage.
 */
export type CoordinatorRef = {
	v: typeof COORDINATOR_REF_VERSION;
	/** The Durable Object name of the coordinator that drove the prepare. */
	doName: string;
	/** The route key of the transaction. A coordinator that has split forwards the call to the child that owns it. */
	idempotencyToken: IdempotencyToken;
};

export type PrepareRequest = {
	transactionId: TransactionId;
	coordinator: CoordinatorRef;
	transactionTimestamp: TransactionTimestamp;
	/** All items in this partition that the transaction touches. */
	items: TransactionItem[];
};

export type RejectionReasonEncoded = RejectionReasonOf<ConditionCheckImageEncoded>;

/** Wire variant. `imageBytes` is coordinator bookkeeping, which db.ts strips. */
export type TransactWriteOperationResultEncoded =
	| { outcome: "passed" }
	| { outcome: "not_evaluated" }
	| {
			outcome: "rejected";
			reason: RejectionReasonEncoded;
			imageBytes?: number;
			itemOmitted?: "response_too_large";
	  }
	| { outcome: "failed"; code: string; error_id: string };

/**
 * What a participant answers: the same result, labelled with the index the request gave it. In a
 * `txPrepare` answer, a rejected result has `partitionIndex`, the index of the partition that rejected
 * it in the `partitions` of the answer.
 */
export type ParticipantOperationResultEncoded = TransactWriteOperationResultEncoded & { opIndex: number; partitionIndex?: number };

export type PrepareOutcome =
	| { outcome: "accepted" }
	| {
			outcome: "rejected";
			/** One result for each operation that the participant answers for. */
			results: ParticipantOperationResultEncoded[];
	  };

export type PrepareResponse = PrepareOutcome & TransactionPartitionsAnswer;

// ─── FokosDBPartitionDO — Commit ─────────────────────────────────────────────────────

export type CommitRequest = {
	transactionId: TransactionId;
	transactionTimestamp: TransactionTimestamp;
	/**
	 * The keys this transaction locked, the same shape `CancelRequest.items` uses. Each participant
	 * applies the payload from its own `pending_transactions` rows, which prepare wrote, so the wire
	 * items carry routing information and nothing else. The keys stay because routing derives the
	 * owning child partition from the key itself.
	 */
	items: TransactionItemKey[];
};

export type CommitOutcome = { outcome: "committed" };

export type CommitResponse = CommitOutcome & TransactionPartitionsAnswer;

// ─── FokosDBPartitionDO — Cancel ─────────────────────────────────────────────────────

export type CancelRequest = {
	transactionId: TransactionId;
	/**
	 * The keys this transaction locked. They route the cancel to the partitions that can hold a lock,
	 * and each of those partitions releases the rows of the keys it owns: a node that owns none of
	 * these keys holds only the copies of a key that moved, and their new owner releases those.
	 *
	 * An empty list is legal and means "release nothing, do not fan out". Correctness does not depend
	 * on this list: a lock is always released eventually by the node holding it, via the stale-tx
	 * recovery alarm. The keys only make that happen in milliseconds instead of `staleTransactionMs`, which
	 * matters because a held lock makes non-transactional writes to that key throw.
	 */
	items: TransactionItemKey[];
};

export type CancelOutcome = { outcome: "cancelled" };

export type CancelResponse = CancelOutcome & TransactionPartitionsAnswer;

export type AdminForceResolveTransactionRequest = {
	transactionId: TransactionId;
	outcome: "commit" | "cancel";
};

export type AdminForceResolveTransactionResponse = (CommitOutcome | CancelOutcome) & {
	/** Pending rows of this transaction that this partition owned and resolved in this call. */
	resolvedLocally: number;
	/** Keys of this transaction that this partition sent to their current owners. Not the rows those owners resolved. */
	forwarded: number;
};

// ─── FokosDBPartitionDO — ReadForTransaction ─────────────────────────────────────────

/** A read item on the wire: the canonical keys plus the projection of the item, when it has one. */
export type TransactionReadItem = TransactionItemKey & { projection?: readonly ProjectionExpression[] };

export type ReadForTransactionRequest = {
	transactionId: TransactionId;
	items: TransactionReadItem[];
};

/**
 * RPC result (participant→Worker read driver). Keys are canonical KeyBytes and sortKey is always
 * present (the empty KeyBytes [] is the absent sentinel), matching the request side. Per the KeyCodec
 * contract ("encode at entry, decode at exit, compare bytes in between"), the driver compares bytes
 * and never decodes. `db.ts` decodes at the public exit.
 *
 * `maxDeletedV` / `hasPendingWrite` are read-driver bookkeeping and are stripped by `db.ts`.
 * `version` detects every write to a found item: `v = v + 1` runs on every write, and a recreated
 * row starts above every earlier `v` of its key. `maxDeletedV` is the `max_deleted_v` of the owner
 * partition, and only an absent item carries it: a create and a delete between the two phases of a
 * read raise it.
 *
 * json data is JSON text here, and the type is free of the recursive JsonValue so the Workers-RPC type
 * machinery does not instantiate infinitely deep.
 *
 * The projected result is its own member. The wire carries the positional row and never a record,
 * because only the client holds the resolved names of the projection. `kind` is
 * `"projected"`, which is a read-result tag and never a `DataKind`: that array indexes the on-disk
 * `data_kind` code. `version` stays on the wire, because `sameCommittedState` in `db.ts` compares it
 * for each found item.
 */
export type ReadForTransactionItemResultEncoded = {
	hashKey: KeyBytes;
	sortKey: KeyBytes;
	hasPendingWrite: boolean;
} & (
	| {
			found: true;
			data: string | Uint8Array;
			kind: DataKind;
			version: number;
			/** Epoch UTC seconds. The item can remain visible after this instant until background deletion. */
			ttlAt?: number;
	  }
	| { found: true; projected: ProjectedWireRow; kind: "projected"; version: number; ttlAt?: number }
	| { found: false; maxDeletedV: number }
);

export type ReadForTransactionOutcome = {
	items: ReadForTransactionItemResultEncoded[];
};

/** A read item, with the index of the partition that read it in the `partitions` of its answer or in `meta.partitions`. */
export type IndexedReadItemEncoded = ReadForTransactionItemResultEncoded & { partitionIndex: number };

export type ReadForTransactionResponse = { items: IndexedReadItemEncoded[] } & TransactionPartitionsAnswer;

// ─── FokosDBPartitionDO — SingleShot (single-partition fast path) ───────────────────

/**
 * A whole `transactWriteItems` handed to ONE partition, which validates and applies it inside one
 * storage transaction.
 *
 * It carries no transaction id and no timestamp. Nothing is locked and nothing outlives the call, so
 * there is no outcome for a recovery job to resolve later; and with no coordinator in the protocol
 * there is no second clock, so the partition stamps the write with its own — exactly as a
 * non-transactional put does.
 */
export type SingleShotRequest = {
	items: TransactionItem[];
};

/**
 * Every rejection this path returns comes from its check pass, so the reasons are those of
 * `TransactionParticipant.#precheckWrite` plus the pending-lock and condition tests that run before
 * it. Listing them here would drift; what holds instead is which reasons CANNOT appear:
 * `timestamp_conflict` and `clock_skew` order a transaction against writes that interleave between
 * its prepare and its commit, and this path has no such window — one DO validates and applies the
 * whole set serially inside one storage transaction, so serializability comes from the execution
 * order.
 *
 * `not_applicable` says no single DO owns every item, so no DO touched anything and the caller must
 * run the coordinator path. It is a value, not an error: on a split table it is the ordinary answer to
 * a set that straddles two children, and every forwarding hop passes it up unchanged.
 */
export type SingleShotOutcome =
	| { outcome: "committed" }
	| {
			outcome: "rejected";
			/**
			 * One result for each operation of the request. One DO evaluates the whole set, so every
			 * rejection comes from its check pass, which answers for every operation it looked at.
			 */
			results: ParticipantOperationResultEncoded[];
	  };

export type SingleShotResponse = (SingleShotOutcome & TransactionPartitionsAnswer) | { outcome: "not_applicable" };

// ─── FokosDBPartitionDO — ReadSnapshot (single-partition fast path) ─────────────────

/**
 * A whole `transactGetItems` handed to ONE partition. It carries no transaction id: nothing is
 * locked, nothing is persisted, and there is no second phase to correlate with.
 */
export type ReadSnapshotRequest = {
	items: TransactionReadItem[];
};

/**
 * `items` is positionally matched to the request, one entry per requested key.
 *
 * There is no `read_conflict`: a partition DO is single-threaded and reads the whole set with no
 * `await` in between, so the result already IS a consistent snapshot and no second phase can
 * disagree with the first. `pending_write` stays, so a lock held by an in-progress two-phase
 * transaction aborts the read exactly as it does on the two-phase path.
 *
 * `not_applicable` has the meaning it has on `SingleShotResponse`: no single DO owns every key, nothing
 * was read, and the caller runs the two-phase path.
 */
export type ReadSnapshotOutcome =
	| { outcome: "committed"; items: ReadForTransactionItemResultEncoded[] }
	| { outcome: "aborted"; reason: "pending_write" };

export type ReadSnapshotResponse = (ReadSnapshotOutcome & TransactionPartitionsAnswer) | { outcome: "not_applicable" };

// ─── TC State Machine ─────────────────────────────────────────────────────────

/**
 * Commit:  CREATED → PREPARING → COMMITTING → COMMITTED
 * Cancel:  CREATED → PREPARING → CANCELLING → CANCELLED
 */
export type TCState = "CREATED" | "PREPARING" | "COMMITTING" | "COMMITTED" | "CANCELLING" | "CANCELLED";

// ─── FokosDBTransactionCoordinatorDO — recoverTransaction ───────────────────────────

export type TCTerminalState = Extract<TCState, "COMMITTED" | "CANCELLED">;

/** The token routes the call to the coordinator that owns it, and the transaction id selects the row. */
export type RecoverTransactionRequest = { transactionId: TransactionId; idempotencyToken: IdempotencyToken };

export type RecoverTransactionResult =
	| { state: TCTerminalState }
	/** TC has no record of this transaction — caller should treat it as cancelled. */
	| { state: "not_found" }
	/** TC found a non-terminal state and has taken over recovery. */
	| { state: "driving" };

// ─── TC RPC (called by Client Worker / FokosDB) ───────────────────────────────

// Wire-IN type (db.ts → TC): keys are canonical KeyBytes (sortKey [] = absent).
export type TCWriteOperation = {
	/** Position of this operation in the caller's request; see TransactionItem.opIndex. */
	opIndex: number;
	hashKey: KeyBytes;
	sortKey: KeyBytes;
	operation: TransactionOperationType;
	/** Encoded at the db.ts boundary (json ⇒ JSON text). */
	data?: Uint8Array | string;
	kind?: DataKind;
	ttlAt?: number;
	condition?: ConditionExpression;
	update?: UpdateExpression;
	returnValuesOnConditionCheckFailure?: ReturnValuesOnConditionCheckFailure;
};

export type InitiateWriteRequest = {
	/**
	 * The idempotency token, and the route key of the coordinator. `db.ts` always sends one: it generates
	 * a token when the caller gave none, because the runtime resolves the owner before the handler runs.
	 */
	clientRequestToken: IdempotencyToken;
	/**
	 * The configuration of the table. The coordinator resolves the participant of each item from it, and
	 * each participant receives it in its route context.
	 */
	table: FokosDBTableConfig;
	items: TCWriteOperation[];
	/**
	 * The coordinator uses the mode only for the idempotency fingerprint. A participant never reads it.
	 * An absent value is "standard", so a caller that does not send the field gets the fingerprint of
	 * a standard request.
	 */
	executionMode?: TransactWriteExecutionMode;
};

/**
 * One result of a cancelled transaction. A rejected result has `partitionIndex`, the index of the
 * partition that rejected it in `meta.partitions`, when the request that answers got that answer.
 */
export type CoordinatorOperationResultEncoded = TransactWriteOperationResultEncoded & { partitionIndex?: number };

export type InitiateWriteResponseEncoded =
	| {
			outcome: "committed";
			transactionId: TransactionId;
			idempotencyToken: IdempotencyToken;
			meta: ParticipantsMeta;
	  }
	| {
			outcome: "cancelled";
			transactionId: TransactionId;
			idempotencyToken: IdempotencyToken;
			/** One result for each operation, in request order. Each rejected entry carries its own reason. */
			results: CoordinatorOperationResultEncoded[];
			meta: ParticipantsMeta;
	  };

/**
 * On "committed", `items` is positionally matched to the request: `items[i]` answers
 * `request.items[i]`, one entry per requested key.
 */
export type InitiateReadResponseEncoded = {
	outcome: "committed";
	items: IndexedReadItemEncoded[];
	meta: FokosMeta;
};
