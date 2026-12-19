/**
 * The wire shapes of `fokosInspect`: the read-only view of the protocol state of a partition or a
 * coordinator, for operators and for the checkers of the tests. The class that owns a schema reads it,
 * so a test reads these shapes and never a table.
 */
import type { FokosJobView, FokosStatusPage } from "../sharding/control.js";
import type { KeyBytes } from "../sharding/keys.js";
import type { FokosProtocolField } from "../sharding/level.js";
import type { DataKind } from "./items.js";
import type { IdempotencyToken, TCState, TransactionId } from "./transactions.js";

/**
 * The sections of the answer. A partition answers `items` and `locks`, a coordinator answers
 * `transactions`, and both answer `repartition`, `jobs` and `selfCheck`. A section that the class does
 * not have is refused.
 */
export type FokosInspectSection = "items" | "locks" | "transactions" | "repartition" | "jobs" | "selfCheck";

export type FokosInspectRequest = FokosProtocolField & {
	what: FokosInspectSection[];
	/** Only the items and the locks of this hash key. */
	hashKey?: KeyBytes;
	/** Only the locks and the transactions of this transaction. */
	transactionId?: TransactionId;
	/** Only the transaction of this idempotency token. */
	idempotencyToken?: IdempotencyToken;
	/** The `cursor` of the previous page. Send the same `what` and the same filters with it. */
	cursor?: string;
	/** The most entries of each list section in one page. Default 100, at most 1,000. */
	limit?: number;
};

/** One committed item, as the partition stores it. */
export type FokosInspectItem = {
	hashKey: KeyBytes;
	sortKey: KeyBytes;
	version: number;
	kind: DataKind;
	/** A `json` item is its JSON text. */
	data: Uint8Array | string;
	/** The TTL in epoch seconds, when the item has one. */
	expiresAt?: number;
};

/** One lock: one key that a prepared transaction holds in this partition. */
export type FokosInspectLock = {
	transactionId: TransactionId;
	hashKey: KeyBytes;
	sortKey: KeyBytes;
	/** The operation of the transaction on this key. */
	operation: string;
	/** The facts of the transaction that are the same for each of its keys. Null when the lock has no such row. */
	transaction: {
		/** The Durable Object name of the coordinator, or null when the stored reference cannot be read. */
		coordinator: string | null;
		idempotencyToken: IdempotencyToken | null;
		createdAt: number;
		nextRecoveryAt: number;
		/** The time at which a recovery started to wait for the coordinator, or null. */
		guardedAt: number | null;
	} | null;
};

/** One participant of a transaction that is not complete. A complete transaction has no participant rows. */
export type FokosInspectParticipant = {
	/** The Durable Object name of the partition. */
	doName: string;
	prepare: string | null;
	commit: string | null;
	cancel: string | null;
};

/** One transaction of a coordinator. */
export type FokosInspectTransaction = {
	transactionId: TransactionId;
	idempotencyToken: IdempotencyToken;
	state: TCState;
	createdAt: number;
	completedAt: number | null;
	nextRecoveryAt: number | null;
	participants: FokosInspectParticipant[];
};

export type FokosInspectResponse = {
	items?: FokosInspectItem[];
	locks?: FokosInspectLock[];
	transactions?: FokosInspectTransaction[];
	/** The identity, the role, the import and the split of the object, as `fokosRpc("status")` gives them. */
	repartition?: FokosStatusPage;
	/** The armed alarm, and each registered job of the scheduler. */
	jobs?: { alarmAt: number | null; entries: FokosJobView[] };
	/** The broken rules of the derived state of the object. Empty when each rule holds. */
	selfCheck?: { violations: string[] };
	/** Present when a list section has more entries. Send it with the next request. */
	cursor?: string;
};
