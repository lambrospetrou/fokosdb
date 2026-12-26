/**
 * The rules of the protocol state that a table has when no transaction is in progress. A client cannot see
 * a transaction that never ends, or a lock on a key that nobody writes again.
 *
 * This module is pure: it gets what `fokosInspect` answers, and it has no database and no clock.
 */
import type { FokosInspectLock, FokosInspectTransaction } from "../../src/protocol/fokosdb/inspect.js";
import type { FokosImportState } from "../../src/protocol/sharding/control.js";

/** The stored state of one object. A partition has no `transactions`, and a coordinator has no `locks`. */
export type StoredState = {
	role: "owner" | "router";
	/** The state of the import of a split target. Null when the object imports nothing. */
	importState: FokosImportState | null;
	locks?: readonly FokosInspectLock[];
	transactions?: readonly FokosInspectTransaction[];
	/** The violations of `selfCheck`. */
	violations: readonly string[];
};

/** The rules that the object breaks, one line for each. */
export function brokenEndStateRules({ role, importState, locks = [], transactions = [], violations }: StoredState): string[] {
	const broken = violations.map((violation) => `the self-check found: ${violation}`);
	// Until the import ends, only the source has all the locks and the transactions, and it can be a router.
	if (importState === "awaiting_data" || importState === "importing") {
		broken.push(`the import is ${importState}`);
	}
	// After a split, a router keeps copies of the locks and the transactions of its children until its cleanup.
	if (role === "router") {
		return broken;
	}
	for (const { transactionId, operation, hashKey, sortKey } of locks) {
		broken.push(`transaction ${transactionId} has a ${operation} lock on ${hashKey.toHex()}:${sortKey.toHex()}`);
	}
	for (const { transactionId, state } of transactions) {
		if (state !== "COMMITTED" && state !== "CANCELLED") {
			broken.push(`transaction ${transactionId} is ${state}`);
		}
	}
	return broken;
}
