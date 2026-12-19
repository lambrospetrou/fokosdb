/**
 * The request checks and the page cursor of `fokosInspect`, which the partition and the coordinator
 * share. Each class reads its own tables.
 */
import type { FokosInspectRequest, FokosInspectSection } from "../protocol/fokosdb/inspect.js";
import type { KeyBytes, RoutingHash } from "../protocol/sharding/keys.js";
import { asRoutingHash } from "../sharding/hash-primitives.js";
import { KeyCodec } from "../sharding/key-codec.js";
import { FokosValidationError, VALIDATION_CODES } from "./errors.js";
import type { StorageCursor } from "./partition/partition-store.js";

export const INSPECT_DEFAULT_LIMIT = 100;
export const INSPECT_MAX_LIMIT = 1_000;

/**
 * The bytes after which a page of a list stops. The page then stays far below the RPC limit of
 * 32 MiB, also with the one entry that reaches the budget: an item has at most `MAX_ITEM_BYTES`, and
 * a transaction has at most `MAX_ITEMS_PER_REQUEST` participants.
 */
export const INSPECT_PAGE_BYTES = 8 * 1024 * 1024;

/** The most violations that `selfCheck` returns. A last line then gives the number of the others. */
export const INSPECT_MAX_VIOLATIONS = 1_000;

/** The filters of a request. Each class accepts the filters of its own lists. */
export type InspectFilter = "hashKey" | "transactionId" | "idempotencyToken";

/** The last lock of a page, in the order of `pending_transactions`. */
export type InspectLockPosition = StorageCursor & { transactionId: string };

/** The last transaction of a page, in the order of `tc_state`. */
export type InspectTransactionPosition = { routingHash: RoutingHash; transactionId: string };

/** The last entry of each list of the previous page. Absent: start at the first entry. Null: the list is done. */
export type InspectCursor = {
	items?: StorageCursor | null;
	locks?: InspectLockPosition | null;
	transactions?: InspectTransactionPosition | null;
};

export type ParsedInspectRequest = {
	what: ReadonlySet<FokosInspectSection>;
	hashKey: KeyBytes | undefined;
	transactionId: string | undefined;
	idempotencyToken: string | undefined;
	limit: number;
	cursor: InspectCursor;
};

/** The refusal of a request that `fokosInspect` cannot read. */
export function inspectInvalid(message: string, attributes: Record<string, unknown> = {}): FokosValidationError {
	return new FokosValidationError(VALIDATION_CODES.inspect_request_invalid, { message, attributes });
}

const invalid = inspectInvalid;

/** The first `INSPECT_MAX_VIOLATIONS` violations, and a last line with the number of the others. */
export function capViolations(violations: string[]): string[] {
	if (violations.length <= INSPECT_MAX_VIOLATIONS) {
		return violations;
	}
	const more = violations.length - INSPECT_MAX_VIOLATIONS;
	return [...violations.slice(0, INSPECT_MAX_VIOLATIONS), `selfCheck: ${more} more violations are not shown`];
}

/** Checks a request against the sections and the filters of the class that receives it. */
export function parseInspectRequest(
	req: FokosInspectRequest,
	sections: readonly FokosInspectSection[],
	filters: readonly InspectFilter[],
): ParsedInspectRequest {
	const what = req?.what;
	if (!Array.isArray(what) || what.length === 0) {
		throw invalid("`what` must name at least one section");
	}
	for (const section of what) {
		if (!sections.includes(section)) {
			throw invalid("this object has no such section", { section: String(section), sections });
		}
	}
	const limit = req.limit ?? INSPECT_DEFAULT_LIMIT;
	if (!Number.isInteger(limit) || limit < 1 || limit > INSPECT_MAX_LIMIT) {
		throw invalid(`\`limit\` must be a whole number from 1 to ${INSPECT_MAX_LIMIT}`, { limit: String(limit) });
	}
	if (req.hashKey !== undefined && !(req.hashKey instanceof Uint8Array)) {
		throw invalid("`hashKey` must be the bytes of an encoded key");
	}
	for (const field of ["transactionId", "idempotencyToken", "cursor"] as const) {
		if (req[field] !== undefined && typeof req[field] !== "string") {
			throw invalid(`\`${field}\` must be a string`);
		}
	}
	for (const filter of ["hashKey", "transactionId", "idempotencyToken"] as const) {
		if (req[filter] !== undefined && !filters.includes(filter)) {
			throw invalid("this object has no such filter", { filter, filters });
		}
	}
	return {
		what: new Set(what),
		hashKey: req.hashKey === undefined ? undefined : KeyCodec.asKeyBytes(req.hashKey),
		transactionId: req.transactionId,
		idempotencyToken: req.idempotencyToken,
		limit,
		cursor: req.cursor === undefined ? {} : decodeCursor(req.cursor),
	};
}

/** The cursor of the next page, or undefined when each list of the page is done. */
export function encodeInspectCursor({ items, locks, transactions }: InspectCursor): string | undefined {
	if (!items && !locks && !transactions) {
		return undefined;
	}
	return JSON.stringify({
		items: items && [items.routingHash.toHex(), items.hk.toHex(), items.sk.toHex()],
		locks: locks && [locks.routingHash.toHex(), locks.hk.toHex(), locks.sk.toHex(), locks.transactionId],
		transactions: transactions && [transactions.routingHash.toHex(), transactions.transactionId],
	});
}

function decodeCursor(text: string): InspectCursor {
	try {
		const stored = JSON.parse(text) as Record<string, unknown>;
		// The stored position of one list: a list of `length` strings, or null or absent as the cursor has it.
		const position = (list: string, length: number): string[] | null | undefined => {
			const value = stored[list];
			if (value === undefined || value === null) {
				return value;
			}
			if (!Array.isArray(value) || value.length !== length || value.some((field) => typeof field !== "string")) {
				throw new TypeError("not a position");
			}
			return value as string[];
		};
		const key = (hex: string) => KeyCodec.asKeyBytes(Uint8Array.fromHex(hex));
		const items = position("items", 3);
		const locks = position("locks", 4);
		const transactions = position("transactions", 2);
		return {
			items: items && { routingHash: asRoutingHash(key(items[0])), hk: key(items[1]), sk: key(items[2]) },
			locks: locks && { routingHash: asRoutingHash(key(locks[0])), hk: key(locks[1]), sk: key(locks[2]), transactionId: locks[3] },
			transactions: transactions && { routingHash: asRoutingHash(key(transactions[0])), transactionId: transactions[1] },
		};
	} catch {
		throw invalid("`cursor` is not a cursor of fokosInspect");
	}
}
