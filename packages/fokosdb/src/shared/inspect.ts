/**
 * The request checks and the page cursor of `fokosInspect`, which the partition and the coordinator
 * share. Each class reads its own tables.
 */
import type { FokosInspectRequest, FokosInspectSection } from "../protocol/fokosdb/inspect.js";
import type { KeyBytes, RoutingHash } from "../protocol/sharding/keys.js";
import { asRoutingHash } from "../sharding/hash-primitives.js";
import { KeyCodec } from "../sharding/key-codec.js";
import { FokosValidationError, VALIDATION_CODES } from "./errors.js";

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

/** The sections that are lists, and that a cursor continues. */
export type InspectListSection = "items" | "locks" | "transactions";

/** The last entry of a page of one list, by the key columns of its table, in the order of the table. */
export type InspectPosition = { routingHash: RoutingHash; hk?: KeyBytes; sk?: KeyBytes; transactionId?: string };

/** The position of each list section of a request. Absent: start at the first entry. Null: the list is done. */
export type InspectCursor = Partial<Record<InspectListSection, InspectPosition | null>>;

export type ParsedInspectRequest = {
	what: ReadonlySet<FokosInspectSection>;
	hashKey: KeyBytes | undefined;
	transactionId: string | undefined;
	idempotencyToken: string | undefined;
	limit: number;
	cursor: InspectCursor;
};

const CURSOR_VERSION = 1;
const LIST_SECTIONS: readonly InspectListSection[] = ["items", "locks", "transactions"];

type StoredPosition = { rh: string; hk?: string; sk?: string; tx?: string };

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

/** Checks a request against the sections of the class that receives it. */
export function parseInspectRequest(req: FokosInspectRequest, sections: readonly FokosInspectSection[]): ParsedInspectRequest {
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
export function encodeInspectCursor(cursor: InspectCursor): string | undefined {
	if (!LIST_SECTIONS.some((section) => cursor[section])) {
		return undefined;
	}
	const stored: Record<string, unknown> = { v: CURSOR_VERSION };
	for (const section of LIST_SECTIONS) {
		const position = cursor[section];
		if (position !== undefined) {
			stored[section] = position === null ? null : storedPosition(position);
		}
	}
	return JSON.stringify(stored);
}

function storedPosition(p: InspectPosition): StoredPosition {
	return {
		rh: p.routingHash.toHex(),
		...(p.hk === undefined ? {} : { hk: p.hk.toHex() }),
		...(p.sk === undefined ? {} : { sk: p.sk.toHex() }),
		...(p.transactionId === undefined ? {} : { tx: p.transactionId }),
	};
}

function decodeCursor(text: string): InspectCursor {
	let stored: unknown;
	try {
		stored = JSON.parse(text);
	} catch {
		throw invalid("`cursor` is not a cursor of fokosInspect");
	}
	if (typeof stored !== "object" || stored === null || (stored as { v?: unknown }).v !== CURSOR_VERSION) {
		throw invalid("`cursor` is not a cursor of fokosInspect");
	}
	const cursor: InspectCursor = {};
	for (const section of LIST_SECTIONS) {
		const value = (stored as Record<string, unknown>)[section];
		if (value === undefined) {
			continue;
		}
		cursor[section] = value === null ? null : decodePosition(value);
	}
	return cursor;
}

function decodePosition(value: unknown): InspectPosition {
	const p = value as Partial<StoredPosition> | null;
	const hex = (field: string | undefined) => {
		if (field === undefined) {
			return undefined;
		}
		try {
			return KeyCodec.asKeyBytes(Uint8Array.fromHex(field));
		} catch {
			throw invalid("`cursor` is not a cursor of fokosInspect");
		}
	};
	if (
		typeof p !== "object" ||
		p === null ||
		typeof p.rh !== "string" ||
		(p.hk !== undefined && typeof p.hk !== "string") ||
		(p.sk !== undefined && typeof p.sk !== "string") ||
		(p.tx !== undefined && typeof p.tx !== "string")
	) {
		throw invalid("`cursor` is not a cursor of fokosInspect");
	}
	let routingHash: RoutingHash;
	try {
		routingHash = asRoutingHash(hex(p.rh)!);
	} catch {
		throw invalid("`cursor` is not a cursor of fokosInspect");
	}
	return {
		routingHash,
		...(p.hk === undefined ? {} : { hk: hex(p.hk) }),
		...(p.sk === undefined ? {} : { sk: hex(p.sk) }),
		...(p.tx === undefined ? {} : { transactionId: p.tx }),
	};
}

/** The position, with the fields that a list needs. A cursor of another list or of a changed request has no such fields. */
export function requirePosition<K extends keyof InspectPosition>(
	p: InspectPosition,
	fields: readonly K[],
): InspectPosition & Required<Pick<InspectPosition, K>> {
	for (const field of fields) {
		if (p[field] === undefined) {
			throw invalid("`cursor` does not belong to this request");
		}
	}
	return p as InspectPosition & Required<Pick<InspectPosition, K>>;
}
