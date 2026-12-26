import type { KeyBytes, RoutingHash } from "../../protocol/sharding/keys.js";
import { materializedPlanBindings } from "./bindings.js";
import { ExpressionError } from "./errors.js";
import { decodeProjectedRow } from "./projection.js";
import type { ProjectedWireRow } from "../../protocol/fokosdb/expressions.js";
import type { SqlMetrics } from "../../protocol/fokosdb/items.js";
import { tryOne } from "../sql-cursor.js";
import {
	composeConditionStatement,
	composeElementsStatement,
	composeProjectionStatement,
	type CompiledConditionPlan,
	type CompiledElementsPlan,
	type CompiledProjectionPlan,
	type CompiledUpdatePlan,
} from "./plan.js";

export type ConditionEvaluationResult = {
	itemPresent: boolean;
	conditionOk: boolean;
	lastReadTs: number | null;
	lastWriteTs: number | null;
	rowsRead: number;
	rowsWritten: number;
};

export type ProjectedReadResult = {
	/** `itemBytes` is the stored size of the item. */
	row?: { projected: ProjectedWireRow; version: number; ttlAt?: number; itemBytes: number };
	rowsRead: number;
	rowsWritten: number;
};

export type UpdateProbeResult = {
	itemPresent: boolean;
	applicable: boolean;
	/** False when a `set` value evaluated to bytes for this item, which a JSON document cannot hold. */
	valueTypeOk: boolean;
	/** False when a `set` value of `ttlAt` is present and is not a whole number greater than zero. */
	ttlOk: boolean;
	newSize: number | null;
	lastReadTs: number | null;
	lastWriteTs: number | null;
	rowsRead: number;
	rowsWritten: number;
};

/**
 * The SQLite result codes a statement raises only for its own content: SQLITE_ERROR for an
 * evaluation failure, SQLITE_TOOBIG for a value above the string or BLOB limit. Each one fails the
 * same statement again on the same data, so it is `runtime_capability`. Every other code is a
 * storage condition the expression did not cause; it rethrows as itself, so a transient fault such
 * as SQLITE_BUSY keeps its own classification and never becomes an expression error.
 * See all SQLITE_xyz errors: https://www.sqlite.org/rescode.html
 */
const SQLITE_EVALUATION_FAILURE = /: SQLITE_(ERROR|TOOBIG)$/;

export function asEvaluationFailure(error: unknown): never {
	if (error instanceof ExpressionError) {
		throw error;
	}
	if (error instanceof Error && SQLITE_EVALUATION_FAILURE.test(error.message)) {
		throw new ExpressionError("runtime_capability", "Workers SQLite could not evaluate the compiled expression", { cause: error });
	}
	throw error;
}

export function evaluateConditionPlan(
	storage: DurableObjectStorage,
	plan: CompiledConditionPlan,
	hashKey: KeyBytes,
	sortKey: KeyBytes,
	routingHash: RoutingHash,
): ConditionEvaluationResult {
	const statement = composeConditionStatement(plan.sql);
	try {
		const cursor = storage.sql.exec<{
			item_present: number;
			condition_ok: number;
			last_read_ts: number | null;
			last_write_ts: number | null;
		}>(statement, hashKey, sortKey, routingHash, ...materializedPlanBindings(plan));
		const row = cursor.one();
		return {
			itemPresent: row.item_present === 1,
			conditionOk: row.condition_ok === 1,
			lastReadTs: row.last_read_ts,
			lastWriteTs: row.last_write_ts,
			rowsRead: cursor.rowsRead,
			rowsWritten: cursor.rowsWritten,
		};
	} catch (error) {
		asEvaluationFailure(error);
	}
}

/**
 * Runs a projected point read: one row of the items table through the plan's value and type
 * columns. The pool is `?1`, `hk` is `?2`, `sk` is `?3`, and the routingHash is `?4` of the composed statement. An absent row
 * is a `found: false` read. A projection has nothing to return for one, so no LEFT JOIN is needed.
 */
export function readProjectedItem(
	storage: DurableObjectStorage,
	plan: CompiledProjectionPlan,
	hashKey: KeyBytes,
	sortKey: KeyBytes,
	routingHash: RoutingHash,
): ProjectedReadResult {
	const statement = composeProjectionStatement(plan);
	try {
		const cursor = storage.sql.exec<Record<string, SqlStorageValue>>(
			statement,
			...materializedPlanBindings(plan, "pool"),
			hashKey,
			sortKey,
			routingHash,
		);
		const row = tryOne(cursor);
		if (row === undefined) {
			return { row: undefined, rowsRead: cursor.rowsRead, rowsWritten: cursor.rowsWritten };
		}
		return {
			row: {
				projected: decodeProjectedRow(row, plan.names.length),
				version: row.v as number,
				ttlAt: (row.ttl_epoch_utc_seconds as number | null) ?? undefined,
				itemBytes: row.item_bytes as number,
			},
			rowsRead: cursor.rowsRead,
			rowsWritten: cursor.rowsWritten,
		};
	} catch (error) {
		asEvaluationFailure(error);
	}
}

/**
 * Reads the elements of one array of one item, in the order of the array, and gives each row to
 * `consumer` until it returns false. The parameters are the parameters of a projected point read.
 */
export function readItemElements(
	storage: DurableObjectStorage,
	plan: CompiledElementsPlan,
	hashKey: KeyBytes,
	sortKey: KeyBytes,
	routingHash: RoutingHash,
	consumer: (row: ProjectedWireRow) => boolean,
): SqlMetrics {
	try {
		const cursor = storage.sql.exec<Record<string, SqlStorageValue>>(
			composeElementsStatement(plan),
			...materializedPlanBindings(plan, "pool"),
			hashKey,
			sortKey,
			routingHash,
		);
		for (const row of cursor) {
			if (!consumer(decodeProjectedRow(row, plan.valueSql.length))) {
				break;
			}
		}
		return { rowsRead: cursor.rowsRead, rowsWritten: cursor.rowsWritten };
	} catch (error) {
		asEvaluationFailure(error);
	}
}

export function probeUpdatePlan(
	storage: DurableObjectStorage,
	plan: CompiledUpdatePlan,
	hashKey: KeyBytes,
	sortKey: KeyBytes,
	routingHash: RoutingHash,
): UpdateProbeResult {
	try {
		const cursor = storage.sql.exec<{
			item_present: number;
			applicable: number;
			value_type_ok: number;
			ttl_ok: number;
			new_size: number | null;
			last_read_ts: number | null;
			last_write_ts: number | null;
		}>(plan.probeSql, hashKey, sortKey, routingHash, ...materializedPlanBindings(plan));
		const row = cursor.one();
		return {
			itemPresent: row.item_present === 1,
			applicable: row.applicable === 1,
			valueTypeOk: row.value_type_ok === 1,
			ttlOk: row.ttl_ok === 1,
			newSize: row.new_size,
			lastReadTs: row.last_read_ts,
			lastWriteTs: row.last_write_ts,
			rowsRead: cursor.rowsRead,
			rowsWritten: cursor.rowsWritten,
		};
	} catch (error) {
		asEvaluationFailure(error);
	}
}
