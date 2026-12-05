/**
 * The values that a read of `graphGetItems` computes for the operations that depend on it. Each
 * compute is one statement over one item, or over the elements of one array of one item. The
 * expressions compile with the query compiler, so a source and a condition mean here what they mean
 * in a projection and in a filter.
 */
import type { RoutingHash } from "../../sharding/hash-primitives.js";
import type { KeyBytes } from "../../sharding/key-codec.js";
import { materializedPlanBindings } from "../expression/bindings.js";
import { compileQueryExpression } from "../expression/compiler.js";
import type { CompiledQueryPlan } from "../expression/plan.js";
import { decodeProjectedRow } from "../expression/projection.js";
import { asEvaluationFailure } from "../expression/runtime.js";
import { tryOne } from "../sql-cursor.js";
import type { GraphCompute, GraphComputed, GraphComputedRow } from "../graph/wire.js";
import { JSON_KIND_CODE } from "./item-bytes.js";
import type { SqlMetrics } from "./partition-store.js";

/** The compiled form of one compute. `plan` is null when the compute has no condition and no source. */
type CompiledCompute = { plan: CompiledQueryPlan | null; sourceCount: number };

/** The most compiled computes that one isolate keeps. Each `each` operation sends the same compute with each read. */
const MAX_CACHED_COMPUTES = 256;
const compiled = new Map<string, CompiledCompute>();
/**
 * A read sends one compute object, and each item or element of the read uses it, so the object is the
 * first key. The text key finds the same compute in other requests.
 */
const byObject = new WeakMap<GraphCompute, { gsiSortKey: boolean; entry: CompiledCompute }>();

function compileCompute(compute: GraphCompute, gsiSortKey: boolean): CompiledCompute {
	const known = byObject.get(compute);
	if (known !== undefined && known.gsiSortKey === gsiSortKey) {
		return known.entry;
	}
	const entry = compileComputeByText(compute, gsiSortKey);
	byObject.set(compute, { gsiSortKey, entry });
	return entry;
}

function compileComputeByText(compute: GraphCompute, gsiSortKey: boolean): CompiledCompute {
	const key = JSON.stringify([gsiSortKey, compute.condition ?? null, compute.sources]);
	let entry = compiled.get(key);
	if (entry !== undefined) {
		return entry;
	}
	const { condition, sources } = compute;
	entry = {
		plan:
			condition === undefined && sources.length === 0
				? null
				: compileQueryExpression(
						{
							...(condition === undefined ? {} : { filter: condition }),
							...(sources.length === 0 ? {} : { projection: sources.map((expr, i) => ({ expr, as: `s${i}` })) }),
						},
						{ gsiSortKey },
					),
		sourceCount: sources.length,
	};
	if (compiled.size >= MAX_CACHED_COMPUTES) {
		compiled.delete(compiled.keys().next().value!);
	}
	compiled.set(key, entry);
	return entry;
}

/** The select list of a compute: the skip column, and the value and type column of each source. */
function selectColumns(plan: CompiledQueryPlan | null): string {
	const columns = [plan?.filterSql ? `CASE WHEN (${plan.filterSql}) THEN 1 ELSE 0 END AS skip` : "0 AS skip"];
	plan?.projection?.valueSql.forEach((valueSql, k) => {
		columns.push(`${valueSql} AS p${k}`, `${plan.projection!.typeSql[k]} AS t${k}`);
	});
	return columns.join(", ");
}

function rowOf(row: Record<string, unknown>, sourceCount: number): GraphComputedRow {
	return { skip: row.skip === 1, cells: decodeProjectedRow(row, sourceCount) };
}

/** The parameters of a statement: the pool `?1` when the plan has one, then the statement's own from `?2`, or from `?1`. */
function params(plan: CompiledQueryPlan | null, own: unknown[]): { first: number; values: unknown[] } {
	return plan === null ? { first: 1, values: own } : { first: 2, values: [...materializedPlanBindings(plan, "pool"), ...own] };
}

/** Accumulates the row counts of the statements of one read. */
export type ComputeMetrics = SqlMetrics;

/**
 * Computes `compute` over one item. Returns undefined when the item is absent. A compute with no
 * condition and no source returns its row with no statement.
 */
export function computeOnItem(
	storage: DurableObjectStorage,
	compute: GraphCompute,
	key: { routingHash: RoutingHash; hk: KeyBytes; sk: KeyBytes },
	gsiSortKey: boolean,
	metrics: ComputeMetrics,
): GraphComputedRow | undefined {
	const { plan, sourceCount } = compileCompute(compute, gsiSortKey);
	if (plan === null) {
		return { skip: false, cells: [] };
	}
	const { first, values } = params(plan, [key.routingHash, key.hk, key.sk]);
	const sql = `SELECT ${selectColumns(plan)} FROM items AS i WHERE i.routing_hash = ?${first} AND i.hk = ?${first + 1} AND i.sk = ?${first + 2} LIMIT 1`;
	try {
		const cursor = storage.sql.exec<Record<string, SqlStorageValue>>(sql, ...values);
		const row = tryOne(cursor);
		metrics.rowsRead += cursor.rowsRead;
		metrics.rowsWritten += cursor.rowsWritten;
		return row === undefined ? undefined : rowOf(row, sourceCount);
	} catch (error) {
		asEvaluationFailure(error);
	}
}

/**
 * The SQL of the current element as an item document. A scalar element becomes its JSON value, so a
 * `data` path of the element reads it as the same path of an item reads a document.
 */
const ELEMENT_DATA = `CASE e.type WHEN 'true' THEN jsonb('true') WHEN 'false' THEN jsonb('false') WHEN 'object' THEN jsonb(e.value) WHEN 'array' THEN jsonb(e.value) ELSE jsonb(json_quote(e.value)) END`;

/**
 * Computes `compute` over each element of the array at `compute.path` in one item. The item must
 * exist. An item that is not JSON, or has no value at the path, gives `missingPath`.
 */
export function computeOnElements(
	storage: DurableObjectStorage,
	compute: GraphCompute,
	key: { routingHash: RoutingHash; hk: KeyBytes; sk: KeyBytes },
	gsiSortKey: boolean,
	metrics: ComputeMetrics,
): GraphComputed {
	const path = compute.path ?? "$";
	const typeCursor = storage.sql.exec<{ t: string | null }>(
		`SELECT json_type(data, ?1) AS t FROM items WHERE routing_hash = ?2 AND hk = ?3 AND sk = ?4 AND data_kind = ${JSON_KIND_CODE} LIMIT 1`,
		path,
		key.routingHash,
		key.hk,
		key.sk,
	);
	const type = tryOne(typeCursor);
	metrics.rowsRead += typeCursor.rowsRead;
	if (type === undefined || type.t === null) {
		return { missingPath: true };
	}
	if (type.t !== "array") {
		return { notArray: true };
	}
	const { plan, sourceCount } = compileCompute(compute, gsiSortKey);
	const { first, values } = params(plan, [key.routingHash, key.hk, key.sk, path]);
	// The element row has the columns that the compiled fragments read. It is never a stored item, so
	// its key columns hold constants: the validation refuses a key reference over array elements.
	const sql = `SELECT i.pos AS pos, ${selectColumns(plan)}
FROM (SELECT e.key AS pos, ${ELEMENT_DATA} AS data, ${JSON_KIND_CODE} AS data_kind, x'00' AS hk, x'' AS sk, 0 AS v, NULL AS ttl_epoch_utc_seconds, 0 AS item_bytes
      FROM items AS p, json_each(p.data, ?${first + 3}) AS e
      WHERE p.routing_hash = ?${first} AND p.hk = ?${first + 1} AND p.sk = ?${first + 2}) AS i
ORDER BY i.pos`;
	try {
		const cursor = storage.sql.exec<Record<string, SqlStorageValue>>(sql, ...values);
		const rows: GraphComputedRow[] = [];
		for (const row of cursor) {
			rows.push(rowOf(row, sourceCount));
		}
		metrics.rowsRead += cursor.rowsRead;
		metrics.rowsWritten += cursor.rowsWritten;
		return { rows };
	} catch (error) {
		asEvaluationFailure(error);
	}
}
