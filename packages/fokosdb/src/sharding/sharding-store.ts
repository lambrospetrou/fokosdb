/**
 * The durable state of the sharding layer: every SQL table with the prefix `fokos_` and every KV key
 * under `__fokos/`. No other class reads or writes them, and the host's own migration runner must not
 * name a `fokos_` table.
 *
 * The store runs its own schema migrations, tracked under `__fokos/sql_schema_version`, so it can share
 * one `DurableObjectStorage` with a host that runs migrations of its own.
 *
 * Design rules:
 * - Single-purpose methods named for intent; raw SQL is fine because it lives only here.
 * - The CALLER composes multi-statement atomicity with `transactionSync`. The store does not decide
 *   the transaction boundaries.
 * - Row-reading methods return `KeyBytes`, never ArrayBuffer.
 */
import { SQLSchemaMigration, SQLSchemaMigrations } from "durable-utils/sql-migrations";
import { FokosInternalError } from "../shared/errors.js";
import invariant from "../shared/invariant.js";
import { SHARDING_INTERNAL_CODES } from "./errors.js";
import { DEFAULT_RUNTIME_CONFIG } from "./runtime-config.js";
import { one, tryOne } from "../shared/sql-cursor.js";
import { KeyCodec } from "./key-codec.js";
import type { FokosCompositeKey, KeyBytes, RoutingHash } from "../protocol/sharding/keys.js";
import { asRoutingHash } from "./hash-primitives.js";
import type { HashTopologySnapshot } from "./hash-topology.js";
import type { PartialRangeTopologySnapshot } from "./partial-range-topology.js";
import type { FokosPartitionIdentity, FokosStoredPartitionIdentity, FokosStoredPolicy } from "./route-context.js";
import { partitionRefOf } from "./partition-id.js";
import type { FokosForkMarker, FokosImportRecord, FokosStoredRepartitionPlan, FokosTrimRecord } from "./repartition-types.js";
import type {
	FokosCopyMethod,
	FokosRepartitionOrigin,
	FokosTargetCopyState,
	PromotedKeyCursor,
	RepartitionKind,
	RepartitionState,
	TargetInitialization,
} from "../protocol/sharding/control.js";

// ---------------------------------------------------------------------------
// KV keys
// ---------------------------------------------------------------------------

export const FOKOS_KV_KEYS = {
	/** `FokosPartitionIdentity`, written once at bootstrap or by the `init` action. */
	IDENTITY: "__fokos/identity",
	/** `FokosStoredPolicyRecord`: the mutable part of the last route context this partition received. */
	POLICY: "__fokos/policy",
	/** `FokosImportRecord`: the whole durable import state of a target. */
	IMPORT: "__fokos/import",
	/** `FokosForkMarker`: a restore wrote it over a snapshot of the source. The next constructor deletes it. */
	FORK: "__fokos/fork",
	/** `FokosTrimRecord`: this partition still trims the rows that it got with a snapshot. */
	TRIM: "__fokos/trim",
	/** `true` after the `prepareDestroy` action fences the partition. */
	DESTROYING: "__fokos/destroying",
	/** `FokosStoredJobsRecord`: the next run of every job that a request or a pass scheduled. */
	JOBS: "__fokos/jobs",
	/** The byte-bounded hash topology cache of a hash router. */
	HASH_ARENA: "__fokos/cache/hash_arena",
	/** The byte-bounded Bloom filter of promoted keys a hash partition has learned. */
	PROMOTION_BLOOM: "__fokos/cache/promotion_bloom",
	/** The last sharding schema migration that ran. */
	SCHEMA_VERSION: "__fokos/sql_schema_version",
	/** The head of the plan chain of one repartition, written at queue time and deleted by the final cleanup. */
	planHead: (repartitionId: string) => `__fokos/repartition/${repartitionId}/plan/00000001`,
} as const;

/**
 * `__fokos/jobs`: the next durable run of each job by name. A job without an entry has no scheduled run.
 * `failed` marks the last step as thrown: while it stands, only `nextRunAt` counts for the job, because its
 * own durable deadline still points where the failed step left it. Any write that is not the failure write
 * drops the flag, so a successful step makes the durable deadline authoritative again.
 */
export type FokosJobsRecord = Record<string, { nextRunAt: number; failed?: true }>;

/** The record under `__fokos/jobs`. The jobs have their own field, because a job can have any name. */
type FokosStoredJobsRecord = { schema: 1; jobs: FokosJobsRecord };

/** The record under `__fokos/policy`. */
type FokosStoredPolicyRecord<TPolicy> = FokosStoredPolicy<TPolicy> & { schema: 1 };

/** The record under `__fokos/cache/hash_arena`. */
type FokosStoredHashArena = HashTopologySnapshot & { schema: 1 };

// ---------------------------------------------------------------------------
// Row and cursor types
// ---------------------------------------------------------------------------

/**
 * The stored part of a target's slice. A hash child carries no depth: its depth is the source depth
 * plus one, which only the source knows, so the flow adds it when it builds an import record or a
 * migration filter.
 */
export type RepartitionSlice =
	| { kind: "hash_child"; childIndex: number }
	| { kind: "range"; routingHash: RoutingHash; start: FokosCompositeKey | null; end: FokosCompositeKey | null }
	| { kind: "promoted_routing_hash"; routingHash: RoutingHash };

export type RepartitionRow = {
	id: string;
	seq: number;
	kind: RepartitionKind;
	state: RepartitionState;
	/** The promoted routingHash of a `key_promotion`; null for a split. */
	routingHash: RoutingHash | null;
	// The lifecycle stamps, in the order the state machine reaches them.
	queuedAt: number;
	cutoverAt: number | null;
	completedAt: number | null;
	attempts: number;
	nextAttemptAt: number;
};

/** One target of a repartition. It has no DO name: a reader makes it from its own shard group and `partitionId`. */
export type RepartitionTargetRow = {
	repartitionId: string;
	partitionId: string;
	targetIndex: number;
	slice: RepartitionSlice;
	initialization: TargetInitialization;
	startNotified: boolean;
	acknowledged: boolean;
	attempts: number;
	nextAttemptAt: number;
};

/** Used by each source step to decide whether the repartition can advance. */
export type RepartitionTargetCounts = {
	total: number;
	initialized: number;
	startNotified: number;
	acknowledged: number;
};

/** One `(repartition, target)` pair of the administration view; `targetIndex` −1 means no target. */
export type RepartitionStatusRow = {
	id: string;
	seq: number;
	kind: RepartitionKind;
	state: RepartitionState;
	/** The routingHash a promotion moves. Null for a split. */
	routingHash: RoutingHash | null;
	targetIndex: number;
	partitionId: string | null;
	initialization: TargetInitialization | null;
	copyState: FokosTargetCopyState | null;
	acknowledged: boolean;
	queuedAt: number;
	origin: FokosRepartitionOrigin;
	/** Null before the plan step. */
	copy: FokosCopyMethod | null;
};

/**
 * The facts of one repartition that only the status reads use. Each field is optional, and an absent
 * field has its default value. NULL in the column is the empty object.
 */
export type RepartitionDebugInfo = {
	/** Absent means `auto`. */
	origin?: "admin";
	/** Absent means `pages`. The plan head also has the copy method, but the cleanup deletes the head. */
	copy?: "snapshot";
};

/**
 * Reads the `json()` text of a `debug_info` value. Only this store writes the column, with a JSON object, so
 * another value is an invariant failure.
 */
function debugInfoOf(debugInfo: string | null): RepartitionDebugInfo {
	if (debugInfo === null) {
		return {};
	}
	let info: unknown;
	try {
		info = JSON.parse(debugInfo);
	} catch {
		info = undefined;
	}
	invariant(typeof info === "object" && info !== null, "fokos/sharding-store: debug_info is not a JSON object");
	return info;
}

/** One row of the admin outbox. `eventJson` is the JSON text of the event. */
export type AdminOutboxRow = { eventType: string; id: string; eventJson: string; attempt: number };

/** One learned range slice of a range tree. `null` boundaries are unbounded edges. */
export type LearnedRangeSlice = { depth: number; startBoundary: FokosCompositeKey | null; endBoundary: FokosCompositeKey | null };

export type FokosShardingStoreOptions = {
	/**
	 * The row bound of `fokos_range_hierarchy`. A row holds two composite boundaries. Read at
	 * each insert. Default: `DEFAULT_RUNTIME_CONFIG`.
	 */
	rangeHierarchyMaxRows?: () => number;
};

/**
 * A repartition row has a source step to run when this predicate holds, and the alarm and the due-row
 * selection must agree on it. A `cutover` row whose targets are all notified waits for their
 * acknowledgements instead, which arrive as RPCs — selecting it would count an empty step as progress
 * and reschedule the pass forever.
 */
const REPARTITION_HAS_STEP = `(
	r.state IN ('queued', 'planned', 'copying')
	OR (r.state = 'cutover'
	    AND EXISTS (SELECT 1 FROM fokos_repartition_targets t WHERE t.repartition_id = r.id AND t.start_notified = 0))
)`;

/** A target of a snapshot copy whose source must still send a `fork` action. */
const COPY_NEEDS_CALL = `copy_state IN ('none', 'scheduled')`;

// ---------------------------------------------------------------------------
// Row mapping
// ---------------------------------------------------------------------------

/**
 * SQLite returns BLOB key columns as ArrayBuffer (or Uint8Array). Materialize them as KeyBytes via a
 * trusted re-brand — they were written as canonical bytes, so this is the asKeyBytes path.
 */
function fromSqlKey(value: ArrayBuffer | Uint8Array): KeyBytes {
	return KeyCodec.asKeyBytes(value instanceof Uint8Array ? value : new Uint8Array(value));
}

/** The unbounded edge of a stored boundary: the empty hash key, which `KeyCodec` never makes for a real key. */
const UNBOUNDED = KeyCodec.encodeOptional(undefined);

/** A stored boundary: null is the empty hash key and the empty sort key. */
function boundaryColumns(boundary: FokosCompositeKey | null): [KeyBytes, KeyBytes] {
	return boundary === null ? [UNBOUNDED, UNBOUNDED] : [boundary.hk, boundary.sk];
}

/** A boundary from its stored columns. The empty hash key is the unbounded edge. */
function boundaryOf(hk: ArrayBuffer | Uint8Array, sk: ArrayBuffer | Uint8Array): FokosCompositeKey | null {
	const key = fromSqlKey(hk);
	return key.length === 0 ? null : { hk: key, sk: fromSqlKey(sk) };
}

/** A stored routingHash as bytes. */
function fromSqlBytes(value: ArrayBuffer | Uint8Array): Uint8Array {
	return value instanceof Uint8Array ? value : new Uint8Array(value);
}

/**
 * Throws `stored_record_schema_unknown` when the record under `key` exists and its `schema` is not
 * `expected` or one of `older`, the earlier schemas that the caller can read. A newer version of the code
 * can write a record with a higher schema. Older code that reads it, for example after a rollback, must
 * stop and not read the record wrong.
 */
export function checkSchema(key: string, record: { schema: number } | undefined, expected: number, ...older: number[]): void {
	if (record === undefined || record.schema === expected || older.includes(record.schema)) {
		return;
	}
	const attributes = { key, schema: record.schema, expected };
	console.error({
		message:
			"fokos/sharding-store: a stored record has a schema that this code does not know. Deploy the code version that wrote it, or a later one.",
		...attributes,
	});
	throw new FokosInternalError(SHARDING_INTERNAL_CODES.stored_record_schema_unknown, {
		message: `the stored record ${key} has the schema ${record.schema}, and this code knows only ${[expected, ...older].join(", ")}`,
		attributes,
	});
}

const REPARTITION_SELECT = `SELECT r.id, r.seq, r.kind, r.state, r.queued_at, r.cutover_at, r.completed_at,
	r.attempts, r.next_attempt_at, r.routing_hash FROM fokos_repartitions r`;

const TARGET_SELECT = `SELECT repartition_id, target_index, initialization, start_notified, acknowledged, attempts, next_attempt_at,
	slice_child_idx, partition_id, slice_routing_hash, slice_start_hk, slice_start_sk, slice_end_hk, slice_end_sk
	FROM fokos_repartition_targets`;

/** The slice kind each repartition kind hands its targets. The one place the relation is written down. */
const SLICE_KIND_OF: Record<RepartitionKind, RepartitionSlice["kind"]> = {
	hash_split: "hash_child",
	range_split: "range",
	key_promotion: "promoted_routing_hash",
};

type SqlRepartitionRow = {
	id: string;
	seq: number;
	kind: RepartitionKind;
	state: RepartitionState;
	queued_at: number;
	cutover_at: number | null;
	completed_at: number | null;
	attempts: number;
	next_attempt_at: number;
	routing_hash: ArrayBuffer | null;
};

type SqlTargetRow = {
	repartition_id: string;
	target_index: number;
	initialization: TargetInitialization;
	start_notified: number;
	acknowledged: number;
	attempts: number;
	next_attempt_at: number;
	slice_child_idx: number | null;
	partition_id: string;
	slice_routing_hash: ArrayBuffer | null;
	slice_start_hk: ArrayBuffer | null;
	slice_start_sk: ArrayBuffer | null;
	slice_end_hk: ArrayBuffer | null;
	slice_end_sk: ArrayBuffer | null;
};

function toRepartitionRow(r: SqlRepartitionRow): RepartitionRow {
	return {
		id: r.id,
		seq: r.seq,
		kind: r.kind,
		state: r.state,
		routingHash: r.routing_hash === null ? null : asRoutingHash(fromSqlBytes(r.routing_hash)),
		queuedAt: r.queued_at,
		cutoverAt: r.cutover_at,
		completedAt: r.completed_at,
		attempts: r.attempts,
		nextAttemptAt: r.next_attempt_at,
	};
}

function toTargetSlice(r: SqlTargetRow, kind: RepartitionKind): RepartitionSlice {
	switch (SLICE_KIND_OF[kind]) {
		case "hash_child":
			invariant(r.slice_child_idx !== null, "fokos/sharding-store: hash_child target slice has no child index");
			return { kind: "hash_child", childIndex: r.slice_child_idx };
		case "range":
			invariant(r.slice_routing_hash !== null, "fokos/sharding-store: range target slice has no routingHash");
			return {
				kind: "range",
				routingHash: asRoutingHash(fromSqlBytes(r.slice_routing_hash)),
				start: r.slice_start_hk === null ? null : { hk: fromSqlKey(r.slice_start_hk), sk: fromSqlKey(r.slice_start_sk!) },
				end: r.slice_end_hk === null ? null : { hk: fromSqlKey(r.slice_end_hk), sk: fromSqlKey(r.slice_end_sk!) },
			};
		case "promoted_routing_hash":
			invariant(r.slice_routing_hash !== null, "fokos/sharding-store: a promotion target slice has no routingHash");
			return { kind: "promoted_routing_hash", routingHash: asRoutingHash(fromSqlBytes(r.slice_routing_hash)) };
	}
}

function toTargetRow(r: SqlTargetRow, kind: RepartitionKind): RepartitionTargetRow {
	return {
		repartitionId: r.repartition_id,
		partitionId: r.partition_id,
		targetIndex: r.target_index,
		slice: toTargetSlice(r, kind),
		initialization: r.initialization,
		startNotified: r.start_notified === 1,
		acknowledged: r.acknowledged === 1,
		attempts: r.attempts,
		nextAttemptAt: r.next_attempt_at,
	};
}

// ---------------------------------------------------------------------------
// Schema migrations
// ---------------------------------------------------------------------------

const sqlMigrations: SQLSchemaMigration[] = [
	{
		idMonotonicInc: 1,
		description: "The repartition plan, its targets, the route overrides of promoted keys, and the learned range hierarchy",
		// One durable model carries hash splits, range splits and key promotions, so one transaction can
		// arbitrate between them. Two separate models cannot: each one decides without seeing the other,
		// and a split record and a promotion record can then exist at the same time for one key.
		//
		// Column order in both rowid tables: SQLite reads a record from the start until it has every
		// column the query needs, so the wide columns go LAST and a query that reads only the small ones
		// never touches their overflow pages. The wide columns are the keys and the partition IDs: a hash
		// key can be a kilobyte or more, and a range partition_id encodes the two boundaries, so it can
		// be kilobytes. A target row stores no DO name, because the source makes it from its own shard
		// group and the partition ID. The columns the hot paths read — the due-row scan, the
		// alarm deadline, and the target counts — all sit before them. The order of a PRIMARY KEY or
		// UNIQUE declaration is independent of it, so the indexes are unaffected.
		//
		// fokos_repartitions:
		// - `id` is `r<seq>`, local to this partition. `seq` comes from MAX(seq) + 1 and never repeats,
		//   because rows are permanent. The source doName plus this id is a global identity.
		// - The lifecycle stamps are declared in the order the state machine reaches them.
		// - Every kind ends the same way: `completed` means every target acknowledged and source cleanup
		//   is pending, and `cleaned` means that cleanup finished. A split reclaims no item rows, so its
		//   cleanup step deletes nothing and reports itself done, which keeps one code path for all three
		//   kinds. No separate "cleanup has started" flag: `completed` already implies it.
		// - `routing_hash` is the promoted routingHash of a key_promotion, and NULL for a split: a
		//   hash split moves every key, and a range split moves an interval of the routingHash that the
		//   partition identity already holds.
		// - `debug_info` is SQLite JSONB of `RepartitionDebugInfo`, or NULL for the empty object. The queue
		//   and the plan step write it, and only the status reads read it, with `json()`. No request and no state
		//   transition reads it. A new fact is a new field, not a new column.
		// - `next_attempt_at` is the deadline of this row's NEXT source step, so the due-row scan and the
		//   alarm both read one column. idx_fokos_repartitions_due serves that ordered scan.
		// - idx_fokos_repartitions_split makes "does a split row exist?" — asked by every arbitration —
		//   one partial-index seek rather than a scan of every promotion row.
		//
		// fokos_repartition_targets:
		// - The slice is columns, not one blob: migration filters rows by it and range routing orders
		//   children by it, and both are SQL.
		// - No slice_kind column. A repartition never mixes slice kinds, so the parent row's `kind` gives
		//   it: hash_split means hash_child, range_split means range, key_promotion means
		//   promoted_routing_hash. Storing it again on every target would also make a range slice
		//   with two unbounded edges indistinguishable from a promotion slice by its columns alone.
		// - A range boundary is two columns, the hash key and the sort key. NULL in both is unbounded.
		// - `target_index` defines target order. Range partition IDs do not sort by boundary.
		// - No depth column for a hash_child slice: the depth is the source depth plus one, and the
		//   target partition_id already encodes it.
		//
		// fokos_route_overrides:
		// - The forward pointer for one routingHash whose data now lives in a range tree. It joins to
		//   its repartition row for the state, so a point lookup on the routing path is one indexed join.
		//
		// fokos_range_hierarchy:
		// - The learned descendant boundaries of range trees. A hash partition holds the boundaries of
		//   many promoted routingHashes in one table, so every row names its routingHash.
		// - Unbounded edges are stored as the empty key `x''`, which KeyCodec never produces for a real
		//   key. `findDeepestKnownRangeSlice` decodes the sentinel back to null.
		// - The primary key is `(routing_hash, depth, start)`, and the end is not in a key. The
		//   nodes of one depth do not overlap, so two nodes of one depth never have one start, and a node
		//   never changes its boundaries. Only the start sorts correctly with the `x''` sentinel.
		// - `learned_at` is the eviction order. The table is row-bounded, and the oldest rows go first.
		sql: `
            CREATE TABLE IF NOT EXISTS fokos_repartitions (
                id              TEXT    NOT NULL PRIMARY KEY,
                seq             INTEGER NOT NULL,
                kind            TEXT    NOT NULL,
                state           TEXT    NOT NULL,
                queued_at       INTEGER NOT NULL,
                cutover_at      INTEGER,
                completed_at    INTEGER,
                attempts        INTEGER NOT NULL DEFAULT 0,
                next_attempt_at    INTEGER NOT NULL,
                routing_hash BLOB,
                debug_info BLOB
            ) STRICT;
            CREATE UNIQUE INDEX IF NOT EXISTS idx_fokos_repartitions_seq
                ON fokos_repartitions (seq);
            CREATE INDEX IF NOT EXISTS idx_fokos_repartitions_due
                ON fokos_repartitions (state, next_attempt_at, seq);
            CREATE INDEX IF NOT EXISTS idx_fokos_repartitions_split
                ON fokos_repartitions (kind) WHERE kind IN ('hash_split', 'range_split');

            CREATE TABLE IF NOT EXISTS fokos_repartition_targets (
                repartition_id     TEXT    NOT NULL,
                target_index       INTEGER NOT NULL,
                initialization     TEXT    NOT NULL DEFAULT 'pending',
                start_notified     INTEGER NOT NULL DEFAULT 0,
                acknowledged       INTEGER NOT NULL DEFAULT 0,
                attempts           INTEGER NOT NULL DEFAULT 0,
                next_attempt_at    INTEGER NOT NULL,
                slice_child_idx    INTEGER,
                partition_id       TEXT    NOT NULL,
                slice_routing_hash BLOB,
                slice_start_hk     BLOB,
                slice_start_sk     BLOB,
                slice_end_hk       BLOB,
                slice_end_sk       BLOB,
                PRIMARY KEY (repartition_id, partition_id),
                UNIQUE (repartition_id, target_index)
            ) STRICT;

            CREATE TABLE IF NOT EXISTS fokos_route_overrides (
                routing_hash BLOB NOT NULL PRIMARY KEY,
                repartition_id     TEXT NOT NULL
            ) WITHOUT ROWID, STRICT;

            CREATE TABLE IF NOT EXISTS fokos_range_hierarchy (
                routing_hash BLOB    NOT NULL,
                depth              INTEGER NOT NULL,
                start_hk           BLOB    NOT NULL DEFAULT x'',
                start_sk           BLOB    NOT NULL DEFAULT x'',
                end_hk             BLOB    NOT NULL DEFAULT x'',
                end_sk             BLOB    NOT NULL DEFAULT x'',
                learned_at         INTEGER NOT NULL,
                PRIMARY KEY (routing_hash, depth, start_hk, start_sk)
            ) WITHOUT ROWID, STRICT;`,
	},
	{
		idMonotonicInc: 2,
		description: "The admin outbox: the events that this partition sends to an admin Durable Object",
		// - One row for each event, unique by its type and its id. A repeated insert of one event
		//   changes nothing.
		// - `event` is the JSON of the event as JSONB. The outbox job reads it with `json()` and does
		//   not look inside it.
		// - `next_at` is the deadline of the next send, and idx_fokos_admin_outbox_next_at serves the
		//   due-row scan and the job deadline.
		sql: `
            CREATE TABLE IF NOT EXISTS fokos_admin_outbox (
                event_type TEXT    NOT NULL,
                id         TEXT    NOT NULL,
                event      BLOB    NOT NULL,
                attempt    INTEGER NOT NULL DEFAULT 0,
                next_at    INTEGER NOT NULL,
                PRIMARY KEY (event_type, id)
            ) STRICT;
            CREATE INDEX IF NOT EXISTS idx_fokos_admin_outbox_next_at
                ON fokos_admin_outbox (next_at);`,
	},
	{
		idMonotonicInc: 3,
		description: "The snapshot copy of each repartition target",
		// `copy_state` is a `FokosTargetCopyState`. It comes after the wide key columns, so a read of it can
		// read overflow pages. Only the steps in `copying` and the status read it.
		sql: `ALTER TABLE fokos_repartition_targets ADD COLUMN copy_state TEXT NOT NULL DEFAULT 'none';`,
	},
];

// ---------------------------------------------------------------------------
// The store
// ---------------------------------------------------------------------------

/**
 * For each DurableObjectStorage, whether it may hold a route override. It is kept for the storage and not for one
 * store instance, so every instance on the same storage sees an insert. The first lookup reads it.
 * Only `insertRouteOverride` adds a row, so after the first read only that method can make the answer
 * true. An insert that rolls back, or a delete of the last row, leaves the value true, and true only costs
 * the usual read.
 */
const mayHaveRouteOverrides = new WeakMap<DurableObjectStorage, boolean>();

/**
 * For each storage, the number of rows in `fokos_range_hierarchy` as this isolate last saw it. It only
 * decides when an eviction runs, and the eviction counts the rows exactly again. A write that rolls
 * back can make it wrong, and the next eviction corrects it. It is kept for the storage and not for one
 * store instance, so every instance on the same storage sees each insert.
 */
const rangeHierarchyRows = new WeakMap<DurableObjectStorage, number>();

/**
 * For each storage, the destroy fence, the presence of the trim record, and the repartitions in `copying`, as
 * this isolate last read or wrote them. Each request or each pass reads them, and only the setters below write
 * them. They are kept for the storage and not for one store instance, so every instance on the same storage
 * sees the write.
 *
 * For example, a fence that a rolled-back transaction wrote would stay true in memory, and the partition would then
 * refuse every request. So `transactionSync` deletes the value when its function throws, and the next
 * read goes to storage. A write outside a transaction that fails resets the object, and the value goes
 * with it.
 */
type MemoryCopies = { destroying?: boolean; trimming?: boolean; copying?: (RoutingHash | null)[] };
const memoryCopies = new WeakMap<DurableObjectStorage, MemoryCopies>();

/** The import record before the copy by snapshot. Each import that it holds is a page copy. */
type ImportRecordSchema2 = Omit<FokosImportRecord, "schema" | "copy" | "prepare"> & { schema: 2 };

export class FokosShardingStore {
	#storage: DurableObjectStorage;
	#migrations: SQLSchemaMigrations;
	#rangeHierarchyMaxRows: () => number;

	constructor(storage: DurableObjectStorage, options: FokosShardingStoreOptions = {}) {
		this.#storage = storage;
		this.#rangeHierarchyMaxRows = options.rangeHierarchyMaxRows ?? (() => DEFAULT_RUNTIME_CONFIG.rangeHierarchyMaxRows);
		this.#migrations = new SQLSchemaMigrations({
			migrations: sqlMigrations,
			doStorage: storage,
			keyNameTrackingLastMigrationID: FOKOS_KV_KEYS.SCHEMA_VERSION,
		});
	}

	runMigrations(): void {
		this.#migrations.runAllSync();
	}

	/**
	 * Atomicity passthrough: the flow composes each durable transition around store calls, and the
	 * host's own writes join the same transaction when a hook runs inside it.
	 */
	transactionSync<T>(fn: () => T): T {
		try {
			return this.#storage.transactionSync(fn);
		} catch (error) {
			memoryCopies.delete(this.#storage);
			throw error;
		}
	}

	/**
	 * Runs `PRAGMA optimize` on the whole database of this partition. It refreshes the query planner
	 * statistics of the tables that changed a lot, for example after an import filled them. It covers
	 * the host tables too, because they are in the same database.
	 */
	optimize(): void {
		this.#storage.sql.exec(`PRAGMA optimize`);
	}

	// ─── KV: identity and policy ────────────────────────────────────────────

	/** The stored identity, with the DO name that the shard group and the partition ID give. */
	getIdentity(): FokosPartitionIdentity | undefined {
		const identity = this.#storage.kv.get<FokosStoredPartitionIdentity>(FOKOS_KV_KEYS.IDENTITY);
		checkSchema(FOKOS_KV_KEYS.IDENTITY, identity, 1);
		return identity && { ...identity, ref: partitionRefOf(identity.topology.shardGroup, identity.ref.partitionId) };
	}

	/** Stores the identity without its DO name, which `getIdentity` makes again. */
	putIdentity(identity: FokosPartitionIdentity): void {
		this.#storage.kv.put<FokosStoredPartitionIdentity>(FOKOS_KV_KEYS.IDENTITY, {
			...identity,
			ref: { partitionId: identity.ref.partitionId },
		});
	}

	getPolicy<TPolicy>(): FokosStoredPolicy<TPolicy> | undefined {
		const record = this.#storage.kv.get<FokosStoredPolicyRecord<TPolicy>>(FOKOS_KV_KEYS.POLICY);
		checkSchema(FOKOS_KV_KEYS.POLICY, record, 1);
		return record;
	}

	putPolicy<TPolicy>(stored: FokosStoredPolicy<TPolicy>): void {
		this.#storage.kv.put<FokosStoredPolicyRecord<TPolicy>>(FOKOS_KV_KEYS.POLICY, { schema: 1, ...stored });
	}

	// ─── KV: import, plan, destroy fence ────────────────────────────────────

	getImport(): FokosImportRecord | undefined {
		const record = this.#storage.kv.get<FokosImportRecord | ImportRecordSchema2>(FOKOS_KV_KEYS.IMPORT);
		checkSchema(FOKOS_KV_KEYS.IMPORT, record, 3, 2);
		return record?.schema === 2 ? Object.assign(record, { schema: 3, copy: "pages", prepare: null } as const) : record;
	}

	/**
	 * Stores the record of a page copy with schema 2, which has no `copy` and no `prepare`. Thus older code
	 * can read each record except one of a copy by snapshot.
	 */
	putImport(record: FokosImportRecord): void {
		const { copy, prepare: _prepare, ...pages } = record;
		this.#storage.kv.put<FokosImportRecord | ImportRecordSchema2>(
			FOKOS_KV_KEYS.IMPORT,
			copy === "pages" ? { ...pages, schema: 2 } : record,
		);
	}

	getForkMarker(): FokosForkMarker | undefined {
		const marker = this.#storage.kv.get<FokosForkMarker>(FOKOS_KV_KEYS.FORK);
		checkSchema(FOKOS_KV_KEYS.FORK, marker, 1);
		return marker;
	}

	deleteForkMarker(): void {
		this.#storage.kv.delete(FOKOS_KV_KEYS.FORK);
	}

	getTrim(): FokosTrimRecord | undefined {
		const record = this.#storage.kv.get<FokosTrimRecord>(FOKOS_KV_KEYS.TRIM);
		checkSchema(FOKOS_KV_KEYS.TRIM, record, 1);
		return record;
	}

	/** Whether `getTrim` gives a record. Each write and each pass asks it. */
	hasTrim(): boolean {
		return (this.#memoryCopies().trimming ??= this.#storage.kv.get(FOKOS_KV_KEYS.TRIM) !== undefined);
	}

	putTrim(record: FokosTrimRecord): void {
		this.#memoryCopies().trimming = true;
		this.#storage.kv.put<FokosTrimRecord>(FOKOS_KV_KEYS.TRIM, record);
	}

	deleteTrim(): void {
		this.#memoryCopies().trimming = false;
		this.#storage.kv.delete(FOKOS_KV_KEYS.TRIM);
	}

	getPlanHead<TPolicy = unknown>(repartitionId: string): FokosStoredRepartitionPlan<TPolicy> | undefined {
		const key = FOKOS_KV_KEYS.planHead(repartitionId);
		const head = this.#storage.kv.get<FokosStoredRepartitionPlan<TPolicy>>(key);
		checkSchema(key, head, 1);
		return head;
	}

	putPlanHead(repartitionId: string, head: FokosStoredRepartitionPlan): void {
		this.#storage.kv.put<FokosStoredRepartitionPlan>(FOKOS_KV_KEYS.planHead(repartitionId), head);
	}

	/** Deletes the head and every item it links to through `nextKey`. */
	deletePlanChain(repartitionId: string): void {
		let key: string | null = FOKOS_KV_KEYS.planHead(repartitionId);
		while (key !== null) {
			const item: { nextKey: string | null } | undefined = this.#storage.kv.get(key);
			this.#storage.kv.delete(key);
			key = item?.nextKey ?? null;
		}
	}

	/** True after the `prepareDestroy` action fences this partition. Every transition must then stop. */
	isDestroying(): boolean {
		return (this.#memoryCopies().destroying ??= this.#storage.kv.get<boolean>(FOKOS_KV_KEYS.DESTROYING) === true);
	}

	setDestroying(): void {
		this.#memoryCopies().destroying = true;
		this.#storage.kv.put<boolean>(FOKOS_KV_KEYS.DESTROYING, true);
	}

	#memoryCopies(): MemoryCopies {
		let copies = memoryCopies.get(this.#storage);
		if (copies === undefined) {
			copies = {};
			memoryCopies.set(this.#storage, copies);
		}
		return copies;
	}

	// ─── KV: jobs ───────────────────────────────────────────────────────────

	getJobs(): FokosJobsRecord {
		const record = this.#storage.kv.get<FokosStoredJobsRecord>(FOKOS_KV_KEYS.JOBS);
		checkSchema(FOKOS_KV_KEYS.JOBS, record, 1);
		return record?.jobs ?? {};
	}

	putJobs(record: FokosJobsRecord): void {
		if (Object.keys(record).length === 0) {
			this.#storage.kv.delete(FOKOS_KV_KEYS.JOBS);
		} else {
			this.#storage.kv.put<FokosStoredJobsRecord>(FOKOS_KV_KEYS.JOBS, { schema: 1, jobs: record });
		}
	}

	// ─── KV: route caches ───────────────────────────────────────────────────

	/**
	 * The stored hash arena, or undefined when it has a schema that this code does not know. It is a
	 * cache, so the router starts with an empty arena and learns the routes again.
	 */
	getHashArena(): HashTopologySnapshot | undefined {
		const record = this.#storage.kv.get<FokosStoredHashArena>(FOKOS_KV_KEYS.HASH_ARENA);
		return record?.schema === 1 ? record : undefined;
	}

	putHashArena(snapshot: HashTopologySnapshot): void {
		this.#storage.kv.put<FokosStoredHashArena>(FOKOS_KV_KEYS.HASH_ARENA, { schema: 1, ...snapshot });
	}

	/**
	 * The stored filter of promoted keys, or undefined when its record or its filter data has a format
	 * that this code does not know. It is a cache, so the partition learns the promoted keys again.
	 */
	getPromotionBloom(): PartialRangeTopologySnapshot | undefined {
		const record = this.#storage.kv.get<PartialRangeTopologySnapshot>(FOKOS_KV_KEYS.PROMOTION_BLOOM);
		return record?.schema === 1 && record.promotedKeysBloom.version === 1 ? record : undefined;
	}

	/**
	 * Writes the filter with the async API and `allowUnconfirmed`, so outgoing messages do not wait for
	 * this write. The sync API has no such option, and `getPromotionBloom` reads the same key. A sync
	 * write in the same commit makes the whole commit confirmed, so call this from a task that makes no
	 * other writes.
	 */
	putPromotionBloomUnconfirmed(snapshot: PartialRangeTopologySnapshot): Promise<void> {
		return this.#storage.put<PartialRangeTopologySnapshot>(FOKOS_KV_KEYS.PROMOTION_BLOOM, snapshot, { allowUnconfirmed: true });
	}

	// ─── fokos_repartitions ─────────────────────────────────────────────────

	/**
	 * The sequence of the next local repartition. A partition never deletes a row that it queued, so its own
	 * values never repeat.
	 */
	nextRepartitionSeq(): number {
		const row = this.#storage.sql.exec<{ next: number }>(`SELECT COALESCE(MAX(seq), 0) + 1 AS next FROM fokos_repartitions`).one();
		return row.next;
	}

	insertRepartition(row: {
		id: string;
		seq: number;
		kind: RepartitionKind;
		state: RepartitionState;
		routingHash: RoutingHash | null;
		queuedAt: number;
		cutoverAt?: number | null;
		completedAt?: number | null;
		nextAttemptAt: number;
		debugInfo?: RepartitionDebugInfo;
	}): void {
		this.#storage.sql.exec(
			`INSERT INTO fokos_repartitions (id, seq, kind, state, queued_at, cutover_at, completed_at, attempts, next_attempt_at, routing_hash, debug_info)
			 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 0, ?8, ?9, jsonb(?10))`,
			row.id,
			row.seq,
			row.kind,
			row.state,
			row.queuedAt,
			row.cutoverAt ?? null,
			row.completedAt ?? null,
			row.nextAttemptAt,
			row.routingHash,
			row.debugInfo === undefined ? null : JSON.stringify(row.debugInfo),
		);
	}

	getRepartition(id: string): RepartitionRow | undefined {
		const row = tryOne(this.#storage.sql.exec<SqlRepartitionRow>(`${REPARTITION_SELECT} WHERE r.id = ?`, id));
		return row && toRepartitionRow(row);
	}

	/** One page of the repartitions in `seq` order, strictly after `afterSeq`. */
	listRepartitionsAfter(afterSeq: number, limit: number): RepartitionRow[] {
		return this.#storage.sql
			.exec<SqlRepartitionRow>(`${REPARTITION_SELECT} WHERE r.seq > ?1 ORDER BY r.seq LIMIT ?2`, afterSeq, limit)
			.toArray()
			.map(toRepartitionRow);
	}

	/**
	 * Deletes a repartition that a snapshot copied from the source, with its targets, its route override, and
	 * its plan chain. A partition never deletes a repartition that it queued.
	 */
	deleteCopiedRepartition(row: Pick<RepartitionRow, "id" | "routingHash">): void {
		if (row.routingHash !== null) {
			this.#storage.sql.exec(`DELETE FROM fokos_route_overrides WHERE routing_hash = ?1 AND repartition_id = ?2`, row.routingHash, row.id);
		}
		this.#storage.sql.exec(`DELETE FROM fokos_repartition_targets WHERE repartition_id = ?1`, row.id);
		this.#storage.sql.exec(`DELETE FROM fokos_repartitions WHERE id = ?1`, row.id);
		this.#memoryCopies().copying = undefined;
		this.deletePlanChain(row.id);
	}

	/**
	 * The slice of each repartition in `copying`: the routingHash of a promotion, or null for a split, which moves
	 * the whole partition. Each write asks it.
	 */
	copyingSlices(): readonly (RoutingHash | null)[] {
		return (this.#memoryCopies().copying ??= this.#storage.sql
			.exec<{ routing_hash: ArrayBuffer | null }>(`SELECT routing_hash FROM fokos_repartitions WHERE state = 'copying'`)
			.toArray()
			.map((r) => (r.routing_hash === null ? null : asRoutingHash(fromSqlBytes(r.routing_hash)))));
	}

	/**
	 * The one split row of this source, if it has ever queued one. A split source becomes a router and
	 * owns nothing, so it never queues a second split.
	 */
	getSplitRepartition(): RepartitionRow | undefined {
		const row = tryOne(
			this.#storage.sql.exec<SqlRepartitionRow>(`${REPARTITION_SELECT} WHERE r.kind IN ('hash_split', 'range_split') LIMIT 1`),
		);
		return row && toRepartitionRow(row);
	}

	/** The earliest repartition that has not cut over and completed: the split row first, else the oldest promotion. */
	firstActiveRepartition(): RepartitionRow | undefined {
		const row = tryOne(
			this.#storage.sql.exec<SqlRepartitionRow>(
				`${REPARTITION_SELECT} WHERE r.state IN ('queued', 'planned', 'copying', 'cutover')
				  ORDER BY (r.kind = 'key_promotion'), r.seq LIMIT 1`,
			),
		);
		return row && toRepartitionRow(row);
	}

	/** The count of key promotions that have not reached `completed`. */
	countUnfinishedPromotions(): number {
		return this.#storage.sql
			.exec<{
				n: number;
			}>(
				`SELECT COUNT(*) AS n FROM fokos_repartitions WHERE kind = 'key_promotion' AND state IN ('queued', 'planned', 'copying', 'cutover')`,
			)
			.one().n;
	}

	/** The origin and the copy method of the promotion `id`. */
	originAndCopy(id: string): Pick<RepartitionStatusRow, "origin" | "copy"> {
		const { origin, copy } = this.#queryStatusRows(`r.id = ?1`, [id])[0];
		return { origin, copy };
	}

	/** Records that the targets of the repartition copy by snapshot, for the status reads. */
	setSnapshotCopy(id: string): void {
		this.#storage.sql.exec(
			`UPDATE fokos_repartitions SET debug_info = jsonb_set(COALESCE(debug_info, jsonb('{}')), '$.copy', 'snapshot') WHERE id = ?`,
			id,
		);
	}

	/** True while any key promotion has not reached `completed`. It blocks a hash split. */
	hasUnfinishedPromotion(): boolean {
		return (
			this.#storage.sql
				.exec(
					`SELECT 1 FROM fokos_repartitions
					  WHERE kind = 'key_promotion' AND state IN ('queued', 'planned', 'copying', 'cutover') LIMIT 1`,
				)
				.toArray().length > 0
		);
	}

	setRepartitionState(id: string, state: RepartitionState, stamps?: { cutoverAt?: number; completedAt?: number }): void {
		this.#storage.sql.exec(
			`UPDATE fokos_repartitions
			    SET state = ?2,
			        cutover_at = COALESCE(?3, cutover_at),
			        completed_at = COALESCE(?4, completed_at)
			  WHERE id = ?1`,
			id,
			state,
			stamps?.cutoverAt ?? null,
			stamps?.completedAt ?? null,
		);
		this.#memoryCopies().copying = undefined;
	}

	setRepartitionAttempt(id: string, attempts: number, nextAttemptAt: number): void {
		this.#storage.sql.exec(`UPDATE fokos_repartitions SET attempts = ?2, next_attempt_at = ?3 WHERE id = ?1`, id, attempts, nextAttemptAt);
	}

	/**
	 * Recomputes the deadline of a row's next source step from its targets: the earliest deadline of a
	 * target that still needs a call, or `now` when no target does and a state step remains.
	 */
	refreshRepartitionDue(id: string, now: number): void {
		this.#storage.sql.exec(
			`UPDATE fokos_repartitions
			    SET next_attempt_at = COALESCE(
			        (SELECT MIN(t.next_attempt_at) FROM fokos_repartition_targets t
			          WHERE t.repartition_id = fokos_repartitions.id
			            AND ((fokos_repartitions.state = 'planned' AND t.initialization != 'initialized')
			              OR (fokos_repartitions.state = 'copying' AND ${COPY_NEEDS_CALL})
			              OR (fokos_repartitions.state = 'cutover' AND t.start_notified = 0))),
			        ?2)
			  WHERE id = ?1`,
			id,
			now,
		);
	}

	/** The earliest due repartition that has a source step. Ordered so a failed row falls behind another. */
	selectDueRepartition(now: number): RepartitionRow | undefined {
		const row = tryOne(
			this.#storage.sql.exec<SqlRepartitionRow>(
				`${REPARTITION_SELECT} WHERE ${REPARTITION_HAS_STEP} AND r.next_attempt_at <= ?1 ORDER BY r.next_attempt_at, r.seq LIMIT 1`,
				now,
			),
		);
		return row && toRepartitionRow(row);
	}

	/** The earliest deadline of any repartition that has a source step, now or later. */
	earliestRepartitionDeadline(): number | null {
		return one(
			this.#storage.sql.exec<{
				deadline: number | null;
			}>(`SELECT MIN(r.next_attempt_at) AS deadline FROM fokos_repartitions r WHERE ${REPARTITION_HAS_STEP}`),
		).deadline;
	}

	/**
	 * The earliest repartition whose source cleanup is still pending, of any kind. A split reclaims no
	 * item rows, so its step reports itself done at once and the caller needs no branch on the kind.
	 */
	selectDueCleanup(now: number): RepartitionRow | undefined {
		const row = tryOne(
			this.#storage.sql.exec<SqlRepartitionRow>(
				`${REPARTITION_SELECT} WHERE r.state = 'completed' AND r.next_attempt_at <= ?1 ORDER BY r.next_attempt_at, r.seq LIMIT 1`,
				now,
			),
		);
		return row && toRepartitionRow(row);
	}

	earliestCleanupDeadline(): number | null {
		return one(
			this.#storage.sql.exec<{ deadline: number | null }>(
				`SELECT MIN(next_attempt_at) AS deadline FROM fokos_repartitions WHERE state = 'completed'`,
			),
		).deadline;
	}

	// ─── fokos_repartition_targets ──────────────────────────────────────────

	insertRepartitionTarget(target: {
		repartitionId: string;
		/** The parent repartition's kind. It fixes the slice kind, which the target row does not store. */
		kind: RepartitionKind;
		partitionId: string;
		targetIndex: number;
		slice: RepartitionSlice;
		initialization?: TargetInitialization;
		startNotified?: boolean;
		acknowledged?: boolean;
		nextAttemptAt: number;
	}): void {
		const s = target.slice;
		invariant(
			s.kind === SLICE_KIND_OF[target.kind],
			`fokos/sharding-store.insertRepartitionTarget: a ${target.kind} takes a ${SLICE_KIND_OF[target.kind]} slice, got ${s.kind}`,
		);
		this.#storage.sql.exec(
			`INSERT INTO fokos_repartition_targets
			   (repartition_id, target_index, initialization, start_notified, acknowledged, attempts, next_attempt_at,
			    slice_child_idx, partition_id, slice_routing_hash, slice_start_hk, slice_start_sk, slice_end_hk, slice_end_sk)
			 VALUES (?1, ?2, ?3, ?4, ?5, 0, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)`,
			target.repartitionId,
			target.targetIndex,
			target.initialization ?? "pending",
			target.startNotified ? 1 : 0,
			target.acknowledged ? 1 : 0,
			target.nextAttemptAt,
			s.kind === "hash_child" ? s.childIndex : null,
			target.partitionId,
			s.kind === "hash_child" ? null : s.routingHash,
			s.kind === "range" && s.start ? s.start.hk : null,
			s.kind === "range" && s.start ? s.start.sk : null,
			s.kind === "range" && s.end ? s.end.hk : null,
			s.kind === "range" && s.end ? s.end.sk : null,
		);
	}

	/**
	 * Every target of a repartition, in `target_index` order — the order range children tile their
	 * interval. `kind` comes from the repartition row, which every caller reads first; it is what names
	 * the slice kind, because the target rows do not store it.
	 */
	listRepartitionTargets(repartitionId: string, kind: RepartitionKind): RepartitionTargetRow[] {
		return this.#storage.sql
			.exec<SqlTargetRow>(`${TARGET_SELECT} WHERE repartition_id = ? ORDER BY target_index`, repartitionId)
			.toArray()
			.map((row) => toTargetRow(row, kind));
	}

	getRepartitionTarget(repartitionId: string, partitionId: string, kind: RepartitionKind): RepartitionTargetRow | undefined {
		const row = tryOne(
			this.#storage.sql.exec<SqlTargetRow>(`${TARGET_SELECT} WHERE repartition_id = ?1 AND partition_id = ?2`, repartitionId, partitionId),
		);
		return row && toTargetRow(row, kind);
	}

	/**
	 * The due targets of one step, at most `limit` of them. `init` selects the targets that still need
	 * an `init` action; `copy` selects the ones whose snapshot copy still needs a `fork` action; `start`
	 * selects the ones that still need a start notification.
	 */
	selectDueTargets(
		repartitionId: string,
		kind: RepartitionKind,
		phase: "init" | "copy" | "start",
		now: number,
		limit: number,
	): RepartitionTargetRow[] {
		const cond = phase === "init" ? `initialization != 'initialized'` : phase === "copy" ? COPY_NEEDS_CALL : `start_notified = 0`;
		return this.#storage.sql
			.exec<SqlTargetRow>(
				`${TARGET_SELECT} WHERE repartition_id = ?1 AND ${cond} AND next_attempt_at <= ?2 ORDER BY next_attempt_at, target_index LIMIT ?3`,
				repartitionId,
				now,
				limit,
			)
			.toArray()
			.map((row) => toTargetRow(row, kind));
	}

	setTargetInitialization(
		repartitionId: string,
		partitionId: string,
		initialization: TargetInitialization,
		attempts: number,
		nextAttemptAt: number,
	): void {
		this.#storage.sql.exec(
			`UPDATE fokos_repartition_targets SET initialization = ?3, attempts = ?4, next_attempt_at = ?5
			  WHERE repartition_id = ?1 AND partition_id = ?2`,
			repartitionId,
			partitionId,
			initialization,
			attempts,
			nextAttemptAt,
		);
	}

	setTargetAttempt(repartitionId: string, partitionId: string, attempts: number, nextAttemptAt: number): void {
		this.#storage.sql.exec(
			`UPDATE fokos_repartition_targets SET attempts = ?3, next_attempt_at = ?4 WHERE repartition_id = ?1 AND partition_id = ?2`,
			repartitionId,
			partitionId,
			attempts,
			nextAttemptAt,
		);
	}

	/** The snapshot copy of each target, by its partition ID. */
	targetCopyStates(repartitionId: string): Map<string, FokosTargetCopyState> {
		const rows = this.#storage.sql.exec<{ partition_id: string; copy_state: FokosTargetCopyState }>(
			`SELECT partition_id, copy_state FROM fokos_repartition_targets WHERE repartition_id = ?`,
			repartitionId,
		);
		return new Map([...rows].map((r) => [r.partition_id, r.copy_state]));
	}

	/** Records the snapshot copy of a target. `ready` and `pages` do not change, so a late answer cannot replace them. */
	setTargetCopyState(repartitionId: string, partitionId: string, copyState: FokosTargetCopyState): void {
		this.#storage.sql.exec(
			`UPDATE fokos_repartition_targets SET copy_state = ?3 WHERE repartition_id = ?1 AND partition_id = ?2 AND copy_state NOT IN ('ready', 'pages')`,
			repartitionId,
			partitionId,
			copyState,
		);
	}

	/** Moves each target that has no restore yet to the page copy. */
	useTargetPages(repartitionId: string): void {
		this.#storage.sql.exec(
			`UPDATE fokos_repartition_targets SET copy_state = 'pages' WHERE repartition_id = ? AND copy_state = 'none'`,
			repartitionId,
		);
	}

	/** Makes the next call of each target due at `now`. */
	resetTargetAttempts(repartitionId: string, now: number): void {
		this.#storage.sql.exec(
			`UPDATE fokos_repartition_targets SET attempts = 0, next_attempt_at = ?2 WHERE repartition_id = ?1`,
			repartitionId,
			now,
		);
	}

	setTargetStartNotified(repartitionId: string, partitionId: string, nextAttemptAt: number): void {
		this.#storage.sql.exec(
			`UPDATE fokos_repartition_targets SET start_notified = 1, attempts = 0, next_attempt_at = ?3
			  WHERE repartition_id = ?1 AND partition_id = ?2`,
			repartitionId,
			partitionId,
			nextAttemptAt,
		);
	}

	/** Records one target's acknowledgement. Returns false when it had already acknowledged. */
	setTargetAcknowledged(repartitionId: string, partitionId: string): boolean {
		const res = this.#storage.sql.exec(
			`UPDATE fokos_repartition_targets SET acknowledged = 1 WHERE repartition_id = ?1 AND partition_id = ?2 AND acknowledged = 0`,
			repartitionId,
			partitionId,
		);
		return res.rowsWritten > 0;
	}

	countRepartitionTargets(repartitionId: string): RepartitionTargetCounts {
		const row = this.#storage.sql
			.exec<{ total: number; initialized: number; start_notified: number; acknowledged: number }>(
				`SELECT COUNT(*) AS total,
				        SUM(initialization = 'initialized') AS initialized,
				        SUM(start_notified) AS start_notified,
				        SUM(acknowledged) AS acknowledged
				   FROM fokos_repartition_targets WHERE repartition_id = ?`,
				repartitionId,
			)
			.one();
		return {
			total: row.total,
			initialized: row.initialized ?? 0,
			startNotified: row.start_notified ?? 0,
			acknowledged: row.acknowledged ?? 0,
		};
	}

	// ─── fokos_route_overrides ──────────────────────────────────────────────

	/** False when this partition holds no route override, so a lookup of one routingHash can skip its read. */
	#anyRouteOverride(): boolean {
		let maybeHasOverride = mayHaveRouteOverrides.get(this.#storage);
		if (maybeHasOverride === undefined) {
			maybeHasOverride = this.#storage.sql.exec(`SELECT 1 FROM fokos_route_overrides LIMIT 1`).toArray().length > 0;
			mayHaveRouteOverrides.set(this.#storage, maybeHasOverride);
		}
		return maybeHasOverride;
	}

	insertRouteOverride(routingHash: RoutingHash, repartitionId: string): void {
		mayHaveRouteOverrides.set(this.#storage, true);
		this.#storage.sql.exec(
			`INSERT OR IGNORE INTO fokos_route_overrides (routing_hash, repartition_id) VALUES (?, ?)`,
			routingHash,
			repartitionId,
		);
	}

	/**
	 * The routing answer for one routingHash: the promotion that owns it and how far that promotion
	 * has got. One indexed join on the hot point-read path.
	 */
	routeOverrideFor(routingHash: RoutingHash): { repartitionId: string; state: RepartitionState } | undefined {
		if (!this.#anyRouteOverride()) {
			return undefined;
		}
		const row = tryOne(
			this.#storage.sql.exec<{ repartition_id: string; state: RepartitionState }>(
				`SELECT o.repartition_id, r.state FROM fokos_route_overrides o
				   JOIN fokos_repartitions r ON r.id = o.repartition_id
				  WHERE o.routing_hash = ?`,
				routingHash,
			),
		);
		return row && { repartitionId: row.repartition_id, state: row.state };
	}

	hasRouteOverride(routingHash: RoutingHash): boolean {
		if (!this.#anyRouteOverride()) {
			return false;
		}
		return this.#storage.sql.exec(`SELECT 1 FROM fokos_route_overrides WHERE routing_hash = ? LIMIT 1`, routingHash).toArray().length > 0;
	}

	/**
	 * A terminal override is one whose promotion reached `completed` or `cleaned`. A hash split exports
	 * exactly these to its children and excludes exactly their routingHashes from the item stream.
	 */
	hasTerminalRouteOverride(routingHash: RoutingHash): boolean {
		if (!this.#anyRouteOverride()) {
			return false;
		}
		return (
			this.#storage.sql
				.exec(
					`SELECT 1 FROM fokos_route_overrides o JOIN fokos_repartitions r ON r.id = o.repartition_id
					  WHERE o.routing_hash = ? AND r.state IN ('completed', 'cleaned') LIMIT 1`,
					routingHash,
				)
				.toArray().length > 0
		);
	}

	/**
	 * The first routingHash in `[start, end)` whose promotion has cut over: `cutover`, `completed`, or
	 * `cleaned`. A null `end` has no upper bound. One seek on the primary key of the overrides.
	 */
	firstCutOverRouteOverride(start: RoutingHash, end: RoutingHash | null): RoutingHash | null {
		if (!this.#anyRouteOverride()) {
			return null;
		}
		const row = tryOne(
			this.#storage.sql.exec<{ routing_hash: ArrayBuffer }>(
				`SELECT o.routing_hash FROM fokos_route_overrides o JOIN fokos_repartitions r ON r.id = o.repartition_id
				  WHERE o.routing_hash >= ?1 ${end === null ? "" : "AND o.routing_hash < ?2"}
				    AND r.state IN ('cutover', 'completed', 'cleaned') ORDER BY o.routing_hash LIMIT 1`,
				...(end === null ? [start] : [start, end]),
			),
		);
		return row ? asRoutingHash(fromSqlBytes(row.routing_hash)) : null;
	}

	/**
	 * Pages the terminal overrides in the routingHash interval `[start, end)`, in `routing_hash` order,
	 * strictly after `cursor`. A null `end` has no upper bound. The primary key seeks to the first row
	 * of the interval, so the overrides outside it cost no row read.
	 */
	queryTerminalRouteOverridesPage(
		cursor: PromotedKeyCursor | null,
		limit: number,
		start: RoutingHash,
		end: RoutingHash | null,
	): { routingHash: RoutingHash }[] {
		const params: unknown[] = [limit, cursor ? cursor.routingHash : start];
		const lower = cursor ? `o.routing_hash > ?2` : `o.routing_hash >= ?2`;
		let upper = ``;
		if (end !== null) {
			params.push(end);
			upper = `AND o.routing_hash < ?3`;
		}
		return this.#storage.sql
			.exec<{ routing_hash: ArrayBuffer }>(
				`SELECT o.routing_hash FROM fokos_route_overrides o JOIN fokos_repartitions r ON r.id = o.repartition_id
				  WHERE ${lower} ${upper} AND r.state IN ('completed', 'cleaned') ORDER BY o.routing_hash LIMIT ?1`,
				...params,
			)
			.toArray()
			.map((r) => ({ routingHash: asRoutingHash(fromSqlBytes(r.routing_hash)) }));
	}

	// ─── repartition status view ────────────────────────────────────────────

	/**
	 * The split of this partition with its targets in `target_index` order, or one row with
	 * `target_index` −1 before the split has targets. Empty when the partition has no split.
	 */
	querySplitStatusRows(): RepartitionStatusRow[] {
		return this.#queryStatusRows(`r.kind IN ('hash_split', 'range_split') ORDER BY t.target_index`, []);
	}

	/**
	 * One page of the key promotions in `seq` order, strictly after `afterSeq`. The seek on
	 * `idx_fokos_repartitions_seq` gives the order, so SQLite stops after `limit` rows and does no sort.
	 * A promotion has at most one target, so each row is one promotion.
	 */
	queryPromotionStatusPage(afterSeq: number | null, limit: number): RepartitionStatusRow[] {
		return this.#queryStatusRows(`r.kind = 'key_promotion' AND r.seq > ?1 ORDER BY r.seq LIMIT ?2`, [afterSeq ?? -1, limit]);
	}

	#queryStatusRows(whereAndOrder: string, params: unknown[]): RepartitionStatusRow[] {
		return this.#storage.sql
			.exec<{
				id: string;
				seq: number;
				kind: RepartitionKind;
				state: RepartitionState;
				routing_hash: ArrayBuffer | null;
				queued_at: number;
				debug_info: string | null;
				target_index: number | null;
				partition_id: string | null;
				initialization: TargetInitialization | null;
				copy_state: FokosTargetCopyState | null;
				acknowledged: number | null;
			}>(
				`SELECT r.id, r.seq, r.kind, r.state, r.routing_hash, r.queued_at, json(r.debug_info) AS debug_info, t.target_index,
				        t.partition_id, t.initialization, t.copy_state, t.acknowledged
				   FROM fokos_repartitions r
				   LEFT JOIN fokos_repartition_targets t ON t.repartition_id = r.id
				  WHERE ${whereAndOrder}`,
				...params,
			)
			.toArray()
			.map((r) => {
				const info = debugInfoOf(r.debug_info);
				return {
					id: r.id,
					seq: r.seq,
					kind: r.kind,
					state: r.state,
					routingHash: r.routing_hash === null ? null : asRoutingHash(fromSqlBytes(r.routing_hash)),
					targetIndex: r.target_index ?? -1,
					partitionId: r.partition_id,
					initialization: r.initialization,
					copyState: r.copy_state,
					acknowledged: r.acknowledged === 1,
					queuedAt: r.queued_at,
					origin: info.origin ?? "auto",
					copy: r.state === "queued" ? null : (info.copy ?? "pages"),
				};
			});
	}

	// ─── fokos_admin_outbox ─────────────────────────────────────────────────

	/** Adds one event to the admin outbox. A repeated event changes nothing. `eventJson` is JSON text. */
	insertAdminOutbox(eventType: string, id: string, eventJson: string, nextAt: number): void {
		this.#storage.sql.exec(
			`INSERT OR IGNORE INTO fokos_admin_outbox (event_type, id, event, next_at) VALUES (?1, ?2, jsonb(?3), ?4)`,
			eventType,
			id,
			eventJson,
			nextAt,
		);
	}

	/** The due outbox rows in `next_at` order, at most `limit`. `event` is JSON text. */
	selectDueAdminOutbox(now: number, limit: number): AdminOutboxRow[] {
		const rows: AdminOutboxRow[] = [];
		for (const r of this.#storage.sql.exec<{ event_type: string; id: string; event: string; attempt: number }>(
			`SELECT event_type, id, json(event) AS event, attempt FROM fokos_admin_outbox
			  WHERE next_at <= ?1 ORDER BY next_at LIMIT ?2`,
			now,
			limit,
		)) {
			rows.push({ eventType: r.event_type, id: r.id, eventJson: r.event, attempt: r.attempt });
		}
		return rows;
	}

	deleteAdminOutbox(eventType: string, id: string, eventJson: string): void {
		this.#storage.sql.exec(
			`DELETE FROM fokos_admin_outbox WHERE event_type = ?1 AND id = ?2 AND json(event) = ?3`,
			eventType,
			id,
			eventJson,
		);
	}

	deleteAllAdminOutbox(): void {
		this.#storage.sql.exec(`DELETE FROM fokos_admin_outbox`);
	}

	setAdminOutboxAttempt(eventType: string, id: string, attempt: number, nextAt: number, eventJson: string): boolean {
		return (
			this.#storage.sql.exec(
				`UPDATE fokos_admin_outbox SET attempt = ?3, next_at = ?4
				  WHERE event_type = ?1 AND id = ?2 AND attempt = ?3 - 1 AND json(event) = ?5`,
				eventType,
				id,
				attempt,
				nextAt,
				eventJson,
			).rowsWritten > 0
		);
	}

	/** The lowest `next_at` of the outbox, or null when it is empty. */
	earliestAdminOutboxDeadline(): number | null {
		return one(this.#storage.sql.exec<{ deadline: number | null }>(`SELECT MIN(next_at) AS deadline FROM fokos_admin_outbox`)).deadline;
	}

	// ─── fokos_range_hierarchy ──────────────────────────────────────────────

	/**
	 * Learns one range boundary, or refreshes its eviction stamp when it is already known and older
	 * than `refreshMs`. Every forwarded request learns the boundaries of the partition that answered, so
	 * an unconditional refresh would be one write per forward; `refreshMs` keeps a hot row at two seeks
	 * and no write. Every row is written under the routingHash it describes, so a hash partition
	 * can hold the boundaries of many promoted routingHashes in one table.
	 *
	 * The table is bounded by `rangeHierarchyMaxRows`.
	 * A partition's own ancestors are in its identity, so eviction cannot change its route evidence;
	 * a lost row costs one more hop on a later request.
	 */
	learnRangeBoundary(
		routingHash: RoutingHash,
		startBoundary: FokosCompositeKey | null,
		endBoundary: FokosCompositeKey | null,
		depth: number,
		refreshMs: number,
		now: number,
	): void {
		const [startHk, startSk] = boundaryColumns(startBoundary);
		const [endHk, endSk] = boundaryColumns(endBoundary);
		const inserted =
			this.#storage.sql.exec(
				`INSERT INTO fokos_range_hierarchy (routing_hash, depth, start_hk, start_sk, end_hk, end_sk, learned_at)
				 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
				 ON CONFLICT (routing_hash, depth, start_hk, start_sk) DO NOTHING`,
				routingHash,
				depth,
				startHk,
				startSk,
				endHk,
				endSk,
				now,
			).rowsWritten > 0;
		// Only an insert can grow the table, so a refresh does not count the rows.
		if (!inserted) {
			this.#storage.sql.exec(
				`UPDATE fokos_range_hierarchy SET learned_at = ?5
				  WHERE routing_hash = ?1 AND depth = ?2 AND start_hk = ?3 AND start_sk = ?4 AND learned_at < ?5 - ?6`,
				routingHash,
				depth,
				startHk,
				startSk,
				now,
				refreshMs,
			);
			return;
		}

		// An insert that takes the count above the bound evicts the rows with the
		// oldest `learned_at`, deepest first, down to 90 % of the bound. One count and one sort of the table
		// then serve the next tenth of the bound in inserts.
		const maxRows = this.#rangeHierarchyMaxRows();
		invariant(maxRows >= 1, "fokos/sharding-store: rangeHierarchyMaxRows must be at least 1");
		// The first insert of this isolate counts the rows, and the count includes the new row.
		const knownInMem = rangeHierarchyRows.get(this.#storage);
		const rows = knownInMem === undefined ? this.countRangeHierarchyRows() : knownInMem + 1;
		if (rows <= maxRows) {
			rangeHierarchyRows.set(this.#storage, rows);
			return;
		}
		const exact = knownInMem === undefined ? rows : this.countRangeHierarchyRows();
		const excess = exact - (maxRows - Math.floor(maxRows / 10));
		if (excess > 0) {
			this.#storage.sql.exec(
				`DELETE FROM fokos_range_hierarchy WHERE (routing_hash, depth, start_hk, start_sk) IN (
				     SELECT routing_hash, depth, start_hk, start_sk FROM fokos_range_hierarchy ORDER BY learned_at, depth DESC LIMIT ?1)`,
				excess,
			);
		}
		rangeHierarchyRows.set(this.#storage, exact - Math.max(excess, 0));
	}

	/** The exact number of learned rows. It reads the whole table. */
	countRangeHierarchyRows(): number {
		return one(this.#storage.sql.exec<{ n: number }>(`SELECT COUNT(*) AS n FROM fokos_range_hierarchy`)).n;
	}

	/** Every learned slice of one routingHash, so the frontier planner can overlay them on its base cover. */
	listLearnedRangeSlices(routingHash: RoutingHash): LearnedRangeSlice[] {
		return this.#storage.sql
			.exec<{ depth: number; start_hk: ArrayBuffer; start_sk: ArrayBuffer; end_hk: ArrayBuffer; end_sk: ArrayBuffer }>(
				`SELECT depth, start_hk, start_sk, end_hk, end_sk FROM fokos_range_hierarchy
				  WHERE routing_hash = ? ORDER BY depth, start_hk, start_sk`,
				routingHash,
			)
			.toArray()
			.map((row) => ({
				depth: row.depth,
				startBoundary: boundaryOf(row.start_hk, row.start_sk),
				endBoundary: boundaryOf(row.end_hk, row.end_sk),
			}));
	}

	/** Forgets one learned slice, after the partition it names answered that it does not exist. */
	deleteLearnedRangeSlice(routingHash: RoutingHash, slice: LearnedRangeSlice): void {
		const [startHk, startSk] = boundaryColumns(slice.startBoundary);
		const deleted = this.#storage.sql
			.exec(
				`DELETE FROM fokos_range_hierarchy WHERE routing_hash = ?1 AND depth = ?2 AND start_hk = ?3 AND start_sk = ?4 RETURNING 1`,
				routingHash,
				slice.depth,
				startHk,
				startSk,
			)
			.toArray().length;
		const known = rangeHierarchyRows.get(this.#storage);
		if (known !== undefined && deleted > 0) {
			rangeHierarchyRows.set(this.#storage, known - deleted);
		}
	}

	/**
	 * Returns the deepest learned range slice of `routingHash` that contains `key`, or `null` when
	 * nothing is known that covers it. Used to skip intermediate range router hops: the returned
	 * `[startBoundary, endBoundary)` slice resolves deterministically to a DO.
	 */
	findDeepestKnownRangeSlice(routingHash: RoutingHash, key: FokosCompositeKey): LearnedRangeSlice | null {
		const deepest = tryOne(
			this.#storage.sql.exec<{ depth: number }>(
				`SELECT depth FROM fokos_range_hierarchy WHERE routing_hash = ? ORDER BY depth DESC LIMIT 1`,
				routingHash,
			),
		);
		if (!deepest) {
			return null;
		}

		// The slices of one depth do not overlap. Thus at each depth, only the slice with the largest
		// start at or before the key can contain it, and one primary-key seek finds that slice. The
		// unbounded start `(x'', x'')` is the minimum, so it is at or before each key. The end test is
		// outside the seek, so a seek reads at most one row, and the unbounded end `x''` passes it.
		// Learned depths start at 1, because the range root is never stored. If rows of one depth
		// overlap, the result can only be a shallower slice, which is safe: it costs one more forward.
		for (let depth = deepest.depth; depth >= 1; depth--) {
			const row = tryOne(
				this.#storage.sql.exec<{ start_hk: ArrayBuffer; start_sk: ArrayBuffer; end_hk: ArrayBuffer; end_sk: ArrayBuffer }>(
					`SELECT start_hk, start_sk, end_hk, end_sk FROM (
					     SELECT start_hk, start_sk, end_hk, end_sk
					     FROM fokos_range_hierarchy
					     WHERE routing_hash = ?1 AND depth = ?2 AND (start_hk, start_sk) <= (?3, ?4)
					     ORDER BY start_hk DESC, start_sk DESC
					     LIMIT 1)
					 WHERE end_hk = x'' OR (end_hk, end_sk) > (?3, ?4)`,
					routingHash,
					depth,
					key.hk,
					key.sk,
				),
			);
			if (row) {
				return { depth, startBoundary: boundaryOf(row.start_hk, row.start_sk), endBoundary: boundaryOf(row.end_hk, row.end_sk) };
			}
		}
		return null;
	}
}
