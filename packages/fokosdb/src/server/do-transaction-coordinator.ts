import { itemSpan } from "../sharding/storage-position.js";
import { systemPlatform, type FokosPlatform } from "../shared/platform.js";
import { DurableObject } from "cloudflare:workers";
import { SQLSchemaMigration, SQLSchemaMigrations } from "durable-utils/sql-migrations";
import { fokosDBRoutingHashSeedResolverOf, partitionShardGroupOfCoordinator } from "../shared/partition-context.js";
import type { FokosDBPolicy, FokosDBRouteContext, FokosDBTableConfig } from "../protocol/fokosdb/policy.js";
import { KeyCodec } from "../sharding/key-codec.js";
import type { KeyBytes, RoutingHash } from "../protocol/sharding/keys.js";
import { PartitionIdHelper } from "../sharding/partition-id.js";
import { asRoutingHash, maxHashDepth, type RoutingHashSeedResolver } from "../sharding/hash-primitives.js";
import { FokosShardingRuntime } from "../sharding/runtime.js";
import { checkProtocolLevel } from "../sharding/protocol-level.js";
import { INIT_RETRY_ALARM_MS } from "../sharding/scheduler.js";
import type { FokosMigrationPageBudget, FokosRuntimeConfigOverrides } from "../sharding/runtime-config.js";
import type {
	FokosLifecycle,
	FokosOperations,
	FokosSpan,
	FokosPublicRouting,
	FokosShardingHooks,
	FokosStorageInterval,
	RouteKey,
} from "../sharding/runtime-types.js";
import type { FokosEnvelope } from "../protocol/sharding/envelope.js";
import type { FokosShardingRpc, MigrationForkHost } from "../sharding/repartition-types.js";
import type { FokosShardingAction, FokosShardingActions } from "../protocol/sharding/control.js";
import { SHARDING_INTERNAL_CODES, SHARDING_ROUTING_CODES, SHARDING_UNAVAILABLE_CODES } from "../sharding/errors.js";
import { FokosShardingClient, dropCallCost, type FokosRetryPolicy } from "../sharding/client.js";
import type { PartitionOps } from "./do-partition.js";
import { DATA_KINDS, type DataKind } from "../protocol/fokosdb/items.js";
import { answerMeta, PartitionMetaJoin } from "../shared/partition-meta.js";
import {
	COORDINATOR_REF_VERSION,
	type CoordinatorOperationResultEncoded,
	type CoordinatorRef,
	type InitiateWriteRequest,
	type InitiateWriteResponseEncoded,
	type ParticipantOperationResultEncoded,
	type ParticipantsMeta,
	type PrepareOutcome,
	type PrepareResponse,
	type RecoverTransactionRequest,
	type RecoverTransactionResult,
	type RejectionReasonEncoded,
	type TCState,
	type TransactionItem,
	type TransactionItemKey,
	type TransactionPartitionsAnswer,
	type TransactWriteOperationResultEncoded,
} from "../protocol/fokosdb/transactions.js";
import { partitionStubByName, txCoordinatorStubByName } from "../shared/do-stubs.js";
import type { AnyDurableObjectNamespace, FokosNamespaceRequest, FokosNamespaceResolver } from "../shared/namespaces.js";
import { hostNamespaceResolver } from "./host-namespaces.js";
import { topologyCacheFor } from "../shared/topology-hooks.js";
import { TopologyCacheMemo } from "./topology-cache-memo.js";
import { adminOutboxFor } from "./admin-outbox.js";
import {
	FokosError,
	FokosInternalError,
	FokosTransactionPendingError,
	FokosUnavailableError,
	FokosUnprocessableError,
	FokosValidationError,
	INTERNAL_CODES,
	TRANSACTION_PENDING_CODES,
	UNAVAILABLE_CODES,
	VALIDATION_CODES,
} from "../shared/errors.js";
import type { FokosErrorWire } from "../protocol/sharding/errors.js";
import invariant from "../shared/invariant.js";
import { parseWithBytes, stringifyWithBytes } from "../shared/json-bytes.js";
import { exists, one, tryOne } from "../shared/sql-cursor.js";
import { hashTransactionOperations } from "../shared/transaction-idempotency.js";
import { unexpectedTransactionStateError, withExpressionErrors } from "../shared/errors-operations.js";
import {
	ADMISSION_MARGIN,
	applyImageCap,
	decodeItemKeys,
	DEFAULT_LIMITS,
	encodeHashKey,
	IDEMPOTENCY_WINDOW_MS,
	MAX_CONDITION_CHECK_IMAGE_BYTES_PER_TX,
	nextRecoveryAt,
	wireBytes,
	txOrderTimestampNow,
} from "../shared/transaction-limits.js";
import {
	maxPreparingHoldMs,
	resolveCoordinatorConfig,
	type ParticipantRetryConfig,
	type TransactionCoordinatorDOConfig,
	type TransactionCoordinatorDOConfigOverrides,
} from "./host-config.js";
import type { ConditionExpression, UpdateExpression } from "../protocol/fokosdb/expressions.js";
import { parseJSONTrusted } from "../shared/tsutils.js";
import { WORKERS_RPC_MAX_BYTES } from "../sharding/rpc-limits.js";
import type { CoordinatorMethods, CoordinatorOps } from "../protocol/fokosdb/operations.js";
import { FOKOS_PROTOCOL_LEVEL, type FokosProtocolField } from "../protocol/sharding/level.js";
import type {
	FokosInspectRequest,
	FokosInspectResponse,
	FokosInspectSection,
	FokosInspectTransaction,
} from "../protocol/fokosdb/inspect.js";
import {
	capViolations,
	encodeInspectCursor,
	INSPECT_PAGE_BYTES,
	inspectInvalid,
	parseInspectRequest,
	type InspectCursor,
	type InspectTransactionPosition,
} from "../shared/inspect.js";

const encoder = new TextEncoder();

type TcStateRow = {
	transaction_id: string;
	idempotency_token: string;
	state: TCState;
	transaction_ts: number;
	created_at: number;
	completed_at: number | null;
	/** The earliest time at which the `tx_recovery` job drives the transaction. NULL once it is complete. */
	next_recovery_at: number | null;
	/**
	 * The first chunk of the `stringifyWithBytes` text of the per-operation outcome array
	 * (TransactWriteOperationResultEncoded[]), ordered by request opIndex. `tc_result_chunks` holds the
	 * later chunks (`chunkResults`), and the text is JSON only after a reader joins all chunks in order.
	 * Stores outcome codes, reasons (keys only), and itemOmitted markers. Item images are omitted and
	 * stored in tc_results.
	 */
	results_json: string | null;
	/**
	 * Fingerprint of the operation set in request order.
	 * Detects token reuse across different operations and prevents mismatched replays.
	 */
	operations_hash: string;
	/** The image cap of this transaction (`transactionImageCap`). */
	image_cap_bytes: number;
	/** The bytes of the images in tc_results while the transaction is PREPARING (`storePrepareAnswer`). */
	image_bytes_stored: number;
	/** The JSON text of the `ParticipantGroups` of the transaction (`parseParticipantGroups`). */
	participant_groups_json: string;
};

type TcParticipantRow = {
	transaction_id: string;
	/** The index of the participant in its transaction, from 0. `tc_items` and `tc_answer_chunks` refer to it. */
	participant_idx: number;
	/** The index of the group of the participant in `participant_groups_json`. */
	group_idx: number;
	/** The partition ID of the participant. `participantContext` builds its route context from it. */
	partition_id: string;
	prepare_outcome: string | null;
	commit_outcome: string | null;
	cancel_outcome: string | null;
	/**
	 * The first chunk of the `stringifyWithBytes` text of the results of a rejected prepare answer, with item
	 * images stripped. `tc_answer_chunks` holds the later chunks (`chunkResults`), and the text is JSON
	 * only after a reader joins all chunks in order. Retains opIndex, rejection reason
	 * (keys only), and imageBytes for coordinator capping. NULL for an accepted participant, and NULL
	 * in a migration page of a transaction past its prepare, because only the prepare reads it.
	 */
	answer_json: string | null;
	/** The FokosErrorWire of a prepare that threw after its retries, read only while prepare_outcome is NULL. */
	error_json: string | null;
};

/** One participant of the prepare fan-out: the partition and the items of the transaction it owns. */
type PrepareParticipant = {
	index: number;
	context: FokosDBRouteContext;
	items: TransactionItem[];
};

/**
 * The shape of the partition tree of one participant table: the values of its route context that the
 * coordinator cannot get from its own identity. The entry holds no name: the entry is for the table
 * that this coordinator serves, so the coordinator computes the shard group from its own shard group.
 */
type ParticipantGroup = { rootTreesN: number; hashSplitN: number };

/** The participant groups of a transaction, as `tc_state.participant_groups_json` stores them. */
type ParticipantGroups = { v: 1; g: ParticipantGroup[] };

const PARTICIPANT_GROUPS_VERSION = 1;

/** One answer of a participant, as the partition client returns it. */
type ParticipantAnswer<T extends TransactionPartitionsAnswer> = { value: T; routing: FokosPublicRouting };

/**
 * The partitions that answered the participant RPCs of one request to the coordinator, joined into the
 * `meta` of the answer of that request. The coordinator stores none of it, so a replay that sends no
 * RPC lists no partition.
 */
class RequestPartitions {
	readonly #join = new PartitionMetaJoin();
	#forwardCount = 0;
	/** The index in the join of the partition that rejected each operation, by `opIndex`. */
	readonly #rejectedBy = new Map<number, number>();

	/** Adds the entries of one answer, and returns the index of each entry in the join. */
	add(answer: ParticipantAnswer<TransactionPartitionsAnswer>): number[] {
		const { forwardCount, partitions } = answerMeta(answer.value.partitions, answer.routing);
		this.#forwardCount += forwardCount;
		return partitions.map((entry) => this.#join.add(entry));
	}

	/**
	 * Adds a prepare answer. The stored prepare answers give the results of a cancel, so only a stored
	 * answer gives its rejected results an index.
	 */
	addPrepare(answer: ParticipantAnswer<PrepareResponse>, stored: boolean): void {
		const indexes = this.add(answer);
		if (!stored || answer.value.outcome !== "rejected") {
			return;
		}
		for (const r of answer.value.results) {
			if (r.partitionIndex !== undefined) {
				this.#rejectedBy.set(r.opIndex, indexes[r.partitionIndex]);
			}
		}
	}

	/** The index in `meta().partitions` of the partition that rejected an operation, when this request got that answer. */
	rejectedBy(opIndex: number): number | undefined {
		return this.#rejectedBy.get(opIndex);
	}

	meta(): ParticipantsMeta {
		return { forwardCount: this.#forwardCount, partitions: this.#join.partitions };
	}
}

type PrepareFanout = {
	transactionTs: number;
	participants: PrepareParticipant[];
};

type TcItemRow = {
	transaction_id: string;
	hk: ArrayBuffer;
	sk: ArrayBuffer;
	/** Request-order index of this operation, carried through prepare so nodes merge by index. */
	op_index: number;
	operation: string;
	data: string | ArrayBuffer | null;
	// Persisted so the reconstructed TransactionItem carries the kind through prepare/commit; for json,
	// `data` is the JSON text (the DO re-encodes to JSONB on commit). NULL for delete/check (no data).
	data_kind: number | null;
	ttl_epoch_utc_seconds: number | null;
	conditions_json: string | null;
	update_json: string | null;
	/** The `participant_idx` of the participant that owns the item. */
	participant_idx: number;
	/** 1 for "all_old", 0 for "none". Reconstructs TransactionItem during initial prepare and recovery. */
	return_values_on_condition_check_failure: number;
};

/** One later chunk of the results of a cancelled transaction (`tc_result_chunks`). */
type TcResultChunkRow = { transaction_id: string; chunk_index: number; results_json: string };

/** One later chunk of the results of a rejected prepare answer (`tc_answer_chunks`). */
type TcAnswerChunkRow = { transaction_id: string; participant_idx: number; chunk_index: number; answer_json: string };

type TcResultRow = {
	transaction_id: string;
	op_index: number;
	image_kind: number;
	image_version: number;
	image_ttl_epoch_utc_seconds: number | null;
	/**
	 * Raw image payload (TEXT for text/json, BLOB for bytes).
	 * Stored in individual rows to avoid JSON encoding expansion and protect tc_state row size limits.
	 */
	image_data: string | ArrayBuffer;
};

/**
 * The most UTF-8 bytes of one stored chunk of a results array. A chunk is one bound value, and the
 * limit of one string, BLOB or row in the SQLite storage of a Durable Object is 8 MB. 5 MiB leaves
 * room for the other columns of the row.
 */
const RESULT_CHUNK_MAX_BYTES = 5 * 1024 * 1024;

/**
 * Splits the `stringifyWithBytes` text of a results array into the chunks that storage holds, each at most
 * RESULT_CHUNK_MAX_BYTES of UTF-8. A chunk can end in the middle of an entry, but never in the middle
 * of a character. A reader joins the chunks in order and parses the text one time.
 */
function chunkResults(entries: readonly unknown[]): string[] {
	const text = stringifyWithBytes(entries);
	// One UTF-16 code unit is at most 3 bytes of UTF-8.
	if (text.length * 3 <= RESULT_CHUNK_MAX_BYTES) {
		return [text];
	}
	// `encodeInto` stops before a character that does not fit, and `read` counts the code units that
	// it encoded, so a cut never separates the two code units of one character.
	const buffer = new Uint8Array(RESULT_CHUNK_MAX_BYTES);
	const chunks: string[] = [];
	for (let offset = 0; offset < text.length; ) {
		const { read } = encoder.encodeInto(text.substring(offset), buffer);
		chunks.push(text.slice(offset, offset + read));
		offset += read;
	}
	return chunks;
}

/**
 * The image cap of one transaction: MAX_CONDITION_CHECK_IMAGE_BYTES_PER_TX, or less when the other
 * rows of the transaction leave less room in 75% of WORKERS_RPC_MAX_BYTES. A migration page carries
 * one transaction with all of its rows, so the transaction must fit in one RPC. The 25% margin is for
 * the overhead of structured clone that the estimates do not count.
 *
 * The largest migration page of a transaction is one of two:
 * - Before the decision: the items with their payload, the participants with their prepare
 *   answers, and the images.
 * - After the decision: the item keys, the participants, the results, and the images.
 * The answer to the client carries the results and the images. Each prepare answer entry and each
 * result entry holds the keys of its operation and the fixed fields of the entry, so one bound covers
 * all three. `imageBytes` counts the stored bytes of an image, and a text image can take two bytes on
 * the wire for each of them, so the images get half of the room that is left.
 *
 * The cap is computed once, from the request, and stored. It never changes, so an image that is above
 * the cap at one prepare answer stays above it at the decision.
 */
function transactionImageCap(
	items: readonly {
		hashKey: KeyBytes;
		sortKey: KeyBytes;
		data?: string | Uint8Array;
		conditionJson: string | null;
		updateJson: string | null;
	}[],
	participantIds: readonly string[],
	participantGroupsJson: string,
): number {
	let fixed = wireBytes(participantGroupsJson);
	let entries = 0;
	for (const op of items) {
		// The structured-clone overhead of the rows of this operation, with their column names: 128 for its
		// `tc_items` row, and 64 for its `tc_results` row, which holds its image.
		fixed +=
			128 +
			64 +
			op.hashKey.byteLength +
			op.sortKey.byteLength +
			wireBytes(op.data) +
			wireBytes(op.conditionJson) +
			wireBytes(op.updateJson);
		// 256: the most characters of one entry other than its keys. These are the outcome, the reason
		// code, the indexes, `imageBytes`, `itemOmitted`, and a transaction id or an `error_id`.
		entries += wireBytes(stringifyWithBytes(decodeItemKeys(op.hashKey, op.sortKey))) + 2 * 256;
	}
	for (const partitionId of participantIds) {
		// 512: the overhead of one `tc_participants` row, with a stored prepare error in it.
		fixed += 512 + wireBytes(partitionId);
	}
	const room = (WORKERS_RPC_MAX_BYTES * 3) / 4 - fixed - entries;
	return Math.max(0, Math.min(MAX_CONDITION_CHECK_IMAGE_BYTES_PER_TX, Math.floor(room / 2)));
}

function reasonWithoutImage(reason: RejectionReasonEncoded): RejectionReasonEncoded {
	if (reason.code !== "condition_failed" || reason.item === undefined) {
		return reason;
	}
	const stripped = { ...reason };
	delete stripped.item;
	return stripped;
}

/**
 * The results of a rejected answer as they are stored: every item image removed, every `imageBytes`
 * kept.
 *
 * The images go to tc_results instead, as raw values, because JSON text of an image costs more than
 * the image, and one answer can carry MAX_ITEMS_PER_REQUEST of them. `imageBytes` stays so the coordinator
 * can apply the cap at CANCELLING without reading the images back.
 */
function stripImagesFromResults(results: readonly ParticipantOperationResultEncoded[]): ParticipantOperationResultEncoded[] {
	return results.map((res) => (res.outcome === "rejected" ? { ...res, reason: reasonWithoutImage(res.reason) } : res));
}

// tc_items hk/sk are BLOB; materialize a read column as KeyBytes (trusted re-brand, no copy of bytes).
function keyFromBlob(value: ArrayBuffer): KeyBytes {
	return KeyCodec.asKeyBytes(new Uint8Array(value));
}

/** A read `routing_hash` column as a routingHash. */
function routingHashFromBlob(value: ArrayBuffer): RoutingHash {
	return asRoutingHash(new Uint8Array(value));
}

/** The sections of `fokosInspect` that a coordinator answers. */
const COORDINATOR_INSPECT_SECTIONS: readonly FokosInspectSection[] = ["transactions", "repartition", "jobs", "selfCheck"];

/** The host job that drives the non-terminal transactions that no request drives. */
const JOB_TX_RECOVERY = "tx_recovery";
/** The host job that deletes the transactions whose idempotency window has passed. */
const JOB_IDEMPOTENCY_SWEEP = "idempotency_sweep";

const NO_SORT_KEY = KeyCodec.encodeOptional(undefined);

/**
 * The route key of a coordinator. The idempotency token selects the coordinator that owns a transaction.
 * A token is at most `MAX_CLIENT_REQUEST_TOKEN_BYTES`, so the default limits always hold it.
 */
function tokenKey(token: string): RouteKey {
	return { hashKey: encodeHashKey(token, DEFAULT_LIMITS), sortKey: NO_SORT_KEY };
}

/** The span of a coordinator request: the hash key of its token. A coordinator never splits a hash key by sort key. */
function tokenSpan(token: string): FokosSpan {
	return { kind: "hash_key", hashKey: encodeHashKey(token, DEFAULT_LIMITS) };
}

/** The RPC surface of the class. */
type CoordinatorRpc = FokosShardingRpc &
	CoordinatorMethods & {
		[K in keyof CoordinatorOps]: (
			ctx: FokosDBRouteContext,
			req: CoordinatorOps[K]["req"],
		) => Promise<FokosEnvelope<CoordinatorOps[K]["res"]>>;
	};

/**
 * The position of a migration page: the primary key of the last `tc_state` row that the page read. The
 * runtime stores it with structured clone, so the routingHash stays bytes.
 */
type MigrationCursor = { routingHash: RoutingHash; transactionId: string };

/**
 * One transaction and its rows in the four tables, as a migration page carries it. The page carries
 * no routingHash: the target computes it again from the idempotency token.
 */
type MigratedTransaction = {
	state: TcStateRow;
	items: TcItemRow[];
	participants: TcParticipantRow[];
	results: TcResultRow[];
	resultChunks: TcResultChunkRow[];
	answerChunks: TcAnswerChunkRow[];
};

const sqlMigrations: SQLSchemaMigration[] = [
	{
		idMonotonicInc: 1,
		description: "Create TC state machine tables",
		sql: `
            -- Each tc_* row leads with the routingHash of the idempotency token of its transaction, so
            -- the rows of a split target are one key range of each table.
            CREATE TABLE IF NOT EXISTS tc_state (
                routing_hash      BLOB    NOT NULL,
                transaction_id          TEXT    NOT NULL,
                idempotency_token       TEXT    NOT NULL,
                state                   TEXT    NOT NULL,
                transaction_ts          INTEGER NOT NULL,
                created_at              INTEGER NOT NULL,
                completed_at            INTEGER,
                -- The earliest time at which the tx_recovery job drives this transaction. NULL once the
                -- transaction is complete. Each attempt moves it forward, so a transaction that stays
                -- goes behind the others and does not use each step of the job.
                next_recovery_at        INTEGER,
                -- The first chunk of the stringifyWithBytes text of the positional
                -- TransactWriteOperationResultEncoded array. tc_result_chunks holds the later chunks.
                -- Item images are omitted and stored in tc_results.
                results_json            TEXT,
                -- Fingerprint of the operation set this token was first used for. A replay whose
                -- operations hash differently is a different request wearing the same token, and is
                -- rejected instead of being answered with this transaction's outcome.
                -- TEXT because DO SQL cannot bind a JS bigint.
                operations_hash         TEXT    NOT NULL,
                -- The image cap of this transaction, computed from the request at the insert.
                image_cap_bytes         INTEGER NOT NULL,
                -- The bytes of the images in tc_results while the transaction is PREPARING.
                image_bytes_stored      INTEGER NOT NULL DEFAULT 0,
                -- The shape of the partition tree of each participant table, as JSON:
                -- {"v":1,"g":[{"rootTreesN":1,"hashSplitN":4}]}. tc_participants.group_idx is an index into
                -- "g". It holds no name, so the stored rows of a transaction name no table.
                participant_groups_json TEXT    NOT NULL,
                PRIMARY KEY (routing_hash, transaction_id)
			) WITHOUT ROWID, STRICT;

			-- The routingHash is a function of the token, so this is the same rule as a unique token.
			CREATE UNIQUE INDEX IF NOT EXISTS tc_state_idempotency_token ON tc_state (routing_hash, idempotency_token);
			CREATE INDEX IF NOT EXISTS idx_tc_state_completed_at ON tc_state (completed_at) WHERE completed_at IS NOT NULL;
			CREATE INDEX IF NOT EXISTS idx_tc_state_recovery ON tc_state (next_recovery_at) WHERE completed_at IS NULL;

            CREATE TABLE IF NOT EXISTS tc_participants (
                routing_hash      BLOB    NOT NULL,
                transaction_id          TEXT    NOT NULL,
                -- The index of the participant in its transaction, from 0. tc_items and tc_answer_chunks
                -- refer to it.
                participant_idx         INTEGER NOT NULL,
                -- The index of the group of the participant in tc_state.participant_groups_json.
                group_idx               INTEGER NOT NULL DEFAULT 0,
                -- The coordinator builds the route context of the participant from its partition ID, its
                -- group, and the identity of the coordinator.
                partition_id            TEXT    NOT NULL,
                prepare_outcome         TEXT,
                commit_outcome          TEXT,
                cancel_outcome          TEXT,
                -- The first chunk of the stringifyWithBytes text of the results of a rejected prepare answer,
                -- with item images stripped (imageBytes kept for capping). tc_answer_chunks holds the
                -- later chunks.
                answer_json             TEXT,
                -- The FokosErrorWire of the error of the last prepare attempt that threw. It is written only
                -- while prepare_outcome is NULL, so a later answer replaces it. A fatal error (a
                -- FokosValidationError or a FokosUnprocessableError) stays: no later error replaces it, and
                -- no later answer is stored.
                error_json              TEXT,
                PRIMARY KEY (routing_hash, transaction_id, participant_idx)
            ) WITHOUT ROWID, STRICT;

            CREATE TABLE IF NOT EXISTS tc_items (
                routing_hash  BLOB    NOT NULL,
                transaction_id      TEXT    NOT NULL,
                hk                  BLOB    NOT NULL,
                sk                  BLOB    NOT NULL DEFAULT x'',
                -- Request-order index of this operation for positional result merging.
                op_index            INTEGER NOT NULL,
                operation           TEXT    NOT NULL,
                participant_idx     INTEGER NOT NULL,
                -- 1 for "all_old", 0 for "none". Reconstructs TransactionItem during prepare recovery.
                return_values_on_condition_check_failure INTEGER NOT NULL DEFAULT 0,
                data_kind           INTEGER,
                ttl_epoch_utc_seconds INTEGER,
                -- The payload columns are last. SQLite reads a record from the start, so a read of the
                -- columns above does not read the overflow pages of a large payload.
                conditions_json     TEXT,
                update_json         TEXT,
                data                ANY,
                -- One row for each operation. More than one operation can have the same (hk, sk).
                PRIMARY KEY (routing_hash, transaction_id, op_index)
            ) WITHOUT ROWID, STRICT;

            -- The chunks after the first of tc_state.results_json, from chunk_index 1.
            CREATE TABLE IF NOT EXISTS tc_result_chunks (
                routing_hash    BLOB    NOT NULL,
                transaction_id  TEXT    NOT NULL,
                chunk_index     INTEGER NOT NULL,
                results_json    TEXT    NOT NULL,
                PRIMARY KEY (routing_hash, transaction_id, chunk_index)
            ) WITHOUT ROWID, STRICT;

            -- The chunks after the first of tc_participants.answer_json, from chunk_index 1.
            CREATE TABLE IF NOT EXISTS tc_answer_chunks (
                routing_hash      BLOB    NOT NULL,
                transaction_id    TEXT    NOT NULL,
                participant_idx   INTEGER NOT NULL,
                chunk_index       INTEGER NOT NULL,
                answer_json       TEXT    NOT NULL,
                PRIMARY KEY (routing_hash, transaction_id, participant_idx, chunk_index)
            ) WITHOUT ROWID, STRICT;

            -- Stores raw item images for rejected operations requesting all_old.
            -- Stored as separate rows to avoid JSON encoding expansion and prevent tc_state row size blowup.
            CREATE TABLE IF NOT EXISTS tc_results (
                routing_hash BLOB NOT NULL,
                transaction_id  TEXT    NOT NULL,
                op_index        INTEGER NOT NULL,
                image_kind      INTEGER NOT NULL,
                image_version   INTEGER NOT NULL,
                image_ttl_epoch_utc_seconds INTEGER,
                image_data      ANY     NOT NULL,
                PRIMARY KEY (routing_hash, transaction_id, op_index)
            ) WITHOUT ROWID, STRICT;
        `,
	},
];

/** Each table of the ledger. `(routing_hash, transaction_id)` leads the primary key of each one. */
const LEDGER_TABLES = ["tc_items", "tc_participants", "tc_answer_chunks", "tc_results", "tc_result_chunks", "tc_state"] as const;

export class FokosDBTransactionCoordinatorDO extends DurableObject<Env> implements CoordinatorRpc {
	/** The sharding runtime: identity, routing, splits, and the alarm. The pool grows by hash splits. */
	protected readonly fokos: FokosShardingRuntime<FokosDBPolicy, CoordinatorOps>;
	#migrations: SQLSchemaMigrations;
	/** True after the split floor was logged. Every refused transaction runs the decision, so it logs once. */
	#splitFloorLogged = false;
	/**
	 * The error of the migrations of this host. While it stands, the dispatch entries answer
	 * `partition_init_failed` and `alarm` re-arms at `INIT_RETRY_ALARM_MS`.
	 */
	#initError?: unknown;
	readonly #platform: FokosPlatform;

	/**
	 * The routingHash seed resolver of this class, from `routingHashBaseSeed` of `fokosConfig()`. It
	 * reads the setting when it computes a seed, so a subclass can read it from `this.env`.
	 */
	readonly #seedResolver: RoutingHashSeedResolver = (shardGroup) =>
		fokosDBRoutingHashSeedResolverOf(this.config().routingHashBaseSeed)(shardGroup);

	/** Finds the namespaces of the table by their fingerprints. */
	readonly #namespaces: FokosNamespaceResolver;

	constructor(ctx: DurableObjectState, env: Env) {
		super(ctx, env);
		this.#platform = this.fokosPlatform(ctx);
		this.#namespaces = hostNamespaceResolver(env, ctx.exports, (req) => this.fokosNamespace(req));
		this.#migrations = new SQLSchemaMigrations({
			migrations: sqlMigrations,
			doStorage: ctx.storage,
			keyNameTrackingLastMigrationID: "__fokosdb/tc/sql_schema_version",
		});
		const topologyCache = new TopologyCacheMemo((promise) => ctx.waitUntil(promise), "nsTxFp", this.#platform);
		// The runtime runs the sharding migrations in its own blockConcurrencyWhile, before the host's.
		this.fokos = new FokosShardingRuntime<FokosDBPolicy, CoordinatorOps>({
			ctx,
			stub: (routeCtx, doName) => txCoordinatorStubByName(this.#namespaces, routeCtx, doName),
			routingHashSeedResolver: this.#seedResolver,
			hooks: this.hooks(),
			operations: this.operations(),
			config: () => this.fokosRuntimeConfig(),
			hostInitError: () => this.#initError,
			platform: this.#platform,
			// The table options select both. The runtime asks only after this coordinator has its identity.
			adminOutbox: () => adminOutboxFor(this.fokos.routeContext(), "nsTxFp", this.#namespaces),
			topologyCache: () => topologyCache.get(this.fokos.routeContext(), this.topologyRefreshSettings()),
		});
		void ctx.blockConcurrencyWhile(async () => {
			try {
				this.#migrations.runAllSync();
			} catch (error) {
				this.#initError = error;
				console.error({
					actorId: ctx.id.toString(),
					actorName: ctx.id.name,
					message: "fokos/coordinator: the migrations of the host failed.",
					error: String(error),
					errorProps: error,
				});
			}
		});
	}

	// ═══ the RPC surface: one dispatch per method ════════════════════════════

	/** The gate of every host entry that reads the schema: a failed initialization answers typed. */
	#checkInit(operation: string): void {
		if (this.#initError !== undefined) {
			throw new FokosInternalError(SHARDING_INTERNAL_CODES.partition_init_failed, {
				message: "the initialization of the coordinator failed",
				attributes: { operation },
			});
		}
	}

	initiateWrite(ctx: FokosDBRouteContext, req: InitiateWriteRequest): Promise<FokosEnvelope<InitiateWriteResponseEncoded>> {
		checkProtocolLevel(ctx);
		this.#checkInit("initiateWrite");
		return this.fokos.dispatch("initiateWrite", ctx, req);
	}

	/** The routed operation. A coordinator that has split forwards the call to the child that owns the token. */
	recoverTransaction(ctx: FokosDBRouteContext, req: RecoverTransactionRequest): Promise<FokosEnvelope<RecoverTransactionResult>> {
		checkProtocolLevel(ctx);
		this.#checkInit("recoverTransaction");
		return this.fokos.dispatch("recoverTransaction", ctx, req);
	}

	/**
	 * Called by a partition whose lock is stale. The lock stores only the name of this coordinator and
	 * the token, so this coordinator routes the call with its own stored route context. A coordinator
	 * with no identity has no ledger, so it has no record of the transaction. The routed call relays the
	 * request of the partition, so its route context carries the level of the partition.
	 */
	async recoverTransactionForParticipant(req: RecoverTransactionRequest & FokosProtocolField): Promise<RecoverTransactionResult> {
		const protocol = checkProtocolLevel(req);
		this.#checkInit("recoverTransactionForParticipant");
		if (!this.fokos.initialized()) {
			return { state: "not_found" };
		}
		const { protocol: _, ...request } = req;
		return (await this.recoverTransaction({ ...this.fokos.routeContext(), protocol }, request)).value;
	}

	/**
	 * The control-plane RPC of the runtime. The `destroy` action wipes this coordinator, and
	 * `FokosDB.destroy()` sends it to every coordinator of the table. The idempotency window lives in
	 * `tc_state`, so a coordinator that survives a destroy answers a replayed `clientRequestToken` with
	 * the OLD transaction's outcome — "committed" for data that no longer exists. That is why destroy
	 * must reach the coordinators and not the partitions alone.
	 */
	fokosRpc<A extends FokosShardingAction>(action: A, req: FokosShardingActions[A]["req"]): Promise<FokosShardingActions[A]["res"]> {
		return this.fokos.fokosRpc(action, req);
	}

	/**
	 * The read-only view of the protocol state of this coordinator: its transactions, its repartition
	 * status, its jobs and alarm, and the broken rules of its ledger. It is not a `dispatch` call, because
	 * it takes no route context and creates no identity. A coordinator with no identity has no
	 * transactions.
	 *
	 * The list holds the rows of this coordinator as stored, so a coordinator that split, and a child that
	 * restored a snapshot of it, can show copies of transactions that another coordinator owns. The
	 * sections of one page are one snapshot: each read after the alarm read is synchronous. `selfCheck`
	 * and a lookup by `transactionId` alone read whole tables in one synchronous call, so the coordinator
	 * serves no other request until it ends.
	 */
	async fokosInspect(req: FokosInspectRequest): Promise<FokosInspectResponse> {
		checkProtocolLevel(req);
		const parsed = parseInspectRequest(req, COORDINATOR_INSPECT_SECTIONS, ["transactionId", "idempotencyToken"]);
		if (parsed.idempotencyToken !== undefined) {
			try {
				tokenKey(parsed.idempotencyToken);
			} catch (e) {
				throw inspectInvalid("`idempotencyToken` is not a valid token", { reason: String(e) });
			}
		}
		this.fokos.checkInspect();
		const alarmAt = parsed.what.has("jobs") ? await this.ctx.storage.getAlarm() : null;

		const res: FokosInspectResponse = {};
		const next: InspectCursor = {};
		if (parsed.what.has("transactions")) {
			const after = parsed.cursor.transactions;
			const page =
				this.fokos.initialized() && after !== null
					? this.inspectTransactions(after ?? null, parsed.transactionId, parsed.idempotencyToken, parsed.limit)
					: { transactions: [], next: null };
			res.transactions = page.transactions;
			next.transactions = page.next;
		}
		if (parsed.what.has("repartition")) {
			res.repartition = this.fokos.inspectStatus();
		}
		if (parsed.what.has("jobs")) {
			res.jobs = { alarmAt, entries: this.fokos.inspectJobs() };
		}
		if (parsed.what.has("selfCheck")) {
			res.selfCheck = { violations: capViolations(this.inspectSelfCheck()) };
		}
		const cursor = encodeInspectCursor(next);
		if (cursor !== undefined) {
			res.cursor = cursor;
		}
		return res;
	}

	/** The runtime owns the alarm. The host work runs as the jobs `tx_recovery` and `idempotency_sweep`. */
	async alarm(info: AlarmInvocationInfo): Promise<void> {
		if (this.#initError !== undefined) {
			console.error({
				actorId: this.ctx.id.toString(),
				actorName: this.ctx.id.name,
				message: "fokos/coordinator: the initialization failed; the alarm retries it at the init interval.",
				error: String(this.#initError as Error),
				errorProps: this.#initError,
			});
			try {
				await this.ctx.storage.setAlarm(this.#platform.now() + INIT_RETRY_ALARM_MS);
			} catch {}
			return;
		}
		await this.fokos.alarm(info);
	}

	// ═══ operations ══════════════════════════════════════════════════════════

	private operations(): FokosOperations<CoordinatorOps> {
		return {
			initiateWrite: {
				footprint: (req) => [tokenSpan(req.clientRequestToken)],
				execution: { kind: "one_owner" },
				whileMigrating: "throw",
				localMode: "async",
				admissionTag: "write",
				local: async (req) => await this.initiateWriteLocal(req),
			},
			recoverTransaction: {
				footprint: (req) => [tokenSpan(req.idempotencyToken)],
				execution: { kind: "one_owner" },
				whileMigrating: "throw",
				localMode: "async",
				local: async (req) => await this.recoverTransactionLocal(this.routingHashOfToken(req.idempotencyToken), req.transactionId),
			},
		};
	}

	// ═══ the inspection view ═════════════════════════════════════════════════

	/**
	 * One page of the transactions, in the order `(routingHash, transactionId)`, after `after`, each with
	 * its participants. The page stops after `limit` transactions, or after the transaction that reaches
	 * `INSPECT_PAGE_BYTES` of participant names. A lookup by `transactionId` alone reads each row of
	 * `tc_state`, because no index starts with it. A lookup by `idempotencyToken` is one seek.
	 */
	private inspectTransactions(
		after: InspectTransactionPosition | null,
		transactionId: string | undefined,
		idempotencyToken: string | undefined,
		limit: number,
	): { transactions: FokosInspectTransaction[]; next: InspectTransactionPosition | null } {
		const conds: string[] = [];
		const params: (Uint8Array | string | number)[] = [];
		if (after !== null) {
			conds.push("(routing_hash, transaction_id) > (?, ?)");
			params.push(after.routingHash, after.transactionId);
		}
		if (idempotencyToken !== undefined) {
			conds.push("routing_hash = ? AND idempotency_token = ?");
			params.push(this.routingHashOfToken(idempotencyToken), idempotencyToken);
		}
		if (transactionId !== undefined) {
			conds.push("transaction_id = ?");
			params.push(transactionId);
		}
		const rows = this.ctx.storage.sql
			.exec<
				Pick<TcStateRow, "transaction_id" | "idempotency_token" | "state" | "created_at" | "completed_at" | "next_recovery_at"> & {
					routing_hash: ArrayBuffer;
				}
			>(
				`SELECT routing_hash, transaction_id, idempotency_token, state, created_at, completed_at, next_recovery_at FROM tc_state
				  ${conds.length > 0 ? `WHERE ${conds.join(" AND ")}` : ""} ORDER BY routing_hash, transaction_id LIMIT ?`,
				...params,
				limit + 1,
			)
			.toArray();
		const shardGroup = partitionShardGroupOfCoordinator(this.fokos.routeContext().topology.shardGroup);
		const transactions: FokosInspectTransaction[] = [];
		let bytes = 0;
		for (const row of rows.slice(0, limit)) {
			const participants = this.ctx.storage.sql
				.exec<Pick<TcParticipantRow, "partition_id" | "prepare_outcome" | "commit_outcome" | "cancel_outcome">>(
					`SELECT partition_id, prepare_outcome, commit_outcome, cancel_outcome FROM tc_participants
					  WHERE routing_hash = ? AND transaction_id = ? ORDER BY participant_idx`,
					row.routing_hash,
					row.transaction_id,
				)
				.toArray()
				.map((p) => ({
					doName: PartitionIdHelper.doName(shardGroup, PartitionIdHelper.partitionIdToBytes(p.partition_id)),
					prepare: p.prepare_outcome,
					commit: p.commit_outcome,
					cancel: p.cancel_outcome,
				}));
			transactions.push({
				transactionId: row.transaction_id,
				idempotencyToken: row.idempotency_token,
				state: row.state,
				createdAt: row.created_at,
				completedAt: row.completed_at,
				nextRecoveryAt: row.next_recovery_at,
				participants,
			});
			// An estimate of the size: the names, and a fixed size for each other field.
			bytes += row.idempotency_token.length + 128;
			for (const p of participants) {
				bytes += p.doName.length + 64;
			}
			if (bytes >= INSPECT_PAGE_BYTES) {
				break;
			}
		}
		const last = rows.length > transactions.length ? rows[transactions.length - 1] : undefined;
		return {
			transactions,
			next: last ? { routingHash: routingHashFromBlob(last.routing_hash), transactionId: last.transaction_id } : null,
		};
	}

	/**
	 * The broken rules of the ledger, for `fokosInspect`. Each rule holds after each commit:
	 *
	 * - A transaction is terminal exactly when it has `completed_at`, and exactly when it has no
	 *   `next_recovery_at`. The jobs find a transaction through these columns.
	 * - The completion deletes the item, participant and answer rows of a terminal transaction.
	 * - A `COMMITTING` transaction has an accepted prepare and no cancel outcome for each participant.
	 * - Only a `COMMITTING` transaction has commit outcomes, and only a `CANCELLING` one has cancel outcomes.
	 *
	 * It reads each row of `tc_state` and of `tc_participants` one time.
	 */
	private inspectSelfCheck(): string[] {
		const sql = this.ctx.storage.sql;
		const violations: string[] = [];
		for (const row of sql.exec<{ transaction_id: string; state: string; completed_at: number | null; next_recovery_at: number | null }>(
			`SELECT transaction_id, state, completed_at, next_recovery_at FROM tc_state
			  WHERE (state IN ('COMMITTED', 'CANCELLED')) != (completed_at IS NOT NULL)
			     OR (state IN ('COMMITTED', 'CANCELLED')) != (next_recovery_at IS NULL)`,
		)) {
			violations.push(
				`tc_state: transaction ${row.transaction_id} in state ${row.state} has completed_at ${row.completed_at} and next_recovery_at ${row.next_recovery_at}`,
			);
		}
		for (const row of sql.exec<{ transaction_id: string; state: string }>(
			`SELECT s.transaction_id, s.state FROM tc_state s
			  WHERE s.state IN ('COMMITTED', 'CANCELLED')
			    AND (EXISTS (SELECT 1 FROM tc_participants p WHERE p.routing_hash = s.routing_hash AND p.transaction_id = s.transaction_id)
			      OR EXISTS (SELECT 1 FROM tc_items i WHERE i.routing_hash = s.routing_hash AND i.transaction_id = s.transaction_id)
			      OR EXISTS (SELECT 1 FROM tc_answer_chunks a WHERE a.routing_hash = s.routing_hash AND a.transaction_id = s.transaction_id))`,
		)) {
			violations.push(
				`tc_state: the terminal transaction ${row.transaction_id} in state ${row.state} still has item, participant or answer rows`,
			);
		}
		for (const row of sql.exec<{
			transaction_id: string;
			state: string;
			participant_idx: number;
			prepare_outcome: string | null;
			commit_outcome: string | null;
			cancel_outcome: string | null;
		}>(
			`SELECT s.transaction_id, s.state, p.participant_idx, p.prepare_outcome, p.commit_outcome, p.cancel_outcome
			   FROM tc_participants p JOIN tc_state s ON s.routing_hash = p.routing_hash AND s.transaction_id = p.transaction_id
			  WHERE (s.state = 'COMMITTING' AND (p.prepare_outcome IS NOT 'accepted' OR p.cancel_outcome IS NOT NULL))
			     OR (s.state != 'COMMITTING' AND p.commit_outcome IS NOT NULL)
			     OR (s.state != 'CANCELLING' AND p.cancel_outcome IS NOT NULL)`,
		)) {
			violations.push(
				`tc_participants: participant ${row.participant_idx} of transaction ${row.transaction_id} in state ${row.state} has prepare ${row.prepare_outcome}, commit ${row.commit_outcome} and cancel ${row.cancel_outcome}`,
			);
		}
		return violations;
	}

	// ═══ hooks ═══════════════════════════════════════════════════════════════

	private hooks(): FokosShardingHooks<FokosDBPolicy> {
		const sql = this.ctx.storage.sql;
		// The split threshold. A missing or zero `maxSizeMb` gives only the size limit of the coordinator.
		// The limit is divided by the admission margin, so the admission below stops at `maxDatabaseBytes`.
		const maxBytes = (policy: FokosDBPolicy) =>
			Math.min((policy.hashSplitConditions.maxSizeMb || Infinity) * 1024 * 1024, this.config().maxDatabaseBytes / ADMISSION_MARGIN);
		return {
			// The coordinator splits above the hash split threshold of its table. It also splits above
			// its own size limit, when that limit is smaller. A hash split moves whole routingHashes of
			// tokens, so it cannot make a coordinator with one routingHash or none smaller: that is the
			// floor. A coordinator at the hash depth limit of its topology cannot split either.
			evaluateSplit: ({ identity, policy }) => {
				const databaseSize = sql.databaseSize;
				const maxSizeBytes = maxBytes(policy);
				if (databaseSize <= maxSizeBytes) {
					this.#splitFloorLogged = false;
					return false;
				}
				const { rootTreesN, hashSplitN } = identity.topology;
				const atDepthLimit = (identity.hash?.depth ?? 0) >= maxHashDepth(rootTreesN, hashSplitN);
				if (!atDepthLimit && this.hasAtLeastTwoRoutingHashes()) {
					this.#splitFloorLogged = false;
					return {};
				}
				if (!this.#splitFloorLogged) {
					this.#splitFloorLogged = true;
					console.error({
						message: "fokos/tc: over the split threshold, but a split cannot make this coordinator smaller",
						...identity.ref,
						reason: atDepthLimit ? "the hash depth limit" : "fewer than two routingHashes",
						databaseSize,
						maxSizeBytes,
					});
				}
				return false;
			},

			// A coordinator refuses a key promotion. A promotion moves the tokens of one routingHash to a range
			// tree, and that tree cannot split, because a coordinator gives no range boundaries. A hash split
			// spreads the tokens across more coordinators.
			canRepartition: (input) => (input.kind === "key_promotion" ? { refuse: "not_supported" } : true),
			maxSizeBytes: ({ policy }) => maxBytes(policy),

			// A coordinator accepts up to 10% above its split threshold, so the requests that trigger the
			// split complete. Above that it refuses a NEW transaction only: a replay reads the ledger and
			// writes nothing, so it still gets its answer. The ledger read runs only above the threshold.
			admit: ({ admissionTag, spans, policy }) => {
				if (admissionTag !== "write" || sql.databaseSize <= maxBytes(policy) * ADMISSION_MARGIN) {
					return "allow";
				}
				const [span] = spans;
				invariant(span?.kind === "hash_key", "fokos/tc.admit: a coordinator request has one hash_key span");
				const token = KeyCodec.decode(span.hashKey) as string;
				if (this.hasStateRowForToken(this.fokos.routingHashForKey(span.hashKey), token)) {
					return "allow";
				}
				return {
					reject: new FokosUnavailableError(UNAVAILABLE_CODES.coordinator_over_size, {
						message: "transaction coordinator exceeded its storage limit, please retry later",
					}),
				};
			},
			migration: {
				buildPage: (cursor, _slice, belongsToTarget, budget, interval) =>
					this.buildMigrationPage(cursor as MigrationCursor | null, belongsToTarget, budget, interval),
				applyPage: (page) => this.applyMigrationPage(page as MigratedTransaction[]),
				validatePage: (_cursor, page, _nextCursor, inSlice) => {
					invariant(Array.isArray(page), "fokos/tc: a migration page must be an array of transactions");
					for (const tx of page as MigratedTransaction[]) {
						assertMigratedTransaction(tx);
						invariant(
							inSlice(tokenKey(tx.state.idempotency_token)),
							() => `fokos/tc: migrated transaction ${tx.state.transaction_id} is outside the slice`,
						);
					}
				},
				fork: this.forkHost(),
			},
			// Every child has acknowledged its import, so the rows of this router are old copies.
			cleanupSourceStep: () => this.deleteLedgerRange(null, null, { rows: this.config().sweepBatchRows, bytes: Infinity }),
			jobs: [
				{
					name: JOB_TX_RECOVERY,
					canRun: (lifecycle) => this.canDriveLocally(lifecycle),
					// The step moves `next_recovery_at` of each transaction that it takes forward, so the
					// deadline does not stay in the past while a participant is down.
					deadline: () => this.earliestRecoveryAt(),
					runStep: async () => {
						await this.recoverStaleTransactions();
						return { nextRunAt: null };
					},
				},
				{
					name: JOB_IDEMPOTENCY_SWEEP,
					canRun: (lifecycle) => this.canDriveLocally(lifecycle),
					deadline: () => {
						const earliest = this.earliestCompletedAt();
						return earliest === null ? null : sweepDueAt(earliest);
					},
					runStep: () => ({ nextRunAt: this.sweepExpiredTransactions() }),
				},
			],
		};
	}

	/**
	 * True when this coordinator drives its own transactions. A router owns no token, a target that
	 * still imports holds an incomplete ledger, and a fenced coordinator makes no transition. The targets of
	 * a split that copy a snapshot already hold the same ledger, so a transition here would be lost.
	 */
	private canDriveLocally(lifecycle: FokosLifecycle): boolean {
		if (!this.fokos.initialized()) {
			return false;
		}
		if (lifecycle.destroying || lifecycle.writesPaused || lifecycle.role === "router") {
			return false;
		}
		return lifecycle.import === null || lifecycle.import.state === "active" || lifecycle.import.state === "imported";
	}

	/**
	 * The routingHash of the rows of a transaction: the routingHash of its idempotency token. A
	 * request computes it one time and passes it to each statement.
	 */
	private routingHashOfToken(idempotencyToken: string): RoutingHash {
		return this.fokos.routingHashForKey(tokenKey(idempotencyToken).hashKey);
	}

	/**
	 * One durable transition of the state machine. The ownership test runs in the same synchronous
	 * block as the write, so a split cannot cut over between them. The target gets the last state that this
	 * coordinator wrote: it pulls the rows after the cutover, or it restores a snapshot from after the start
	 * of the write pause. A transition after that would be lost, so it writes nothing and throws
	 * `partition_migrating`. The client retries with the same token, and the target resumes the
	 * transaction from its copy of the row.
	 *
	 * The other writes of a drive, for example a prepare answer, need no test. When the target does not get
	 * one of them, it sends the call again, and each participant answers a repeated call.
	 */
	private transition<T>(idempotencyToken: string, write: () => T): T {
		return this.ctx.storage.transactionSync(() => {
			if (!this.fokos.writableCheck()(tokenKey(idempotencyToken))) {
				throw new FokosUnavailableError(SHARDING_UNAVAILABLE_CODES.partition_migrating, {
					message: "the transaction coordinator split, retry with the same clientRequestToken",
					attributes: { idempotencyToken },
				});
			}
			return write();
		});
	}

	//////////////////////////////
	// User overridable methods.
	//////////////////////////////

	/**
	 * Override to give the namespace of a request directly. The rules of
	 * `FokosDBPartitionDO.fokosNamespace` apply.
	 */
	protected fokosNamespace(_req: FokosNamespaceRequest): AnyDurableObjectNamespace | undefined {
		return undefined;
	}

	/**
	 * Override to change the settings of the sharding runtime of this class. The runtime merges the
	 * result with `DEFAULT_RUNTIME_CONFIG` and validates it. It calls this method in its own
	 * constructor, before `this.fokos` is assigned, and again at each use of a setting. An override that
	 * reads the identity or the policy of the coordinator must first check `this.fokos?.initialized()`,
	 * and return a fallback value when it is false.
	 */
	protected fokosRuntimeConfig(): FokosRuntimeConfigOverrides {
		return {};
	}

	/**
	 * Override to change the settings of this class. The class merges the result with
	 * `DEFAULT_COORDINATOR_CONFIG`, validates it, and reads it at each use. An override that reads the
	 * identity or the policy of the coordinator must first check `this.fokos?.initialized()`, and return
	 * a fallback value when it is false.
	 */
	protected fokosConfig(): TransactionCoordinatorDOConfigOverrides {
		return {};
	}

	/**
	 * The clock, the timers, and the random values of this Durable Object. The constructor reads it
	 * once, before the fields of a subclass exist.
	 */
	protected fokosPlatform(_ctx: DurableObjectState): FokosPlatform {
		return systemPlatform;
	}

	/** The active settings: the overrides of `fokosConfig()` over the defaults, validated. */
	private config(): TransactionCoordinatorDOConfig {
		try {
			return resolveCoordinatorConfig(this.fokosConfig());
		} catch (error) {
			// A config that cannot resolve behaves as a failed initialization: the dispatch entries
			// answer it and the alarm retries it, so a fixed deploy heals the object.
			this.#initError = error;
			throw error;
		}
	}

	//////////////////////////////
	// Transaction methods.
	//////////////////////////////

	/** The local handler of `initiateWrite`. The runtime has already resolved this coordinator as the owner of the token. */
	private async initiateWriteLocal(request: InitiateWriteRequest): Promise<InitiateWriteResponseEncoded> {
		const transactionId = this.#platform.randomId();
		const idempotencyToken = request.clientRequestToken;
		const routingHash = this.routingHashOfToken(idempotencyToken);

		// Computed once and used twice: to validate a replay, and as the stored fingerprint below.
		const operationsHash = withExpressionErrors(() => hashTransactionOperations(request.items, request.executionMode ?? "standard"));

		const existingRow = this.loadStateRowByToken(routingHash, idempotencyToken);
		if (existingRow) {
			if (existingRow.operations_hash !== operationsHash) {
				// Answering with the stored outcome here would report "committed" for operations that
				// were never executed, so this must fail loudly. DynamoDB calls it
				// IdempotentParameterMismatch.
				throw new FokosValidationError(VALIDATION_CODES.idempotent_parameter_mismatch, {
					message: "transactWriteItems clientRequestToken was already used for a different set of operations",
					attributes: { clientRequestToken: idempotencyToken },
				});
			}
			return await this.resumeTransaction(routingHash, existingRow, idempotencyToken);
		}

		// Key/operation validation is the client's single boundary (FokosDB.transactWriteItems); the TC
		// receives already-validated, already-encoded operations.

		// The low three decimal digits stay zero; a later change can allocate them to tie-breaking.
		const transactionTs = txOrderTimestampNow(this.#platform.now());

		// Group the operations by the deepest known partition of each key. The same grouping feeds the tc_items and
		// tc_participants rows below and the prepare fan-out, so the happy path never reads the rows it has
		// just written back from SQLite. The client validates the topology and the range config of the
		// table before anything is written.
		const partitions = this.partitionClient(request.table);
		// The coordinator stores each address, and later sends to it from another client, after a restart
		// too. Only the client that resolved an address can fall back after a miss, so each address must
		// name a partition that exists: no speculative range root of a Bloom hit.
		const participants: PrepareParticipant[] = partitions
			.plan(request.items.map(itemSpan), { speculative: false })
			.map(({ ctx, footprintIndexes }, index) => ({ index, context: ctx, items: footprintIndexes.map((i) => request.items[i]) }));
		const participantOf: number[] = [];
		for (const p of participants) {
			invariant(p.items.length > 0, () => `fokos/tc: participant ${p.context.doName} of transaction ${transactionId} has no items`);
			for (const item of p.items) {
				invariant(participantOf[item.opIndex] === undefined, () => `fokos/tc: operation ${item.opIndex} routes to two participants`);
				participantOf[item.opIndex] = p.index;
			}
		}
		// results_json is positional to the request, and each commit and cancel sends a participant the
		// keys of its tc_items rows. Thus each operation must have its request index and one participant.
		request.items.forEach((item, i) =>
			invariant(
				item.opIndex === i && participantOf[i] !== undefined,
				() => `fokos/tc: operation ${i} of transaction ${transactionId} has opIndex ${item.opIndex} and participant ${participantOf[i]}`,
			),
		);

		const rows = request.items.map((op) => ({
			...op,
			conditionJson: op.condition ? JSON.stringify(op.condition) : null,
			updateJson: op.update ? JSON.stringify(op.update) : null,
			participantIdx: participantOf[op.opIndex],
		}));
		const participantGroupsJson = this.participantGroupsOf(request.table);
		const imageCap = transactionImageCap(
			rows,
			participants.map((p) => p.context.partitionId),
			participantGroupsJson,
		);

		const createdAt = this.#platform.now();
		this.transition(idempotencyToken, () => {
			this.ctx.storage.sql.exec(
				`INSERT INTO tc_state (routing_hash, transaction_id, idempotency_token, state, transaction_ts, created_at, next_recovery_at, operations_hash, image_cap_bytes, participant_groups_json)
                 VALUES (?, ?, ?, 'CREATED', ?, ?, ?, ?, ?, ?)`,
				routingHash,
				transactionId,
				idempotencyToken,
				transactionTs,
				createdAt,
				createdAt + this.config().staleTransactionMs,
				operationsHash,
				imageCap,
				participantGroupsJson,
			);
			for (const op of rows) {
				this.ctx.storage.sql.exec(
					`INSERT INTO tc_items (routing_hash, transaction_id, hk, sk, op_index, operation, data, data_kind, ttl_epoch_utc_seconds, conditions_json, update_json, participant_idx, return_values_on_condition_check_failure)
                     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
					routingHash,
					transactionId,
					op.hashKey,
					op.sortKey,
					op.opIndex,
					op.operation,
					op.data ?? null,
					// data and kind travel together: put carries both; delete/check/update carry neither (NULL kind).
					op.kind === undefined ? null : DATA_KINDS.indexOf(op.kind),
					op.ttlAt ?? null,
					op.conditionJson,
					op.updateJson,
					op.participantIdx,
					op.returnValuesOnConditionCheckFailure === "all_old" ? 1 : 0,
				);
			}
			for (const p of participants) {
				this.ctx.storage.sql.exec(
					`INSERT INTO tc_participants (routing_hash, transaction_id, participant_idx, partition_id) VALUES (?, ?, ?, ?)`,
					routingHash,
					transactionId,
					p.index,
					p.context.partitionId,
				);
			}
		});

		// Durable before the first prepare, so a coordinator that stops after this point still resumes the
		// transaction. The handler can end with a thrown answer, which drops the signals of a local call,
		// so these calls do not go through `call.signal`.
		// The deadline that the insert stored. A second read of the clock can be later than it.
		await this.fokos.scheduleJob(JOB_TX_RECOVERY, createdAt + this.config().staleTransactionMs);
		this.fokos.requestSplitEvaluation();

		return await this.drivePrepare(
			routingHash,
			transactionId,
			idempotencyToken,
			this.config().fanoutRequestBudgetMs,
			new RequestPartitions(),
			{
				transactionTs,
				participants,
			},
		);
	}

	private async resumeTransaction(
		routingHash: RoutingHash,
		existingRow: TcStateRow,
		idempotencyToken: string,
	): Promise<InitiateWriteResponseEncoded> {
		const { transaction_id: transactionId } = existingRow;
		const seen = new RequestPartitions();
		switch (existingRow.state) {
			case "COMMITTED":
				return this.loadFinalResponse(routingHash, transactionId, idempotencyToken, seen, existingRow);
			case "CANCELLED":
				return this.loadFinalResponse(routingHash, transactionId, idempotencyToken, seen, existingRow);
			case "PREPARING": {
				await this.runPrepareRecovery(routingHash, transactionId, idempotencyToken, this.config().fanoutRequestBudgetMs, seen);
				return this.loadFinalResponse(routingHash, transactionId, idempotencyToken, seen);
			}
			case "COMMITTING": {
				await this.runCommit(routingHash, transactionId, idempotencyToken, this.config().fanoutRequestBudgetMs, seen);
				return this.loadFinalResponse(routingHash, transactionId, idempotencyToken, seen);
			}
			case "CANCELLING": {
				await this.runCancel(routingHash, transactionId, idempotencyToken, this.config().fanoutRequestBudgetMs, seen);
				return this.loadFinalResponse(routingHash, transactionId, idempotencyToken, seen);
			}
			case "CREATED":
				return await this.drivePrepare(routingHash, transactionId, idempotencyToken, this.config().fanoutRequestBudgetMs, seen);
		}
	}

	/**
	 * Maps the state machine to the client's answer.
	 *
	 * - COMMITTED: every participant confirmed the commit, so "committed" also promises
	 *   read-your-writes — a caller that receives it can read what it wrote on every participant.
	 * - COMMITTING: the decision is durable and is the point of no return
	 *   (nothing transitions COMMITTING → CANCELLING; the writer of CANCELLING guards on state =
	 *   'PREPARING'), so the transaction WILL commit — but some participant has not applied it yet.
	 *   Answering "committed" would let a caller read a stale value from that participant, so these
	 *   states throw the commit-pending error instead. The `tx_recovery` job finishes the fan-out, and a retry
	 *   with the same token answers "committed" once the last participant confirms.
	 * - CANCELLING / CANCELLED: a cancelled transaction applied nothing anywhere, so outstanding
	 *   cleanup cannot change what the caller observes, and the answer follows the decision. Only
	 *   the lock release lags, and the `tx_recovery` job drives that too.
	 * - CREATED / PREPARING: genuinely undecided — those, and only those, ask the caller to retry.
	 *
	 * `seen` holds the participant answers of this request, which give the `meta` of the answer and of
	 * the pending errors.
	 */
	private loadFinalResponse(
		routingHash: RoutingHash,
		transactionId: string,
		idempotencyToken: string,
		seen = new RequestPartitions(),
		existingRow?: TcStateRow,
	): InitiateWriteResponseEncoded {
		const row = existingRow ?? this.loadStateRow(routingHash, transactionId);
		invariant(row, () => `fokos/tc: no tc_state row for transaction ${transactionId}`);
		switch (row.state) {
			case "COMMITTED":
				// The transaction is all-or-nothing, so "committed" already says every operation applied.
				// Nothing per-item to report, and so no tc_items read on this path.
				return { outcome: "committed", transactionId, idempotencyToken, meta: seen.meta() };
			case "COMMITTING":
				// The outcome is decided and final, but not every participant has applied it yet, so
				// this is not a terminal answer for the caller: retry with the same token.
				throw Object.assign(
					new FokosTransactionPendingError(TRANSACTION_PENDING_CODES.transaction_commit_pending, {
						message: `transaction commit is pending: the decision is durable and the transaction will commit, but not every participant has applied it yet — retry with the same clientRequestToken`,
						attributes: { transactionId, state: row.state },
					}),
					{ meta: seen.meta() },
				);
			case "CANCELLING":
			case "CANCELLED": {
				// CANCELLING writes results_json in the same statement as the state, so a row without it is torn
				// and holds no answer to give.
				if (!row.results_json) {
					throw unexpectedTransactionStateError("a cancelled transaction has no stored results", { transactionId, state: row.state });
				}
				const results = this.loadStoredResults(routingHash, transactionId, row.results_json);
				// results_json is positional to the request and tc_results.op_index is that same request
				// index, so entry i owns the image row with op_index i. The cap already applied before
				// the array was stored, so a replay answers with exactly the images the first call did.
				for (const img of this.loadResultImages(routingHash, transactionId)) {
					const res = results[img.op_index];
					if (res?.outcome !== "rejected" || res.reason.code !== "condition_failed") {
						continue;
					}
					const kind = DATA_KINDS[img.image_kind];
					invariant(kind !== undefined, "fokos/tc: unknown tc_results.image_kind code");
					res.reason.item = {
						hashKey: res.reason.hashKey,
						...(res.reason.sortKey !== undefined ? { sortKey: res.reason.sortKey } : {}),
						data: img.image_data instanceof ArrayBuffer ? new Uint8Array(img.image_data) : img.image_data,
						kind,
						version: img.image_version,
						...(img.image_ttl_epoch_utc_seconds != null ? { ttlAt: img.image_ttl_epoch_utc_seconds } : {}),
					};
				}
				const indexed = results.map((res, i): CoordinatorOperationResultEncoded => {
					const partitionIndex = res.outcome === "rejected" ? seen.rejectedBy(i) : undefined;
					return partitionIndex === undefined ? res : { ...res, partitionIndex };
				});
				return { outcome: "cancelled", transactionId, idempotencyToken, results: indexed, meta: seen.meta() };
			}
			case "CREATED":
			case "PREPARING":
				// No decision yet — the `tx_recovery` job drives it. The outcome can still go either way, so
				// this answer promises nothing and only asks the caller to retry.
				throw Object.assign(
					new FokosTransactionPendingError(TRANSACTION_PENDING_CODES.transaction_undecided, {
						message: "transaction outcome is not yet decided, retry later",
						attributes: { transactionId, state: row.state },
					}),
					{ meta: seen.meta() },
				);
			default: {
				const _exhaustive: never = row.state;
				throw new FokosInternalError(INTERNAL_CODES.unexpected_transaction_state, {
					message: "unexpected transaction state",
					attributes: { transactionId, state: _exhaustive },
				});
			}
		}
	}

	/**
	 * Removes the payload that no step needs after COMMITTING or CANCELLING. The request path does not
	 * call it: a transaction that completes deletes its rows a few milliseconds later, and a strip
	 * before that only adds one write for each item. The `tx_recovery` claim calls it, so a transaction
	 * that does not complete keeps its payload only until its first claim. It writes no row when the
	 * payload is already removed.
	 */
	private stripPayload(routingHash: RoutingHash, transactionId: string): void {
		this.ctx.storage.sql.exec(
			`UPDATE tc_items SET data = NULL, data_kind = NULL, conditions_json = NULL, update_json = NULL
			  WHERE routing_hash = ? AND transaction_id = ?
			    AND (data IS NOT NULL OR data_kind IS NOT NULL OR conditions_json IS NOT NULL OR update_json IS NOT NULL)`,
			routingHash,
			transactionId,
		);
	}

	/**
	 * Moves the transaction to its terminal state, and schedules the `idempotency_sweep` job for the
	 * end of its idempotency window. It does nothing when the transaction already left its
	 * COMMITTING or CANCELLING state.
	 */
	private async completeTransaction(
		routingHash: RoutingHash,
		transactionId: string,
		idempotencyToken: string,
		terminalState: Extract<TCState, "COMMITTED" | "CANCELLED">,
	): Promise<void> {
		const expectedState = terminalState === "COMMITTED" ? "COMMITTING" : "CANCELLING";
		const completedAt = this.#platform.now();
		let transitioned = false;
		this.transition(idempotencyToken, () => {
			const transition = this.ctx.storage.sql.exec(
				`UPDATE tc_state SET state = ?, completed_at = ?, next_recovery_at = NULL WHERE routing_hash = ? AND transaction_id = ? AND state = ?`,
				terminalState,
				completedAt,
				routingHash,
				transactionId,
				expectedState,
			);
			if (transition.rowsWritten === 0) {
				return;
			}
			this.ctx.storage.sql.exec(`DELETE FROM tc_items WHERE routing_hash = ? AND transaction_id = ?`, routingHash, transactionId);
			this.ctx.storage.sql.exec(`DELETE FROM tc_participants WHERE routing_hash = ? AND transaction_id = ?`, routingHash, transactionId);
			this.ctx.storage.sql.exec(`DELETE FROM tc_answer_chunks WHERE routing_hash = ? AND transaction_id = ?`, routingHash, transactionId);
			transitioned = true;
		});
		if (transitioned) {
			await this.fokos.scheduleJob(JOB_IDEMPOTENCY_SWEEP, sweepDueAt(completedAt));
		}
	}

	/**
	 * Records one participant's prepare answer, and its images, in the same storage transaction as the
	 * prepare outcome they belong to. No part of an answer then lives only in memory, so a coordinator
	 * evicted between a participant's answer and the transaction's decision still reads back every
	 * outcome, reason, and image that participant reported.
	 *
	 * It writes only while the transaction is PREPARING. An answer can arrive after another drive has
	 * decided the transaction. That decision has stored its results and deleted the images that the cap
	 * dropped, so a late answer must not change the answers or add an image again.
	 *
	 * The first answer of a participant stays. Each later answer is ignored:
	 * - After an accepted answer, the participant holds its locks until the decision, and it answers each
	 *   later prepare of the transaction with accepted.
	 * - After a rejection, the transaction can only be cancelled, and the cancel releases a lock that a
	 *   later prepare took.
	 *
	 * So the answers of a transaction only grow until the decision. The combined image cap keeps the
	 * images in opIndex order up to the first image that does not fit, and the cap of a transaction never
	 * changes, so an image that is above the cap now stays above it in the merge of
	 * `cancelTransactionInStore`. This method writes the images of the answer, then deletes the stored
	 * images from the highest opIndex until they fit in `image_cap_bytes`. So after each call, a
	 * transaction stores at most its cap of images. Without this bound, one PREPARING transaction can be
	 * larger than the RPC limit of a migration page.
	 *
	 * Returns true when it stored the answer.
	 */
	private storePrepareAnswer(routingHash: RoutingHash, transactionId: string, participantIdx: number, answer: PrepareOutcome): boolean {
		return this.ctx.storage.transactionSync(() => {
			const stateRow = this.loadStateRow(routingHash, transactionId);
			if (stateRow?.state !== "PREPARING") {
				return false;
			}
			// A stored fatal error decides the transaction: it cancels. An answer of a concurrent drive
			// must not hide that error, or let markCommitting record a commit decision.
			const stored = tryOne(
				this.ctx.storage.sql.exec<{ error_json: string | null }>(
					`SELECT error_json FROM tc_participants WHERE routing_hash = ? AND transaction_id = ? AND participant_idx = ?`,
					routingHash,
					transactionId,
					participantIdx,
				),
			);
			if (isFatalPrepareError(stored?.error_json ?? null)) {
				return false;
			}
			const chunks = answer.outcome === "rejected" ? chunkResults(stripImagesFromResults(answer.results)) : [];
			const written = this.ctx.storage.sql.exec(
				`UPDATE tc_participants SET prepare_outcome = ?, answer_json = ?
				  WHERE routing_hash = ? AND transaction_id = ? AND participant_idx = ? AND prepare_outcome IS NULL`,
				answer.outcome,
				chunks[0] ?? null,
				routingHash,
				transactionId,
				participantIdx,
			);
			if (written.rowsWritten === 0) {
				return false;
			}
			for (let i = 1; i < chunks.length; i++) {
				this.ctx.storage.sql.exec(
					`INSERT OR REPLACE INTO tc_answer_chunks (routing_hash, transaction_id, participant_idx, chunk_index, answer_json) VALUES (?, ?, ?, ?, ?)`,
					routingHash,
					transactionId,
					participantIdx,
					i,
					chunks[i],
				);
			}
			if (answer.outcome !== "rejected") {
				return true;
			}
			let storedBytes = stateRow.image_bytes_stored;
			for (const res of answer.results) {
				if (res.outcome !== "rejected" || res.reason.code !== "condition_failed" || !res.reason.item) {
					continue;
				}
				const img = res.reason.item;
				// image_data is an ANY column: text and JSON text bind as TEXT, bytes bind as a BLOB, exactly
				// as the partition returned them. Nothing JSON-encodes an image anywhere on this path. The
				// count uses `octet_length`, as the delete below does, so the two always agree.
				const { bytes } = this.ctx.storage.sql
					.exec<{ bytes: number }>(
						`INSERT OR REPLACE INTO tc_results (routing_hash, transaction_id, op_index, image_kind, image_version, image_ttl_epoch_utc_seconds, image_data)
						 VALUES (?, ?, ?, ?, ?, ?, ?) RETURNING octet_length(image_data) AS bytes`,
						routingHash,
						transactionId,
						res.opIndex,
						DATA_KINDS.indexOf(img.kind),
						img.version,
						img.ttlAt ?? null,
						img.data,
					)
					.one();
				storedBytes += bytes;
			}
			if (storedBytes === stateRow.image_bytes_stored) {
				return true;
			}
			// The cap keeps the images in opIndex order up to the first image that does not fit. So while the
			// stored images are above the cap, the stored image with the highest opIndex is not in the final
			// results, and the loop deletes it. Each image is deleted at most one time.
			while (storedBytes > stateRow.image_cap_bytes) {
				const top = tryOne(
					this.ctx.storage.sql.exec<{ op_index: number; bytes: number }>(
						`SELECT op_index, octet_length(image_data) AS bytes FROM tc_results
						  WHERE routing_hash = ? AND transaction_id = ? ORDER BY op_index DESC LIMIT 1`,
						routingHash,
						transactionId,
					),
				);
				invariant(top, () => `fokos/tc: transaction ${transactionId} counts ${storedBytes} image bytes and stores no image`);
				this.ctx.storage.sql.exec(
					`DELETE FROM tc_results WHERE routing_hash = ? AND transaction_id = ? AND op_index = ?`,
					routingHash,
					transactionId,
					top.op_index,
				);
				storedBytes -= top.bytes;
			}
			this.ctx.storage.sql.exec(
				`UPDATE tc_state SET image_bytes_stored = ? WHERE routing_hash = ? AND transaction_id = ?`,
				storedBytes,
				routingHash,
				transactionId,
			);
			return true;
		});
	}

	/**
	 * Records why a participant's prepare threw after its retries, so the cancel reports the cause. A
	 * participant that has answered keeps its answer, and recovery can still re-prepare one that has not.
	 * It writes only while the transaction is PREPARING: after the decision, the stored results already
	 * hold the cause.
	 *
	 * The first stored fatal error stays (`isFatalPrepareError`). A later error of a concurrent drive,
	 * for example a transport failure, must not replace it, because recovery cancels on it. A new error
	 * can replace a transient one. The read and the write run in one storage transaction.
	 */
	private storePrepareError(routingHash: RoutingHash, transactionId: string, participantIdx: number, err: unknown): void {
		dropCallCost(err);
		this.ctx.storage.transactionSync(() => {
			const row = tryOne(
				this.ctx.storage.sql.exec<{ error_json: string | null }>(
					`SELECT p.error_json FROM tc_participants p
					   JOIN tc_state s ON s.routing_hash = p.routing_hash AND s.transaction_id = p.transaction_id
					  WHERE p.routing_hash = ? AND p.transaction_id = ? AND p.participant_idx = ? AND p.prepare_outcome IS NULL
					    AND s.state = 'PREPARING'`,
					routingHash,
					transactionId,
					participantIdx,
				),
			);
			if (!row || isFatalPrepareError(row.error_json)) {
				return;
			}
			// The route hints of the participant are for its callers, and nothing reads them back here.
			const wire = FokosError.toWire(err);
			delete wire.fields?.routing;
			this.ctx.storage.sql.exec(
				`UPDATE tc_participants SET error_json = ? WHERE routing_hash = ? AND transaction_id = ? AND participant_idx = ?`,
				JSON.stringify(wire),
				routingHash,
				transactionId,
				participantIdx,
			);
		});
	}

	/**
	 * Merges every participant's stored answer into the transaction's outcome and records the durable
	 * transition to CANCELLING.
	 *
	 * Both drivePrepare and runPrepareRecovery call it, so the two writers of CANCELLING cannot merge
	 * differently: the answers come from storage, never from what the caller still holds in memory.
	 */
	private cancelTransactionInStore(routingHash: RoutingHash, transactionId: string, idempotencyToken: string): void {
		this.transition(idempotencyToken, () => {
			const stateRow = this.loadStateRow(routingHash, transactionId);
			if (stateRow?.state !== "PREPARING") {
				return;
			}
			const items = this.loadItems(routingHash, transactionId);
			const itemsByParticipant = groupByParticipant(items);
			const answers = this.loadAnswerResults(routingHash, transactionId);

			// results_json is positional to the request: entry i answers the operation the caller sent at
			// index i. db.ts assigns op_index from the request array, so a transaction of n operations
			// fills 0..n-1, and loadFinalResponse joins a stored image to its entry by that same index.
			// An operation no participant reported stays not_evaluated rather than shifting its neighbours.
			const merged: ParticipantOperationResultEncoded[] = items.map((_item, i) => ({ outcome: "not_evaluated", opIndex: i }));
			for (const p of this.loadParticipants(routingHash, transactionId)) {
				const owned = itemsByParticipant.get(p.participant_idx) ?? [];
				const answer = p.prepare_outcome === "rejected" ? answers.get(p.participant_idx) : undefined;
				let answered: ParticipantOperationResultEncoded[];
				if (p.prepare_outcome === "accepted") {
					// An accepted participant sends no array: the lock it holds is the proof that its check
					// pass accepted every operation it owns.
					answered = owned.map((item) => ({ outcome: "passed", opIndex: item.op_index }));
				} else if (answer !== undefined) {
					answered = answer;
				} else {
					// The participant could not run its operations, so each of them reports why.
					const failure = this.participantFailure(p);
					answered = owned.map((item) => ({
						outcome: "failed",
						opIndex: item.op_index,
						code: failure.code,
						error_id: failure.error_id,
					}));
				}
				for (const r of answered) {
					if (r.opIndex >= 0 && r.opIndex < merged.length) {
						merged[r.opIndex] = r;
					}
				}
			}

			// Two participants can each answer under the cap and together exceed it, so the coordinator
			// caps the whole array once more before it stores one.
			applyImageCap(merged, stateRow.image_cap_bytes);
			// The operations whose image the cap dropped, so their tc_results rows go once the write wins.
			const cappedOutOpIndexes = merged
				.filter((r) => r.outcome === "rejected" && r.itemOmitted === "response_too_large")
				.map((r) => r.opIndex);

			// results_json holds outcome codes, reasons (keys only), and itemOmitted. opIndex is implied
			// by the position, imageBytes was only ever for the cap, and the images live in tc_results.
			const finalResults: TransactWriteOperationResultEncoded[] = merged.map((r) => {
				switch (r.outcome) {
					case "rejected":
						return {
							outcome: "rejected",
							reason: reasonWithoutImage(r.reason),
							...(r.itemOmitted ? { itemOmitted: r.itemOmitted } : {}),
						};
					case "failed":
						return { outcome: "failed", code: r.code, error_id: r.error_id };
					default:
						return { outcome: r.outcome };
				}
			});

			const chunks = chunkResults(finalResults);
			const transition = this.ctx.storage.sql.exec(
				`UPDATE tc_state SET state = 'CANCELLING', results_json = ? WHERE routing_hash = ? AND transaction_id = ? AND state = 'PREPARING'`,
				chunks[0],
				routingHash,
				transactionId,
			);
			// Another writer already decided this transaction. Its results_json names the images that are
			// on disk, so deleting any of them here would strand its answer without one.
			if (transition.rowsWritten === 0) {
				return;
			}
			for (let i = 1; i < chunks.length; i++) {
				this.ctx.storage.sql.exec(
					`INSERT OR REPLACE INTO tc_result_chunks (routing_hash, transaction_id, chunk_index, results_json) VALUES (?, ?, ?, ?)`,
					routingHash,
					transactionId,
					i,
					chunks[i],
				);
			}

			for (const opIndex of cappedOutOpIndexes) {
				this.ctx.storage.sql.exec(
					`DELETE FROM tc_results WHERE routing_hash = ? AND transaction_id = ? AND op_index = ?`,
					routingHash,
					transactionId,
					opIndex,
				);
			}
		});
	}

	/**
	 * Why a participant could not run its operations, read only once the transaction is cancelling, when
	 * nothing re-prepares it. A NULL row is the prepare that threw after its retries, and error_json holds
	 * why; with no error, the coordinator stopped between the throw and the write. A rejected row whose
	 * answer cannot be read back reports unexpected_transaction_state.
	 */
	private participantFailure(p: TcParticipantRow): FokosErrorWire {
		if (p.prepare_outcome === "rejected") {
			return FokosError.toWire(unexpectedTransactionStateError("a rejected prepare answer cannot be read back"));
		}
		if (p.error_json) {
			return JSON.parse(p.error_json) as FokosErrorWire;
		}
		return FokosError.toWire(
			new FokosUnavailableError(UNAVAILABLE_CODES.prepare_unanswered, {
				message: "a participant did not answer the prepare",
				attributes: { partitionId: p.partition_id },
			}),
		);
	}

	/** The client of the partitions of the table that `ctx` names. The client is cheap to make. */
	private partitionClient(ctx: FokosDBTableConfig): FokosShardingClient<FokosDBPolicy, PartitionOps> {
		// TODO: Consider caching the client for repeated use to avoid creating a new instance each time.
		const topologyCache = topologyCacheFor(
			ctx,
			"nsFp",
			(promise) => this.ctx.waitUntil(promise),
			this.#platform,
			this.topologyRefreshSettings(),
		);
		return new FokosShardingClient<FokosDBPolicy, PartitionOps>({
			topology: ctx.topology,
			rangeConfig: ctx.rangeConfig,
			policy: ctx.policy,
			policyVersion: ctx.policyVersion,
			stub: (c, doName) => partitionStubByName(this.#namespaces, c, doName),
			routingHashSeedResolver: this.#seedResolver,
			platform: this.#platform,
			...(topologyCache === undefined ? {} : { topologyCache }),
		});
	}

	/**
	 * The `participant_groups_json` of a new transaction of `table`: one group, the table of this
	 * coordinator. `participantContext` later builds the shard group and the jurisdiction from the
	 * identity of this coordinator, so the table must be the table that this coordinator serves.
	 */
	private participantGroupsOf(table: FokosDBTableConfig): string {
		const own = this.fokos.routeContext().topology;
		invariant(
			table.topology.shardGroup === partitionShardGroupOfCoordinator(own.shardGroup) && table.topology.jurisdiction === own.jurisdiction,
			() => `fokos/tc: the table ${table.topology.shardGroup} is not the table of the coordinator group ${own.shardGroup}`,
		);
		const groups: ParticipantGroups = {
			v: PARTICIPANT_GROUPS_VERSION,
			g: [{ rootTreesN: table.topology.rootTreesN, hashSplitN: table.topology.hashSplitN }],
		};
		return JSON.stringify(groups);
	}

	/**
	 * The route context of a stored participant. The shard group, the jurisdiction, the range
	 * configuration, and the policy come from the identity of this coordinator, and the tree shape from
	 * the group of the participant. A restore that rewrites the identity thus also moves every participant.
	 */
	private participantContext(
		groups: readonly ParticipantGroup[],
		p: Pick<TcParticipantRow, "group_idx" | "partition_id">,
	): FokosDBRouteContext {
		const group = groups[p.group_idx];
		invariant(group !== undefined, () => `fokos/tc: participant ${p.partition_id} has the group ${p.group_idx}, which is not stored`);
		const own = this.fokos.routeContext();
		const shardGroup = partitionShardGroupOfCoordinator(own.topology.shardGroup);
		return {
			protocol: FOKOS_PROTOCOL_LEVEL,
			partitionId: p.partition_id,
			doName: PartitionIdHelper.doName(shardGroup, PartitionIdHelper.partitionIdToBytes(p.partition_id)),
			topology: { ...own.topology, shardGroup, rootTreesN: group.rootTreesN, hashSplitN: group.hashSplitN },
			rangeConfig: own.rangeConfig,
			policy: own.policy,
			policyVersion: own.policyVersion,
		};
	}

	private topologyRefreshSettings() {
		const config = this.config();
		return { refreshMs: config.topologyRefreshMs, refreshTimeoutMs: config.topologyRefreshTimeoutMs };
	}

	/**
	 * The retry rule of a commit or a cancel fan-out. It retries until the deadline, on the wall clock and
	 * on the clock of this coordinator, and a participant past the deadline stays unconfirmed for the
	 * `tx_recovery` job.
	 */
	private fanoutRetry(deadlineMs: number): FokosRetryPolicy {
		const { baseDelayMs, maxDelayMs } = this.config().participantRetry;
		return { shouldRetry: () => this.#platform.now() <= deadlineMs, baseDelayMs, maxDelayMs };
	}

	/** The reference that each participant stores in its lock, and calls back on recovery. */
	private coordinatorRef(idempotencyToken: string): CoordinatorRef {
		return { v: COORDINATOR_REF_VERSION, doName: this.fokos.routeContext().doName, idempotencyToken };
	}

	/**
	 * Writes the commit decision: PREPARING moves to COMMITTING. This is the point of no return.
	 *
	 * The stored answers decide, not the answers that the caller holds in memory. Every participant
	 * must have a stored accepted answer. Two drives of one transaction can run at the same time, and a
	 * participant keeps only its first answer. Thus a participant can reject the prepare of one drive and
	 * then accept the prepare of the other drive. The drive that got the accept sees only accepted answers
	 * in memory, but the stored answer is the rejection, and the transaction must cancel.
	 *
	 * The statement writes nothing when the state is not PREPARING. In that case, another drive has
	 * already written a decision, and the caller follows the stored state.
	 */
	private markCommitting(routingHash: RoutingHash, transactionId: string, idempotencyToken: string): void {
		this.transition(idempotencyToken, () =>
			this.ctx.storage.sql.exec(
				`UPDATE tc_state SET state = 'COMMITTING' WHERE routing_hash = ?1 AND transaction_id = ?2 AND state = 'PREPARING'
				   AND NOT EXISTS (SELECT 1 FROM tc_participants WHERE routing_hash = ?1 AND transaction_id = ?2 AND prepare_outcome IS NOT 'accepted')`,
				routingHash,
				transactionId,
			),
		);
	}

	/**
	 * `fanout` is the in-memory form of the rows `initiateWrite` has just written. It is passed only
	 * on that path, where the rows are already durable and identical to it, so the prepare does not
	 * read them back and parse every plan and context again. Every other caller (a resumed CREATED
	 * transaction, the `tx_recovery` job, recovery) has no in-memory copy and loads the fan-out from SQLite.
	 */
	private async drivePrepare(
		routingHash: RoutingHash,
		transactionId: string,
		idempotencyToken: string,
		requestBudgetMs: number,
		seen = new RequestPartitions(),
		fanout?: PrepareFanout,
	): Promise<InitiateWriteResponseEncoded> {
		const row = this.transition(idempotencyToken, () => {
			this.ctx.storage.sql.exec(
				`UPDATE tc_state SET state = 'PREPARING' WHERE routing_hash = ? AND transaction_id = ? AND state = 'CREATED'`,
				routingHash,
				transactionId,
			);
			return this.loadStateRow(routingHash, transactionId);
		});
		invariant(row, () => `fokos/tc: drivePrepare found no tc_state row for transaction ${transactionId}`);
		// Another drive can start between the insert of the transaction and this call, for example a
		// retry with the same token. When that drive has already decided, a prepare from this drive can
		// lock keys after the cancel released them.
		if (row.state !== "PREPARING") {
			return this.loadFinalResponse(routingHash, transactionId, idempotencyToken, seen, row);
		}

		const { transactionTs, participants } = fanout ?? this.loadPrepareFanout(routingHash, transactionId);
		// Each participant stores this reference in its lock, and calls it back on recovery.
		const coordinator = this.coordinatorRef(idempotencyToken);
		const retry = this.config().participantRetry;

		const prepareResults = await Promise.allSettled(
			participants.map(async (p) => {
				const answer = await this.partitionClient(p.context)
					.send(
						"txPrepare",
						p.context,
						{ transactionId, coordinator, transactionTimestamp: transactionTs, items: p.items },
						// Backpressure is deterministic for the life of this transaction: the partition is over
						// its cap, and a split will not land inside a retry budget of a few seconds. Retrying
						// only adds latency before the same cancellation.
						{ retry: prepareRetry(retry, retry.prepareMaxAttempts) },
					)
					.catch((err: unknown) => {
						// FIXME: a participant address from a wrong topology hint cancels the transaction. Fall back
						// to the root of the participant instead.
						//
						// The participant address comes from `resolveAll` with a topology hint. This send uses
						// another client instance, so the client cannot fall back after a miss. A miss is
						// `hash_partition_not_initialized` or `range_partition_not_initialized` with
						// `attributes.doName === p.context.doName`. The partition refuses it before any handler
						// runs, so nothing is prepared there. Today the miss uses all the prepare attempts, and
						// then the transaction is cancelled.
						//
						// Example: `db.destroy()` deletes `fokos.p.users~h.0.0`, and the application makes table
						// `users` again on the same partition namespace. For some seconds, the topology cache of this coordinator
						// still names `h.0.0` for key "bob". `initiateWrite` stores `fokos.p.users~h.0.0` as the
						// address of the participant of "bob". Each `txPrepare` to it misses, and the caller gets
						// `transaction_cancelled`, although the root `fokos.p.users~h.0` can serve "bob".
						//
						// The cancel of such a transaction completes: `runCancel` counts a partition with no
						// identity as cancelled, because it holds no lock.
						//
						// A fix must not only write the root to `partition_id` of the participant. Another
						// participant of the same root tree can then send its keys to the same owner in another
						// commit, and the commit of each one throws `commit_keyset_mismatch`, because each owner
						// must receive all its keys of the transaction in one sub-request. Example: the hint
						// names `h.5.0` for key "a" and `h.5.1` for key "b", and both miss. With only the root
						// `h.5` written for both, `h.5` gets the commit of {a} and then the commit of {b}, but it
						// holds the locks of {a, b}. Thus a fix must move each participant of the root tree to
						// the root while the transaction is PREPARING, and send one commit and one cancel for
						// each `partition_id` with all its keys.
						this.storePrepareError(routingHash, transactionId, p.index, err);
						throw err;
					});
				seen.addPrepare(answer, this.storePrepareAnswer(routingHash, transactionId, p.index, answer.value));
				return { participantIdx: p.index, result: answer.value };
			}),
		);

		const allAccepted = prepareResults.every((r) => r.status === "fulfilled" && r.value.result.outcome === "accepted");

		if (allAccepted) {
			// All answers in memory are accepted. markCommitting checks the stored answers again.
			this.markCommitting(routingHash, transactionId, idempotencyToken);
			await this.runCommit(routingHash, transactionId, idempotencyToken, requestBudgetMs, seen).catch((e: unknown) => {
				// A split moved the token: the client retries, and the new owner commits.
				if (FokosError.isCode(e, SHARDING_UNAVAILABLE_CODES.partition_migrating)) {
					throw e;
				}
				console.error({
					message: "fokos/tc: background commit failed",
					transactionId,
					idempotencyToken,
					error: String(e),
				});
			});
			return this.loadFinalResponse(routingHash, transactionId, idempotencyToken, seen);
		}

		this.cancelTransactionInStore(routingHash, transactionId, idempotencyToken);
		await this.runCancel(routingHash, transactionId, idempotencyToken, requestBudgetMs, seen);
		return this.loadFinalResponse(routingHash, transactionId, idempotencyToken, seen);
	}

	/**
	 * `requestBudgetMs` bounds the retries of the fan-out: `fanoutRequestBudgetMs` when a request waits
	 * on it, and the rest of `alarmRecoveryBudgetMs` for the `tx_recovery` job. A participant with no answer at the deadline
	 * stays unconfirmed, and the transaction stays non-terminal for the `tx_recovery` job.
	 */
	private async runCommit(
		routingHash: RoutingHash,
		transactionId: string,
		idempotencyToken: string,
		requestBudgetMs: number,
		seen = new RequestPartitions(),
	): Promise<void> {
		// More than one drive of a transaction can run at the same time: the request, a retry with the
		// same token, the `tx_recovery` job, and a participant's recovery call. Each drive sends commits
		// only when the stored decision is commit. A drive whose own decision lost sends nothing.
		//
		// This step writes no row: markCommitting already wrote the decision.
		const stateRow = this.transition(idempotencyToken, () => this.loadStateRow(routingHash, transactionId));
		invariant(stateRow, () => `fokos/tc: runCommit found no tc_state row for transaction ${transactionId}`);
		if (stateRow.state !== "COMMITTING") {
			return;
		}

		// Keys only, as in runCancel: every participant applies the payload from its own
		// pending_transactions rows, which prepare wrote, so the commit RPC carries routing
		// information and never up to MAX_PAYLOAD_BYTES_PER_TX of data the participant already holds.
		const keysByParticipant = groupByParticipant(this.loadItemKeys(routingHash, transactionId));
		const deadlineMs = this.#platform.now() + requestBudgetMs;

		// A participant with a stored 'committed' outcome got its commit from an earlier drive, and this
		// drive does not send it again.
		const pendingParticipants = this.ctx.storage.sql
			.exec<TcParticipantRow>(
				`SELECT transaction_id, participant_idx, group_idx, partition_id, prepare_outcome, commit_outcome, cancel_outcome
                 FROM tc_participants WHERE routing_hash = ? AND transaction_id = ? AND commit_outcome IS NULL`,
				routingHash,
				transactionId,
			)
			.toArray();
		const pendingKeys = pendingParticipants.map((p) => {
			// markCommitting writes COMMITTING only after every participant has a stored accept. runCancel
			// writes a cancel outcome only in CANCELLING, and CANCELLING never becomes COMMITTING. A commit
			// to a participant that did not accept, or that released its locks, breaks atomicity.
			invariant(
				p.prepare_outcome === "accepted" && p.cancel_outcome === null,
				() =>
					`fokos/tc: participant ${p.partition_id} of committing transaction ${transactionId} has prepare ${p.prepare_outcome} and cancel ${p.cancel_outcome}`,
			);
			const keys = keysByParticipant.get(p.participant_idx);
			// initiateWrite makes a participant only from the items that route to it, and nothing deletes
			// an item before completeTransaction. A commit with no keys does not release the locks.
			invariant(keys?.length, () => `fokos/tc: participant ${p.partition_id} of transaction ${transactionId} has no items`);
			return toTransactionItemKeys(keys);
		});

		// Each result is the index of a participant that confirmed the commit, or null.
		const groups = parseParticipantGroups(stateRow.participant_groups_json);
		const results = await Promise.allSettled(
			pendingParticipants.map(async (p, i): Promise<number | null> => {
				// Past the request budget, stop dispatching: this participant stays unconfirmed, the
				// transaction stays in COMMITTING, the caller receives the commit-pending error, and the
				// `tx_recovery` job finishes the fan-out.
				if (this.#platform.now() > deadlineMs) {
					return null;
				}
				const pCtx = this.participantContext(groups, p);
				seen.add(
					await this.partitionClient(pCtx).send(
						"txCommit",
						pCtx,
						{ transactionId, transactionTimestamp: stateRow.transaction_ts, items: pendingKeys[i] },
						{ retry: this.fanoutRetry(deadlineMs) },
					),
				);
				return p.participant_idx;
			}),
		);
		const confirmed = results.flatMap((r) => (r.status === "fulfilled" && r.value !== null ? [r.value] : []));

		// Usual path: every pending participant confirmed in this drive. The transaction completes now,
		// and completeTransaction deletes the tc_participants rows. Thus the drive writes no
		// 'committed' outcome, because nothing reads it.
		//
		// Other path: some participant did not confirm. The drive stores the confirmed outcomes, so that a
		// later drive sends only the commits that are missing. A missing outcome is not an error: a commit
		// that the participant already applied gets the idempotent success, and the participant writes
		// nothing. Then the drive counts the stored outcomes, because a parallel drive can have stored
		// the outcomes that this drive did not get.
		if (confirmed.length < pendingParticipants.length) {
			const uncommitted = this.ctx.storage.transactionSync(() => {
				for (const participantIdx of confirmed) {
					this.ctx.storage.sql.exec(
						`UPDATE tc_participants SET commit_outcome = 'committed'
						  WHERE routing_hash = ?1 AND transaction_id = ?2 AND participant_idx = ?3 AND commit_outcome IS NULL
						    AND EXISTS (SELECT 1 FROM tc_state WHERE routing_hash = ?1 AND transaction_id = ?2 AND state = 'COMMITTING')`,
						routingHash,
						transactionId,
						participantIdx,
					);
				}
				return one(
					this.ctx.storage.sql.exec<{ n: number }>(
						`SELECT COUNT(*) as n FROM tc_participants WHERE routing_hash = ? AND transaction_id = ? AND commit_outcome IS NULL`,
						routingHash,
						transactionId,
					),
				).n;
			});
			if (uncommitted > 0) {
				return;
			}
		}
		await this.completeTransaction(routingHash, transactionId, idempotencyToken, "COMMITTED");
	}

	/** `requestBudgetMs` bounds the fan-out exactly as it does in runCommit. */
	private async runCancel(
		routingHash: RoutingHash,
		transactionId: string,
		idempotencyToken: string,
		requestBudgetMs: number,
		seen = new RequestPartitions(),
	): Promise<void> {
		// Sends cancels only when the stored decision is cancel, to avoid racy runs breaking atomicity.
		// A cancel after a commit decision makes a participant release a lock that the commit must apply,
		// and the participant then answers that commit with the idempotent success.
		const stateRow = this.loadStateRow(routingHash, transactionId);
		if (stateRow?.state !== "CANCELLING") {
			return;
		}
		const groups = parseParticipantGroups(stateRow.participant_groups_json);
		// Keys only: cancel routes on them but never reads the payload, and this path runs on every
		// contended transaction, so loading up to MAX_PAYLOAD_BYTES of item data would be pure waste.
		// tc_items is written before any prepare RPC, so a NULL-outcome participant still gets its keys.
		const keysByParticipant = groupByParticipant(this.loadItemKeys(routingHash, transactionId));
		const deadlineMs = this.#platform.now() + requestBudgetMs;

		// Cancel any participant not yet cancelled — this includes both
		// confirmed 'accepted' and NULL-outcome participants that may have silently locked items
		// (e.g., response lost in transit). FokosDBPartitionDO.cancel is a no-op DELETE, so sending it
		// to a participant that never prepared is safe.
		const pendingParticipants = this.ctx.storage.sql
			.exec<TcParticipantRow>(
				`SELECT transaction_id, participant_idx, group_idx, partition_id, prepare_outcome, commit_outcome, cancel_outcome
                 FROM tc_participants WHERE routing_hash = ? AND transaction_id = ? AND cancel_outcome IS NULL`,
				routingHash,
				transactionId,
			)
			.toArray();
		// runCommit stores a commit outcome only in COMMITTING, and COMMITTING never becomes CANCELLING.
		// A cancel to a participant that applied the commit breaks atomicity.
		for (const p of pendingParticipants) {
			invariant(
				p.commit_outcome === null,
				() => `fokos/tc: participant ${p.partition_id} of cancelling transaction ${transactionId} has commit ${p.commit_outcome}`,
			);
		}

		await Promise.allSettled(
			pendingParticipants.map(async (p) => {
				// Past the request budget, stop dispatching: this participant stays unconfirmed, the
				// transaction stays in CANCELLING, and the `tx_recovery` job finishes the fan-out. The caller
				// still receives the cancelled outcome, which applied nothing anywhere.
				if (this.#platform.now() > deadlineMs) {
					return;
				}
				const pCtx = this.participantContext(groups, p);
				const keys = toTransactionItemKeys(keysByParticipant.get(p.participant_idx) ?? []);
				const retry = this.fanoutRetry(deadlineMs);
				try {
					seen.add(
						await this.partitionClient(pCtx).send(
							"txCancel",
							pCtx,
							{ transactionId, items: keys },
							{
								retry: {
									...retry,
									shouldRetry: (err, nextAttempt) => !hasNoIdentity(err, pCtx.doName) && retry.shouldRetry(err, nextAttempt),
								},
							},
						),
					);
				} catch (err) {
					// A partition with no identity holds no lock of this transaction, so the cancel is done
					// there. A retry cannot change this: only the `init` action or a `destroy` changes the identity.
					if (!hasNoIdentity(err, pCtx.doName)) {
						throw err;
					}
				}
				this.ctx.storage.sql.exec(
					`UPDATE tc_participants SET cancel_outcome = 'cancelled' WHERE routing_hash = ? AND transaction_id = ? AND participant_idx = ?`,
					routingHash,
					transactionId,
					p.participant_idx,
				);
			}),
		);

		// Only advance to CANCELLED once every eligible participant is confirmed — otherwise leave
		// in CANCELLING so the `tx_recovery` job retries the remaining ones.
		const stillPending = one(
			this.ctx.storage.sql.exec<{ n: number }>(
				`SELECT COUNT(*) as n FROM tc_participants WHERE routing_hash = ? AND transaction_id = ? AND commit_outcome IS NULL AND cancel_outcome IS NULL`,
				routingHash,
				transactionId,
			),
		).n;
		if (stillPending === 0) {
			await this.completeTransaction(routingHash, transactionId, idempotencyToken, "CANCELLED");
		}
	}

	private async runPrepareRecovery(
		routingHash: RoutingHash,
		transactionId: string,
		idempotencyToken: string,
		requestBudgetMs: number,
		seen = new RequestPartitions(),
	): Promise<void> {
		const stateRow = this.loadStateRow(routingHash, transactionId);
		if (stateRow?.state !== "PREPARING") {
			return;
		}

		const itemsByParticipant = groupByParticipant(this.loadItems(routingHash, transactionId));
		const groups = parseParticipantGroups(stateRow.participant_groups_json);
		const coordinator = this.coordinatorRef(idempotencyToken);

		const existingParticipants = this.loadParticipants(routingHash, transactionId);

		const nullParticipants = existingParticipants.filter((p) => p.prepare_outcome === null);
		// A fatal error that an earlier drive stored, for example before a restart. The same prepare
		// gets the same error, so the drive cancels at once and sends no prepare.
		if (nullParticipants.some((p) => isFatalPrepareError(p.error_json))) {
			this.cancelTransactionInStore(routingHash, transactionId, idempotencyToken);
			await this.runCancel(routingHash, transactionId, idempotencyToken, requestBudgetMs, seen);
			return;
		}
		const retry = this.config().participantRetry;

		await Promise.allSettled(
			nullParticipants.map(async (p) => {
				const pCtx = this.participantContext(groups, p);
				const partitionItems = toTransactionItems(itemsByParticipant.get(p.participant_idx) ?? []);
				const answer = await this.partitionClient(pCtx)
					.send(
						"txPrepare",
						pCtx,
						{ transactionId, coordinator, transactionTimestamp: stateRow.transaction_ts, items: partitionItems },
						// Same as the first prepare pass: an over-size partition will not clear by retrying.
						{ retry: prepareRetry(retry, retry.prepareRecoveryMaxAttempts) },
					)
					.catch((err: unknown) => {
						this.storePrepareError(routingHash, transactionId, p.participant_idx, err);
						throw err;
					});
				seen.addPrepare(answer, this.storePrepareAnswer(routingHash, transactionId, p.participant_idx, answer.value));
			}),
		);

		const allParticipants = this.loadParticipants(routingHash, transactionId);
		// A participant that is still NULL threw again. A transient throw is retryable: on its own it
		// decides nothing, so the transaction stays PREPARING for the `tx_recovery` job to drive later.
		// Only a real rejection, a fatal error of this fan-out or of a concurrent drive, or exceeding the
		// hold deadline commits the transaction to cancelling; cancelTransactionInStore then reports a
		// still-NULL participant with the error it stored.
		const anyRejected = allParticipants.some(
			(p) => p.prepare_outcome === "rejected" || (p.prepare_outcome === null && isFatalPrepareError(p.error_json)),
		);
		const allAccepted = allParticipants.every((p) => p.prepare_outcome === "accepted");
		const heldTooLong = this.#platform.now() - stateRow.created_at > maxPreparingHoldMs(this.config());

		if (allAccepted) {
			this.markCommitting(routingHash, transactionId, idempotencyToken);
			await this.runCommit(routingHash, transactionId, idempotencyToken, requestBudgetMs, seen);
		} else if (anyRejected || heldTooLong) {
			this.cancelTransactionInStore(routingHash, transactionId, idempotencyToken);
			await this.runCancel(routingHash, transactionId, idempotencyToken, requestBudgetMs, seen);
		}
		// If some participants are still NULL and under the hold deadline, leave in PREPARING; the `tx_recovery` job retries it.
	}

	/**
	 * One step of the `tx_recovery` job: drives the due transactions, earliest `next_recovery_at`
	 * first, for at most `recoveryScanRows` transactions and `alarmRecoveryBudgetMs`. At most
	 * `recoveryConcurrentDrives` drives run at the same time.
	 *
	 * Each worker claims one transaction and then drives it. When the drive ends, the worker claims the
	 * next one. The claim is synchronous, so two workers never claim the same transaction. The claim
	 * moves `next_recovery_at` forward with `nextRecoveryAt`, so a transaction that the drive does not
	 * finish, for example because a participant is down, goes behind the others. A transaction that the
	 * step does not reach keeps its place. Each drive gets at most `fanoutRequestBudgetMs`. Thus one
	 * participant that does not answer holds only one worker for that time, and the other workers
	 * continue.
	 */
	private async recoverStaleTransactions(): Promise<void> {
		const startedAt = this.#platform.now();
		const { staleTransactionMs, recoveryScanRows, recoveryConcurrentDrives, alarmRecoveryBudgetMs, fanoutRequestBudgetMs } = this.config();
		let claimed = 0;
		const worker = async (): Promise<void> => {
			while (claimed < recoveryScanRows) {
				const remainingMs = startedAt + alarmRecoveryBudgetMs - this.#platform.now();
				if (remainingMs <= 0) {
					return;
				}
				const [row] = this.claimDueTransactions(startedAt, 1, staleTransactionMs);
				if (!row) {
					return;
				}
				claimed++;
				try {
					await this.driveTransaction(
						row.routingHash,
						row.transaction_id,
						row.idempotency_token,
						row.state,
						Math.min(fanoutRequestBudgetMs, remainingMs),
					);
				} catch (e) {
					console.error({
						message: "fokos/tc: recovery failed",
						transactionId: row.transaction_id,
						state: row.state,
						error: String(e),
					});
				}
			}
		};
		await Promise.all(Array.from({ length: recoveryConcurrentDrives }, worker));
	}

	/**
	 * The transactions whose `next_recovery_at` is at or before `dueAt`, earliest first, at most `limit`
	 * of them, each with its `next_recovery_at` moved forward in the same storage transaction. The scan
	 * keeps its time order over all routingHashes, and each row keeps its own routingHash. The same
	 * storage transaction removes the payload of a claimed transaction that is past its prepare. The step
	 * passes its start time as `dueAt`, and a claim moves the time past it, so one step claims a
	 * transaction at most one time.
	 */
	private claimDueTransactions(
		dueAt: number,
		limit: number,
		staleTransactionMs: number,
	): { routingHash: RoutingHash; transaction_id: string; idempotency_token: string; state: TCState }[] {
		const now = this.#platform.now();
		return this.ctx.storage.transactionSync(() => {
			const rows = this.ctx.storage.sql
				.exec<{ routing_hash: ArrayBuffer; transaction_id: string; idempotency_token: string; state: TCState; created_at: number }>(
					`SELECT routing_hash, transaction_id, idempotency_token, state, created_at FROM tc_state
					  WHERE completed_at IS NULL AND next_recovery_at <= ? ORDER BY next_recovery_at LIMIT ?`,
					dueAt,
					limit,
				)
				.toArray()
				.map(({ routing_hash, ...row }) => ({ ...row, routingHash: routingHashFromBlob(routing_hash) }));
			for (const row of rows) {
				this.ctx.storage.sql.exec(
					`UPDATE tc_state SET next_recovery_at = ? WHERE routing_hash = ? AND transaction_id = ?`,
					nextRecoveryAt(now, row.created_at, staleTransactionMs),
					row.routingHash,
					row.transaction_id,
				);
				if (isPastPrepare(row.state)) {
					this.stripPayload(row.routingHash, row.transaction_id);
				}
			}
			return rows;
		});
	}

	/** The earliest `next_recovery_at` of a transaction that is not complete, or null. One seek of `idx_tc_state_recovery`. */
	private earliestRecoveryAt(): number | null {
		return (
			tryOne(
				this.ctx.storage.sql.exec<{ next_recovery_at: number }>(
					`SELECT next_recovery_at FROM tc_state WHERE completed_at IS NULL ORDER BY next_recovery_at LIMIT 1`,
				),
			)?.next_recovery_at ?? null
		);
	}

	/** Drives one non-terminal transaction from its stored state. `budgetMs` bounds the participant retries. */
	private async driveTransaction(
		routingHash: RoutingHash,
		transactionId: string,
		idempotencyToken: string,
		state: TCState,
		budgetMs: number,
	): Promise<void> {
		switch (state) {
			case "CREATED":
				await this.drivePrepare(routingHash, transactionId, idempotencyToken, budgetMs);
				break;
			case "PREPARING":
				await this.runPrepareRecovery(routingHash, transactionId, idempotencyToken, budgetMs);
				break;
			case "COMMITTING":
				await this.runCommit(routingHash, transactionId, idempotencyToken, budgetMs);
				break;
			case "CANCELLING":
				await this.runCancel(routingHash, transactionId, idempotencyToken, budgetMs);
				break;
		}
	}

	/**
	 * One step of the `idempotency_sweep` job: deletes one batch of the transactions whose idempotency
	 * window has passed. Returns now while expired rows remain, else null: the `deadline` of the job
	 * gives the next expiry.
	 */
	private sweepExpiredTransactions(): number | null {
		const cutoff = this.#platform.now() - IDEMPOTENCY_WINDOW_MS;
		const { sweepBatchRows, sweepDeleteChunkRows } = this.config();
		// The order is the order of `idx_tc_state_completed_at`, whose entries end with the primary key, so
		// the read needs no sort. Each row keeps its own routingHash for the deletes.
		const expiredBatch = this.ctx.storage.sql
			.exec<{ routing_hash: ArrayBuffer; transaction_id: string }>(
				`SELECT routing_hash, transaction_id FROM tc_state WHERE completed_at < ?
				  ORDER BY completed_at, routing_hash, transaction_id LIMIT ?`,
				cutoff,
				sweepBatchRows,
			)
			.toArray();
		if (expiredBatch.length > 0) {
			this.ctx.storage.transactionSync(() => {
				for (let i = 0; i < expiredBatch.length; i += sweepDeleteChunkRows) {
					const chunk = expiredBatch.slice(i, i + sweepDeleteChunkRows);
					const keys = chunk.map(() => "(?, ?)").join(", ");
					const params = chunk.flatMap((r) => [r.routing_hash, r.transaction_id]);
					this.ctx.storage.sql.exec(`DELETE FROM tc_results WHERE (routing_hash, transaction_id) IN (VALUES ${keys})`, ...params);
					this.ctx.storage.sql.exec(`DELETE FROM tc_result_chunks WHERE (routing_hash, transaction_id) IN (VALUES ${keys})`, ...params);
					this.ctx.storage.sql.exec(`DELETE FROM tc_state WHERE (routing_hash, transaction_id) IN (VALUES ${keys})`, ...params);
				}
			});
		}

		const hasExpiredRows = exists(this.ctx.storage.sql.exec(`SELECT 1 FROM tc_state WHERE completed_at < ? LIMIT 1`, cutoff));
		return hasExpiredRows ? this.#platform.now() : null;
	}

	private earliestCompletedAt(): number | null {
		return one(
			this.ctx.storage.sql.exec<{ completed_at: number | null }>(
				`SELECT MIN(completed_at) AS completed_at FROM tc_state WHERE completed_at IS NOT NULL`,
			),
		).completed_at;
	}

	/**
	 * The local handler of `recoverTransaction`. It answers from the ledger and does not drive the
	 * transaction. For a transaction that is not complete, it sets `next_recovery_at` of the transaction
	 * to now, makes the `tx_recovery` job due now, and answers `driving`. The job sends the commit or the cancel to the participant, so the participant
	 * does not need to wait for the fan-out.
	 *
	 * A drive here would run beside the other drives of the transaction, one for each call. The job
	 * runs in the passes of the scheduler, one at a time, so calls from many participants give one drive.
	 */
	private async recoverTransactionLocal(routingHash: RoutingHash, transactionId: string): Promise<RecoverTransactionResult> {
		const state = tryOne(
			this.ctx.storage.sql.exec<{ state: TCState }>(
				`SELECT state FROM tc_state WHERE routing_hash = ? AND transaction_id = ?`,
				routingHash,
				transactionId,
			),
		)?.state;
		if (state === undefined) {
			return { state: "not_found" };
		}
		if (state === "COMMITTED" || state === "CANCELLED") {
			return { state };
		}
		const now = this.#platform.now();
		this.ctx.storage.sql.exec(
			`UPDATE tc_state SET next_recovery_at = MIN(next_recovery_at, ?) WHERE routing_hash = ? AND transaction_id = ? AND completed_at IS NULL`,
			now,
			routingHash,
			transactionId,
		);
		await this.fokos.scheduleJob(JOB_TX_RECOVERY, now);
		return { state: "driving" };
	}

	// ═══ migration ═══════════════════════════════════════════════════════════

	/**
	 * One page of the transactions that a split target owns, with their rows in all four tables. The page
	 * reads `interval`, the routingHash interval of the target, in primary-key order, and filters each
	 * row with `belongsToTarget`. The cursor is the primary key of the last `tc_state` row read, and it
	 * replaces the lower bound of the interval. A page reads at most `budget.scanRows` ledger rows, holds
	 * at most `budget.pageRows` transactions, and keeps its payload near `budget.pageBytes`: it stops
	 * before the transaction that would cross that budget, and always holds at least one.
	 */
	private buildMigrationPage(
		cursor: MigrationCursor | null,
		belongsToTarget: (key: RouteKey) => boolean,
		budget: FokosMigrationPageBudget,
		interval: FokosStorageInterval,
	): { page: MigratedTransaction[]; nextCursor: MigrationCursor | null } {
		// A coordinator splits only by hash, so each bound of its interval is a routingHash.
		invariant(
			interval.start.hk === undefined && interval.end?.hk === undefined,
			"fokos/tc: a migration interval of a coordinator is a routingHash interval",
		);
		// Each bound stays a row-value comparison, so SQLite seeks on the primary key.
		const conds = [cursor === null ? `routing_hash >= ?` : `(routing_hash, transaction_id) > (?, ?)`];
		const params: unknown[] = cursor === null ? [interval.start.routingHash] : [cursor.routingHash, cursor.transactionId];
		if (interval.end !== null) {
			conds.push(`routing_hash < ?`);
			params.push(interval.end.routingHash);
		}
		const rows = this.ctx.storage.sql.exec<TcStateRow & { routing_hash: ArrayBuffer }>(
			`SELECT routing_hash, transaction_id, idempotency_token, state, transaction_ts, created_at, completed_at, next_recovery_at, results_json, operations_hash, image_cap_bytes, image_bytes_stored, participant_groups_json
             FROM tc_state WHERE ${conds.join(" AND ")} ORDER BY routing_hash, transaction_id LIMIT ?`,
			...params,
			budget.scanRows + 1,
		);
		const page: MigratedTransaction[] = [];
		let bytes = 0;
		let scanned = 0;
		let last: MigrationCursor | null = null;
		for (const { routing_hash, ...row } of rows) {
			// The extra row only shows that the ledger continues after this page.
			if (scanned === budget.scanRows || page.length === budget.pageRows) {
				return { page, nextCursor: last };
			}
			const routingHash = routingHashFromBlob(routing_hash);
			if (belongsToTarget(tokenKey(row.idempotency_token))) {
				// A transaction past its prepare needs only the keys and no prepare answer. Its payload can
				// still be on disk before its first recovery claim, and the page does not carry it.
				const pastPrepare = isPastPrepare(row.state);
				const participants = this.loadParticipants(routingHash, row.transaction_id);
				const tx: MigratedTransaction = {
					state: row,
					items: this.loadItems(routingHash, row.transaction_id, !pastPrepare),
					participants: pastPrepare ? participants.map((p) => ({ ...p, answer_json: null })) : participants,
					results: this.loadResultImages(routingHash, row.transaction_id),
					resultChunks: this.loadResultChunks(routingHash, row.transaction_id),
					answerChunks: pastPrepare ? [] : this.loadAnswerChunks(routingHash, row.transaction_id),
				};
				const txBytes = migratedTransactionBytes(tx);
				if (page.length > 0 && bytes + txBytes > budget.pageBytes) {
					return { page, nextCursor: last };
				}
				page.push(tx);
				bytes += txBytes;
			}
			scanned += 1;
			last = { routingHash, transactionId: row.transaction_id };
		}
		return { page, nextCursor: null };
	}

	/**
	 * Writes the rows of one page. Idempotent: a page applied twice leaves the same rows. A
	 * non-terminal transaction keeps its `next_recovery_at`, which the `deadline()` of the `tx_recovery`
	 * job reads, so the job drives it after the import.
	 */
	private applyMigrationPage(page: MigratedTransaction[]): void {
		const sql = this.ctx.storage.sql;
		for (const { state, items, participants, results, resultChunks, answerChunks } of page) {
			const routingHash = this.routingHashOfToken(state.idempotency_token);
			sql.exec(
				`INSERT OR REPLACE INTO tc_state (routing_hash, transaction_id, idempotency_token, state, transaction_ts, created_at, completed_at, next_recovery_at, results_json, operations_hash, image_cap_bytes, image_bytes_stored, participant_groups_json)
				 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
				routingHash,
				state.transaction_id,
				state.idempotency_token,
				state.state,
				state.transaction_ts,
				state.created_at,
				state.completed_at,
				state.next_recovery_at,
				state.results_json,
				state.operations_hash,
				state.image_cap_bytes,
				state.image_bytes_stored,
				state.participant_groups_json,
			);
			for (const r of items) {
				sql.exec(
					`INSERT OR REPLACE INTO tc_items (routing_hash, transaction_id, hk, sk, op_index, operation, data, data_kind, ttl_epoch_utc_seconds, conditions_json, update_json, participant_idx, return_values_on_condition_check_failure)
					 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
					routingHash,
					r.transaction_id,
					r.hk,
					r.sk,
					r.op_index,
					r.operation,
					r.data,
					r.data_kind,
					r.ttl_epoch_utc_seconds,
					r.conditions_json,
					r.update_json,
					r.participant_idx,
					r.return_values_on_condition_check_failure,
				);
			}
			for (const r of participants) {
				sql.exec(
					`INSERT OR REPLACE INTO tc_participants (routing_hash, transaction_id, participant_idx, group_idx, partition_id, prepare_outcome, commit_outcome, cancel_outcome, answer_json, error_json)
					 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
					routingHash,
					r.transaction_id,
					r.participant_idx,
					r.group_idx,
					r.partition_id,
					r.prepare_outcome,
					r.commit_outcome,
					r.cancel_outcome,
					r.answer_json,
					r.error_json,
				);
			}
			for (const r of results) {
				sql.exec(
					`INSERT OR REPLACE INTO tc_results (routing_hash, transaction_id, op_index, image_kind, image_version, image_ttl_epoch_utc_seconds, image_data)
					 VALUES (?, ?, ?, ?, ?, ?, ?)`,
					routingHash,
					r.transaction_id,
					r.op_index,
					r.image_kind,
					r.image_version,
					r.image_ttl_epoch_utc_seconds,
					r.image_data,
				);
			}
			for (const r of resultChunks) {
				sql.exec(
					`INSERT OR REPLACE INTO tc_result_chunks (routing_hash, transaction_id, chunk_index, results_json) VALUES (?, ?, ?, ?)`,
					routingHash,
					r.transaction_id,
					r.chunk_index,
					r.results_json,
				);
			}
			for (const r of answerChunks) {
				sql.exec(
					`INSERT OR REPLACE INTO tc_answer_chunks (routing_hash, transaction_id, participant_idx, chunk_index, answer_json) VALUES (?, ?, ?, ?, ?)`,
					routingHash,
					r.transaction_id,
					r.participant_idx,
					r.chunk_index,
					r.answer_json,
				);
			}
		}
	}

	/**
	 * The part of a target that starts from a snapshot of its source, which has the whole ledger. The jobs
	 * find an open transaction with no test of its owner, so `fixStep` deletes the open transactions of the
	 * other coordinators before this one drives any. A terminal copy only uses space, so the trim deletes it
	 * later, or the `idempotency_sweep` job does. Each step deletes the first rows that are left, so its
	 * cursor holds no position.
	 */
	private forkHost(): MigrationForkHost {
		const cursorOf = (done: boolean) => (done ? null : "more");
		return {
			// `canRepartition` refuses each promotion.
			promotionBytes: () => 0,
			fixStep: (_cursor, { interval }) => ({ nextCursor: cursorOf(this.deleteForeignOpenTransactions(interval)) }),
			trimStep: (_cursor, { interval: { start, end }, budget }) => {
				const done =
					this.deleteLedgerRange(null, start.routingHash, budget) &&
					(end === null || this.deleteLedgerRange(end.routingHash, null, budget));
				return { nextCursor: cursorOf(done), foreignRowsLeft: !done };
			},
		};
	}

	/** Deletes up to `sweepBatchRows` open transactions outside `interval`. Returns true when none is left. */
	private deleteForeignOpenTransactions({ start, end }: FokosStorageInterval): boolean {
		const sql = this.ctx.storage.sql;
		const { sweepBatchRows } = this.config();
		// The index holds only the open transactions, and its entries end with the primary key.
		const rows = sql
			.exec<{ routing_hash: ArrayBuffer; transaction_id: string }>(
				`SELECT routing_hash, transaction_id FROM tc_state INDEXED BY idx_tc_state_recovery
				  WHERE completed_at IS NULL AND (routing_hash < ?1 OR routing_hash >= ?2) LIMIT ?3`,
				start.routingHash,
				end?.routingHash ?? null,
				sweepBatchRows,
			)
			.toArray();
		for (const row of rows) {
			for (const table of LEDGER_TABLES) {
				sql.exec(`DELETE FROM ${table} WHERE routing_hash = ? AND transaction_id = ?`, row.routing_hash, row.transaction_id);
			}
		}
		return rows.length < sweepBatchRows;
	}

	/**
	 * Deletes the first transactions of the routingHash range `[start, end)`, where null is unbounded. It
	 * stops after `budget.rows` transactions, or after the one that reaches `budget.bytes` of results. All
	 * tables lead with `(routing_hash, transaction_id)`, so each delete is one key range of its table.
	 * Returns true when no transaction of the range is left.
	 */
	private deleteLedgerRange(start: Uint8Array | null, end: Uint8Array | null, budget: { rows: number; bytes: number }): boolean {
		const sql = this.ctx.storage.sql;
		// The empty blob sorts before each routingHash.
		const from = start ?? new Uint8Array(0);
		let rows = 0;
		let bytes = 0;
		let last: { routing_hash: ArrayBuffer; transaction_id: string } | undefined;
		for (const row of sql.exec<{ routing_hash: ArrayBuffer; transaction_id: string; bytes: number }>(
			`SELECT routing_hash, transaction_id, image_bytes_stored + IFNULL(octet_length(results_json), 0) AS bytes FROM tc_state
			  WHERE routing_hash >= ? ${end === null ? "" : "AND routing_hash < ?"} ORDER BY routing_hash, transaction_id LIMIT ?`,
			...(end === null ? [from] : [from, end]),
			budget.rows,
		)) {
			rows++;
			bytes += row.bytes;
			last = row;
			if (bytes >= budget.bytes) {
				break;
			}
		}
		if (last !== undefined) {
			for (const table of LEDGER_TABLES) {
				sql.exec(
					`DELETE FROM ${table} WHERE routing_hash >= ? AND (routing_hash, transaction_id) <= (?, ?)`,
					from,
					last.routing_hash,
					last.transaction_id,
				);
			}
		}
		return rows < budget.rows && bytes < budget.bytes;
	}

	private loadStateRow(routingHash: RoutingHash, transactionId: string): TcStateRow | undefined {
		return tryOne(
			this.ctx.storage.sql.exec<TcStateRow>(
				`SELECT transaction_id, idempotency_token, state, transaction_ts, created_at, completed_at, next_recovery_at, results_json, operations_hash, image_cap_bytes, image_bytes_stored, participant_groups_json
                 FROM tc_state WHERE routing_hash = ? AND transaction_id = ?`,
				routingHash,
				transactionId,
			),
		);
	}

	/** One seek of the unique token index, and no row read: the admission hook needs only to know that a row exists. */
	private hasStateRowForToken(routingHash: RoutingHash, idempotencyToken: string): boolean {
		return exists(
			this.ctx.storage.sql.exec(
				`SELECT 1 FROM tc_state WHERE routing_hash = ? AND idempotency_token = ? LIMIT 1`,
				routingHash,
				idempotencyToken,
			),
		);
	}

	/** Two seeks of the primary key. The second seeks past the first routingHash. */
	private hasAtLeastTwoRoutingHashes(): boolean {
		const sql = this.ctx.storage.sql;
		const first = tryOne(sql.exec<{ routing_hash: ArrayBuffer }>(`SELECT routing_hash FROM tc_state ORDER BY routing_hash LIMIT 1`));
		return first !== undefined && exists(sql.exec(`SELECT 1 FROM tc_state WHERE routing_hash > ? LIMIT 1`, first.routing_hash));
	}

	private loadStateRowByToken(routingHash: RoutingHash, idempotencyToken: string): TcStateRow | undefined {
		return tryOne(
			this.ctx.storage.sql.exec<TcStateRow>(
				`SELECT transaction_id, idempotency_token, state, transaction_ts, created_at, completed_at, next_recovery_at, results_json, operations_hash, image_cap_bytes, image_bytes_stored, participant_groups_json
                 FROM tc_state WHERE routing_hash = ? AND idempotency_token = ?`,
				routingHash,
				idempotencyToken,
			),
		);
	}

	/** The prepare fan-out of a stored transaction: the state, the participants, and their items. */
	private loadPrepareFanout(routingHash: RoutingHash, transactionId: string): PrepareFanout {
		const stateRow = this.loadStateRow(routingHash, transactionId);
		invariant(stateRow, () => `fokos/tc: no tc_state row for transaction ${transactionId}`);
		const itemsByParticipant = groupByParticipant(this.loadItems(routingHash, transactionId));
		const groups = parseParticipantGroups(stateRow.participant_groups_json);
		return {
			transactionTs: stateRow.transaction_ts,
			participants: this.loadParticipants(routingHash, transactionId).map((p) => ({
				index: p.participant_idx,
				context: this.participantContext(groups, p),
				items: toTransactionItems(itemsByParticipant.get(p.participant_idx) ?? []),
			})),
		};
	}

	/** With `withPayload` false, the payload columns are NULL, so the rows do not hold the payload in memory. */
	private loadItems(routingHash: RoutingHash, transactionId: string, withPayload = true): TcItemRow[] {
		const payload = withPayload
			? "data, data_kind, ttl_epoch_utc_seconds, conditions_json, update_json"
			: "NULL AS data, NULL AS data_kind, ttl_epoch_utc_seconds, NULL AS conditions_json, NULL AS update_json";
		return this.ctx.storage.sql
			.exec<TcItemRow>(
				`SELECT transaction_id, hk, sk, op_index, operation, ${payload}, participant_idx, return_values_on_condition_check_failure
                 FROM tc_items WHERE routing_hash = ? AND transaction_id = ? ORDER BY op_index`,
				routingHash,
				transactionId,
			)
			.toArray();
	}

	/**
	 * The routing half of loadItems: no data, no conditions — see runCancel. Each key comes one time,
	 * because commit and cancel send each key one time. SQLite compares the BLOB keys by bytes.
	 */
	private loadItemKeys(routingHash: RoutingHash, transactionId: string): Pick<TcItemRow, "hk" | "sk" | "participant_idx">[] {
		return this.ctx.storage.sql
			.exec<
				Pick<TcItemRow, "hk" | "sk" | "participant_idx">
			>(`SELECT DISTINCT hk, sk, participant_idx FROM tc_items WHERE routing_hash = ? AND transaction_id = ?`, routingHash, transactionId)
			.toArray();
	}

	private loadResultImages(routingHash: RoutingHash, transactionId: string): TcResultRow[] {
		return this.ctx.storage.sql
			.exec<TcResultRow>(
				`SELECT transaction_id, op_index, image_kind, image_version, image_ttl_epoch_utc_seconds, image_data
                 FROM tc_results WHERE routing_hash = ? AND transaction_id = ? ORDER BY op_index`,
				routingHash,
				transactionId,
			)
			.toArray();
	}

	/** The results of a cancelled transaction: the first chunk `first`, joined with the chunks of `tc_result_chunks` in order. */
	private loadStoredResults(routingHash: RoutingHash, transactionId: string, first: string): TransactWriteOperationResultEncoded[] {
		const chunks = this.loadResultChunks(routingHash, transactionId).map((chunk) => chunk.results_json);
		return parseWithBytes<TransactWriteOperationResultEncoded[]>(first + chunks.join(""));
	}

	/** The stored results of each rejected prepare answer, by the participant that gave it. */
	private loadAnswerResults(routingHash: RoutingHash, transactionId: string): Map<number, ParticipantOperationResultEncoded[]> {
		const texts = new Map<number, string[]>();
		for (const { participant_idx, answer_json } of this.ctx.storage.sql.exec<{ participant_idx: number; answer_json: string }>(
			`SELECT participant_idx, answer_json FROM tc_participants WHERE routing_hash = ? AND transaction_id = ? AND answer_json IS NOT NULL`,
			routingHash,
			transactionId,
		)) {
			texts.set(participant_idx, [answer_json]);
		}
		for (const chunk of this.loadAnswerChunks(routingHash, transactionId)) {
			const parts = texts.get(chunk.participant_idx);
			invariant(
				parts,
				() => `fokos/tc: transaction ${transactionId} has an answer chunk of participant ${chunk.participant_idx} without its first chunk`,
			);
			parts.push(chunk.answer_json);
		}
		const answers = new Map<number, ParticipantOperationResultEncoded[]>();
		for (const [participantIdx, parts] of texts) {
			answers.set(participantIdx, parseWithBytes<ParticipantOperationResultEncoded[]>(parts.join("")));
		}
		return answers;
	}

	private loadResultChunks(routingHash: RoutingHash, transactionId: string): TcResultChunkRow[] {
		return this.ctx.storage.sql
			.exec<TcResultChunkRow>(
				`SELECT transaction_id, chunk_index, results_json FROM tc_result_chunks
				  WHERE routing_hash = ? AND transaction_id = ? ORDER BY chunk_index`,
				routingHash,
				transactionId,
			)
			.toArray();
	}

	private loadAnswerChunks(routingHash: RoutingHash, transactionId: string): TcAnswerChunkRow[] {
		return this.ctx.storage.sql
			.exec<TcAnswerChunkRow>(
				`SELECT transaction_id, participant_idx, chunk_index, answer_json FROM tc_answer_chunks
				  WHERE routing_hash = ? AND transaction_id = ? ORDER BY participant_idx, chunk_index`,
				routingHash,
				transactionId,
			)
			.toArray();
	}

	private loadParticipants(routingHash: RoutingHash, transactionId: string): TcParticipantRow[] {
		return this.ctx.storage.sql
			.exec<TcParticipantRow>(
				`SELECT transaction_id, participant_idx, group_idx, partition_id, prepare_outcome, commit_outcome, cancel_outcome, answer_json, error_json
                 FROM tc_participants WHERE routing_hash = ? AND transaction_id = ? ORDER BY participant_idx`,
				routingHash,
				transactionId,
			)
			.toArray();
	}
}

/**
 * The retry rule of a prepare: every error except `partition_over_size` and a fatal error, up to
 * `maxAttempts` attempts.
 */
function prepareRetry(retry: ParticipantRetryConfig, maxAttempts: number): FokosRetryPolicy {
	return {
		shouldRetry: (err, nextAttempt) =>
			!FokosError.isCode(err, UNAVAILABLE_CODES.partition_over_size) && !isFatalPrepare(err) && nextAttempt <= maxAttempts,
		baseDelayMs: retry.baseDelayMs,
		maxDelayMs: retry.maxDelayMs,
	};
}

/**
 * True for a prepare error that cannot clear on a retry: a `FokosValidationError` or a
 * `FokosUnprocessableError`. The first says that the request is not valid, so the same request gets it
 * again on each try. The second says that the item does not fit the request, and a retry of the
 * prepare cannot clear it while the item stays the same. The category survives each RPC hop, because
 * `FokosError.is` reads `_tag`.
 */
function isFatalPrepare(err: unknown): boolean {
	return FokosValidationError.is(err) || FokosUnprocessableError.is(err);
}

/**
 * True when `err` says that the partition `doName` itself has no identity. Such a partition refuses
 * each request before any handler runs, and it has no stored rows. An error from a partition that a
 * router forwarded to has the name of that partition, so it does not match.
 */
function hasNoIdentity(err: unknown, doName: string): boolean {
	return (
		(FokosError.isCode(err, SHARDING_ROUTING_CODES.hash_partition_not_initialized) ||
			FokosError.isCode(err, SHARDING_ROUTING_CODES.range_partition_not_initialized)) &&
		err.attributes.doName === doName
	);
}

/** True when a stored prepare error is fatal (`isFatalPrepare`). */
function isFatalPrepareError(errorJson: string | null): boolean {
	return errorJson !== null && isFatalPrepare(FokosError.fromWire(JSON.parse(errorJson) as FokosErrorWire));
}

/** The time at which the `idempotency_sweep` job can delete a transaction that completed at `completedAt`. */
function sweepDueAt(completedAt: number): number {
	return completedAt + IDEMPOTENCY_WINDOW_MS + 1;
}

/**
 * True for every state after the prepare, the terminal states included. No step of these states reads the
 * payload. A terminal transaction has no `tc_items` rows, because the completion deletes them.
 */
function isPastPrepare(state: TCState): boolean {
	switch (state) {
		case "CREATED":
		case "PREPARING":
			return false;
		case "COMMITTING":
		case "COMMITTED":
		case "CANCELLING":
		case "CANCELLED":
			return true;
		default: {
			const _exhaustive: never = state;
			return _exhaustive;
		}
	}
}

/**
 * Throws when a migrated transaction breaks a rule of the ledger. The `tx_recovery` job finds a
 * transaction through `completed_at IS NULL` and its `next_recovery_at`, and the `idempotency_sweep`
 * job through `completed_at`. Thus a terminal state that has no `completed_at`, or a non-terminal state
 * that has one, hides the transaction from one of the jobs. The completion deletes the item and
 * participant rows in the same storage transaction as the terminal state.
 */
function assertMigratedTransaction({ state, items, participants, results, resultChunks, answerChunks }: MigratedTransaction): void {
	const id = state.transaction_id;
	const terminal = state.state === "COMMITTED" || state.state === "CANCELLED";
	invariant(
		terminal === (state.completed_at !== null) && terminal === (state.next_recovery_at === null),
		() =>
			`fokos/tc: migrated transaction ${id} in state ${state.state} has completed_at ${state.completed_at} and next_recovery_at ${state.next_recovery_at}`,
	);
	invariant(
		!terminal || (items.length === 0 && participants.length === 0 && answerChunks.length === 0),
		() =>
			`fokos/tc: migrated terminal transaction ${id} has ${items.length} item, ${participants.length} participant and ${answerChunks.length} answer chunk rows`,
	);
	invariant(
		items.every((r) => r.transaction_id === id) &&
			participants.every((r) => r.transaction_id === id) &&
			results.every((r) => r.transaction_id === id) &&
			resultChunks.every((r) => r.transaction_id === id) &&
			answerChunks.every((r) => r.transaction_id === id),
		() => `fokos/tc: migrated transaction ${id} has a row of another transaction`,
	);
}

/**
 * The size of one migrated transaction, near its serialized size: the payloads, the text columns, and
 * the overhead of each row with its column names (64 to 256 bytes).
 */
function migratedTransactionBytes(tx: MigratedTransaction): number {
	let bytes = 256 + wireBytes(tx.state.results_json) + wireBytes(tx.state.participant_groups_json);
	for (const r of tx.items) {
		bytes += 128 + r.hk.byteLength + r.sk.byteLength + wireBytes(r.data) + wireBytes(r.conditions_json) + wireBytes(r.update_json);
	}
	for (const r of tx.participants) {
		bytes += 128 + wireBytes(r.partition_id) + wireBytes(r.answer_json) + wireBytes(r.error_json);
	}
	for (const r of tx.results) {
		bytes += 64 + wireBytes(r.image_data);
	}
	for (const r of tx.resultChunks) {
		bytes += 64 + wireBytes(r.results_json);
	}
	for (const r of tx.answerChunks) {
		bytes += 64 + wireBytes(r.answer_json);
	}
	return bytes;
}

/**
 * The groups of `tc_state.participant_groups_json`. Refuses a version that this code does not know, so
 * a later format cannot be read as this one.
 */
function parseParticipantGroups(json: string): ParticipantGroup[] {
	const groups = JSON.parse(json) as Partial<ParticipantGroups> | null;
	invariant(
		groups?.v === PARTICIPANT_GROUPS_VERSION && Array.isArray(groups.g) && groups.g.length > 0,
		() => `fokos/tc: participant_groups_json has an unknown form: ${json}`,
	);
	return groups.g;
}

function groupByParticipant<T extends Pick<TcItemRow, "participant_idx">>(items: T[]): Map<number, T[]> {
	const map = new Map<number, T[]>();
	for (const item of items) {
		let arr = map.get(item.participant_idx);
		if (!arr) {
			arr = [];
			map.set(item.participant_idx, arr);
		}
		arr.push(item);
	}
	return map;
}

function toTransactionItemKeys(rows: Pick<TcItemRow, "hk" | "sk">[]): TransactionItemKey[] {
	return rows.map((row) => ({
		hashKey: keyFromBlob(row.hk),
		sortKey: keyFromBlob(row.sk), // empty KeyBytes ([]) is the absent sentinel
	}));
}

function toTransactionItems(rows: TcItemRow[]): TransactionItem[] {
	return rows.map((row) => ({
		opIndex: row.op_index,
		hashKey: keyFromBlob(row.hk),
		sortKey: keyFromBlob(row.sk), // empty KeyBytes ([]) is the absent sentinel
		operation: row.operation as TransactionItem["operation"],
		data: row.data instanceof ArrayBuffer ? new Uint8Array(row.data) : (row.data ?? undefined),
		kind: row.data_kind === null ? undefined : (DATA_KINDS[row.data_kind] as DataKind),
		ttlAt: row.ttl_epoch_utc_seconds ?? undefined,
		condition: row.conditions_json ? parseJSONTrusted<ConditionExpression>(row.conditions_json) : undefined,
		update: row.update_json ? parseJSONTrusted<UpdateExpression>(row.update_json) : undefined,
		returnValuesOnConditionCheckFailure: row.return_values_on_condition_check_failure === 1 ? "all_old" : undefined,
	}));
}
