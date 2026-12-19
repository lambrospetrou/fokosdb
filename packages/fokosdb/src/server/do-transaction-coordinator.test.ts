import { runInDurableObject } from "cloudflare:test";
import { env } from "cloudflare:workers";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { FokosDBTransactionCoordinatorDO } from "./do-transaction-coordinator.js";
import type { FokosDBPartitionDO } from "./do-partition.js";
import * as doStubs from "../shared/do-stubs.js";
import {
	testControlledCoordinatorStub,
	testCoordinatorContext,
	testCoordinatorStubByName,
	testCoordinatorTable,
} from "../../test/stub-helpers.js";
import {
	EXPRESSION_CODES,
	FokosError,
	FokosInternalError,
	FokosUnavailableError,
	FokosUnprocessableError,
	FokosValidationError,
	TRANSACTION_PENDING_CODES,
	UNAVAILABLE_CODES,
	UNPROCESSABLE_CODES,
	VALIDATION_CODES,
} from "../shared/errors.js";
import type { FokosErrorWire } from "../protocol/sharding/errors.js";
import { SHARDING_ROUTING_CODES, SHARDING_UNAVAILABLE_CODES } from "../sharding/errors.js";
import { KeyCodec } from "../sharding/key-codec.js";
import type { KeyBytes, RoutingHash } from "../protocol/sharding/keys.js";
import { PartitionIdHelper, resolveRangePartitionContext } from "../sharding/partition-id.js";
import { FokosRouter } from "../sharding/router.js";
import { FOKOS_KV_KEYS } from "../sharding/sharding-store.js";
import { IDEMPOTENCY_WINDOW_MS, MAX_CONDITION_CHECK_IMAGE_BYTES_PER_TX } from "../shared/transaction-limits.js";
import { DEFAULT_COORDINATOR_CONFIG } from "./host-config.js";
import { hashTransactionOperations } from "../shared/transaction-idempotency.js";
import invariant from "../shared/invariant.js";
import { stringifyWithBytes } from "../shared/json-bytes.js";
import type {
	InitiateWriteRequest,
	InitiateWriteResponseEncoded,
	PrepareOutcome,
	TCState,
	TransactionPartitionsAnswer,
	TransactWriteOperationResultEncoded,
} from "../protocol/fokosdb/transactions.js";
import { fokosErrorWith } from "../../test/errors-matchers.js";
import type { FokosMigrationPageBudget } from "../sharding/runtime-config.js";
import type { FokosShardingHooks, FokosStorageInterval } from "../sharding/runtime-types.js";
import type { FokosEnvelope } from "../protocol/sharding/envelope.js";
import { asRoutingHash, compareRoutingHashes, routingHashOf } from "../sharding/hash-primitives.js";
import { hashStorageInterval } from "../sharding/repartition-slice.js";
import { fokosDBRoutingHashSeedResolver, partitionShardGroupOfCoordinator } from "../shared/partition-context.js";
import type { FokosDBPolicy, FokosDBRouteContext, FokosDBTableConfig } from "../protocol/fokosdb/policy.js";
import { fokosOf } from "../../test/fokos-of.js";
import { FOKOS_PROTOCOL_LEVEL } from "../protocol/sharding/level.js";

const kb = (s: string) => KeyCodec.encode(s);
const ABSENT_SK = KeyCodec.encodeOptional(undefined);

/** A partition answer in its envelope, as a stand-in partition returns it. It lists the stand-in only. */
function enveloped<T>(value: T): FokosEnvelope<T & TransactionPartitionsAnswer> {
	const self = {
		ref: { partitionId: "00", doName: "stand-in" },
		actorId: "stand-in",
		hashDepth: 0,
		rangeDepth: 0,
		role: "executed" as const,
	};
	return {
		value: { ...value, partitions: [{ actorId: "stand-in", hashDepth: 0 }] },
		routing: { servedBy: [self], forwardCount: 0, servedByTruncated: false },
	};
}

/** The `meta` of an answer that no participant RPC of the request gave. */
const NO_PARTITIONS = { forwardCount: 0, partitions: [] };

/**
 * A database size above the admission limit of the coordinator: 110% of the hash split threshold of
 * its table. `testCoordinatorContext` sets that threshold to 100 MB.
 */
const OVER_SIZE_BYTES = 100 * 1024 * 1024 * 1.1 + 1;

const TX_ID = "tx-1";
const TOKEN = "tok-1";
const BASE_TIME = 2_000_000_000_000;

/** The position of a migration page of the coordinator. */
type MigrationCursor = { routingHash: RoutingHash; transactionId: string };

/** The routingHash of the rows of a token in `tc`. */
function P(tc: CoordinatorInternals, token = TOKEN): RoutingHash {
	return tc.fokos.routingHashForKey(KeyCodec.encode(token));
}

afterEach(() => {
	vi.restoreAllMocks();
});

// TypeScript's `private` is compile-time only, so the running instance exposes the coordinator's
// transition helpers. The states under test are otherwise reachable only by exhausting participant
// retry budgets. Direct calls keep the tests deterministic and isolate each storage transition.
type CoordinatorInternals = {
	/** The public RPC: it goes through the runtime, admission included. */
	initiateWrite(ctx: FokosDBRouteContext, request: InitiateWriteRequest): Promise<FokosEnvelope<InitiateWriteResponseEncoded>>;
	fokos: FokosDBTransactionCoordinatorDO["fokos"];
	testNow(): number;
	hooks(): FokosShardingHooks<FokosDBPolicy>;
	initiateWriteLocal(request: InitiateWriteRequest): Promise<InitiateWriteResponseEncoded>;
	recoverTransactionLocal(routingHash: RoutingHash, transactionId: string): Promise<unknown>;
	/** The step of the `tx_recovery` job. */
	recoverStaleTransactions(): Promise<void>;
	driveTransaction(
		routingHash: RoutingHash,
		transactionId: string,
		idempotencyToken: string,
		state: TCState,
		budgetMs: number,
	): Promise<void>;
	earliestRecoveryAt(): number | null;
	/** The step of the `idempotency_sweep` job. */
	sweepExpiredTransactions(): number | null;
	earliestCompletedAt(): number | null;
	buildMigrationPage(
		cursor: MigrationCursor | null,
		belongsToTarget: (key: { hashKey: Uint8Array }) => boolean,
		budget: FokosMigrationPageBudget,
		interval: FokosStorageInterval,
	): {
		page: Array<{
			state: { transaction_id: string; idempotency_token: string };
			items: Array<{ op_index: number; data: unknown; data_kind: unknown; conditions_json: unknown }>;
		}>;
		nextCursor: MigrationCursor | null;
	};
	applyMigrationPage(page: unknown[]): void;
	loadFinalResponse(routingHash: RoutingHash, transactionId: string, idempotencyToken: string): InitiateWriteResponseEncoded;
	cancelTransactionInStore(routingHash: RoutingHash, transactionId: string, idempotencyToken: string): void;
	storePrepareAnswer(routingHash: RoutingHash, transactionId: string, participantIdx: number, answer: PrepareOutcome): boolean;
	storePrepareError(routingHash: RoutingHash, transactionId: string, participantIdx: number, err: unknown): void;
	participantContext(groups: readonly unknown[], p: { group_idx: number; partition_id: string }): FokosDBRouteContext;
	markCommitting(routingHash: RoutingHash, transactionId: string, idempotencyToken: string): void;
	drivePrepare(
		routingHash: RoutingHash,
		transactionId: string,
		idempotencyToken: string,
		requestBudgetMs: number,
	): Promise<InitiateWriteResponseEncoded>;
	runPrepareRecovery(routingHash: RoutingHash, transactionId: string, idempotencyToken: string, requestBudgetMs: number): Promise<void>;
	runCommit(routingHash: RoutingHash, transactionId: string, idempotencyToken: string, requestBudgetMs: number): Promise<void>;
	runCancel(routingHash: RoutingHash, transactionId: string, idempotencyToken: string, requestBudgetMs: number): Promise<void>;
	stripPayload(routingHash: RoutingHash, transactionId: string): void;
	completeTransaction(
		routingHash: RoutingHash,
		transactionId: string,
		idempotencyToken: string,
		terminalState: "COMMITTED" | "CANCELLED",
	): Promise<void>;
};

function seed(
	tc: CoordinatorInternals,
	state: DurableObjectState,
	tcState: TCState,
	results?: TransactWriteOperationResultEncoded[],
	createdAt?: number,
): void {
	state.storage.sql.exec(`DELETE FROM tc_state`);
	state.storage.sql.exec(`DELETE FROM tc_participants`);
	state.storage.sql.exec(`DELETE FROM tc_items`);
	const now = createdAt ?? Date.now() - 10_000;
	state.storage.sql.exec(
		`INSERT INTO tc_state (routing_hash, idempotency_token, transaction_id, state, transaction_ts, created_at, next_recovery_at, results_json, operations_hash, image_cap_bytes, participant_groups_json)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		P(tc),
		TOKEN,
		TX_ID,
		tcState,
		now,
		now,
		now + DEFAULT_COORDINATOR_CONFIG.staleTransactionMs,
		results === undefined ? null : stringifyWithBytes(results),
		// loadFinalResponse never reads the fingerprint; any non-null value satisfies the column.
		"0000000000000000",
		MAX_CONDITION_CHECK_IMAGE_BYTES_PER_TX,
		TEST_PARTICIPANT_GROUPS_JSON,
	);
	// A realistic item set, one row with a sort key and one without. The response must not depend on
	// it: a committed transaction reports no items.
	state.storage.sql.exec(
		`INSERT INTO tc_items (routing_hash, transaction_id, hk, sk, op_index, operation, data, data_kind, conditions_json, participant_idx)
		 VALUES (?, ?, ?, ?, 0, 'put', 'v', 1, NULL, 1)`,
		P(tc),
		TX_ID,
		kb("hk1"),
		kb("sk1"),
	);
	state.storage.sql.exec(
		`INSERT INTO tc_items (routing_hash, transaction_id, hk, sk, op_index, operation, data, data_kind, conditions_json, participant_idx)
		 VALUES (?, ?, ?, ?, 1, 'delete', NULL, NULL, NULL, 1)`,
		P(tc),
		TX_ID,
		kb("hk2"),
		ABSENT_SK,
	);
}

/** The participant groups of each seeded transaction: the table of `testCoordinatorTable`. */
const TEST_PARTICIPANT_GROUPS_JSON = JSON.stringify({ v: 1, g: [{ rootTreesN: 1, hashSplitN: 2 }] });

/** A test calls the participant with the index `n` "p<n>". */
function participantIndex(label: string): number {
	return Number(label.slice(1));
}

/** The partition ID of the participant with the index `n`: the hash child `n` of the root of the table of `tc`. */
function participantPartitionId(tc: CoordinatorInternals, n: number): string {
	return PartitionIdHelper.hashId(partitionShardGroupOfCoordinator(tc.fokos.routeContext().topology.shardGroup), 0, [n]).opaque;
}

/** The label "p<n>" of the participant whose DO name `participantContext` built from `participantPartitionId(tc, n)`. */
function participantLabel(doName: string): string {
	return `p${doName.slice(doName.lastIndexOf(".") + 1)}`;
}

function countRows(state: DurableObjectState, table: string): number {
	return state.storage.sql.exec<{ n: number }>(`SELECT COUNT(*) AS n FROM ${table}`).toArray()[0].n;
}

function insertState(
	tc: CoordinatorInternals,
	state: DurableObjectState,
	options: {
		token: string;
		transactionId: string;
		state: TCState;
		createdAt: number;
		completedAt?: number | null;
		results?: TransactWriteOperationResultEncoded[];
		operationsHash?: string;
		/** A routingHash other than the token's, to seed two transactions into one routingHash. */
		routingHash?: RoutingHash;
	},
): void {
	state.storage.sql.exec(
		`INSERT INTO tc_state
			(routing_hash, idempotency_token, transaction_id, state, transaction_ts, created_at, completed_at, next_recovery_at, results_json, operations_hash, image_cap_bytes, participant_groups_json)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		options.routingHash ?? P(tc, options.token),
		options.token,
		options.transactionId,
		options.state,
		options.createdAt,
		options.createdAt,
		options.completedAt ?? null,
		options.completedAt == null ? options.createdAt + DEFAULT_COORDINATOR_CONFIG.staleTransactionMs : null,
		options.results === undefined ? null : stringifyWithBytes(options.results),
		options.operationsHash ?? "0000000000000000",
		MAX_CONDITION_CHECK_IMAGE_BYTES_PER_TX,
		TEST_PARTICIPANT_GROUPS_JSON,
	);
}

function insertParticipant(
	tc: CoordinatorInternals,
	state: DurableObjectState,
	outcome: { prepare?: string; commit?: string; cancel?: string; name?: string; answer?: PrepareOutcome; error?: FokosErrorWire },
): void {
	const index = participantIndex(outcome.name ?? "p1");
	state.storage.sql.exec(
		`INSERT INTO tc_participants
			(routing_hash, transaction_id, participant_idx, partition_id, prepare_outcome, commit_outcome, cancel_outcome, answer_json, error_json)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		P(tc),
		TX_ID,
		index,
		participantPartitionId(tc, index),
		outcome.prepare ?? null,
		outcome.commit ?? null,
		outcome.cancel ?? null,
		// The stored answer is the results array of a rejected answer.
		outcome.answer?.outcome === "rejected" ? stringifyWithBytes(outcome.answer.results) : null,
		outcome.error === undefined ? null : JSON.stringify(outcome.error),
	);
}

function insertImage(
	tc: CoordinatorInternals,
	state: DurableObjectState,
	transactionId: string,
	opIndex: number,
	data: string,
	token = TOKEN,
): void {
	state.storage.sql.exec(
		`INSERT INTO tc_results (routing_hash, transaction_id, op_index, image_kind, image_version, image_ttl_epoch_utc_seconds, image_data)
		 VALUES (?, ?, ?, 1, 1, NULL, ?)`,
		P(tc, token),
		transactionId,
		opIndex,
		data,
	);
}

/** A prepare answer that rejects one operation on its condition, with the image of the item. */
function rejection(opIndex: number, hashKey: string, imageBytes: number): PrepareOutcome {
	return {
		outcome: "rejected",
		results: [
			{
				opIndex,
				outcome: "rejected",
				reason: { code: "condition_failed", hashKey, item: { hashKey, data: "x".repeat(imageBytes), kind: "text", version: 1 } },
				imageBytes,
			},
		],
	};
}

// Every table this DO owns — the tc_* tables plus the migrations bookkeeping. The `_cf_*` tables are
// the platform's own and are excluded.
function tableNames(state: DurableObjectState): string[] {
	return state.storage.sql
		.exec<{ name: string }>(`SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE '\\_cf\\_%' ESCAPE '\\' ORDER BY name`)
		.toArray()
		.map((r) => r.name);
}

/** The retry budget of a direct call to a drive method: the one that a request uses. */
const BUDGET_MS = DEFAULT_COORDINATOR_CONFIG.fanoutRequestBudgetMs;

/**
 * Runs `fn` inside a root coordinator that owns every token. A first request gives the runtime its
 * identity, because each transition of the state machine tests that the coordinator owns the token.
 */
async function withCoordinator(
	fn: (tc: CoordinatorInternals, state: DurableObjectState, ctx: FokosDBRouteContext, table: FokosDBTableConfig) => void | Promise<void>,
): Promise<void> {
	const table = testCoordinatorTable("CONTROLLED_TRANSACTION_COORDINATOR_DO");
	const ctx = testCoordinatorContext("CONTROLLED_TRANSACTION_COORDINATOR_DO", table);
	const stub = testControlledCoordinatorStub(ctx.doName);
	// A retry of a failed participant call waits at most 2 ms. The tests count the retries and do not
	// need the real waits.
	await stub.testConfig({ participantRetry: { baseDelayMs: 1, maxDelayMs: 2 } });
	await stub.recoverTransaction(ctx, { transactionId: "no-such-transaction", idempotencyToken: TOKEN });
	await runInDurableObject(stub, async (instance: FokosDBTransactionCoordinatorDO, state: DurableObjectState) => {
		await fn(instance as unknown as CoordinatorInternals, state, ctx, table);
	});
}

/** One pass of both host jobs, in the order the scheduler runs them. */
async function runJobs(tc: CoordinatorInternals): Promise<void> {
	await tc.recoverStaleTransactions();
	tc.sweepExpiredTransactions();
}

describe("FokosDBTransactionCoordinatorDO - loadFinalResponse: committed only after every participant confirmed", () => {
	it("reports committed in state COMMITTED", async () => {
		await withCoordinator((tc, state) => {
			seed(tc, state, "COMMITTED");
			// toEqual, not toMatchObject: an item echo reappearing here is a failure, not an extra.
			expect(tc.loadFinalResponse(P(tc), TX_ID, TOKEN)).toEqual({
				outcome: "committed",
				transactionId: TX_ID,
				idempotencyToken: TOKEN,
				meta: NO_PARTITIONS,
			});
		});
	});

	// The decision is durable and COMMITTING is final, so these transactions WILL commit — but a
	// straggling participant has not applied yet, and a caller that reads now could see a stale
	// value from it. The answer must be the retryable commit-pending error, never "committed".
	it.each(["COMMITTING"] as const)("throws the commit-pending error in state %s", async (tcState) => {
		await withCoordinator((tc, state) => {
			seed(tc, state, tcState);
			let err: unknown;
			try {
				tc.loadFinalResponse(P(tc), TX_ID, TOKEN);
			} catch (e) {
				err = e;
			}
			expect(FokosError.isCode(err, TRANSACTION_PENDING_CODES.transaction_commit_pending)).toBe(true);
			expect(FokosError.isCode(err, TRANSACTION_PENDING_CODES.transaction_undecided)).toBe(false);
			expect(err).toMatchObject({ code: "transaction_commit_pending", attributes: { transactionId: TX_ID, state: tcState } });
		});
	});

	// A cancelled transaction applied nothing anywhere, so outstanding cancel cleanup cannot change
	// what the caller observes.
	it.each(["CANCELLING", "CANCELLED"] as const)("reports cancelled with its results in state %s", async (tcState) => {
		await withCoordinator((tc, state) => {
			const results: TransactWriteOperationResultEncoded[] = [
				{ outcome: "rejected", reason: { code: "condition_failed", hashKey: "hk1", sortKey: "sk1" } },
				{ outcome: "passed" },
			];
			seed(tc, state, tcState, results);
			expect(tc.loadFinalResponse(P(tc), TX_ID, TOKEN)).toEqual({
				outcome: "cancelled",
				transactionId: TX_ID,
				idempotencyToken: TOKEN,
				results,
				meta: NO_PARTITIONS,
			});
		});
	});

	it("raises unexpected_transaction_state when a CANCELLING row has no stored results", async () => {
		await withCoordinator((tc, state) => {
			seed(tc, state, "CANCELLING");
			expect(() => tc.loadFinalResponse(P(tc), TX_ID, TOKEN)).toThrow(
				expect.objectContaining({ code: "unexpected_transaction_state", attributes: expect.objectContaining({ state: "CANCELLING" }) }),
			);
		});
	});

	// The only states where the outcome can still go either way, and so the only other retryable answer.
	it.each(["CREATED", "PREPARING"] as const)("throws the undecided error in state %s", async (tcState) => {
		await withCoordinator((tc, state) => {
			seed(tc, state, tcState);
			let err: unknown;
			try {
				tc.loadFinalResponse(P(tc), TX_ID, TOKEN);
			} catch (e) {
				err = e;
			}
			expect(FokosError.isCode(err, TRANSACTION_PENDING_CODES.transaction_undecided)).toBe(true);
			expect(FokosError.isCode(err, TRANSACTION_PENDING_CODES.transaction_commit_pending)).toBe(false);
			expect(err).toMatchObject({ attributes: { transactionId: TX_ID, state: tcState } });
		});
	});
});

describe("FokosDBTransactionCoordinatorDO - participant resolution", () => {
	it("resolves each item to the root of its key, stores only the partition IDs, and builds the same contexts again", async () => {
		await withCoordinator(async (tc, state, ctx, tableConfig) => {
			// A tree shape that is not the shape of the coordinator group: the participant group stores it.
			const topology = { ...tableConfig.topology, rootTreesN: 8 };
			const table = new FokosRouter(topology, ctx.rangeConfig, ctx.policy, undefined, fokosDBRoutingHashSeedResolver);
			// Keys under two different roots.
			const hashKeys = Array.from({ length: 16 }, (_, i) => KeyCodec.encode(`hk-${i}`));
			const first = table.rootContext(hashKeys[0]);
			const second = hashKeys.find((hk) => table.rootContext(hk).doName !== first.doName)!;
			const items: InitiateWriteRequest["items"] = [hashKeys[0], second].map((hashKey, opIndex) => ({
				opIndex,
				hashKey,
				sortKey: KeyCodec.encodeOptional(undefined),
				operation: "put",
				data: "v",
				kind: "text",
			}));
			// Only the rows written before the first prepare are under test.
			vi.spyOn(tc, "drivePrepare").mockResolvedValue({
				outcome: "committed",
				transactionId: TX_ID,
				idempotencyToken: TOKEN,
				meta: NO_PARTITIONS,
			});

			await tc.initiateWriteLocal({
				clientRequestToken: TOKEN,
				table: { topology, rangeConfig: ctx.rangeConfig, policy: ctx.policy, policyVersion: ctx.policyVersion },
				items,
				executionMode: "standard",
			});

			const groups = JSON.parse(
				state.storage.sql.exec<{ participant_groups_json: string }>(`SELECT participant_groups_json FROM tc_state`).one()
					.participant_groups_json,
			) as { v: number; g: unknown[] };
			expect(groups).toEqual({ v: 1, g: [{ rootTreesN: 8, hashSplitN: topology.hashSplitN }] });
			const participants = state.storage.sql
				.exec<{
					participant_idx: number;
					group_idx: number;
					partition_id: string;
				}>(`SELECT participant_idx, group_idx, partition_id FROM tc_participants ORDER BY participant_idx`)
				.toArray();
			expect(participants).toEqual(
				items.map((item, index) => ({ participant_idx: index, group_idx: 0, partition_id: table.rootContext(item.hashKey).partitionId })),
			);
			const itemRows = state.storage.sql
				.exec<{ participant_idx: number }>(`SELECT participant_idx FROM tc_items ORDER BY op_index`)
				.toArray();
			expect(itemRows.map((r) => participants[r.participant_idx].partition_id)).toEqual(
				items.map((i) => table.rootContext(i.hashKey).partitionId),
			);
			// Commit, cancel, and recovery send to the context that the coordinator builds from the row.
			for (const [index, item] of items.entries()) {
				expect(tc.participantContext(groups.g, participants[index])).toEqual(table.rootContext(item.hashKey));
			}
			// A participant that a topology hint resolved into the range tree of a key also gets its
			// context again, with the range config of the table.
			const routingHash = routingHashOf(hashKeys[0], topology.shardGroup, fokosDBRoutingHashSeedResolver);
			const range = resolveRangePartitionContext(
				table.rootContextOf(routingHash),
				routingHash,
				{ hk: hashKeys[0], sk: KeyCodec.encode("b") },
				{ hk: hashKeys[0], sk: KeyCodec.encode("m") },
			);
			expect(range.doName).toContain("~r.");
			expect(tc.participantContext(groups.g, { group_idx: 0, partition_id: range.partitionId })).toEqual(range);
		});
	});

	it("refuses a table that is not the table of the coordinator before it writes anything", async () => {
		await withCoordinator(async (tc, state, _ctx, table) => {
			const other = testCoordinatorTable("CONTROLLED_TRANSACTION_COORDINATOR_DO");
			await expect(
				tc.initiateWriteLocal({
					clientRequestToken: TOKEN,
					table: other,
					items: [{ opIndex: 0, hashKey: kb("hk"), sortKey: ABSENT_SK, operation: "put", data: "v", kind: "text" }],
					executionMode: "standard",
				}),
			).rejects.toThrow(fokosErrorWith("invariant_failed"));
			expect(other.topology.shardGroup).not.toBe(table.topology.shardGroup);
			expect(countRows(state, "tc_state")).toBe(0);
		});
	});

	it("stores the fingerprint of a standard request when the request has no executionMode", async () => {
		await withCoordinator(async (tc, state, ctx, table) => {
			const items: InitiateWriteRequest["items"] = [
				{ opIndex: 0, hashKey: kb("hk"), sortKey: ABSENT_SK, operation: "put", data: "v", kind: "text" },
			];
			vi.spyOn(tc, "drivePrepare").mockResolvedValue({
				outcome: "committed",
				transactionId: TX_ID,
				idempotencyToken: TOKEN,
				meta: NO_PARTITIONS,
			});

			await tc.initiateWriteLocal({ clientRequestToken: TOKEN, table, items });

			expect(state.storage.sql.exec<{ operations_hash: string }>(`SELECT operations_hash FROM tc_state`).one().operations_hash).toBe(
				hashTransactionOperations(items, "standard"),
			);
		});
	});

	it("schedules the tx_recovery job at the next_recovery_at that it stores, also when the clock moves", async () => {
		await withCoordinator(async (tc, state, _ctx, table) => {
			state.storage.kv.delete(FOKOS_KV_KEYS.JOBS);
			let now = Date.now();
			vi.spyOn(tc, "testNow").mockImplementation(() => now++);
			vi.spyOn(tc, "drivePrepare").mockResolvedValue({
				outcome: "committed",
				transactionId: TX_ID,
				idempotencyToken: TOKEN,
				meta: NO_PARTITIONS,
			});

			await tc.initiateWriteLocal({
				clientRequestToken: TOKEN,
				table,
				items: [{ opIndex: 0, hashKey: kb("hk"), sortKey: ABSENT_SK, operation: "put", data: "v", kind: "text" }],
				executionMode: "standard",
			});

			const { next_recovery_at } = state.storage.sql.exec<{ next_recovery_at: number }>(`SELECT next_recovery_at FROM tc_state`).one();
			expect(state.storage.kv.get<Record<string, { nextRunAt: number }>>(FOKOS_KV_KEYS.JOBS)?.tx_recovery?.nextRunAt).toBe(
				next_recovery_at,
			);
		});
	});

	it("refuses an invalid table topology before it writes anything", async () => {
		await withCoordinator(async (tc, state, ctx, table) => {
			await expect(
				tc.initiateWriteLocal({
					clientRequestToken: TOKEN,
					table: { ...table, topology: { ...table.topology, rootTreesN: 0 } },
					items: [],
					executionMode: "standard",
				}),
			).rejects.toThrow(fokosErrorWith("partition_context_options_invalid"));
			expect(countRows(state, "tc_state")).toBe(0);
		});
	});
});

describe("FokosDBTransactionCoordinatorDO - bounded transaction storage", () => {
	it.each([{}, { maxSizeMb: 10_000 }])(
		"splits and refuses new transactions before the storage limit with hashSplitConditions %j",
		async (hashSplitConditions) => {
			await withCoordinator(async (tc, state, ctx, table) => {
				const policy = { ...ctx.policy, hashSplitConditions };
				// A split needs two routingHashes.
				for (const token of ["tok-a", "tok-b"]) {
					insertState(tc, state, {
						token,
						transactionId: `tx-${token}`,
						state: "COMMITTED",
						createdAt: Date.now(),
						completedAt: Date.now(),
					});
				}
				// One byte above the size limit of a coordinator. Each policy has no size threshold, or a
				// threshold that is larger than this limit. Thus only the limit of the coordinator applies.
				vi.spyOn(state.storage.sql, "databaseSize", "get").mockReturnValue(5 * 1024 * 1024 * 1024 + 1);
				expect(tc.hooks().evaluateSplit({ identity: tc.fokos.identity(), policy })).not.toBe(false);
				await expect(
					tc.initiateWrite({ ...ctx, policy }, { clientRequestToken: TOKEN, table, items: [], executionMode: "standard" }),
				).rejects.toThrow(fokosErrorWith("coordinator_over_size"));
				expect(countRows(state, "tc_state")).toBe(2);
			});
		},
	);

	it("does not split above the limit with fewer than two routingHashes, because a split moves whole routingHashes", async () => {
		await withCoordinator(async (tc, state, ctx) => {
			vi.spyOn(console, "error").mockImplementation(() => {});
			vi.spyOn(state.storage.sql, "databaseSize", "get").mockReturnValue(Number.MAX_SAFE_INTEGER);
			const evaluate = () => tc.hooks().evaluateSplit({ identity: tc.fokos.identity(), policy: ctx.policy });
			expect(evaluate()).toBe(false);
			insertState(tc, state, { token: "tok-a", transactionId: "tx-a", state: "COMMITTED", createdAt: Date.now(), completedAt: Date.now() });
			expect(evaluate()).toBe(false);
			// A second transaction in the same routingHash can still not leave for another child.
			insertState(tc, state, {
				token: "tok-c",
				routingHash: P(tc, "tok-a"),
				transactionId: "tx-c",
				state: "COMMITTED",
				createdAt: Date.now(),
				completedAt: Date.now(),
			});
			expect(evaluate()).toBe(false);
			insertState(tc, state, { token: "tok-b", transactionId: "tx-b", state: "PREPARING", createdAt: Date.now() });
			expect(evaluate()).toEqual({});
		});
	});

	it("refuses a new transaction when the coordinator is above its database size guard", async () => {
		await withCoordinator(async (tc, state, ctx, table) => {
			vi.spyOn(state.storage.sql, "databaseSize", "get").mockReturnValue(OVER_SIZE_BYTES);

			await expect(tc.initiateWrite(ctx, { clientRequestToken: TOKEN, table, items: [], executionMode: "standard" })).rejects.toThrow(
				fokosErrorWith("coordinator_over_size"),
			);
			expect(countRows(state, "tc_state")).toBe(0);
		});
	});

	it("answers a replay when the coordinator is above its database size guard", async () => {
		await withCoordinator(async (tc, state, ctx, table) => {
			const items: InitiateWriteRequest["items"] = [];
			insertState(tc, state, {
				token: TOKEN,
				transactionId: TX_ID,
				state: "COMMITTED",
				createdAt: BASE_TIME,
				completedAt: BASE_TIME,
				operationsHash: hashTransactionOperations(items, "standard"),
			});
			vi.spyOn(state.storage.sql, "databaseSize", "get").mockReturnValue(OVER_SIZE_BYTES);

			expect((await tc.initiateWrite(ctx, { clientRequestToken: TOKEN, table, items, executionMode: "standard" })).value).toEqual({
				outcome: "committed",
				transactionId: TX_ID,
				idempotencyToken: TOKEN,
				meta: NO_PARTITIONS,
			});
		});
	});

	// A transaction that a drive does not finish goes behind the others, so it cannot use each step.
	it("drives the due transactions in next_recovery_at order and moves each one forward", async () => {
		await withCoordinator(async (tc, state) => {
			const now = Date.now();
			vi.spyOn(tc, "testNow").mockReturnValue(now);
			state.storage.sql.exec(`DELETE FROM tc_state`);
			for (const [transactionId, createdAt] of [
				["tx-later", now - 40_000],
				["tx-earlier", now - 60_000],
				["tx-new", now],
			] as const) {
				insertState(tc, state, { token: `token-${transactionId}`, transactionId, state: "COMMITTING", createdAt });
			}
			const drives: { transactionId: string; budgetMs: number }[] = [];
			const routingHashMatches: boolean[] = [];
			vi.spyOn(tc, "driveTransaction").mockImplementation(async (routingHash, transactionId, token, _state, budgetMs) => {
				// Each claimed row keeps the routingHash of its own token.
				routingHashMatches.push(compareRoutingHashes(routingHash, P(tc, token)) === 0);
				drives.push({ transactionId, budgetMs });
			});

			await tc.recoverStaleTransactions();
			expect(routingHashMatches).toEqual([true, true]);

			expect(drives).toEqual([
				{ transactionId: "tx-earlier", budgetMs: DEFAULT_COORDINATOR_CONFIG.fanoutRequestBudgetMs },
				{ transactionId: "tx-later", budgetMs: DEFAULT_COORDINATOR_CONFIG.fanoutRequestBudgetMs },
			]);
			const nextRecoveryAt = (transactionId: string) =>
				state.storage.sql
					.exec<{ next_recovery_at: number }>(`SELECT next_recovery_at FROM tc_state WHERE transaction_id = ?`, transactionId)
					.one().next_recovery_at;
			// Half the age, at most 30 seconds.
			expect(nextRecoveryAt("tx-earlier")).toBe(now + 30_000);
			expect(nextRecoveryAt("tx-later")).toBe(now + 20_000);
			expect(tc.earliestRecoveryAt()).toBe(now + DEFAULT_COORDINATOR_CONFIG.staleTransactionMs);

			// Nothing is due now, so a second step drives nothing.
			await tc.recoverStaleTransactions();
			expect(drives).toHaveLength(2);

			// A recovery call makes its own transaction due now, before the others.
			await expect(tc.recoverTransactionLocal(P(tc, "token-tx-later"), "tx-later")).resolves.toEqual({ state: "driving" });
			expect(nextRecoveryAt("tx-later")).toBe(now);
			await tc.recoverStaleTransactions();
			expect(drives.map((drive) => drive.transactionId)).toEqual(["tx-earlier", "tx-later", "tx-later"]);
		});
	});

	// The step moves forward only the transactions that it drives. The others keep their place.
	it("keeps the place of a due transaction that the step does not reach before its budget ends", async () => {
		await withCoordinator(async (tc, state) => {
			const now = Date.now();
			const clock = vi.spyOn(tc, "testNow").mockReturnValue(now);
			state.storage.sql.exec(`DELETE FROM tc_state`);
			insertState(tc, state, { token: "token-first", transactionId: "tx-first", state: "COMMITTING", createdAt: now - 60_000 });
			insertState(tc, state, { token: "token-second", transactionId: "tx-second", state: "COMMITTING", createdAt: now - 50_000 });
			const before = state.storage.sql
				.exec<{ next_recovery_at: number }>(`SELECT next_recovery_at FROM tc_state WHERE transaction_id = 'tx-second'`)
				.one().next_recovery_at;
			// The first drive uses the whole budget of the step.
			const drive = vi.spyOn(tc, "driveTransaction").mockImplementation(async () => {
				clock.mockReturnValue(now + DEFAULT_COORDINATOR_CONFIG.alarmRecoveryBudgetMs);
			});

			await tc.recoverStaleTransactions();

			expect(drive.mock.calls.map(([, transactionId]) => transactionId)).toEqual(["tx-first"]);
			expect(
				state.storage.sql
					.exec<{ next_recovery_at: number }>(`SELECT next_recovery_at FROM tc_state WHERE transaction_id = 'tx-second'`)
					.one().next_recovery_at,
			).toBe(before);
		});
	});

	it("still answers a recovery call and runs its recovery job above the database size guard", async () => {
		await withCoordinator(async (tc, state) => {
			seed(tc, state, "PREPARING");
			vi.spyOn(state.storage.sql, "databaseSize", "get").mockReturnValue(OVER_SIZE_BYTES);
			const recover = vi.spyOn(tc, "runPrepareRecovery").mockResolvedValue();

			await expect(tc.recoverTransactionLocal(P(tc), TX_ID)).resolves.toEqual({ state: "driving" });
			await tc.recoverStaleTransactions();

			expect(recover).toHaveBeenCalledTimes(1);
		});
	});

	// Calls from many participants must not start one drive each. The call makes the job due, and the
	// job drives the transaction.
	it("answers a recovery call for an incomplete transaction at once, and makes the tx_recovery job due", async () => {
		await withCoordinator(async (tc, state) => {
			seed(tc, state, "PREPARING");
			const recover = vi.spyOn(tc, "runPrepareRecovery").mockResolvedValue();
			const now = Date.now();
			vi.spyOn(tc, "testNow").mockReturnValue(now);

			await expect(tc.recoverTransactionLocal(P(tc), TX_ID)).resolves.toEqual({ state: "driving" });

			expect(recover).not.toHaveBeenCalled();
			expect(state.storage.kv.get<Record<string, { nextRunAt: number }>>(FOKOS_KV_KEYS.JOBS)?.tx_recovery?.nextRunAt).toBeLessThanOrEqual(
				now,
			);
		});
	});

	it("creates the completed-at column and partial sweep index", async () => {
		await withCoordinator((_tc, state) => {
			const columns = state.storage.sql.exec<{ name: string }>(`PRAGMA table_info(tc_state)`).toArray();
			expect(columns.map((column) => column.name)).toContain("completed_at");
			const index = state.storage.sql
				.exec<{ sql: string }>(`SELECT sql FROM sqlite_master WHERE type = 'index' AND name = 'idx_tc_state_completed_at'`)
				.toArray()[0];
			expect(index.sql).toMatch(/WHERE completed_at IS NOT NULL/);
		});
	});

	// The recovery job reads only the transactions that are not complete, in index order, with no sort.
	// A full scan of tc_state would read the whole idempotency window at each step.
	it("reads the due transactions and the recovery deadline from the partial recovery index", async () => {
		await withCoordinator((_tc, state) => {
			const plan = (sql: string, ...params: number[]) =>
				state.storage.sql
					.exec<{ detail: string }>(`EXPLAIN QUERY PLAN ${sql}`, ...params)
					.toArray()
					.map((r) => r.detail)
					.join(" | ");

			const deadline = plan(`SELECT next_recovery_at FROM tc_state WHERE completed_at IS NULL ORDER BY next_recovery_at LIMIT 1`);
			expect(deadline).toContain("USING INDEX idx_tc_state_recovery");
			expect(deadline).not.toContain("TEMP B-TREE");
			const due = plan(
				`SELECT routing_hash, transaction_id, idempotency_token, state, created_at FROM tc_state
				  WHERE completed_at IS NULL AND next_recovery_at <= ? ORDER BY next_recovery_at LIMIT ?`,
				1,
				10,
			);
			expect(due).toContain("USING INDEX idx_tc_state_recovery (next_recovery_at<?)");
			expect(due).not.toContain("TEMP B-TREE");
		});
	});

	// The sweep reads the expired keys in the order of the completed-at index, with no sort, and deletes
	// each key with a seek of the primary key.
	it("reads the expired transactions from the completed-at index and deletes them by primary key", async () => {
		await withCoordinator((tc, state) => {
			const plan = (sql: string, ...params: unknown[]) =>
				state.storage.sql
					.exec<{ detail: string }>(`EXPLAIN QUERY PLAN ${sql}`, ...params)
					.toArray()
					.map((r) => r.detail)
					.join(" | ");

			const expired = plan(
				`SELECT routing_hash, transaction_id FROM tc_state WHERE completed_at < ?
				  ORDER BY completed_at, routing_hash, transaction_id LIMIT ?`,
				1,
				10,
			);
			expect(expired).toContain("USING COVERING INDEX idx_tc_state_completed_at (completed_at<?)");
			expect(expired).not.toContain("TEMP B-TREE");
			for (const table of ["tc_state", "tc_results"]) {
				const remove = plan(
					`DELETE FROM ${table} WHERE (routing_hash, transaction_id) IN (VALUES (?, ?), (?, ?))`,
					P(tc, "a"),
					"tx-a",
					P(tc, "b"),
					"tx-b",
				);
				expect(remove).toContain("USING PRIMARY KEY (routing_hash=? AND transaction_id=?)");
			}
		});
	});

	it("keys each tc_* table by the routingHash and the transaction, and enforces a unique idempotency_token", async () => {
		await withCoordinator((tc, state) => {
			const primaryKey = (table: string) =>
				state.storage.sql
					.exec<{ name: string; pk: number }>(`PRAGMA table_info(${table})`)
					.toArray()
					.filter((c) => c.pk > 0)
					.sort((a, b) => a.pk - b.pk)
					.map((c) => c.name);
			expect(primaryKey("tc_state")).toEqual(["routing_hash", "transaction_id"]);
			expect(primaryKey("tc_participants")).toEqual(["routing_hash", "transaction_id", "participant_idx"]);
			expect(primaryKey("tc_items")).toEqual(["routing_hash", "transaction_id", "op_index"]);
			expect(primaryKey("tc_results")).toEqual(["routing_hash", "transaction_id", "op_index"]);

			const indexes = state.storage.sql.exec<{ name: string; unique: number }>(`PRAGMA index_list(tc_state)`).toArray();
			const tokenIndex = indexes.find((idx) => idx.name === "tc_state_idempotency_token");
			expect(tokenIndex).toBeDefined();
			expect(tokenIndex?.unique).toBe(1);

			insertState(tc, state, {
				token: "unique-token",
				transactionId: "tx-unique-1",
				state: "CREATED",
				createdAt: 1_000,
			});

			expect(() => {
				insertState(tc, state, {
					token: "unique-token",
					transactionId: "tx-unique-2",
					state: "CREATED",
					createdAt: 1_000,
				});
			}).toThrow(/UNIQUE constraint failed/);
		});
	});

	it("keeps the payload in the COMMITTING transition", async () => {
		await withCoordinator(async (tc, state) => {
			seed(tc, state, "PREPARING");
			state.storage.sql.exec(`UPDATE tc_items SET conditions_json = '{"op":"test"}' WHERE transaction_id = ?`, TX_ID);
			vi.spyOn(tc, "runCommit").mockResolvedValue();

			await expect(tc.drivePrepare(P(tc), TX_ID, TOKEN, 0)).rejects.toThrow(fokosErrorWith("transaction_commit_pending"));

			const stateRow = state.storage.sql
				.exec<{ state: TCState }>(`SELECT state FROM tc_state WHERE idempotency_token = ?`, TOKEN)
				.toArray()[0];
			expect(stateRow.state).toBe("COMMITTING");
			const items = state.storage.sql
				.exec<{
					hk: ArrayBuffer;
					sk: ArrayBuffer;
					operation: string;
					data: string | ArrayBuffer | null;
					data_kind: number | null;
					conditions_json: string | null;
				}>(`SELECT hk, sk, operation, data, data_kind, conditions_json FROM tc_items WHERE transaction_id = ?`, TX_ID)
				.toArray();
			expect(items).toHaveLength(2);
			expect(items[0]).toMatchObject({ operation: "put", data: "v", data_kind: 1, conditions_json: '{"op":"test"}' });
			expect(items[1]).toMatchObject({ operation: "delete", conditions_json: '{"op":"test"}' });
		});
	});

	it("the recovery job keeps PREPARING payload until prepare receives it", async () => {
		await withCoordinator(async (tc, state) => {
			seed(tc, state, "PREPARING");
			insertParticipant(tc, state, {});
			const txPrepare = vi.fn(async (_pCtx: unknown, request: { items: Array<{ data?: string | Uint8Array }> }) => {
				expect(request.items[0].data).toBe("v");
				return enveloped({ outcome: "accepted" as const });
			});
			const txCommit = vi.fn(async () => enveloped({ outcome: "committed" as const }));
			vi.spyOn(doStubs, "partitionStubByName").mockReturnValue({ txPrepare, txCommit } as unknown as DurableObjectStub<FokosDBPartitionDO>);

			await tc.recoverStaleTransactions();

			expect(txPrepare).toHaveBeenCalledTimes(1);
			expect(txCommit).toHaveBeenCalledTimes(1);
			expect(
				state.storage.sql.exec<{ state: TCState }>(`SELECT state FROM tc_state WHERE idempotency_token = ?`, TOKEN).toArray()[0].state,
			).toBe("COMMITTED");
		});
	});

	// A prepare that keeps throwing decides nothing: the transaction can still commit once the
	// participant answers. Cancelling on it would turn transient trouble into a lost transaction.
	it("leaves a transaction PREPARING when a participant still has no answer and none rejected", async () => {
		await withCoordinator(async (tc, state) => {
			seed(tc, state, "PREPARING");
			insertParticipant(tc, state, { prepare: "accepted", name: "p1" });
			insertParticipant(tc, state, { name: "p2" });
			const txPrepare = vi.fn(async () => {
				throw new FokosUnavailableError(UNAVAILABLE_CODES.partition_over_size, {
					message: "partition exceeded its limits, please retry later",
				});
			});
			vi.spyOn(doStubs, "partitionStubByName").mockReturnValue({ txPrepare } as unknown as DurableObjectStub<FokosDBPartitionDO>);

			await tc.runPrepareRecovery(P(tc), TX_ID, TOKEN, BUDGET_MS);

			expect(
				state.storage.sql.exec<{ state: TCState }>(`SELECT state FROM tc_state WHERE idempotency_token = ?`, TOKEN).toArray()[0].state,
			).toBe("PREPARING");
			expect(() => tc.loadFinalResponse(P(tc), TX_ID, TOKEN)).toThrow(fokosErrorWith("transaction_undecided"));
		});
	});

	// Every participant answers for its own operations, so the clock_skew of one partition does not hide
	// the condition rejection of another, and that rejection keeps its image.
	it("reports each participant's answer for its own operations, and keeps the image of a rejection", async () => {
		await withCoordinator(async (tc, state) => {
			seed(tc, state, "PREPARING");
			state.storage.sql.exec(`UPDATE tc_items SET participant_idx = 2 WHERE transaction_id = ? AND op_index = 1`, TX_ID);
			const clockSkew = {
				code: "clock_skew" as const,
				hashKey: "hk1",
				sortKey: "sk1",
				serverTimestampMicros: 10,
				transactionTimestampMicros: 99,
			};
			insertParticipant(tc, state, {
				name: "p1",
				prepare: "rejected",
				answer: { outcome: "rejected", results: [{ opIndex: 0, outcome: "rejected", reason: clockSkew }] },
			});
			insertParticipant(tc, state, {
				name: "p2",
				prepare: "rejected",
				answer: {
					outcome: "rejected",
					results: [{ opIndex: 1, outcome: "rejected", reason: { code: "condition_failed", hashKey: "hk2" }, imageBytes: 6 }],
				},
			});
			insertImage(tc, state, TX_ID, 1, "image-1");

			tc.cancelTransactionInStore(P(tc), TX_ID, TOKEN);

			const response = tc.loadFinalResponse(P(tc), TX_ID, TOKEN);
			expect(response).toMatchObject({ outcome: "cancelled" });
			if (response.outcome === "cancelled") {
				expect(response.results).toEqual([
					{ outcome: "rejected", reason: clockSkew },
					{
						outcome: "rejected",
						reason: { code: "condition_failed", hashKey: "hk2", item: { hashKey: "hk2", data: "image-1", kind: "text", version: 1 } },
					},
				]);
			}
			expect(countRows(state, "tc_results")).toBe(1);
		});
	});

	// Two drives can prepare the same participant. The answer of the slower drive can arrive after the
	// other drive has stored CANCELLING and deleted the images that the cap dropped.
	it("ignores a prepare answer that arrives after the cancel, and does not add an image again", async () => {
		await withCoordinator(async (tc, state) => {
			seed(tc, state, "PREPARING");
			state.storage.sql.exec(`UPDATE tc_items SET participant_idx = 2 WHERE transaction_id = ? AND op_index = 1`, TX_ID);
			insertParticipant(tc, state, { name: "p1" });
			insertParticipant(tc, state, { name: "p2" });
			state.storage.sql.exec(`UPDATE tc_state SET image_cap_bytes = 100`);
			// The first image fills the whole cap, so the cap drops the second image.
			tc.storePrepareAnswer(P(tc), TX_ID, 1, rejection(0, "hk1", 100));
			tc.storePrepareAnswer(P(tc), TX_ID, 2, rejection(1, "hk2", 6));
			tc.cancelTransactionInStore(P(tc), TX_ID, TOKEN);
			const before = tc.loadFinalResponse(P(tc), TX_ID, TOKEN);
			const answersBefore = state.storage.sql.exec(`SELECT * FROM tc_participants ORDER BY participant_idx`).toArray();
			expect(countRows(state, "tc_results")).toBe(1);

			tc.storePrepareAnswer(P(tc), TX_ID, 2, rejection(1, "hk2", 6));

			expect(tc.loadFinalResponse(P(tc), TX_ID, TOKEN)).toEqual(before);
			expect(state.storage.sql.exec(`SELECT * FROM tc_participants ORDER BY participant_idx`).toArray()).toEqual(answersBefore);
			expect(countRows(state, "tc_results")).toBe(1);
		});
	});

	// A participant that accepted holds its locks until the decision. A rejection from the same
	// participant that arrives later is an old answer.
	it("keeps an accepted answer when a rejection of the same participant arrives later", async () => {
		await withCoordinator(async (tc, state) => {
			seed(tc, state, "PREPARING");
			insertParticipant(tc, state, { name: "p1" });

			tc.storePrepareAnswer(P(tc), TX_ID, 1, { outcome: "accepted" });
			tc.storePrepareAnswer(P(tc), TX_ID, 1, rejection(0, "hk1", 7));

			const row = state.storage.sql
				.exec<{ prepare_outcome: string | null; answer_json: string | null }>(`SELECT prepare_outcome, answer_json FROM tc_participants`)
				.one();
			expect(row).toEqual({ prepare_outcome: "accepted", answer_json: null });
			expect(countRows(state, "tc_results")).toBe(0);
		});
	});

	// A cancel follows a stored rejection, and the cancel releases a lock that a later prepare took. A
	// stored answer never changes, so the stored images of a transaction only grow until the decision.
	it("keeps the first rejection when a later answer of the same participant arrives", async () => {
		await withCoordinator(async (tc, state) => {
			seed(tc, state, "PREPARING");
			insertParticipant(tc, state, { name: "p1" });

			tc.storePrepareAnswer(P(tc), TX_ID, 1, rejection(0, "hk1", 7));
			tc.storePrepareAnswer(P(tc), TX_ID, 1, { outcome: "accepted" });

			expect(state.storage.sql.exec<{ prepare_outcome: string | null }>(`SELECT prepare_outcome FROM tc_participants`).one()).toEqual({
				prepare_outcome: "rejected",
			});
			expect(countRows(state, "tc_results")).toBe(1);
		});
	});

	// Nine participants each answer under their own cap, and together they go above the combined cap.
	// A PREPARING transaction then held more images than the RPC limit of one migration page.
	it("stores at most the combined image cap while the transaction is PREPARING", async () => {
		await withCoordinator(async (tc, state) => {
			seed(tc, state, "PREPARING");
			state.storage.sql.exec(`DELETE FROM tc_items`);
			const imageBytes = 390 * 1024;
			const data = "x".repeat(imageBytes);
			for (let p = 0; p < 9; p++) {
				insertParticipant(tc, state, { name: `p${p}` });
				for (let i = p * 10; i < p * 10 + 10; i++) {
					state.storage.sql.exec(
						`INSERT INTO tc_items (routing_hash, transaction_id, hk, sk, op_index, operation, participant_idx) VALUES (?, ?, ?, ?, ?, 'check', ?)`,
						P(tc),
						TX_ID,
						kb(`hk${i}`),
						ABSENT_SK,
						i,
						p,
					);
				}
			}
			for (let p = 0; p < 9; p++) {
				tc.storePrepareAnswer(P(tc), TX_ID, p, {
					outcome: "rejected",
					results: Array.from({ length: 10 }, (_, k) => {
						const opIndex = p * 10 + k;
						const hashKey = `hk${opIndex}`;
						return {
							opIndex,
							outcome: "rejected" as const,
							reason: { code: "condition_failed" as const, hashKey, item: { hashKey, data, kind: "text" as const, version: 1 } },
							imageBytes,
						};
					}),
				});
			}

			const storedBytes = state.storage.sql
				.exec<{ n: number }>(`SELECT SUM(LENGTH(image_data)) AS n FROM tc_results WHERE transaction_id = ?`, TX_ID)
				.one().n;
			expect(storedBytes).toBe(Math.floor(MAX_CONDITION_CHECK_IMAGE_BYTES_PER_TX / imageBytes) * imageBytes);
		});
	});

	// The cap keeps the images in opIndex order. An answer that arrives later can drop an image that an
	// earlier answer stored, and the response is the same in each order of the answers.
	it("gives the same images in the response in each order of the answers", async () => {
		const answerInOrder = async (order: string[]) => {
			let response: unknown;
			await withCoordinator(async (tc, state) => {
				seed(tc, state, "PREPARING");
				state.storage.sql.exec(`UPDATE tc_items SET participant_idx = 2 WHERE transaction_id = ? AND op_index = 1`, TX_ID);
				insertParticipant(tc, state, { name: "p1" });
				insertParticipant(tc, state, { name: "p2" });
				state.storage.sql.exec(`UPDATE tc_state SET image_cap_bytes = 100`);
				const answers: Record<string, PrepareOutcome> = {
					p1: rejection(0, "hk1", 95),
					p2: rejection(1, "hk2", 10),
				};
				for (const name of order) {
					tc.storePrepareAnswer(P(tc), TX_ID, participantIndex(name), answers[name]);
				}
				expect(countRows(state, "tc_results")).toBe(1);
				tc.cancelTransactionInStore(P(tc), TX_ID, TOKEN);
				response = tc.loadFinalResponse(P(tc), TX_ID, TOKEN);
			});
			return response;
		};

		const first = await answerInOrder(["p1", "p2"]);
		expect(await answerInOrder(["p2", "p1"])).toEqual(first);
		expect(first).toMatchObject({
			outcome: "cancelled",
			results: [
				{ outcome: "rejected", reason: { code: "condition_failed", item: { data: "x".repeat(95) } } },
				{ outcome: "rejected", reason: { code: "condition_failed", hashKey: "hk2" }, itemOmitted: "response_too_large" },
			],
		});
		expect((first as { results: Array<{ reason: { item?: unknown } }> }).results[1].reason.item).toBeUndefined();
	});

	it("does not store a prepare error after the decision", async () => {
		await withCoordinator(async (tc, state) => {
			seed(tc, state, "CANCELLING", [{ outcome: "not_evaluated" }, { outcome: "not_evaluated" }]);
			insertParticipant(tc, state, { name: "p1" });

			tc.storePrepareError(P(tc), TX_ID, 1, new Error("late failure"));

			expect(state.storage.sql.exec<{ error_json: string | null }>(`SELECT error_json FROM tc_participants`).one().error_json).toBeNull();
		});
	});

	it("does not move to COMMITTING while a participant has no stored accepted answer", async () => {
		await withCoordinator(async (tc, state) => {
			seed(tc, state, "PREPARING");
			insertParticipant(tc, state, { name: "p1", prepare: "accepted" });
			insertParticipant(tc, state, { name: "p2" });

			tc.markCommitting(P(tc), TX_ID, TOKEN);

			expect(state.storage.sql.exec<{ state: TCState }>(`SELECT state FROM tc_state`).one().state).toBe("PREPARING");
		});
	});

	// A request waits for the job schedule after it inserts the transaction. A retry with the same token
	// can drive and decide the transaction in that time.
	it("sends no prepare when another drive has already decided the transaction", async () => {
		await withCoordinator(async (tc, state) => {
			seed(tc, state, "CANCELLING", [{ outcome: "not_evaluated" }, { outcome: "not_evaluated" }]);
			insertParticipant(tc, state, { name: "p1" });
			const txPrepare = vi.fn(async (_pCtx: unknown, _request: { transactionId: string }) => enveloped({ outcome: "accepted" as const }));
			vi.spyOn(doStubs, "partitionStubByName").mockReturnValue({ txPrepare } as unknown as DurableObjectStub<FokosDBPartitionDO>);

			await expect(tc.drivePrepare(P(tc), TX_ID, TOKEN, BUDGET_MS)).resolves.toMatchObject({ outcome: "cancelled" });
			await tc.runPrepareRecovery(P(tc), TX_ID, TOKEN, BUDGET_MS);

			// The coordinator is shared with other tests, so only the calls for this transaction count.
			expect(txPrepare.mock.calls.filter(([, request]) => request.transactionId === TX_ID)).toEqual([]);
		});
	});

	// A prepare that throws after its retries has no answer. Its operations report the stored cause, and
	// the operations of the other participant keep what that participant answered.
	it("reports the stored cause of a thrown prepare on its own operations, and keeps the other answer", async () => {
		await withCoordinator(async (tc, state) => {
			seed(tc, state, "PREPARING");
			state.storage.sql.exec(`UPDATE tc_items SET participant_idx = 2 WHERE transaction_id = ? AND op_index = 1`, TX_ID);
			insertParticipant(tc, state, { name: "p1" });
			insertParticipant(tc, state, { name: "p2" });
			const throwingPrepare = vi.fn(async () => {
				throw new Error("partition unreachable");
			});
			const rejectingPrepare = vi.fn(async () =>
				enveloped({
					outcome: "rejected" as const,
					results: [
						{
							opIndex: 1,
							outcome: "rejected" as const,
							reason: {
								code: "condition_failed" as const,
								hashKey: "hk2",
								item: { hashKey: "hk2", data: "image-1", kind: "text" as const, version: 1 },
							},
							imageBytes: 7,
						},
					],
				}),
			);
			vi.spyOn(doStubs, "partitionStubByName").mockImplementation(
				(_env, _ctx, name) =>
					({
						txPrepare: participantLabel(name) === "p1" ? throwingPrepare : rejectingPrepare,
					}) as unknown as DurableObjectStub<FokosDBPartitionDO>,
			);
			vi.spyOn(tc, "runCancel").mockResolvedValue();

			const response = await tc.drivePrepare(P(tc), TX_ID, TOKEN, BUDGET_MS);

			expect(response).toMatchObject({ outcome: "cancelled" });
			if (response.outcome === "cancelled") {
				// The raw error of the prepare is stored as the foreign_error that wraps it.
				expect(response.results).toEqual([
					{ outcome: "failed", code: "foreign_error", error_id: expect.stringMatching(/^e_jvufz5_/) },
					{
						outcome: "rejected",
						reason: { code: "condition_failed", hashKey: "hk2", item: { hashKey: "hk2", data: "image-1", kind: "text", version: 1 } },
					},
				]);
			}
			expect(countRows(state, "tc_results")).toBe(1);
		});
	});

	// The recovery pass must not suppress images because a participant has not answered yet: that
	// participant is the one being re-prepared, and it can come back accepted, which leaves the
	// transaction on the merge path. A suppressed image would then reach the caller as a rejection
	// with no item and no itemOmitted, which reads as "the item does not exist".
	it("keeps the images of a recovered participant when another has not answered yet", async () => {
		await withCoordinator(async (tc, state) => {
			seed(tc, state, "PREPARING");
			state.storage.sql.exec(`UPDATE tc_items SET participant_idx = 2 WHERE transaction_id = ? AND op_index = 1`, TX_ID);
			insertParticipant(tc, state, { name: "p1" });
			insertParticipant(tc, state, { name: "p2" });
			const acceptingPrepare = vi.fn(async () => enveloped({ outcome: "accepted" as const }));
			const rejectingPrepare = vi.fn(async () =>
				enveloped({
					outcome: "rejected" as const,
					results: [
						{
							opIndex: 1,
							outcome: "rejected" as const,
							reason: {
								code: "condition_failed" as const,
								hashKey: "hk2",
								item: { hashKey: "hk2", data: "image-1", kind: "text" as const, version: 1 },
							},
							imageBytes: 7,
						},
					],
				}),
			);
			vi.spyOn(doStubs, "partitionStubByName").mockImplementation(
				(_env, _ctx, name) =>
					({
						txPrepare: participantLabel(name) === "p1" ? acceptingPrepare : rejectingPrepare,
					}) as unknown as DurableObjectStub<FokosDBPartitionDO>,
			);
			vi.spyOn(tc, "runCancel").mockResolvedValue();

			await tc.runPrepareRecovery(P(tc), TX_ID, TOKEN, BUDGET_MS);

			const response = tc.loadFinalResponse(P(tc), TX_ID, TOKEN);
			expect(response).toMatchObject({ outcome: "cancelled" });
			if (response.outcome === "cancelled") {
				expect(response.results[0]).toEqual({ outcome: "passed" });
				expect(response.results[1]).toMatchObject({
					outcome: "rejected",
					reason: { code: "condition_failed", hashKey: "hk2", item: { data: "image-1", version: 1 } },
				});
			}
		});
	});

	// The answer is written with the prepare outcome it belongs to, so a coordinator evicted between a
	// participant's answer and the decision still reports what that participant actually said.
	it("recovers a persisted clock_skew as clock_skew", async () => {
		await withCoordinator(async (tc, state) => {
			seed(tc, state, "PREPARING");
			const clockSkew = { code: "clock_skew" as const, hashKey: "hk1", serverTimestampMicros: 5, transactionTimestampMicros: 500 };
			insertParticipant(tc, state, {
				name: "p1",
				prepare: "rejected",
				answer: {
					outcome: "rejected",
					results: [0, 1].map((opIndex) => ({
						opIndex,
						outcome: "rejected" as const,
						reason: { ...clockSkew, hashKey: `hk${opIndex + 1}` },
					})),
				},
			});
			insertParticipant(tc, state, { name: "p2", prepare: "accepted" });
			vi.spyOn(tc, "runCancel").mockResolvedValue();

			await tc.runPrepareRecovery(P(tc), TX_ID, TOKEN, BUDGET_MS);

			const response = tc.loadFinalResponse(P(tc), TX_ID, TOKEN);
			expect(response).toMatchObject({ outcome: "cancelled" });
			if (response.outcome === "cancelled") {
				expect(response.results).toEqual([
					{ outcome: "rejected", reason: { ...clockSkew, hashKey: "hk1" } },
					{ outcome: "rejected", reason: { ...clockSkew, hashKey: "hk2" } },
				]);
			}
		});
	});

	it("keeps the payload in the CANCELLING transition", async () => {
		await withCoordinator(async (tc, state) => {
			seed(tc, state, "PREPARING");
			state.storage.sql.exec(`UPDATE tc_items SET conditions_json = '{"op":"test"}' WHERE transaction_id = ?`, TX_ID);
			insertParticipant(tc, state, { prepare: "rejected" });
			vi.spyOn(tc, "runCancel").mockResolvedValue();

			await tc.runPrepareRecovery(P(tc), TX_ID, TOKEN, BUDGET_MS);

			expect(
				state.storage.sql.exec<{ state: TCState }>(`SELECT state FROM tc_state WHERE idempotency_token = ?`, TOKEN).toArray()[0].state,
			).toBe("CANCELLING");
			const payload = state.storage.sql
				.exec<{
					data: string | ArrayBuffer | null;
					data_kind: number | null;
					conditions_json: string | null;
				}>(`SELECT data, data_kind, conditions_json FROM tc_items WHERE transaction_id = ? ORDER BY op_index`, TX_ID)
				.toArray();
			expect(payload[0]).toEqual({ data: "v", data_kind: 1, conditions_json: '{"op":"test"}' });
		});
	});

	it.each(["COMMITTING", "CANCELLING"] as const)(
		"the recovery claim removes the payload of a %s transaction and keeps its keys",
		async (tcState) => {
			await withCoordinator(async (tc, state) => {
				seed(tc, state, tcState);
				state.storage.sql.exec(`UPDATE tc_items SET conditions_json = '{"op":"test"}' WHERE transaction_id = ?`, TX_ID);
				const drive = vi.spyOn(tc, "driveTransaction").mockResolvedValue();

				await tc.recoverStaleTransactions();

				expect(drive).toHaveBeenCalledTimes(1);
				const items = state.storage.sql
					.exec<{
						hk: ArrayBuffer;
						operation: string;
						data: string | ArrayBuffer | null;
						data_kind: number | null;
						conditions_json: string | null;
					}>(`SELECT hk, operation, data, data_kind, conditions_json FROM tc_items WHERE transaction_id = ? ORDER BY op_index`, TX_ID)
					.toArray();
				expect(items.map((item) => item.operation)).toEqual(["put", "delete"]);
				expect(items.map((item) => new Uint8Array(item.hk))).toEqual([new Uint8Array(kb("hk1")), new Uint8Array(kb("hk2"))]);
				expect(items.every((item) => item.data === null && item.data_kind === null && item.conditions_json === null)).toBe(true);
			});
		},
	);

	it("sets completed_at, deletes per-transaction rows, and keeps the committed replay", async () => {
		await withCoordinator(async (tc, state) => {
			seed(tc, state, "COMMITTING");
			insertParticipant(tc, state, { prepare: "accepted", commit: "committed" });

			await tc.runCommit(P(tc), TX_ID, TOKEN, BUDGET_MS);

			const row = state.storage.sql
				.exec<{
					state: TCState;
					completed_at: number | null;
				}>(`SELECT state, completed_at FROM tc_state WHERE idempotency_token = ?`, TOKEN)
				.toArray()[0];
			expect(row).toMatchObject({ state: "COMMITTED", completed_at: expect.any(Number) });
			expect(countRows(state, "tc_items")).toBe(0);
			expect(countRows(state, "tc_participants")).toBe(0);
			expect(tc.loadFinalResponse(P(tc), TX_ID, TOKEN)).toEqual({
				outcome: "committed",
				transactionId: TX_ID,
				idempotencyToken: TOKEN,
				meta: NO_PARTITIONS,
			});
		});
	});

	it("sets completed_at, deletes per-transaction rows, and keeps the cancelled replay", async () => {
		await withCoordinator(async (tc, state) => {
			const results: TransactWriteOperationResultEncoded[] = [
				{ outcome: "rejected", reason: { code: "condition_failed", hashKey: "hk1" } },
			];
			seed(tc, state, "CANCELLING", results);
			insertParticipant(tc, state, { prepare: "rejected", cancel: "cancelled" });

			await tc.runCancel(P(tc), TX_ID, TOKEN, BUDGET_MS);

			const row = state.storage.sql
				.exec<{
					state: TCState;
					completed_at: number | null;
				}>(`SELECT state, completed_at FROM tc_state WHERE idempotency_token = ?`, TOKEN)
				.toArray()[0];
			expect(row).toMatchObject({ state: "CANCELLED", completed_at: expect.any(Number) });
			expect(countRows(state, "tc_items")).toBe(0);
			expect(countRows(state, "tc_participants")).toBe(0);
			expect(tc.loadFinalResponse(P(tc), TX_ID, TOKEN)).toMatchObject({
				outcome: "cancelled",
				transactionId: TX_ID,
				idempotencyToken: TOKEN,
				results,
			});
		});
	});

	it("stores images in tc_results only and keeps tc_state.results_json and answer_json free of item data", async () => {
		await withCoordinator(async (tc, state) => {
			seed(tc, state, "PREPARING");
			const largeData = "A".repeat(50_000);
			state.storage.sql.exec(
				`INSERT INTO tc_participants (routing_hash, transaction_id, participant_idx, partition_id, prepare_outcome, answer_json)
				 VALUES (?, ?, 1, ?, 'rejected', ?)`,
				P(tc),
				TX_ID,
				participantPartitionId(tc, 1),
				// A participant answers for every operation it owns, not only the ones it rejected.
				stringifyWithBytes([
					{
						opIndex: 0,
						outcome: "rejected",
						reason: { code: "condition_failed", hashKey: "hk1", sortKey: "sk1" },
						imageBytes: 50_000,
					},
					{ opIndex: 1, outcome: "passed" },
				]),
			);
			state.storage.sql.exec(
				`INSERT INTO tc_results (routing_hash, transaction_id, op_index, image_kind, image_version, image_ttl_epoch_utc_seconds, image_data)
				 VALUES (?, ?, 0, 1, 1, NULL, ?)`,
				P(tc),
				TX_ID,
				largeData,
			);

			tc.cancelTransactionInStore(P(tc), TX_ID, TOKEN);

			const stateRow = state.storage.sql
				.exec<{ results_json: string }>(`SELECT results_json FROM tc_state WHERE transaction_id = ?`, TX_ID)
				.toArray()[0];

			expect(stateRow.results_json).not.toContain(largeData);
			expect(stateRow.results_json).not.toContain('"item"');

			const response = tc.loadFinalResponse(P(tc), TX_ID, TOKEN);
			expect(response).toMatchObject({ outcome: "cancelled" });
			if (response.outcome === "cancelled") {
				expect(response.results).toHaveLength(2);
				expect(response.results[1]).toEqual({ outcome: "passed" });
				expect(response.results[0]).toMatchObject({ outcome: "rejected" });
				if (response.results[0].outcome === "rejected" && response.results[0].reason.code === "condition_failed") {
					expect(response.results[0].reason.item?.data).toBe(largeData);
				}
			}
		});
	});

	// The array is positional to the request, so a gap must stay a gap. Filling it by push order would
	// shift every later operation onto its neighbour's outcome, and its neighbour's image with it.
	it("reports an operation no participant answered as not_evaluated, without shifting the array", async () => {
		await withCoordinator(async (tc, state) => {
			seed(tc, state, "PREPARING");
			state.storage.sql.exec(
				`INSERT INTO tc_participants (routing_hash, transaction_id, participant_idx, partition_id, prepare_outcome, answer_json)
				 VALUES (?, ?, 1, ?, 'rejected', ?)`,
				P(tc),
				TX_ID,
				participantPartitionId(tc, 1),
				stringifyWithBytes([{ opIndex: 1, outcome: "rejected", reason: { code: "condition_failed", hashKey: "hk2" } }]),
			);

			tc.cancelTransactionInStore(P(tc), TX_ID, TOKEN);

			const response = tc.loadFinalResponse(P(tc), TX_ID, TOKEN);
			expect(response).toMatchObject({ outcome: "cancelled" });
			if (response.outcome === "cancelled") {
				expect(response.results).toHaveLength(2);
				expect(response.results[0]).toEqual({ outcome: "not_evaluated" });
				expect(response.results[1]).toMatchObject({ outcome: "rejected", reason: { code: "condition_failed", hashKey: "hk2" } });
			}
		});
	});

	it("retains item and participant rows while a commit is unconfirmed", async () => {
		await withCoordinator(async (tc, state) => {
			seed(tc, state, "COMMITTING");
			tc.stripPayload(P(tc), TX_ID);
			insertParticipant(tc, state, { prepare: "accepted" });

			await tc.runCommit(P(tc), TX_ID, TOKEN, -1);

			const row = state.storage.sql
				.exec<{
					state: TCState;
					completed_at: number | null;
				}>(`SELECT state, completed_at FROM tc_state WHERE idempotency_token = ?`, TOKEN)
				.toArray()[0];
			expect(row).toEqual({ state: "COMMITTING", completed_at: null });
			expect(countRows(state, "tc_items")).toBe(2);
			expect(countRows(state, "tc_participants")).toBe(1);
		});
	});

	describe("an item with more than one operation", () => {
		/** Adds operation 2 on the key of operation 0, so that hk1/sk1 has two tc_items rows. */
		function seedRepeatedItem(tc: CoordinatorInternals, state: DurableObjectState, tcState: TCState) {
			seed(tc, state, tcState);
			state.storage.sql.exec(
				`INSERT INTO tc_items (routing_hash, transaction_id, hk, sk, op_index, operation, participant_idx) VALUES (?, ?, ?, ?, 2, 'check', 1)`,
				P(tc),
				TX_ID,
				kb("hk1"),
				kb("sk1"),
			);
			insertParticipant(tc, state, { prepare: tcState === "COMMITTING" ? "accepted" : undefined });
		}

		function mockKeys() {
			const sent: { op: string; keys: string[] }[] = [];
			const record = (op: string) => async (_pCtx: unknown, req: { items: { hashKey: KeyBytes; sortKey: KeyBytes }[] }) => {
				sent.push({ op, keys: req.items.map((k) => `${KeyCodec.decode(k.hashKey) as string}/${KeyCodec.decode(k.sortKey) as string}`) });
				return enveloped({ outcome: op === "txCommit" ? ("committed" as const) : ("cancelled" as const) });
			};
			vi.spyOn(doStubs, "partitionStubByName").mockImplementation(
				() => ({ txCommit: record("txCommit"), txCancel: record("txCancel") }) as unknown as DurableObjectStub<FokosDBPartitionDO>,
			);
			return sent;
		}

		it("stores one tc_items row for each operation", async () => {
			await withCoordinator(async (tc, state) => {
				seedRepeatedItem(tc, state, "PREPARING");
				expect(countRows(state, "tc_items")).toBe(3);
			});
		});

		it("sends each key one time in the commit", async () => {
			await withCoordinator(async (tc, state) => {
				seedRepeatedItem(tc, state, "COMMITTING");
				const sent = mockKeys();
				vi.spyOn(tc, "completeTransaction").mockResolvedValue();

				await tc.runCommit(P(tc), TX_ID, TOKEN, BUDGET_MS);

				expect(sent).toHaveLength(1);
				expect(sent[0].op).toBe("txCommit");
				expect(sent[0].keys.sort()).toEqual(["hk1/sk1", "hk2/"]);
			});
		});

		it("sends each key one time in the cancel", async () => {
			await withCoordinator(async (tc, state) => {
				seedRepeatedItem(tc, state, "CANCELLING");
				const sent = mockKeys();

				await tc.runCancel(P(tc), TX_ID, TOKEN, BUDGET_MS);

				expect(sent).toHaveLength(1);
				expect(sent[0].op).toBe("txCancel");
				expect(sent[0].keys.sort()).toEqual(["hk1/sk1", "hk2/"]);
			});
		});
	});

	describe("commit outcomes", () => {
		function twoParticipants(tc: CoordinatorInternals, state: DurableObjectState, tcState: TCState) {
			seed(tc, state, tcState);
			state.storage.sql.exec(`UPDATE tc_items SET participant_idx = 2 WHERE transaction_id = ? AND op_index = 1`, TX_ID);
			insertParticipant(tc, state, { name: "p1", prepare: "accepted" });
			insertParticipant(tc, state, { name: "p2", prepare: "accepted" });
		}

		function mockCommits(failing: Set<string>) {
			const committedBy: string[] = [];
			vi.spyOn(doStubs, "partitionStubByName").mockImplementation(
				(_env, _ctx, name) =>
					({
						txCommit: async (_pCtx: unknown, req: { transactionId: string }) => {
							if (failing.has(participantLabel(name))) {
								throw new Error(`${name} unreachable`);
							}
							if (req.transactionId === TX_ID) {
								committedBy.push(participantLabel(name));
							}
							return enveloped({ outcome: "committed" as const });
						},
					}) as unknown as DurableObjectStub<FokosDBPartitionDO>,
			);
			return committedBy;
		}

		const commitOutcomes = (state: DurableObjectState) =>
			state.storage.sql
				.exec<{
					participant: string;
					commit_outcome: string | null;
				}>(
					`SELECT 'p' || participant_idx AS participant, commit_outcome FROM tc_participants WHERE transaction_id = ? ORDER BY participant_idx`,
					TX_ID,
				)
				.toArray();

		it("writes no commit outcome when every participant confirms", async () => {
			await withCoordinator(async (tc, state) => {
				twoParticipants(tc, state, "COMMITTING");
				mockCommits(new Set());
				const complete = vi.spyOn(tc, "completeTransaction").mockResolvedValue();

				await tc.runCommit(P(tc), TX_ID, TOKEN, BUDGET_MS);

				expect(complete).toHaveBeenCalledWith(P(tc), TX_ID, TOKEN, "COMMITTED");
				expect(commitOutcomes(state)).toEqual([
					{ participant: "p1", commit_outcome: null },
					{ participant: "p2", commit_outcome: null },
				]);
			});
		});

		it("stores the confirmed outcomes when a participant does not confirm, and sends only the missing commit later", async () => {
			await withCoordinator(async (tc, state) => {
				twoParticipants(tc, state, "COMMITTING");
				mockCommits(new Set(["p2"]));

				// A short budget: the fan-out retries p2 until the deadline.
				await tc.runCommit(P(tc), TX_ID, TOKEN, 300);

				expect(commitOutcomes(state)).toEqual([
					{ participant: "p1", commit_outcome: "committed" },
					{ participant: "p2", commit_outcome: null },
				]);
				expect(state.storage.sql.exec<{ state: TCState }>(`SELECT state FROM tc_state`).one().state).toBe("COMMITTING");

				const committedBy = mockCommits(new Set());
				await tc.runCommit(P(tc), TX_ID, TOKEN, BUDGET_MS);

				expect(committedBy).toEqual(["p2"]);
				expect(state.storage.sql.exec<{ state: TCState }>(`SELECT state FROM tc_state`).one().state).toBe("COMMITTED");
			});
		});

		it("fails an invariant and sends no commit when a participant has no items", async () => {
			await withCoordinator(async (tc, state) => {
				twoParticipants(tc, state, "COMMITTING");
				insertParticipant(tc, state, { name: "p3", prepare: "accepted" });
				const committedBy = mockCommits(new Set());

				await expect(tc.runCommit(P(tc), TX_ID, TOKEN, BUDGET_MS)).rejects.toThrow(fokosErrorWith("invariant_failed"));

				expect(committedBy).toEqual([]);
			});
		});
	});
});

describe("FokosDBTransactionCoordinatorDO - idempotency sweep", () => {
	it("deletes one batch and runs again at once while expired rows remain", async () => {
		await withCoordinator(async (tc, state) => {
			vi.spyOn(tc, "testNow").mockReturnValue(BASE_TIME);
			for (let i = 0; i < DEFAULT_COORDINATOR_CONFIG.sweepBatchRows + 3; i++) {
				insertState(tc, state, {
					token: `expired-${i}`,
					transactionId: `tx-expired-${i}`,
					state: "COMMITTED",
					createdAt: BASE_TIME - IDEMPOTENCY_WINDOW_MS - 1,
					completedAt: BASE_TIME - IDEMPOTENCY_WINDOW_MS - 1,
				});
			}

			expect(tc.sweepExpiredTransactions()).toBe(BASE_TIME);
			expect(countRows(state, "tc_state")).toBe(3);

			expect(tc.sweepExpiredTransactions()).toBeNull();
			expect(countRows(state, "tc_state")).toBe(0);
		});
	});

	// tc_results is keyed by (routing_hash, transaction_id), and the sweep selects one batch of keys
	// and deletes both tables by it. A tc_results row that outlived its tc_state row would be unreachable
	// and unswept.
	it("deletes the images of every transaction it sweeps, and leaves the rest alone", async () => {
		await withCoordinator(async (tc, state) => {
			vi.spyOn(tc, "testNow").mockReturnValue(BASE_TIME);
			insertState(tc, state, {
				token: "expired-token",
				transactionId: "tx-expired",
				state: "CANCELLED",
				createdAt: BASE_TIME - IDEMPOTENCY_WINDOW_MS - 1,
				completedAt: BASE_TIME - IDEMPOTENCY_WINDOW_MS - 1,
			});
			insertImage(tc, state, "tx-expired", 0, "expired-image-0", "expired-token");
			insertImage(tc, state, "tx-expired", 1, "expired-image-1", "expired-token");
			insertState(tc, state, {
				token: "live-token",
				transactionId: "tx-live",
				state: "CANCELLED",
				createdAt: BASE_TIME,
				completedAt: BASE_TIME,
			});
			insertImage(tc, state, "tx-live", 0, "live-image-0", "live-token");

			tc.sweepExpiredTransactions();

			const remaining = state.storage.sql
				.exec<{ transaction_id: string }>(`SELECT transaction_id FROM tc_results ORDER BY op_index`)
				.toArray()
				.map((r) => r.transaction_id);
			expect(remaining).toEqual(["tx-live"]);
			expect(countRows(state, "tc_state")).toBe(1);
		});
	});

	// The primary key is (routing_hash, transaction_id). Two tokens in two routingHashes with
	// one transaction ID show that each scan changes only the row it selected.
	it("uses the full transaction key of each row that the recovery and the sweep scans select", async () => {
		await withCoordinator(async (tc, state) => {
			vi.spyOn(tc, "testNow").mockReturnValue(BASE_TIME);
			state.storage.sql.exec(`DELETE FROM tc_state`);
			const [due, notDue, expired, live] = ["due-token", "not-due-token", "expired-token", "live-token"];
			expect(new Set([due, notDue, expired, live].map((token) => P(tc, token).join())).size).toBe(4);
			insertState(tc, state, { token: due, transactionId: "tx-recover", state: "COMMITTING", createdAt: BASE_TIME - 60_000 });
			insertState(tc, state, { token: notDue, transactionId: "tx-recover", state: "COMMITTING", createdAt: BASE_TIME });
			for (const [token, completedAt] of [
				[expired, BASE_TIME - IDEMPOTENCY_WINDOW_MS - 1],
				[live, BASE_TIME],
			] as const) {
				insertState(tc, state, { token, transactionId: "tx-sweep", state: "CANCELLED", createdAt: completedAt, completedAt });
				insertImage(tc, state, "tx-sweep", 0, `image-${token}`, token);
			}
			const nextRecoveryAt = (token: string) =>
				state.storage.sql
					.exec<{ next_recovery_at: number }>(`SELECT next_recovery_at FROM tc_state WHERE idempotency_token = ?`, token)
					.one().next_recovery_at;
			const notDueAt = nextRecoveryAt(notDue);
			const drives: string[] = [];
			vi.spyOn(tc, "driveTransaction").mockImplementation(async (_prefix, _transactionId, token) => {
				drives.push(token);
			});

			await tc.recoverStaleTransactions();
			tc.sweepExpiredTransactions();

			expect(drives).toEqual([due]);
			expect(nextRecoveryAt(due)).toBe(BASE_TIME + 30_000);
			expect(nextRecoveryAt(notDue)).toBe(notDueAt);
			expect(state.storage.sql.exec(`SELECT idempotency_token FROM tc_state WHERE transaction_id = 'tx-sweep'`).toArray()).toEqual([
				{ idempotency_token: live },
			]);
			expect(state.storage.sql.exec(`SELECT image_data FROM tc_results`).toArray()).toEqual([{ image_data: `image-${live}` }]);
		});
	});

	it("reports the next expiry as the deadline of the sweep until the last completed row expires", async () => {
		await withCoordinator(async (tc, state) => {
			let now = BASE_TIME;
			vi.spyOn(tc, "testNow").mockImplementation(() => now);
			insertState(tc, state, {
				token: "idle-token",
				transactionId: "idle-tx",
				state: "COMMITTED",
				createdAt: BASE_TIME,
				completedAt: BASE_TIME,
			});

			expect(tc.sweepExpiredTransactions()).toBeNull();
			expect(countRows(state, "tc_state")).toBe(1);
			expect(tc.earliestCompletedAt()).toBe(BASE_TIME);

			now = BASE_TIME + IDEMPOTENCY_WINDOW_MS + 1;
			expect(tc.sweepExpiredTransactions()).toBeNull();
			expect(countRows(state, "tc_state")).toBe(0);
			expect(tc.earliestCompletedAt()).toBeNull();
		});
	});

	it("treats a token as a new transaction after its completed row expires", async () => {
		await withCoordinator(async (tc, state, ctx, table) => {
			vi.spyOn(tc, "testNow").mockReturnValue(BASE_TIME);
			const oldTransactionId = "expired-replay-tx";
			insertState(tc, state, {
				token: TOKEN,
				transactionId: oldTransactionId,
				state: "COMMITTED",
				createdAt: BASE_TIME - IDEMPOTENCY_WINDOW_MS - 1,
				completedAt: BASE_TIME - IDEMPOTENCY_WINDOW_MS - 1,
			});

			tc.sweepExpiredTransactions();
			const result = await tc.initiateWriteLocal({ clientRequestToken: TOKEN, table, items: [], executionMode: "standard" });

			expect(result).toMatchObject({ outcome: "committed" });
			expect(result.transactionId).not.toBe(oldTransactionId);
			expect(countRows(state, "tc_state")).toBe(1);
		});
	});

	it("drives up to recoveryConcurrentDrives transactions at the same time, so a drive that waits does not stop the others", async () => {
		await withCoordinator(async (tc, state) => {
			const now = Date.now();
			vi.spyOn(tc, "testNow").mockReturnValue(now);
			state.storage.sql.exec(`DELETE FROM tc_state`);
			const ids = Array.from({ length: 10 }, (_, i) => `tx-${i}`);
			ids.forEach((transactionId, i) =>
				insertState(tc, state, { token: `token-${transactionId}`, transactionId, state: "COMMITTING", createdAt: now - 60_000 + i }),
			);
			let release!: () => void;
			const stuck = new Promise<void>((resolve) => {
				release = resolve;
			});
			let inFlight = 0;
			let maxInFlight = 0;
			const finished: string[] = [];
			vi.spyOn(tc, "driveTransaction").mockImplementation(async (_prefix, transactionId) => {
				inFlight++;
				maxInFlight = Math.max(maxInFlight, inFlight);
				// The earliest transaction waits, as for a participant that does not answer. It continues
				// only after all the other drives end. The other drives wait for one microtask, so that
				// each worker starts its drive before a drive ends.
				await (transactionId === "tx-0" ? stuck : Promise.resolve());
				inFlight--;
				finished.push(transactionId);
				if (finished.length === ids.length - 1) {
					release();
				}
			});

			await tc.recoverStaleTransactions();

			expect(maxInFlight).toBe(DEFAULT_COORDINATOR_CONFIG.recoveryConcurrentDrives);
			expect(finished).toEqual([...ids.slice(1), "tx-0"]);
		});
	});

	it("runs the sweep job after the recovery job exhausts its budget", async () => {
		await withCoordinator(async (tc, state) => {
			let now = BASE_TIME;
			vi.spyOn(tc, "testNow").mockImplementation(() => now);
			insertState(tc, state, {
				token: "recover-1",
				transactionId: "recover-tx-1",
				state: "PREPARING",
				createdAt: BASE_TIME - 10_000,
			});
			insertState(tc, state, {
				token: "recover-2",
				transactionId: "recover-tx-2",
				state: "PREPARING",
				createdAt: BASE_TIME - 9_000,
			});
			insertState(tc, state, {
				token: "expired-during-recovery",
				transactionId: "expired-during-recovery-tx",
				state: "COMMITTED",
				createdAt: BASE_TIME - IDEMPOTENCY_WINDOW_MS - 1,
				completedAt: BASE_TIME - IDEMPOTENCY_WINDOW_MS - 1,
			});
			const recover = vi.spyOn(tc, "runPrepareRecovery").mockImplementation(async () => {
				now += DEFAULT_COORDINATOR_CONFIG.alarmRecoveryBudgetMs;
			});

			await runJobs(tc);

			expect(recover).toHaveBeenCalledTimes(1);
			expect(
				state.storage.sql.exec<{ n: number }>(`SELECT COUNT(*) AS n FROM tc_state WHERE completed_at IS NOT NULL`).toArray()[0].n,
			).toBe(0);
			expect(countRows(state, "tc_state")).toBe(2);
		});
	});
});

describe("FokosDBTransactionCoordinatorDO - bounded preparing hold", () => {
	it("cancels with the stored cause and marks every operation not_evaluated when older than MAX_PREPARING_HOLD_MS and participant throws", async () => {
		await withCoordinator(async (tc, state) => {
			seed(tc, state, "PREPARING", undefined, Date.now() - 30_000);
			insertParticipant(tc, state, { name: "p1" });
			const txPrepare = vi.fn(async () => {
				throw new Error("partition unreachable");
			});
			const txCancel = vi.fn(async () => enveloped(undefined));
			vi.spyOn(doStubs, "partitionStubByName").mockReturnValue({ txPrepare, txCancel } as unknown as DurableObjectStub<FokosDBPartitionDO>);

			await tc.runPrepareRecovery(P(tc), TX_ID, TOKEN, BUDGET_MS);

			const row = state.storage.sql
				.exec<{ state: TCState; completed_at: number | null }>(`SELECT state, completed_at FROM tc_state WHERE transaction_id = ?`, TX_ID)
				.toArray()[0];
			expect(row.state).toBe("CANCELLED");
			expect(row.completed_at).toBeTypeOf("number");

			const response = tc.loadFinalResponse(P(tc), TX_ID, TOKEN);
			expect(response).toMatchObject({ outcome: "cancelled" });
			if (response.outcome === "cancelled") {
				// p1 owns both operations, so both report its one error.
				expect(response.results).toMatchObject([
					{ outcome: "failed", code: "foreign_error" },
					{ outcome: "failed", code: "foreign_error" },
				]);
				const [first, second] = response.results;
				if (first.outcome !== "failed" || second.outcome !== "failed") {
					throw new Error("unreachable");
				}
				expect(first.error_id).toBe(second.error_id);
			}
		});
	});

	it("stays in PREPARING and writes no transition when younger than MAX_PREPARING_HOLD_MS", async () => {
		await withCoordinator(async (tc, state) => {
			seed(tc, state, "PREPARING", undefined, Date.now() - 10_000);
			insertParticipant(tc, state, { name: "p1" });
			const txPrepare = vi.fn(async () => {
				throw new Error("partition unreachable");
			});
			vi.spyOn(doStubs, "partitionStubByName").mockReturnValue({ txPrepare } as unknown as DurableObjectStub<FokosDBPartitionDO>);

			await tc.runPrepareRecovery(P(tc), TX_ID, TOKEN, BUDGET_MS);

			const row = state.storage.sql
				.exec<{ state: TCState; completed_at: number | null }>(`SELECT state, completed_at FROM tc_state WHERE transaction_id = ?`, TX_ID)
				.toArray()[0];
			expect(row.state).toBe("PREPARING");
			expect(row.completed_at).toBeNull();
			expect(() => tc.loadFinalResponse(P(tc), TX_ID, TOKEN)).toThrow(fokosErrorWith("transaction_undecided"));
		});
	});

	it("commits the transaction when a participant answers accepted on a pass that crosses the bound", async () => {
		await withCoordinator(async (tc, state) => {
			seed(tc, state, "PREPARING", undefined, Date.now() - 30_000);
			insertParticipant(tc, state, { name: "p1" });
			const txPrepare = vi.fn(async () => enveloped({ outcome: "accepted" as const }));
			const txCommit = vi.fn(async () => enveloped({ outcome: "committed" as const }));
			vi.spyOn(doStubs, "partitionStubByName").mockReturnValue({ txPrepare, txCommit } as unknown as DurableObjectStub<FokosDBPartitionDO>);

			await tc.runPrepareRecovery(P(tc), TX_ID, TOKEN, BUDGET_MS);

			const row = state.storage.sql
				.exec<{ state: TCState; completed_at: number | null }>(`SELECT state, completed_at FROM tc_state WHERE transaction_id = ?`, TX_ID)
				.toArray()[0];
			expect(row.state).toBe("COMMITTED");
			expect(row.completed_at).toBeTypeOf("number");
			expect(tc.loadFinalResponse(P(tc), TX_ID, TOKEN)).toEqual({
				outcome: "committed",
				transactionId: TX_ID,
				idempotencyToken: TOKEN,
				meta: NO_PARTITIONS,
			});
		});
	});

	it("leaves a COMMITTING transaction in COMMITTING when crossing the bound", async () => {
		await withCoordinator(async (tc, state) => {
			seed(tc, state, "COMMITTING", undefined, Date.now() - 30_000);
			insertParticipant(tc, state, { name: "p1", prepare: "accepted" });

			tc.cancelTransactionInStore(P(tc), TX_ID, TOKEN);

			const row = state.storage.sql.exec<{ state: TCState }>(`SELECT state FROM tc_state WHERE transaction_id = ?`, TX_ID).toArray()[0];
			expect(row.state).toBe("COMMITTING");
		});
	});

	// Two drives of one transaction run at the same time. The other drive wrote its decision while this
	// drive waited for a prepare answer. A fan-out that follows the losing decision breaks atomicity:
	// a cancel releases a lock that the commit must apply, and the participant then answers the commit
	// with the idempotent success.
	describe("a drive whose decision lost to a concurrent drive", () => {
		// The row is new, so the `tx_recovery` job of the coordinator does not drive it as a third drive.
		function twoParticipants(tc: CoordinatorInternals, state: DurableObjectState) {
			seed(tc, state, "PREPARING", undefined, Date.now());
			state.storage.sql.exec(`UPDATE tc_items SET participant_idx = 2 WHERE transaction_id = ? AND op_index = 1`, TX_ID);
			insertParticipant(tc, state, { name: "p1" });
			insertParticipant(tc, state, { name: "p2" });
		}

		function mockPartitions(p2Prepare: () => Promise<unknown>) {
			const txCommit = vi.fn(async () => enveloped({ outcome: "committed" as const }));
			const txCancel = vi.fn(async () => enveloped(undefined));
			vi.spyOn(doStubs, "partitionStubByName").mockImplementation(
				(_env, _ctx, name) =>
					({
						txPrepare: participantLabel(name) === "p1" ? async () => enveloped({ outcome: "accepted" as const }) : p2Prepare,
						txCommit,
						txCancel,
					}) as unknown as DurableObjectStub<FokosDBPartitionDO>,
			);
			return { txCommit, txCancel };
		}

		// The coordinator is shared with other tests, and a background drive of their transactions can
		// use these mocks. Only the calls for this transaction count.
		const callsFor = (fn: ReturnType<typeof vi.fn>) =>
			fn.mock.calls.filter((args) => (args[1] as { transactionId?: string } | undefined)?.transactionId === TX_ID);

		const stateOf = (state: DurableObjectState) =>
			state.storage.sql.exec<{ state: TCState }>(`SELECT state FROM tc_state WHERE transaction_id = ?`, TX_ID).one().state;

		it("sends no cancel when the other drive decided commit", async () => {
			await withCoordinator(async (tc, state) => {
				twoParticipants(tc, state);
				const { txCommit, txCancel } = mockPartitions(async () => {
					// The other drive received an accept from both participants and wrote the commit decision.
					state.storage.sql.exec(`UPDATE tc_participants SET prepare_outcome = 'accepted' WHERE transaction_id = ?`, TX_ID);
					tc.markCommitting(P(tc), TX_ID, TOKEN);
					throw new Error("p2 unreachable from this drive");
				});

				await expect(tc.drivePrepare(P(tc), TX_ID, TOKEN, BUDGET_MS)).rejects.toThrow(fokosErrorWith("transaction_commit_pending"));

				expect(callsFor(txCancel)).toEqual([]);
				expect(callsFor(txCommit)).toEqual([]);
				expect(stateOf(state)).toBe("COMMITTING");
			});
		});

		it("sends no commit when the other drive decided cancel", async () => {
			await withCoordinator(async (tc, state) => {
				twoParticipants(tc, state);
				const { txCommit, txCancel } = mockPartitions(async () => {
					// The other drive reached the hold limit and wrote the cancel decision.
					tc.cancelTransactionInStore(P(tc), TX_ID, TOKEN);
					return enveloped({ outcome: "accepted" as const });
				});

				await expect(tc.drivePrepare(P(tc), TX_ID, TOKEN, BUDGET_MS)).resolves.toMatchObject({ outcome: "cancelled" });

				expect(callsFor(txCommit)).toEqual([]);
				expect(callsFor(txCancel)).toEqual([]);
				expect(stateOf(state)).toBe("CANCELLING");
			});
		});
	});

	it("releases locks of an accepted participant after the bound cancels the transaction", async () => {
		await withCoordinator(async (tc, state) => {
			seed(tc, state, "PREPARING", undefined, Date.now() - 30_000);
			state.storage.sql.exec(`UPDATE tc_items SET participant_idx = 2 WHERE transaction_id = ? AND op_index = 1`, TX_ID);
			insertParticipant(tc, state, { name: "p1", prepare: "accepted" });
			insertParticipant(tc, state, { name: "p2" });

			const txPrepare = vi.fn(async () => {
				throw new Error("p2 unreachable");
			});
			const txCancelP1 = vi.fn(async () => enveloped(undefined));
			const txCancelP2 = vi.fn(async () => enveloped(undefined));
			vi.spyOn(doStubs, "partitionStubByName").mockImplementation(
				(_env, _ctx, name) =>
					({
						txPrepare,
						txCancel: participantLabel(name) === "p1" ? txCancelP1 : txCancelP2,
					}) as unknown as DurableObjectStub<FokosDBPartitionDO>,
			);

			await tc.runPrepareRecovery(P(tc), TX_ID, TOKEN, BUDGET_MS);

			expect(txCancelP1).toHaveBeenCalledWith(
				expect.anything(),
				expect.objectContaining({
					transactionId: TX_ID,
					items: [{ hashKey: kb("hk1"), sortKey: kb("sk1") }],
				}),
			);
			expect(txCancelP2).toHaveBeenCalledWith(
				expect.anything(),
				expect.objectContaining({
					transactionId: TX_ID,
					items: [{ hashKey: kb("hk2"), sortKey: ABSENT_SK }],
				}),
			);

			const row = state.storage.sql.exec<{ state: TCState }>(`SELECT state FROM tc_state WHERE transaction_id = ?`, TX_ID).toArray()[0];
			expect(row.state).toBe("CANCELLED");
		});
	});

	it("deletes the cancelled transaction one IDEMPOTENCY_WINDOW_MS after the bound cancelled it", async () => {
		await withCoordinator(async (tc, state) => {
			seed(tc, state, "PREPARING", undefined, Date.now() - 30_000);
			insertParticipant(tc, state, { name: "p1" });
			const txPrepare = vi.fn(async () => {
				throw new Error("p1 unreachable");
			});
			const txCancel = vi.fn(async () => enveloped(undefined));
			vi.spyOn(doStubs, "partitionStubByName").mockReturnValue({ txPrepare, txCancel } as unknown as DurableObjectStub<FokosDBPartitionDO>);

			await tc.runPrepareRecovery(P(tc), TX_ID, TOKEN, BUDGET_MS);

			expect(countRows(state, "tc_state")).toBe(1);
			const row = state.storage.sql
				.exec<{ state: TCState; completed_at: number | null }>(`SELECT state, completed_at FROM tc_state WHERE transaction_id = ?`, TX_ID)
				.toArray()[0];
			expect(row.state).toBe("CANCELLED");
			expect(row.completed_at).toBeTypeOf("number");

			state.storage.sql.exec(
				`UPDATE tc_state SET completed_at = ? WHERE transaction_id = ?`,
				Date.now() - IDEMPOTENCY_WINDOW_MS - 1,
				TX_ID,
			);
			tc.sweepExpiredTransactions();

			expect(countRows(state, "tc_state")).toBe(0);
		});
	});
});

describe("FokosDBTransactionCoordinatorDO - migration pages", () => {
	/** The routingHash at a byte position: `first` and then zeros. */
	const routingHashAt = (first: number) => asRoutingHash(Uint8Array.of(first, 0, 0, 0, 0, 0, 0, 0));
	/** The whole routingHash space: the interval of a root coordinator. */
	const WHOLE = hashStorageInterval(routingHashAt(0), null);
	/** The token of each transaction that these tests insert. */
	const tokenOf = (id: string) => `token-${id}`;
	/** The transactions in storage order: by the routingHash of the token, then by the ID. */
	const inStorageOrder = (tc: CoordinatorInternals, ids: string[]) =>
		[...ids].sort((a, b) => compareRoutingHashes(P(tc, tokenOf(a)), P(tc, tokenOf(b))) || (a < b ? -1 : 1));
	const cursorAt = (tc: CoordinatorInternals, id: string): MigrationCursor => ({ routingHash: P(tc, tokenOf(id)), transactionId: id });
	const insertCommitted = (tc: CoordinatorInternals, state: DurableObjectState, ids: string[]) => {
		for (const id of ids) {
			insertState(tc, state, { token: tokenOf(id), transactionId: id, state: "COMMITTED", createdAt: BASE_TIME });
		}
	};

	it("pages the ledger by the row budget, and keeps only the transactions the target owns", async () => {
		const budget: FokosMigrationPageBudget = { pageBytes: 20 * 1024 * 1024, pageRows: 10, scanRows: 10 };
		await withCoordinator((tc, state) => {
			const inserted = Array.from({ length: 2 * budget.pageRows + 5 }, (_, i) => `tx-${String(i).padStart(5, "0")}`);
			insertCommitted(tc, state, inserted);
			const ids = inStorageOrder(tc, inserted);

			const all = () => true;
			const first = tc.buildMigrationPage(null, all, budget, WHOLE);
			expect(first.page.map((tx) => tx.state.transaction_id)).toEqual(ids.slice(0, budget.pageRows));
			expect(first.nextCursor).toEqual(cursorAt(tc, ids[budget.pageRows - 1]));
			const second = tc.buildMigrationPage(first.nextCursor, all, budget, WHOLE);
			expect(second.page.map((tx) => tx.state.transaction_id)).toEqual(ids.slice(budget.pageRows, 2 * budget.pageRows));
			const last = tc.buildMigrationPage(second.nextCursor, all, budget, WHOLE);
			expect(last.page.map((tx) => tx.state.transaction_id)).toEqual(ids.slice(2 * budget.pageRows));
			expect(last.nextCursor).toBeNull();

			// A page that the target owns no row of still advances the cursor past the rows it read.
			const none = tc.buildMigrationPage(null, () => false, budget, WHOLE);
			expect(none).toEqual({ page: [], nextCursor: cursorAt(tc, ids[budget.pageRows - 1]) });
		});
	});

	it("stops a page at the scan budget and at the transaction budget, each on its own", async () => {
		const budget: FokosMigrationPageBudget = { pageBytes: 20 * 1024 * 1024, pageRows: 3, scanRows: 10 };
		await withCoordinator((tc, state) => {
			const inserted = Array.from({ length: 30 }, (_, i) => `tx-${String(i).padStart(5, "0")}`);
			insertCommitted(tc, state, inserted);
			const ids = inStorageOrder(tc, inserted);
			const idsOf = (page: { state: { transaction_id: string } }[]) => page.map((tx) => tx.state.transaction_id);

			// Every row belongs to the target: the transaction budget stops the page before the scan budget.
			const dense = tc.buildMigrationPage(null, () => true, budget, WHOLE);
			expect(dense).toMatchObject({ nextCursor: cursorAt(tc, ids[2]) });
			expect(idsOf(dense.page)).toEqual(ids.slice(0, 3));

			// One row in five belongs to the target: the scan budget stops the page after 10 rows read.
			const owned = new Set(ids.filter((_, i) => i % 5 === 0).map(tokenOf));
			const sparse = tc.buildMigrationPage(null, (key) => owned.has(KeyCodec.decode(key.hashKey as KeyBytes) as string), budget, WHOLE);
			expect(sparse).toMatchObject({ nextCursor: cursorAt(tc, ids[9]) });
			expect(idsOf(sparse.page)).toEqual([ids[0], ids[5]]);
		});
	});

	// A split target owns one routingHash interval. The pages read that interval in primary-key
	// order, and the cursor continues inside it, so no page reads a row of another target.
	it.each([
		["the lower half", routingHashAt(0), routingHashAt(0x80)],
		["the upper half", routingHashAt(0x80), null],
	] as const)("reads only %s of the routingHash space when the target owns it", async (_name, start, end) => {
		const budget: FokosMigrationPageBudget = { pageBytes: 20 * 1024 * 1024, pageRows: 3, scanRows: 4 };
		const interval = hashStorageInterval(start, end);
		const inside = (routingHash: RoutingHash) =>
			compareRoutingHashes(routingHash, start) >= 0 && (end === null || compareRoutingHashes(routingHash, end) < 0);
		await withCoordinator((tc, state) => {
			const inserted = Array.from({ length: 30 }, (_, i) => `tx-${String(i).padStart(5, "0")}`);
			insertCommitted(tc, state, inserted);
			const expected = inStorageOrder(tc, inserted).filter((id) => inside(P(tc, tokenOf(id))));
			expect(expected.length).toBeGreaterThan(0);
			expect(expected.length).toBeLessThan(inserted.length);

			const read: string[] = [];
			const moved: string[] = [];
			let cursor: MigrationCursor | null = null;
			do {
				const built = tc.buildMigrationPage(
					cursor,
					(key) => {
						read.push(KeyCodec.decode(key.hashKey as KeyBytes) as string);
						return true;
					},
					budget,
					interval,
				);
				moved.push(...built.page.map((tx) => tx.state.transaction_id));
				cursor = built.nextCursor;
			} while (cursor !== null);

			expect(moved).toEqual(expected);
			expect(read).toEqual(expected.map(tokenOf));
		});
	});

	it.each([
		["PREPARING", true],
		["COMMITTING", false],
		["CANCELLING", false],
		["COMMITTED", false],
		["CANCELLED", false],
	] as const)("a %s transaction carries its payload in the page: %s", async (tcState, withPayload) => {
		const budget: FokosMigrationPageBudget = { pageBytes: 20 * 1024 * 1024, pageRows: 10, scanRows: 10 };
		await withCoordinator((tc, state) => {
			seed(tc, state, tcState);
			state.storage.sql.exec(`UPDATE tc_items SET conditions_json = '{"op":"test"}' WHERE transaction_id = ?`, TX_ID);

			const { page } = tc.buildMigrationPage(null, () => true, budget, WHOLE);

			expect(page).toHaveLength(1);
			expect(page[0].items).toHaveLength(2);
			expect(page[0].items[0]).toMatchObject(
				withPayload
					? { data: "v", data_kind: 1, conditions_json: '{"op":"test"}' }
					: { data: null, data_kind: null, conditions_json: null },
			);
		});
	});
});

describe("FokosDBTransactionCoordinatorDO - migration of an item with more than one operation", () => {
	it("moves every tc_items row with its op_index", async () => {
		const budget: FokosMigrationPageBudget = { pageBytes: 20 * 1024 * 1024, pageRows: 10, scanRows: 10 };
		await withCoordinator((tc, state) => {
			seed(tc, state, "PREPARING");
			state.storage.sql.exec(
				`INSERT INTO tc_items (routing_hash, transaction_id, hk, sk, op_index, operation, participant_idx) VALUES (?, ?, ?, ?, 2, 'check', 1)`,
				P(tc),
				TX_ID,
				kb("hk1"),
				kb("sk1"),
			);
			const { page } = tc.buildMigrationPage(null, () => true, budget, hashStorageInterval(asRoutingHash(new Uint8Array(8)), null));
			expect(page[0].items.map((item) => item.op_index)).toEqual([0, 1, 2]);

			// The target starts empty. A page that comes again is idempotent.
			for (const table of ["tc_state", "tc_items", "tc_participants", "tc_results"]) {
				state.storage.sql.exec(`DELETE FROM ${table}`);
			}
			tc.applyMigrationPage(page);
			tc.applyMigrationPage(page);
			expect(
				state.storage.sql
					.exec<{ op_index: number }>(`SELECT op_index FROM tc_items WHERE transaction_id = ? ORDER BY op_index`, TX_ID)
					.toArray()
					.map((row) => row.op_index),
			).toEqual([0, 1, 2]);
		});
	});
});

describe("FokosDBTransactionCoordinatorDO - recoverTransactionForParticipant", () => {
	// A lock stores only the name of the coordinator and the token. The coordinator routes the call
	// with the route context it stored.
	it("answers from the ledger through the stored route context", async () => {
		await withCoordinator(async (tc, state) => {
			insertState(tc, state, { token: TOKEN, transactionId: TX_ID, state: "COMMITTED", createdAt: BASE_TIME, completedAt: BASE_TIME });

			const coordinator = tc as unknown as FokosDBTransactionCoordinatorDO;
			await expect(
				coordinator.recoverTransactionForParticipant({ protocol: FOKOS_PROTOCOL_LEVEL, transactionId: TX_ID, idempotencyToken: TOKEN }),
			).resolves.toEqual({
				state: "COMMITTED",
			});
		});
	});

	it("answers not_found on a coordinator with no identity, and does not create one", async () => {
		const stub = testCoordinatorStubByName(testCoordinatorContext().doName);

		await expect(
			stub.recoverTransactionForParticipant({ protocol: FOKOS_PROTOCOL_LEVEL, transactionId: TX_ID, idempotencyToken: TOKEN }),
		).resolves.toEqual({
			state: "not_found",
		});
		await runInDurableObject(stub, (instance: FokosDBTransactionCoordinatorDO) => {
			expect(fokosOf(instance).initialized()).toBe(false);
		});
	});
});

describe("FokosDBTransactionCoordinatorDO - the destroy action", () => {
	// The idempotency window lives in tc_state. A coordinator that survives FokosDB.destroy() answers a
	// replayed clientRequestToken with the old transaction's outcome — "committed" for data that was
	// wiped with the partitions.
	it("wipes the idempotency window and the alarm, then evicts the instance", async () => {
		await withCoordinator(async (tc, state) => {
			seed(tc, state, "COMMITTED");
			await state.storage.setAlarm(Date.now() + 60_000);
			expect(countRows(state, "tc_state")).toBe(1);
			expect(countRows(state, "tc_items")).toBe(2);
			expect(tableNames(state)).toContain("tc_participants");

			// ctx.abort() genuinely evicts the instance, which hangs the workers pool — the same reason
			// test/destroy.test.ts is skipped. Stubbing it keeps the eviction assertable (it is what makes
			// the next caller re-run the migrations) without killing the run.
			const abort = vi.spyOn(state, "abort").mockImplementation(() => {});

			await (tc as unknown as FokosDBTransactionCoordinatorDO).fokosRpc("destroy", { protocol: FOKOS_PROTOCOL_LEVEL });

			expect(abort).toHaveBeenCalledWith("__special_destroy_sentinel");
			// deleteAll() drops the tables themselves, migration bookkeeping included — which is exactly
			// why the instance must be evicted: the next caller re-creates them from the migrations.
			expect(tableNames(state)).toEqual([]);
			// A surviving alarm would fire after the wipe and try to drive transactions whose rows are gone.
			expect(await state.storage.getAlarm()).toBeNull();
		});
	});
});

describe("FokosDBTransactionCoordinatorDO - the stored cause of a failed prepare", () => {
	function unavailableWire(code: "partition_migrating" | "partition_over_size"): FokosErrorWire {
		const def = code === "partition_migrating" ? SHARDING_UNAVAILABLE_CODES.partition_migrating : UNAVAILABLE_CODES.partition_over_size;
		return FokosError.toWire(new FokosUnavailableError(def, { message: "refused" }));
	}

	function cancelWith(tc: CoordinatorInternals, state: DurableObjectState) {
		state.storage.sql.exec(`UPDATE tc_items SET participant_idx = 2 WHERE transaction_id = ? AND op_index = 1`, TX_ID);
		tc.cancelTransactionInStore(P(tc), TX_ID, TOKEN);
		const response = tc.loadFinalResponse(P(tc), TX_ID, TOKEN);
		if (response.outcome !== "cancelled") {
			throw new Error("the transaction did not cancel");
		}
		return response;
	}

	it("reports the stored error of a participant whose prepare threw on its operations, and keeps the other answer", async () => {
		await withCoordinator((tc, state) => {
			seed(tc, state, "PREPARING");
			const stored = unavailableWire("partition_migrating");
			insertParticipant(tc, state, { name: "p1", error: stored });
			insertParticipant(tc, state, { name: "p2", prepare: "accepted" });

			// The same event: the error_id the partition minted survives the storage and the cancel.
			expect(cancelWith(tc, state).results).toEqual([
				{ outcome: "failed", code: "partition_migrating", error_id: stored.error_id },
				{ outcome: "passed" },
			]);
		});
	});

	it("reports prepare_unanswered for a participant with no answer and no stored error", async () => {
		await withCoordinator((tc, state) => {
			seed(tc, state, "PREPARING");
			insertParticipant(tc, state, { name: "p1" });
			insertParticipant(tc, state, { name: "p2", prepare: "accepted" });

			expect(cancelWith(tc, state).results).toEqual([
				{ outcome: "failed", code: "prepare_unanswered", error_id: expect.stringMatching(/^e_mpncbz_/) },
				{ outcome: "passed" },
			]);
		});
	});

	it("reports the stored error of each failed participant on its own operations", async () => {
		await withCoordinator((tc, state) => {
			seed(tc, state, "PREPARING");
			insertParticipant(tc, state, { name: "p2", error: unavailableWire("partition_over_size") });
			insertParticipant(tc, state, { name: "p1", error: unavailableWire("partition_migrating") });

			expect(cancelWith(tc, state).results).toMatchObject([
				{ outcome: "failed", code: "partition_migrating" },
				{ outcome: "failed", code: "partition_over_size" },
			]);
		});
	});

	it("uses a later answer of a participant in place of the error it stored", async () => {
		await withCoordinator((tc, state) => {
			seed(tc, state, "PREPARING");
			insertParticipant(tc, state, {
				name: "p1",
				prepare: "rejected",
				error: unavailableWire("partition_migrating"),
				answer: {
					outcome: "rejected",
					results: [{ opIndex: 0, outcome: "rejected", reason: { code: "condition_failed", hashKey: "hk1" } }],
				},
			});
			insertParticipant(tc, state, { name: "p2", prepare: "accepted" });

			const response = cancelWith(tc, state);

			expect(response.results).toEqual([
				{ outcome: "rejected", reason: { code: "condition_failed", hashKey: "hk1" } },
				{ outcome: "passed" },
			]);
		});
	});
});

describe("FokosDBTransactionCoordinatorDO - fatal prepare errors", () => {
	const fatal = () => new FokosValidationError(VALIDATION_CODES.transact_version_after_write, { message: "refused" });
	const expressionError = () => new FokosValidationError(EXPRESSION_CODES.expression_invalid, { message: "not valid" });
	const unprocessable = () => new FokosUnprocessableError(UNPROCESSABLE_CODES.expression_evaluation_failed, { message: "not evaluated" });
	const transient = () => new FokosUnavailableError(SHARDING_UNAVAILABLE_CODES.partition_migrating, { message: "migrating" });

	/** p1 owns operation 0 and p2 owns operation 1. The row is new, so the tx_recovery job does not drive it. */
	function twoParticipants(
		tc: CoordinatorInternals,
		state: DurableObjectState,
		tcState: TCState,
		p1: Parameters<typeof insertParticipant>[2],
		p2: Parameters<typeof insertParticipant>[2],
	) {
		seed(tc, state, tcState, undefined, Date.now());
		state.storage.sql.exec(`UPDATE tc_items SET participant_idx = 2 WHERE transaction_id = ? AND op_index = 1`, TX_ID);
		insertParticipant(tc, state, { name: "p1", ...p1 });
		insertParticipant(tc, state, { name: "p2", ...p2 });
	}

	function mockPartitions(prepare: (name: string) => Promise<unknown>) {
		const txPrepare = vi.fn(async (_ctx: unknown, req: { transactionId: string }, name: string) =>
			req.transactionId === TX_ID ? await prepare(name) : enveloped({ outcome: "accepted" as const }),
		);
		const txCancel = vi.fn(async (_ctx: unknown, _req: unknown, _name: string) => enveloped(undefined));
		const txCommit = vi.fn(async () => enveloped({ outcome: "committed" as const }));
		vi.spyOn(doStubs, "partitionStubByName").mockImplementation(
			(_env, _ctx, name) =>
				({
					txPrepare: (ctx: unknown, req: { transactionId: string }) => txPrepare(ctx, req, participantLabel(name)),
					txCancel: (ctx: unknown, req: unknown) => txCancel(ctx, req, participantLabel(name)),
					txCommit,
				}) as unknown as DurableObjectStub<FokosDBPartitionDO>,
		);
		const callsFor = (fn: typeof txPrepare | typeof txCancel, name?: string) =>
			fn.mock.calls.filter(
				(args) => (args[1] as { transactionId?: string }).transactionId === TX_ID && (name === undefined || args[2] === name),
			);
		return { txPrepare, txCancel, txCommit, callsFor };
	}

	const participant = (state: DurableObjectState, name: string) =>
		state.storage.sql
			.exec<{
				prepare_outcome: string | null;
				error_json: string | null;
			}>(
				`SELECT prepare_outcome, error_json FROM tc_participants WHERE transaction_id = ? AND participant_idx = ?`,
				TX_ID,
				participantIndex(name),
			)
			.one();
	const storedError = (state: DurableObjectState, name: string) => {
		const json = participant(state, name).error_json;
		return json === null ? null : (JSON.parse(json) as FokosErrorWire);
	};
	const stateOf = (state: DurableObjectState) =>
		state.storage.sql.exec<{ state: TCState }>(`SELECT state FROM tc_state WHERE transaction_id = ?`, TX_ID).one().state;

	it.each([
		["a FokosValidationError", fatal, "transact_version_after_write"],
		["a FokosValidationError of an expression", expressionError, "expression_invalid"],
		["a FokosUnprocessableError", unprocessable, "expression_evaluation_failed"],
	])("tries a prepare that throws %s one time in drivePrepare, and cancels with its code and error_id", async (_name, make, code) => {
		await withCoordinator(async (tc, state) => {
			seed(tc, state, "CREATED", undefined, Date.now());
			insertParticipant(tc, state, { name: "p1" });
			const error = make();
			const { txPrepare, callsFor } = mockPartitions(async () => {
				throw error;
			});

			const response = await tc.drivePrepare(P(tc), TX_ID, TOKEN, BUDGET_MS);

			expect(callsFor(txPrepare)).toHaveLength(1);
			expect(response).toMatchObject({
				outcome: "cancelled",
				results: [
					{ outcome: "failed", code, error_id: error.error_id },
					{ outcome: "failed", code, error_id: error.error_id },
				],
			});
		});
	});

	it("keeps a stored FokosUnprocessableError when a concurrent drive stores a transport error", async () => {
		await withCoordinator(async (tc, state) => {
			twoParticipants(tc, state, "PREPARING", { prepare: "accepted" }, {});
			const first = unprocessable();
			tc.storePrepareError(P(tc), TX_ID, 2, first);
			tc.storePrepareError(P(tc), TX_ID, 2, transient());
			expect(storedError(state, "p2")).toMatchObject({ code: "expression_evaluation_failed", error_id: first.error_id });
		});
	});

	it("cancels in a recovery drive at once, before the hold limit, and releases the locks of the participant that accepted", async () => {
		await withCoordinator(async (tc, state) => {
			twoParticipants(tc, state, "PREPARING", { prepare: "accepted" }, {});
			const { txPrepare, txCancel, callsFor } = mockPartitions(async () => {
				throw fatal();
			});

			await tc.runPrepareRecovery(P(tc), TX_ID, TOKEN, BUDGET_MS);

			expect(callsFor(txPrepare, "p2")).toHaveLength(1);
			expect(callsFor(txCancel, "p1")).toHaveLength(1);
			expect(stateOf(state)).toBe("CANCELLED");
		});
	});

	it("sends no prepare after a restart that left a stored fatal error, cancels, and keeps the fatal code and error_id", async () => {
		await withCoordinator(async (tc, state) => {
			const stored = FokosError.toWire(fatal());
			twoParticipants(tc, state, "PREPARING", { prepare: "accepted" }, { error: stored });
			const { txPrepare, txCancel, callsFor } = mockPartitions(async () => enveloped({ outcome: "accepted" as const }));

			await tc.runPrepareRecovery(P(tc), TX_ID, TOKEN, BUDGET_MS);

			expect(callsFor(txPrepare)).toHaveLength(0);
			expect(callsFor(txCancel, "p1")).toHaveLength(1);
			expect(tc.loadFinalResponse(P(tc), TX_ID, TOKEN)).toMatchObject({
				outcome: "cancelled",
				results: [{ outcome: "passed" }, { outcome: "failed", code: "transact_version_after_write", error_id: stored.error_id }],
			});
		});
	});

	it("keeps the first stored fatal error when a concurrent drive stores a transport error or another validation error", async () => {
		await withCoordinator((tc, state) => {
			twoParticipants(tc, state, "PREPARING", { prepare: "accepted" }, {});
			const first = fatal();
			tc.storePrepareError(P(tc), TX_ID, 2, first);
			tc.storePrepareError(P(tc), TX_ID, 2, new Error("Network connection lost."));
			tc.storePrepareError(P(tc), TX_ID, 2, fatal());
			expect(storedError(state, "p2")).toMatchObject({ code: "transact_version_after_write", error_id: first.error_id });
		});
	});

	it("stores no answer after a stored fatal error, so markCommitting writes nothing", async () => {
		await withCoordinator((tc, state) => {
			twoParticipants(tc, state, "PREPARING", { prepare: "accepted" }, {});
			tc.storePrepareError(P(tc), TX_ID, 2, fatal());
			tc.storePrepareAnswer(P(tc), TX_ID, 2, { outcome: "accepted" });
			expect(participant(state, "p2").prepare_outcome).toBeNull();
			tc.markCommitting(P(tc), TX_ID, TOKEN);
			expect(stateOf(state)).toBe("PREPARING");
		});
	});

	it("keeps an answer stored before an error", async () => {
		await withCoordinator((tc, state) => {
			twoParticipants(tc, state, "PREPARING", { prepare: "accepted" }, { prepare: "accepted" });
			tc.storePrepareError(P(tc), TX_ID, 2, fatal());
			expect(participant(state, "p2")).toEqual({ prepare_outcome: "accepted", error_json: null });
		});
	});

	it("replaces a stored transient error with a fatal one, and the check after the fan-out cancels", async () => {
		await withCoordinator(async (tc, state) => {
			twoParticipants(tc, state, "PREPARING", { prepare: "accepted" }, { error: FokosError.toWire(transient()) });
			const error = fatal();
			mockPartitions(async () => {
				throw error;
			});

			await tc.runPrepareRecovery(P(tc), TX_ID, TOKEN, BUDGET_MS);

			expect(stateOf(state)).toBe("CANCELLED");
			expect(tc.loadFinalResponse(P(tc), TX_ID, TOKEN)).toMatchObject({
				results: [{ outcome: "passed" }, { outcome: "failed", code: "transact_version_after_write", error_id: error.error_id }],
			});
		});
	});

	it("sends no cancel when the recovery drive lost to a concurrent commit decision", async () => {
		await withCoordinator(async (tc, state) => {
			twoParticipants(tc, state, "PREPARING", { prepare: "accepted" }, {});
			const { txCancel, callsFor } = mockPartitions(async () => {
				// The other drive received an accept from p2 and wrote the commit decision.
				state.storage.sql.exec(`UPDATE tc_participants SET prepare_outcome = 'accepted' WHERE transaction_id = ?`, TX_ID);
				tc.markCommitting(P(tc), TX_ID, TOKEN);
				throw fatal();
			});

			await tc.runPrepareRecovery(P(tc), TX_ID, TOKEN, BUDGET_MS);

			expect(callsFor(txCancel)).toHaveLength(0);
			expect(["COMMITTING", "COMMITTED"]).toContain(stateOf(state));
		});
	});

	it("still retries partition_migrating", async () => {
		await withCoordinator(async (tc, state) => {
			seed(tc, state, "CREATED", undefined, Date.now());
			insertParticipant(tc, state, { name: "p1" });
			const { txPrepare, callsFor } = mockPartitions(async () => {
				throw transient();
			});
			vi.spyOn(tc, "runCancel").mockResolvedValue();

			await tc.drivePrepare(P(tc), TX_ID, TOKEN, BUDGET_MS);

			expect(callsFor(txPrepare)).toHaveLength(DEFAULT_COORDINATOR_CONFIG.participantRetry.prepareMaxAttempts);
		});
	}, 15_000);
});

describe("FokosDBTransactionCoordinatorDO - results and answers in more than one chunk", () => {
	// 5,000 rejected operations with binary keys of 1,000 bytes. Each stored entry holds 1,334
	// characters of base64url for its key, so the answer and the results each hold more than
	// 6,670,000 bytes, above one chunk of 5 MiB (5,242,880 bytes).
	const OPS = 5_000;
	const CHUNK_BYTES = 5 * 1024 * 1024;
	const budget: FokosMigrationPageBudget = { pageBytes: 20 * 1024 * 1024, pageRows: 10, scanRows: 10 };

	function keyOf(i: number): Uint8Array {
		const key = new Uint8Array(1_000).fill(7);
		new DataView(key.buffer).setUint32(0, i);
		return key;
	}

	function seedWide(tc: CoordinatorInternals, state: DurableObjectState): void {
		insertState(tc, state, { token: TOKEN, transactionId: TX_ID, state: "PREPARING", createdAt: Date.now() - 10_000 });
		for (let i = 0; i < OPS; i++) {
			state.storage.sql.exec(
				`INSERT INTO tc_items (routing_hash, transaction_id, hk, sk, op_index, operation, participant_idx) VALUES (?, ?, ?, ?, ?, 'check', 1)`,
				P(tc),
				TX_ID,
				KeyCodec.encode(keyOf(i)),
				ABSENT_SK,
				i,
			);
		}
		insertParticipant(tc, state, {});
	}

	const wideRejection: PrepareOutcome = {
		outcome: "rejected",
		results: Array.from({ length: OPS }, (_, i) => ({
			opIndex: i,
			outcome: "rejected" as const,
			reason: { code: "condition_failed" as const, hashKey: keyOf(i) },
		})),
	};

	function maxChunkBytes(state: DurableObjectState): number {
		return Math.max(
			...[
				`SELECT MAX(LENGTH(CAST(results_json AS BLOB))) AS n FROM tc_state`,
				`SELECT MAX(LENGTH(CAST(results_json AS BLOB))) AS n FROM tc_result_chunks`,
				`SELECT MAX(LENGTH(CAST(answer_json AS BLOB))) AS n FROM tc_participants`,
				`SELECT MAX(LENGTH(CAST(answer_json AS BLOB))) AS n FROM tc_answer_chunks`,
			].map((sql) => state.storage.sql.exec<{ n: number | null }>(sql).one().n ?? 0),
		);
	}

	function expectEveryKey(response: InitiateWriteResponseEncoded): void {
		invariant(response.outcome === "cancelled", "expected the transaction to cancel");
		expect(response.results).toHaveLength(OPS);
		for (const [i, r] of response.results.entries()) {
			invariant(r.outcome === "rejected", `operation ${i} should be rejected`);
			expect(r.reason.hashKey).toEqual(keyOf(i));
		}
	}

	it("stores the answer and the results in chunks, and answers with every key", async () => {
		await withCoordinator((tc, state) => {
			seedWide(tc, state);
			expect(tc.storePrepareAnswer(P(tc), TX_ID, 1, wideRejection)).toBe(true);
			expect(countRows(state, "tc_answer_chunks")).toBeGreaterThan(0);

			tc.cancelTransactionInStore(P(tc), TX_ID, TOKEN);
			expect(countRows(state, "tc_result_chunks")).toBeGreaterThan(0);
			expect(maxChunkBytes(state)).toBeLessThanOrEqual(CHUNK_BYTES);
			// The keys are base64url text in the bytes list, not arrays of numbers. The list is at the end of
			// the text, so the check reads all chunks.
			const resultsText = [
				state.storage.sql.exec<{ results_json: string }>(`SELECT results_json FROM tc_state`).one().results_json,
				...state.storage.sql
					.exec<{ results_json: string }>(`SELECT results_json FROM tc_result_chunks ORDER BY chunk_index`)
					.toArray()
					.map((r) => r.results_json),
			].join("");
			expect(resultsText).toContain('"bytes":[[');

			expectEveryKey(tc.loadFinalResponse(P(tc), TX_ID, TOKEN));
		});
	});

	it("moves the result chunks in a migration page, and no prepare answer after the decision", async () => {
		await withCoordinator((tc, state) => {
			seedWide(tc, state);
			tc.storePrepareAnswer(P(tc), TX_ID, 1, wideRejection);
			tc.cancelTransactionInStore(P(tc), TX_ID, TOKEN);
			const before = tc.loadFinalResponse(P(tc), TX_ID, TOKEN);

			const { page } = tc.buildMigrationPage(null, () => true, budget, hashStorageInterval(asRoutingHash(new Uint8Array(8)), null));
			const [tx] = page as unknown as Array<{
				participants: Array<{ answer_json: string | null }>;
				resultChunks: unknown[];
				answerChunks: unknown[];
			}>;
			expect(tx.participants.map((p) => p.answer_json)).toEqual([null]);
			expect(tx.answerChunks).toEqual([]);
			expect(tx.resultChunks.length).toBeGreaterThan(0);

			for (const table of ["tc_state", "tc_items", "tc_participants", "tc_answer_chunks", "tc_results", "tc_result_chunks"]) {
				state.storage.sql.exec(`DELETE FROM ${table}`);
			}
			tc.applyMigrationPage(page);
			tc.applyMigrationPage(page);
			expect(tc.loadFinalResponse(P(tc), TX_ID, TOKEN)).toEqual(before);
		});
	});

	it("moves the answer chunks of a transaction in PREPARING", async () => {
		await withCoordinator((tc, state) => {
			seedWide(tc, state);
			tc.storePrepareAnswer(P(tc), TX_ID, 1, wideRejection);
			const chunks = countRows(state, "tc_answer_chunks");

			const { page } = tc.buildMigrationPage(null, () => true, budget, hashStorageInterval(asRoutingHash(new Uint8Array(8)), null));
			for (const table of ["tc_state", "tc_items", "tc_participants", "tc_answer_chunks", "tc_results", "tc_result_chunks"]) {
				state.storage.sql.exec(`DELETE FROM ${table}`);
			}
			tc.applyMigrationPage(page);
			expect(countRows(state, "tc_answer_chunks")).toBe(chunks);

			tc.cancelTransactionInStore(P(tc), TX_ID, TOKEN);
			expectEveryKey(tc.loadFinalResponse(P(tc), TX_ID, TOKEN));
		});
	});

	it("deletes the answer chunks at the completion and the result chunks at the expiry", async () => {
		await withCoordinator(async (tc, state) => {
			seedWide(tc, state);
			tc.storePrepareAnswer(P(tc), TX_ID, 1, wideRejection);
			tc.cancelTransactionInStore(P(tc), TX_ID, TOKEN);

			await tc.completeTransaction(P(tc), TX_ID, TOKEN, "CANCELLED");
			expect(countRows(state, "tc_answer_chunks")).toBe(0);
			expect(countRows(state, "tc_result_chunks")).toBeGreaterThan(0);
			expectEveryKey(tc.loadFinalResponse(P(tc), TX_ID, TOKEN));

			state.storage.sql.exec(`UPDATE tc_state SET completed_at = 0`);
			tc.sweepExpiredTransactions();
			expect(countRows(state, "tc_state")).toBe(0);
			expect(countRows(state, "tc_result_chunks")).toBe(0);
		});
	});

	// Each key is 250 characters above U+FFFF, and each of them is two UTF-16 code units and four UTF-8
	// bytes. 6,000 keys hold 6,000,000 bytes, above one chunk of 5 MiB (5,242,880 bytes), so a cut falls
	// between the characters of some key.
	it("cuts the text only between characters, and answers with every key", async () => {
		const ops = 6_000;
		const keyOfText = (i: number) => `${i}:${"\u{1F600}".repeat(250)}`;
		await withCoordinator((tc, state) => {
			insertState(tc, state, { token: TOKEN, transactionId: TX_ID, state: "PREPARING", createdAt: Date.now() - 10_000 });
			for (let i = 0; i < ops; i++) {
				state.storage.sql.exec(
					`INSERT INTO tc_items (routing_hash, transaction_id, hk, sk, op_index, operation, participant_idx) VALUES (?, ?, ?, ?, ?, 'check', 1)`,
					P(tc),
					TX_ID,
					KeyCodec.encode(keyOfText(i)),
					ABSENT_SK,
					i,
				);
			}
			insertParticipant(tc, state, {});
			tc.storePrepareAnswer(P(tc), TX_ID, 1, {
				outcome: "rejected",
				results: Array.from({ length: ops }, (_, i) => ({
					opIndex: i,
					outcome: "rejected" as const,
					reason: { code: "condition_failed" as const, hashKey: keyOfText(i) },
				})),
			});
			expect(countRows(state, "tc_answer_chunks")).toBeGreaterThan(0);
			tc.cancelTransactionInStore(P(tc), TX_ID, TOKEN);
			expect(countRows(state, "tc_result_chunks")).toBeGreaterThan(0);
			expect(maxChunkBytes(state)).toBeLessThanOrEqual(CHUNK_BYTES);

			const response = tc.loadFinalResponse(P(tc), TX_ID, TOKEN);
			invariant(response.outcome === "cancelled", "expected the transaction to cancel");
			expect(response.results.map((r) => (r.outcome === "rejected" ? r.reason.hashKey : undefined))).toEqual(
				Array.from({ length: ops }, (_, i) => keyOfText(i)),
			);
		});
	});
});

describe("FokosDBTransactionCoordinatorDO - the image cap of one transaction", () => {
	it("drops the images above the stored cap of the transaction", async () => {
		await withCoordinator((tc, state) => {
			seed(tc, state, "PREPARING");
			state.storage.sql.exec(`UPDATE tc_state SET image_cap_bytes = 1000`);
			insertParticipant(tc, state, {});
			tc.storePrepareAnswer(P(tc), TX_ID, 1, rejection(0, "hk1", 2000));
			expect(countRows(state, "tc_results")).toBe(0);

			tc.cancelTransactionInStore(P(tc), TX_ID, TOKEN);
			const response = tc.loadFinalResponse(P(tc), TX_ID, TOKEN);
			invariant(response.outcome === "cancelled", "expected the transaction to cancel");
			expect(response.results[0]).toMatchObject({ outcome: "rejected", itemOmitted: "response_too_large" });
			expect(response.results[0]).not.toHaveProperty("reason.item");
		});
	});

	// The answers arrive in the reverse order of opIndex, so each answer above the cap drops the image
	// that the answer before it stored.
	it("stays at the cap when many answers arrive above it, and keeps the images of the final cap", async () => {
		const participants = 20;
		await withCoordinator((tc, state) => {
			seed(tc, state, "PREPARING");
			state.storage.sql.exec(`UPDATE tc_state SET image_cap_bytes = 1000`);
			state.storage.sql.exec(`DELETE FROM tc_items`);
			for (let i = 0; i < participants; i++) {
				insertParticipant(tc, state, { name: `p${i}` });
				state.storage.sql.exec(
					`INSERT INTO tc_items (routing_hash, transaction_id, hk, sk, op_index, operation, participant_idx) VALUES (?, ?, ?, ?, ?, 'check', ?)`,
					P(tc),
					TX_ID,
					kb(`hk${i}`),
					ABSENT_SK,
					i,
					i,
				);
			}
			const stored = () =>
				state.storage.sql
					.exec<{
						counted: number;
						bytes: number | null;
					}>(`SELECT image_bytes_stored AS counted, (SELECT SUM(octet_length(image_data)) FROM tc_results) AS bytes FROM tc_state`)
					.one();
			for (let i = participants - 1; i >= 0; i--) {
				tc.storePrepareAnswer(P(tc), TX_ID, i, rejection(i, `hk${i}`, 300));
				const { counted, bytes } = stored();
				expect(counted).toBe(bytes ?? 0);
				expect(counted).toBeLessThanOrEqual(1000);
			}
			expect(state.storage.sql.exec<{ op_index: number }>(`SELECT op_index FROM tc_results ORDER BY op_index`).toArray()).toEqual([
				{ op_index: 0 },
				{ op_index: 1 },
				{ op_index: 2 },
			]);

			tc.cancelTransactionInStore(P(tc), TX_ID, TOKEN);
			const response = tc.loadFinalResponse(P(tc), TX_ID, TOKEN);
			invariant(response.outcome === "cancelled", "expected the transaction to cancel");
			for (const [i, r] of response.results.entries()) {
				invariant(r.outcome === "rejected", `operation ${i} should be rejected`);
				if (i < 3) {
					expect(r.reason).toHaveProperty("item.data", "x".repeat(300));
				} else {
					expect(r).toMatchObject({ itemOmitted: "response_too_large" });
					expect(r.reason).not.toHaveProperty("item");
				}
			}
		});
	});
});

describe("FokosDBTransactionCoordinatorDO - a participant address with no partition", () => {
	// A topology hint can name a partition that `destroy` deleted, when the table is made again with the
	// same name. A partition with no identity refuses each request before any handler runs, so it holds
	// no lock of the transaction.
	it("cancels the transaction, releases the locks of the other participants, and completes it", async () => {
		let rootDoName = "";
		await withCoordinator(async (tc, state) => {
			seed(tc, state, "PREPARING", undefined, Date.now());
			const shardGroup = partitionShardGroupOfCoordinator(tc.fokos.routeContext().topology.shardGroup);
			const root = PartitionIdHelper.hashId(shardGroup, 0);
			rootDoName = root.doName;
			// Participant 0 is the root, which exists and locks its item. Participant 1 is the hash child
			// h.0.1, which has no identity.
			state.storage.sql.exec(`UPDATE tc_items SET participant_idx = 0 WHERE transaction_id = ? AND op_index = 0`, TX_ID);
			state.storage.sql.exec(
				`INSERT INTO tc_participants (routing_hash, transaction_id, participant_idx, partition_id) VALUES (?, ?, 0, ?)`,
				P(tc),
				TX_ID,
				root.opaque,
			);
			insertParticipant(tc, state, { name: "p1" });

			const response = await tc.drivePrepare(P(tc), TX_ID, TOKEN, BUDGET_MS);

			expect(response).toMatchObject({ outcome: "cancelled" });
			expect(state.storage.sql.exec<{ state: TCState }>(`SELECT state FROM tc_state WHERE transaction_id = ?`, TX_ID).one().state).toBe(
				"CANCELLED",
			);
		});
		const pendingAtRoot = await runInDurableObject(
			env.PARTITION_DO.getByName(rootDoName),
			(_instance, state: DurableObjectState) =>
				state.storage.sql.exec<{ n: number }>(`SELECT COUNT(*) AS n FROM pending_transactions WHERE transaction_id = ?`, TX_ID).one().n,
		);
		expect(pendingAtRoot).toBe(0);
	});

	// A router that forwards the cancel to a child with no identity gives the name of the child. The
	// router can hold locks of the transaction, so its cancel is not done.
	it("does not count a missing partition behind the address as cancelled", async () => {
		await withCoordinator(async (tc, state) => {
			seed(tc, state, "CANCELLING");
			insertParticipant(tc, state, { name: "p1" });
			const txCancel = vi.fn(async () => {
				throw new FokosInternalError(SHARDING_ROUTING_CODES.hash_partition_not_initialized, {
					message: "hash partition is not initialized",
					attributes: { doName: "another-partition" },
				});
			});
			vi.spyOn(doStubs, "partitionStubByName").mockReturnValue({ txCancel } as unknown as DurableObjectStub<FokosDBPartitionDO>);

			await tc.runCancel(P(tc), TX_ID, TOKEN, 50);

			expect(txCancel.mock.calls.length).toBeGreaterThan(1);
			expect(state.storage.sql.exec<{ state: TCState }>(`SELECT state FROM tc_state WHERE transaction_id = ?`, TX_ID).one().state).toBe(
				"CANCELLING",
			);
			expect(
				state.storage.sql
					.exec<{ cancel_outcome: string | null }>(`SELECT cancel_outcome FROM tc_participants WHERE transaction_id = ?`, TX_ID)
					.one().cancel_outcome,
			).toBeNull();
		});
	});
});
