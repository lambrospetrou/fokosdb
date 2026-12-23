/** The sources of the snapshot suites, with rows in each table that a copy changes. */
import type { RepartitionKind } from "../../src/protocol/sharding/control.js";
import { PartitionStore, type PendingTxItem } from "../../src/shared/partition/partition-store.js";
import { kb, makeStub, type PartitionOptions } from "../partition-do/helpers.js";
import { drainUntil, TestPartition } from "../partition-do/partition-harness.js";
import { on } from "./fork-harness.js";
import { snapshotStub } from "./helpers.js";

const FAR_MS = 4_000_000_000_000;
export const HOT = "hot";

export function makeSource(opts?: PartitionOptions): TestPartition {
	const { ctx, stub } = makeStub({ ns: "SNAPSHOT_PARTITION_DO", ...opts });
	return TestPartition.at(ctx, stub);
}

export async function put(part: TestPartition, hashKey: string, sortKey: string, data = `${hashKey}/${sortKey}`): Promise<void> {
	await part.put({ hashKey: kb(hashKey), sortKey: kb(sortKey), data, kind: "text" });
}

function lock(part: TestPartition, hashKey: string, sortKey: string, transactionId: string, guarded = false): PendingTxItem {
	return {
		routingHash: part.routingHashOf(hashKey),
		hk: kb(hashKey),
		sk: kb(sortKey),
		transaction_id: transactionId,
		transaction_ts: 5,
		coordinator_json: JSON.stringify({ doName: "tc", idempotencyToken: transactionId }),
		created_at: Date.now(),
		guarded_at: guarded ? Date.now() : null,
		next_recovery_at: FAR_MS,
		operation: "put",
		op_list: [[0, "put"]],
		data: "locked",
		kind: "text",
		ttl_epoch_utc_seconds: null,
	};
}

/** Gives `source` rows in each table that the `fix` phase changes, for `keys`. */
async function addSmallTableRows(source: TestPartition, keys: readonly (readonly [string, string])[]): Promise<void> {
	// The exports of the writes above must not change the outbox during the test.
	await drainUntil(
		[source],
		async () => await on(source.doName, (_i, s) => [...s.storage.sql.exec(`SELECT 1 FROM materialization_outbox`)].length === 0),
		"the outbox to drain",
	);
	await on(source.doName, (_i, state) => {
		const store = new PartitionStore(state.storage);
		state.storage.transactionSync(() => {
			keys.forEach(([hk, sk], i) => {
				store.insertPendingLock(lock(source, hk, sk, `own-${i}`, i % 3 === 0));
				// One transaction that has a lock on each key, so each target keeps a part of it.
				store.insertPendingLock(lock(source, hk, sk, "shared"));
				state.storage.sql.exec(
					`INSERT INTO materialization_outbox (routing_hash, hk, sk, revision, is_deleted, is_local_only, next_attempt_at)
					 VALUES (?, ?, ?, 7, 0, 1, ?)`,
					source.routingHashOf(hk),
					kb(hk),
					kb(sk),
					FAR_MS,
				);
			});
			state.storage.sql.exec(`UPDATE materialization_export_state SET epoch = 5, is_call_open = 1`);
			state.storage.sql.exec(`INSERT INTO ancestor_fences (ancestor_id, min_epoch, until_id) VALUES ('grandparent', 3, 1000000)`);
			store.raiseProducerEpoch("producer", 9);
			store.bumpMaxDeleteTxOrderTs(1234);
		});
	});
}

type Case = { source: TestPartition; keys: [string, string][]; hashKey?: string };

export async function makeCase(kind: RepartitionKind): Promise<Case> {
	const root = makeSource({ captureChanges: true });
	const keys: [string, string][] = [];
	const others = Array.from({ length: 24 }, (_, i) => `k${i}`);
	if (kind === "range_split") {
		await put(root, HOT, "s000");
		await root.promote(HOT);
		const range = await root.awaitPromoted(HOT);
		const source = TestPartition.at(range.ctx, snapshotStub(range.doName), HOT);
		for (let i = 0; i < 40; i++) {
			const sk = `s${String(i).padStart(3, "0")}`;
			await put(source, HOT, sk);
			keys.push([HOT, sk]);
		}
		await addSmallTableRows(source, keys);
		return { source, keys };
	}
	for (const hk of others) {
		await put(root, hk, "a");
		await put(root, hk, "b", "x".repeat(5_000));
		keys.push([hk, "a"]);
	}
	for (let i = 0; i < 30; i++) {
		await put(root, HOT, `s${i}`);
		keys.push([HOT, `s${i}`]);
	}
	await addSmallTableRows(root, keys);
	return { source: root, keys, ...(kind === "key_promotion" ? { hashKey: HOT } : {}) };
}
