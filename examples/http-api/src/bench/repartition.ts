import { FokosDBStd, type FokosDB, type RepartitionStatus } from "fokosdb/client";
import { makeFokosDB, type PartitionOptionsInput } from "../shared.js";

export type RepartitionCopy = "pages" | "snapshot";

export type RepartitionBenchOptions = {
	/** The size of the partition that splits. */
	sizeMb: number;
	/** The size of each item that fills the partition. */
	itemBytes: number;
	hashSplitN: number;
};

/** The keys that the bench reads and writes during the split. With so many keys, each new partition has at least one, almost always. */
const PROBE_KEYS = 16;
const PROBE_GAP_MS = 250;
/** One partition gets all the writes of the fill. With 8 at the same time, it was sometimes overloaded at 1 GB. */
const FILL_CONCURRENCY = 4;
/** Each write of the fill has many small items, or one large item. */
const FILL_CALL_BYTES = 1_000_000;
const FILL_CALL_ITEMS = 1_000;
/** The time with traffic and no split, which gives the usual latencies. */
const BASELINE_MS = 2_000;
const POLL_MS = 100;
const DEADLINE_MS = 5 * 60_000;
/** The last states of a split, in order. */
const STATES = ["cutover", "completed", "cleaned"] as const;

const sleep = async (ms: number) => await scheduler.wait(ms);

type Samples = { latenciesMs: number[]; errors: Record<string, number> };
type Traffic = { writes: Samples; reads: Samples; staleReads: number };

const newTraffic = (): Traffic => ({ writes: { latenciesMs: [], errors: {} }, reads: { latenciesMs: [], errors: {} }, staleReads: 0 });

/**
 * Fills a new table of one partition, splits the partition with the copy method, and gives the times of the
 * split and the latencies of the traffic. It deletes the table at the end.
 */
export async function runRepartitionBench(
	env: Env,
	copy: RepartitionCopy,
	options: RepartitionBenchOptions,
	log: (event: object) => Promise<unknown>,
): Promise<object> {
	const table = `bench-repartition-${crypto.randomUUID()}`;
	// No size limit, so the only split is the one of the bench.
	const partitionOptions: PartitionOptionsInput = { rootTreesN: 1, hashSplitN: options.hashSplitN, hashSplitConditions: { maxSizeMb: 0 } };
	// One call of the client waits for the end of a write pause. Its latency is thus the pause that a caller sees.
	const db = makeFokosDB(env, table, partitionOptions, {
		retry: { baseDelayMs: 50, maxDelayMs: 100 },
		partitionMigratingRetryDeadlineMs: DEADLINE_MS,
	});
	await log({ event: "started", copy, table, partitionOptions });
	try {
		const fillMs = await fill(db, options);
		await log({ event: "filled", copy, fillMs });
		return { copy, fillMs, ...(await split(db, copy)) };
	} finally {
		await db.destroy();
	}
}

async function fill(db: FokosDB, { sizeMb, itemBytes }: RepartitionBenchOptions): Promise<number> {
	const start = Date.now();
	let next = 0;
	const count = Math.ceil((sizeMb * 1_000_000) / itemBytes);
	const perCall = Math.min(FILL_CALL_ITEMS, Math.max(1, Math.floor(FILL_CALL_BYTES / itemBytes)));
	const writers = await Promise.allSettled(
		Array.from({ length: FILL_CONCURRENCY }, async () => {
			try {
				while (next < count) {
					const items = Array.from({ length: Math.min(perCall, count - next) }, () => ({
						operation: "put" as const,
						hashKey: `item#${next++}`,
						data: randomBytes(itemBytes),
					}));
					const { results } = await FokosDBStd.batchWriteItemsWithRetry(db, { items });
					if (results.some((result) => result.outcome !== "ok")) {
						throw new Error("the partition did not take all the items of the fill");
					}
				}
			} finally {
				// A failure stops the other writers too. A write after the end of the bench creates the table again.
				next = count;
			}
		}),
	);
	const failed = writers.find((writer) => writer.status === "rejected");
	if (failed) {
		throw failed.reason;
	}
	return Date.now() - start;
}

/** Each item gets other bytes, because a snapshot of equal data restores faster. */
function randomBytes(length: number): Uint8Array {
	const data = new Uint8Array(length);
	for (let i = 0; i < length; i += 65_536) {
		crypto.getRandomValues(data.subarray(i, i + 65_536));
	}
	return data;
}

async function split(db: FokosDB, copy: RepartitionCopy): Promise<object> {
	const before = newTraffic();
	const during = newTraffic();
	const phase = { traffic: before, running: true };
	const probes = Array.from({ length: PROBE_KEYS }, async (_, i) => await probe(db, `probe#${i}`, phase));
	try {
		await sleep(BASELINE_MS);
		const target = { partitionLogicalName: "h.0" };
		const source = await status(db, target);
		phase.traffic = during;
		const start = Date.now();
		const queued = await db.admin.repartition({ kind: "hash_split", target, copy });
		if (!queued.queued) {
			throw new Error(`the partition refused the split: ${queued.reason}`);
		}

		const reachedMs: Partial<Record<(typeof STATES)[number], number>> = {};
		const checkSource = async () => {
			const { split } = await status(db, target);
			// A split can go through a state between two calls.
			for (const state of STATES.slice(0, STATES.findIndex((s) => s === split?.state) + 1)) {
				reachedMs[state] ??= Date.now() - start;
			}
			return split!;
		};
		// The split is `completed` when each new partition has all its data.
		const result = await poll(start, async () => {
			const split = await checkSource();
			return reachedMs.completed === undefined ? undefined : split;
		});
		const children = result.children.map(({ partitionId }) => ({ partitionId }));
		phase.running = false;
		await Promise.all(probes);

		// After a snapshot copy, each new partition deletes the data that it does not own. This does not stop the writes.
		const sizes = await poll(start, async () => {
			await checkSource();
			const now = await statuses(db, children);
			return reachedMs.cleaned !== undefined && now.every((s) => s.trim === null) ? now.map((s) => s.databaseSizeBytes) : undefined;
		});
		return {
			// The split can use pages for a request of a snapshot, and so can one new partition alone.
			copiesUsed: result.children.map(({ copyState }) => (result.copy === "snapshot" && copyState !== "pages" ? "snapshot" : "pages")),
			sourceBytes: source.databaseSizeBytes,
			childrenBytes: sizes,
			splitMs: { cutover: reachedMs.cutover, completed: reachedMs.completed, cleaned: Date.now() - start },
			before: summary(before),
			during: summary(during),
		};
	} finally {
		phase.running = false;
		await Promise.all(probes);
	}
}

/** Writes a key and reads it, each in its own loop, until the phase stops. A sample belongs to the phase in which its call started. */
async function probe(db: FokosDB, hashKey: string, phase: { traffic: Traffic; running: boolean }): Promise<void> {
	let acknowledged = 0;
	const loop = async (kind: "writes" | "reads", call: (traffic: Traffic) => Promise<void>) => {
		while (phase.running) {
			const { traffic } = phase;
			const samples = traffic[kind];
			const start = Date.now();
			try {
				await call(traffic);
				samples.latenciesMs.push(Date.now() - start);
			} catch (error) {
				const code = (error as { code?: string }).code ?? String(error);
				samples.errors[code] = (samples.errors[code] ?? 0) + 1;
			}
			await sleep(PROBE_GAP_MS);
		}
	};
	let version = 0;
	await Promise.all([
		loop("writes", async () => {
			const next = ++version;
			await db.putItem({ hashKey, data: { version: next } });
			acknowledged = next;
		}),
		loop("reads", async (traffic) => {
			const atLeast = acknowledged;
			const { item } = await db.getItem({ hashKey });
			if (((item?.data as { version: number } | undefined)?.version ?? 0) < atLeast) {
				traffic.staleReads++;
			}
		}),
	]);
}

type ExistingStatus = Extract<RepartitionStatus, { exists: true }>;

async function status(db: FokosDB, target: { partitionLogicalName: string } | { partitionId: string }): Promise<ExistingStatus> {
	const found = await db.admin.repartitionStatus(target);
	if (!found.exists) {
		throw new Error(`the partition does not exist: ${found.partitionId}`);
	}
	return found;
}

async function statuses(db: FokosDB, targets: { partitionId: string }[]): Promise<ExistingStatus[]> {
	return await Promise.all(targets.map(async (target) => await status(db, target)));
}

/** Calls `check` until it gives a value. */
async function poll<T>(start: number, check: () => Promise<T | undefined>): Promise<T> {
	while (Date.now() - start < DEADLINE_MS) {
		const value = await check();
		if (value !== undefined) {
			return value;
		}
		await sleep(POLL_MS);
	}
	throw new Error(`the split did not end in ${DEADLINE_MS} ms`);
}

function summary({ writes, reads, staleReads }: Traffic): object {
	return { writes: latencies(writes), reads: latencies(reads), staleReads };
}

function latencies({ latenciesMs, errors }: Samples): object {
	const sorted = latenciesMs.toSorted((a, b) => a - b);
	const at = (quantile: number) => sorted[Math.floor(quantile * (sorted.length - 1))] ?? null;
	return { count: sorted.length, p50Ms: at(0.5), p99Ms: at(0.99), maxMs: at(1), errors };
}
