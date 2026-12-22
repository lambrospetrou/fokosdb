/**
 * Measures the range planner of `docs/agent-plans/2026-12-22-range-split-boundary-restriction.md` over
 * the real store of a partition, with no families, with families smaller than a bucket, and with families
 * larger than a bucket. The slice is one range leaf with `ITEMS` small items.
 *
 * The clock of the runtime does not advance in synchronous code, so each value is the time of an RPC that
 * plans `PLANS` times, minus the time of an RPC that plans zero times, divided by `PLANS`. Run it with
 * `pnpm --filter fokosdb bench:workerd test/storage-bench/split-planner.workerd-bench.ts`.
 */
import { runInDurableObject } from "cloudflare:test";
import { it } from "vitest";
import type { FokosCompositeKey, KeyBytes } from "../../src/protocol/sharding/keys.js";
import type { FokosDBPartitionDO } from "../../src/server/do-partition.js";
import { KeyCodec } from "../../src/sharding/key-codec.js";
import { keyFamilyOf } from "../../src/shared/partition/key-family.js";
import { PartitionStore, type ItemLinkId } from "../../src/shared/partition/partition-store.js";
import { SplitPlanner } from "../../src/shared/partition/split-planner.js";
import { routingHashFor } from "../routing-hash.js";
import { testPartitionStub } from "../stub-helpers.js";

const ITEMS = 300_000;
const PAGE = 5_000;
const DATA = "x".repeat(100);
const HK = KeyCodec.encode("bench");
const RH = routingHashFor(HK);
const FAMILY_SIZES = [37, 12_000];
const CHILD_COUNTS = [4, 255];
const ROUNDS = 5;

const FAMILY_OF = keyFamilyOf({ kind: "delimiter", delimiter: "#", depth: 1 })!;

const median = (values: number[]) => values.toSorted((a, b) => a - b)[Math.floor(values.length / 2)];

it.each(FAMILY_SIZES)("plans a range split of families of %i items", { timeout: 300_000 }, async (familySize) => {
	const stub = testPartitionStub(`split-planner-bench.${crypto.randomUUID()}`);
	const withStore = <T>(fn: (store: PartitionStore) => T) =>
		runInDurableObject(stub, (_instance: FokosDBPartitionDO, state: DurableObjectState) =>
			fn(new PartitionStore(state.storage, { isRangeLeaf: () => true })),
		);
	const sortKey = (i: number): KeyBytes =>
		KeyCodec.encode(`f${String(Math.floor(i / familySize)).padStart(6, "0")}#${String(i % familySize).padStart(6, "0")}`);

	for (let from = 0; from < ITEMS; from += PAGE) {
		await withStore((store) =>
			store.transactionSync(() => {
				const rows = Array.from({ length: PAGE }, (_, i) => from + i).flatMap((i) => {
					const row = {
						item_id: (i + 1) as ItemLinkId,
						routingHash: RH,
						hk: HK,
						sk: sortKey(i),
						data: DATA,
						kind: "text" as const,
						ttl_epoch_utc_seconds: null,
						v: 1,
						last_read_ts: 1,
						last_write_ts: 1,
					};
					const facts = store.insertItemIfAbsent(row);
					return facts ? [{ routingHash: RH, hk: row.hk, sk: row.sk, facts }] : [];
				});
				store.itemStats.addRows(rows);
			}),
		);
	}

	/** Plans `plans` times. It gives the wall time of the RPC, and the rows and the boundaries of the last plan. */
	const run = async (N: number, families: boolean, plans: number) => {
		const start = performance.now();
		const result = await withStore((store) => {
			let rows = 0;
			let boundaries: FokosCompositeKey[] = [];
			const planner = new SplitPlanner({
				itemStats: store.itemStats,
				source: {
					probeRoutingHashes: () => null,
					*compositeKeyFacts(rh, from, to, order) {
						for (const item of store.compositeKeyFacts(rh, from, to, order)) {
							rows++;
							yield item;
						}
					},
					countItems: (rh, from, to, limit) => store.countItems(rh, from, to, limit),
				},
				databaseSize: () => 0,
				promotionFraction: () => 0.5,
				rangeSplitN: () => N,
				logName: "bench",
				logParams: () => ({}),
			});
			for (let i = 0; i < plans; i++) {
				rows = 0;
				boundaries = planner.rangeBoundaries(RH, null, null, N, families ? FAMILY_OF : undefined)!;
			}
			return { rows, boundaries };
		});
		return { ms: performance.now() - start, ...result };
	};

	const lines = [
		`${ITEMS} items, families of ${familySize}`,
		"| N | Families | Time | Items read | Boundaries that cut a family |",
		"| --- | --- | --- | --- | --- |",
	];
	for (const N of CHILD_COUNTS) {
		const plans = N === 4 ? 10 : 1;
		for (const families of [false, true]) {
			await run(N, families, plans);
			const times: number[] = [];
			let last = await run(N, families, plans);
			for (let round = 0; round < ROUNDS; round++) {
				const empty = await run(N, families, 0);
				last = await run(N, families, plans);
				times.push((last.ms - empty.ms) / plans);
			}
			// The family of a boundary at an edge starts at the boundary.
			const cuts = last.boundaries.filter((b) => KeyCodec.compareComposite(FAMILY_OF(b).start, b) < 0).length;
			lines.push(`| ${N} | ${families ? "yes" : "no"} | ${median(times).toFixed(1)} ms | ${last.rows} | ${cuts} of ${N - 1} |`);
		}
	}
	console.log(lines.join("\n"));
});
