/**
 * The partition operation `apiGraphGetStep`: gets and queries in one request, over a hash tree, a range
 * tree, and an import.
 */
import { describe, expect, it } from "vitest";
import type { GraphReadAnswer, GraphStepOp, GraphStepRead, GraphStepResponse } from "../../src/protocol/fokosdb/graph.js";
import type { SkInterval } from "../../src/protocol/fokosdb/items.js";
import type { KeyBytes } from "../../src/protocol/sharding/keys.js";
import type { FokosEnvelope } from "../../src/protocol/sharding/envelope.js";
import { clipToChildRange } from "../../src/shared/query/sk-interval.js";
import { normalizeSkInterval } from "../../src/shared/query/sort-key-interval.js";
import type { SortKeyCondition } from "../../src/shared/types.js";
import { KeyCodec } from "../../src/sharding/key-codec.js";
import { kb } from "./helpers.js";
import {
	CONTROLLED_NS,
	drainUntil,
	findKey,
	makePartition,
	makeRangeRoot,
	makeSplitRangeRoot,
	storedBloom,
	TestPartition,
	useSmallBloom,
	withMigrationHeld,
} from "./partition-harness.js";

const SK: GraphStepOp["columns"] = [{ expr: { ref: "sortKey" } }];
const GET: GraphStepOp = { columns: SK };
const query = (query: Partial<NonNullable<GraphStepOp["query"]>> = {}): GraphStepOp => ({
	columns: SK,
	query: { direction: "asc", ...query },
});

type Read = { op: number; hashKey: string } & ({ sortKey: string } | { where?: SortKeyCondition });

async function send(partition: TestPartition, ops: GraphStepOp[], reads: GraphStepRead[]): Promise<FokosEnvelope<GraphStepResponse>> {
	const named = ops.map((op, i) => ({ ...op, name: `op${i}` }));
	return (await partition.stub.apiGraphGetStep(partition.ctx, { ops: named, reads })) as unknown as FokosEnvelope<GraphStepResponse>;
}

const wireOf = (reads: Read[]): GraphStepRead[] =>
	reads.map((read, readIndex) => {
		const base = { readIndex, op: read.op, hashKey: kb(read.hashKey) };
		return "sortKey" in read ? { ...base, sortKey: kb(read.sortKey) } : { ...base, interval: intervalOf(read.where) };
	});

const step = (partition: TestPartition, ops: GraphStepOp[], reads: Read[]) => send(partition, ops, wireOf(reads));

/** What each read found, with the rest of each query with a limit. `beforeRest` runs before each step after the first one. */
async function readWhole(
	partition: TestPartition,
	ops: GraphStepOp[],
	reads: Read[],
	beforeRest?: () => Promise<unknown>,
): Promise<unknown[]> {
	const all: unknown[] = [];
	let pending = wireOf(reads);
	while (pending.length > 0) {
		const { value } = await send(partition, ops, pending);
		const rest: GraphStepRead[] = [];
		for (const answer of value.reads) {
			const read = pending.find(({ readIndex }) => readIndex === answer.readIndex)!;
			const now = found(answer);
			const before = all[answer.readIndex];
			all[answer.readIndex] = Array.isArray(before) && Array.isArray(now) ? [...before, ...now] : now;
			if (answer.kind === "query" && answer.next !== undefined && "interval" in read) {
				const { direction, limit } = ops[read.op].query!;
				const { next } = answer;
				rest.push({
					...read,
					interval: direction === "asc" ? clipToChildRange(read.interval, next, null) : clipToChildRange(read.interval, null, next),
					limit: limit! - (all[answer.readIndex] as unknown[]).length,
				});
			}
		}
		pending = rest;
		if (rest.length > 0) {
			await beforeRest?.();
		}
	}
	return all;
}

const intervalOf = (where?: SortKeyCondition): SkInterval => normalizeSkInterval(where, (k) => KeyCodec.encode(k) as KeyBytes)!;

/** The sort keys that a read found, or its code when it has no answer. */
function found(answer: GraphReadAnswer): unknown {
	switch (answer.kind) {
		case "get":
			return answer.row?.[0];
		case "query":
			return answer.pieces.flatMap((piece) => piece.items.map(({ row }) => row[0]));
		case "failed":
			return answer.code;
		case "too_large":
			return answer.limit;
	}
}

const actorOf = (partition: TestPartition) => partition.stub.id.toString();

describe("FokosDBPartitionDO — apiGraphGetStep", () => {
	it("sends the gets and the queries of one owner in one sub-request", async () => {
		const partition = makePartition({ hashSplitN: 2 });
		const children = await partition.splitHash();
		const keyOf = async (index: number) => {
			for (let i = 0; ; i++) {
				if ((await partition.childOwning(`k-${index}-${i}`)).doName === children[index].doName) {
					return `k-${index}-${i}`;
				}
			}
		};
		const [a, b] = [await keyOf(0), await keyOf(1)];
		for (const hashKey of [a, b]) {
			for (const sk of ["1", "2", "3"]) {
				await partition.put({ hashKey: kb(hashKey), sortKey: kb(sk), data: "x", kind: "text" });
			}
		}

		const { value, routing } = await step(
			partition,
			[GET, query({ limit: 2 })],
			[
				{ op: 1, hashKey: a },
				{ op: 0, hashKey: b, sortKey: "2" },
				{ op: 0, hashKey: a, sortKey: "3" },
				{ op: 1, hashKey: b, where: { op: "gt", value: "1" } },
				{ op: 0, hashKey: a, sortKey: "absent" },
			],
		);

		expect(value.reads.map((read) => read.readIndex)).toEqual([0, 1, 2, 3, 4]);
		expect(value.reads.map(found)).toEqual([["1", "2"], "2", "3", ["2", "3"], undefined]);
		expect(routing.forwardCount, "one forward to each owner").toBe(2);
		expect(value.partitions.map((p) => p.actorId).sort()).toEqual(children.map(actorOf).sort());
		const [, get, , , absent] = value.reads;
		expect(get.kind === "get" && value.partitions[get.partitionIndex].actorId).toBe(actorOf(children[1]));
		expect(absent.kind === "get" && value.partitions[absent.partitionIndex].actorId).toBe(actorOf(children[0]));
	});

	it("leaves the reads that do not fit when the parts of a router are together above the limit", async () => {
		const partition = makePartition({ hashSplitN: 2 });
		await partition.splitHash();
		const first = "a";
		const owner = await partition.childOwning(first);
		let second = "";
		for (let i = 0; second === ""; i++) {
			second = (await partition.childOwning(`b${i}`)).doName === owner.doName ? "" : `b${i}`;
		}
		// 8 items of 2 MiB on the wire for each key: each part is inside 24 MiB, and both parts are not.
		for (const hashKey of [first, second]) {
			for (let i = 0; i < 8; i++) {
				await partition.put({ hashKey: kb(hashKey), sortKey: kb(`${i}`), data: "x".repeat(1000 * 1024), kind: "text" });
			}
		}
		const full: GraphStepOp = { columns: [...SK, { storedData: true }], query: { direction: "asc" } };
		const { value } = await step(
			partition,
			[full, GET],
			[
				{ op: 0, hashKey: first },
				{ op: 0, hashKey: second },
				{ op: 1, hashKey: second, sortKey: "7" },
			],
		);
		expect(value.reads.map(found)).toEqual([["0", "1", "2", "3", "4", "5", "6", "7"], "7"]);
		expect(value.left).toEqual([1]);
	});

	it("answers the read with the lowest index, also when the reads are in another order", async () => {
		const partition = makePartition();
		for (let i = 0; i < 8; i++) {
			await partition.put({ hashKey: kb("a"), sortKey: kb(`${i}`), data: "x".repeat(1000 * 1024), kind: "text" });
		}
		const op = { name: "q", columns: [{ storedData: true } as const], query: { direction: "asc" } as const };
		const reads = [2, 0, 1].map((readIndex) => ({ readIndex, op: 0, hashKey: kb("a"), interval: intervalOf() }));
		const { value } = (await partition.stub.apiGraphGetStep(partition.ctx, {
			ops: [op],
			reads,
		})) as unknown as FokosEnvelope<GraphStepResponse>;
		expect(value.reads.map(({ readIndex, kind }) => [readIndex, kind])).toEqual([[0, "query"]]);
		expect(value.left).toEqual([1, 2]);
	});

	it("reads a query of a promoted key from each range partition of its interval, in order and up to its limit", async () => {
		const { root, sks, hashPartition } = await makeSplitRangeRoot(3);
		const children = await root.children();
		const other = findKey("other", () => true);
		await hashPartition.put({ hashKey: kb(other), sortKey: kb("s"), data: "x", kind: "text" });
		const sorted = [...sks].sort();
		const [lo, hi] = [sorted[1], sorted.at(-2)!];

		// The hash partition has a stored route to the range tree, and the range root is the entry of a client with a topology.
		for (const entry of [hashPartition, root]) {
			const reads: Read[] = [
				{ op: 0, hashKey: "alice" },
				{ op: 1, hashKey: "alice" },
				{ op: 2, hashKey: "alice", where: { op: "between", lower: lo, upper: hi } },
				{ op: 3, hashKey: "alice", where: { op: "between", lower: lo, upper: hi } },
				{ op: 4, hashKey: "alice", sortKey: sorted[0] },
				{ op: 4, hashKey: "alice", sortKey: sorted.at(-1)! },
			];
			const limit = sorted.length - 1;
			const ops = [query(), query({ direction: "desc" }), query({ limit }), query({ direction: "desc", limit: 2, withSortKey: true }), GET];
			const all = entry === root ? reads : [...reads, { op: 4, hashKey: other, sortKey: "s" }];
			const { value, routing } = await step(entry, ops, all);
			expect((await readWhole(entry, ops, all)).slice(0, 6)).toEqual([
				sorted,
				[...sorted].reverse(),
				sorted.slice(1, -1),
				sorted.slice(1, -1).reverse().slice(0, 2),
				sorted[0],
				sorted.at(-1),
			]);
			if (entry === hashPartition) {
				expect(found(value.reads[6])).toBe("s");
			}
			const last = value.reads[3];
			expect(last.kind === "query" && last.pieces.flatMap((piece) => piece.items.map(({ sk }) => KeyCodec.decode(sk!)))).toEqual(
				sorted.slice(1, -1).reverse().slice(0, 2),
			);
			// Each range leaf answers one time for all its parts.
			const leaves = value.partitions.map((p) => p.actorId).filter((actor) => actor !== actorOf(hashPartition));
			expect(leaves.sort()).toEqual(children.map(actorOf).sort());
			expect(routing.forwardCount).toBe(entry === hashPartition ? 4 : 3);
		}
	});

	it("gives the same answers through a tree of more than one level of range routers", async () => {
		const { root, sks, hashPartition } = await makeSplitRangeRoot(2);
		const [left] = await root.children();
		await left.splitRange("sk000");
		const stored = await step(hashPartition, [query()], [{ op: 0, hashKey: "alice" }]);
		const all = found(stored.value.reads[0]) as string[];
		expect(all.length).toBeGreaterThan(sks.length);
		expect(all).toEqual([...all].sort());
		for (const limit of [1, 2, all.length - 1, all.length, all.length + 1]) {
			for (const direction of ["asc", "desc"] as const) {
				const ordered = direction === "asc" ? all : [...all].reverse();
				expect(
					await readWhole(hashPartition, [query({ limit, direction })], [{ op: 0, hashKey: "alice" }]),
					`${direction} ${limit}`,
				).toEqual([ordered.slice(0, limit)]);
			}
		}
	});
});

describe("FokosDBPartitionDO — apiGraphGetStep of a query with a limit", () => {
	it("goes only to the first range partition in its order, with and without a learned slice", async () => {
		const { root, sks, hashPartition } = await makeSplitRangeRoot(3);
		const children = await root.children();
		const sorted = [...sks].sort();
		const check = async () => {
			for (const direction of ["asc", "desc"] as const) {
				const [first, start] = direction === "asc" ? [children[0], sorted[0]] : [children.at(-1)!, sorted.at(-1)!];
				for (const where of [undefined, { op: "between", lower: sorted[0], upper: sorted.at(-1)! } as const]) {
					const { value } = await step(hashPartition, [query({ direction, limit: 1 })], [{ op: 0, hashKey: "alice", where }]);
					expect(value.reads.map(found)).toEqual([[start]]);
					expect(value.reads[0]).not.toHaveProperty("next");
					expect(value.partitions.map(({ actorId }) => actorId)).toEqual([actorOf(first)]);
				}
			}
		};
		// This answer teaches the hash partition only the slice of the middle range partition.
		await hashPartition.get({ hashKey: kb("alice"), sortKey: kb(sorted[Math.floor(sorted.length / 2)]) });
		await check();
		for (const sortKey of sorted) {
			await hashPartition.get({ hashKey: kb("alice"), sortKey: kb(sortKey) });
		}
		await check();
	});

	it("gives each item one time when the range partitions split between two steps", async () => {
		for (const direction of ["asc", "desc"] as const) {
			const { root, sks, hashPartition } = await makeSplitRangeRoot(2);
			const children = await root.children();
			let splits = 0;
			const read = async () =>
				(
					await readWhole(hashPartition, [query({ direction, limit: 100 })], [{ op: 0, hashKey: "alice" }], async () => {
						// The items that the split adds are in the part that the query read before.
						if (splits++ === 0) {
							await (direction === "asc" ? children[0] : children[1]).splitRange(direction === "asc" ? "sk000" : "sk999");
							await (direction === "asc" ? children[1] : children[0]).requestSplit();
							await (direction === "asc" ? children[1] : children[0]).awaitSplitCompleted();
						}
					})
				)[0];
			const sorted = [...sks].sort();
			expect(await read()).toEqual(direction === "asc" ? sorted : sorted.reverse());
			// The second range partition is two range partitions after the split.
			expect(splits).toBe(2);
		}
	});
});

describe("FokosDBPartitionDO — apiGraphGetStep through a Bloom hit", () => {
	it("gives each query its full answer for a promoted key, a false positive, and a stale learned slice", async () => {
		const partition = makePartition({ ns: CONTROLLED_NS, hashSplitN: 2, rangeSplitN: 2 });
		await partition.splitHash();
		await useSmallBloom(partition);
		await partition.promote("bob");
		const owner = await partition.childOwning("bob");
		const rangeRoot = await owner.awaitPromoted("bob");
		const text = { data: "x", kind: "text" as const };
		for (let i = 0; i < 20; i++) {
			await partition.put({ hashKey: kb("bob"), sortKey: kb(`sk${String(i).padStart(3, "0")}`), ...text });
		}
		const [left] = await rangeRoot.splitRange("sk1");
		const read = (ops: GraphStepOp[], reads: Read[]) => readWhole(partition, ops, reads);
		const all = (await read([query()], [{ op: 0, hashKey: "bob" }]))[0] as string[];
		// The answers teach the entry partition the slices of the range tree.
		for (const sortKey of [all[0], all.at(-1)!]) {
			await partition.get({ hashKey: kb("bob"), sortKey: kb(sortKey) });
		}
		// Two keys of the hash child that owns "bob": one is a false positive of the filter, and one is not.
		const bloom = await storedBloom(partition);
		const inOwner = async (hit: boolean) => {
			for (let i = 0; i < 1_000; i++) {
				const key = `z${i}`;
				if (bloom.maybePromoted(partition.routingHashOf(key)) === hit && (await partition.childOwning(key)).doName === owner.doName) {
					await Promise.all(["1", "2", "3"].map((sk) => partition.put({ hashKey: kb(key), sortKey: kb(sk), ...text })));
					return key;
				}
			}
			throw new Error("no key found");
		};
		const [falsePositive, plain] = [await inOwner(true), await inOwner(false)];

		const check = async (stored: string[]) => {
			const ops = [query(), query({ direction: "desc", limit: stored.length - 1 }), GET];
			const reads: Read[] = [
				{ op: 0, hashKey: "bob" },
				{ op: 1, hashKey: "bob" },
				{ op: 2, hashKey: "bob", sortKey: stored[1] },
			];
			const answers = [stored, [...stored].reverse().slice(0, -1), stored[1]];
			const other = ["1", "2", "3"];
			expect(await read(ops, reads)).toEqual(answers);
			expect(await read(ops, [...reads, { op: 0, hashKey: plain }])).toEqual([...answers, other]);
			expect(await read(ops, [...reads, { op: 0, hashKey: falsePositive }])).toEqual([...answers, other]);
			expect(
				await read(ops, [
					{ op: 0, hashKey: falsePositive },
					{ op: 0, hashKey: plain },
				]),
			).toEqual([other, other]);
			expect(await read(ops, [{ op: 0, hashKey: falsePositive }])).toEqual([other]);
		};
		await check(all);
		// The learned slice of the left partition is stale after its split.
		await left.splitRange("sk000");
		const added = Array.from({ length: left.ctx.rangeConfig.rangeSplitN }, (_, i) => `sk000${String(i).padStart(4, "0")}`);
		await check([...all, ...added].sort());
	});
});

// A held migration is a field of one instance, so these tests run one after the other.
describe("FokosDBPartitionDO — apiGraphGetStep during an import", () => {
	it("reads through the source of a range child, inside the slice of the child", async () => {
		const { root } = await makeRangeRoot(2, { ns: CONTROLLED_NS });
		await withMigrationHeld(root, async (waitForAllChildRequests) => {
			const sorted = (await root.fillRange("sk")).sort();
			await root.requestSplit();
			await root.awaitSplitStarted();
			await waitForAllChildRequests();
			const answers = await readWhole(
				root,
				[query(), query({ limit: 1, direction: "desc" }), GET, query({ limit: sorted.length - 1 })],
				[
					{ op: 0, hashKey: "alice" },
					{ op: 1, hashKey: "alice" },
					{ op: 2, hashKey: "alice", sortKey: sorted[0] },
					{ op: 3, hashKey: "alice" },
				],
			);
			expect(answers).toEqual([sorted, [sorted.at(-1)], sorted[0], sorted.slice(0, -1)]);
		});
	});

	it("reads a promoted key and a key of the hash tree through the source of a hash child", async () => {
		const partition = makePartition({ ns: CONTROLLED_NS, hashSplitConditions: { maxSizeMb: 1 } });
		await partition.triggerPromotion("alice", (i) => `sk${i + 1}`);
		const rangeRoot = await partition.awaitPromoted("alice");
		await drainUntil(
			[partition, rangeRoot],
			async () => (await partition.localItemCount("alice")) === 0,
			"alice to be garbage-collected from the hash DO",
		);
		const expected = found((await step(partition, [query()], [{ op: 0, hashKey: "alice" }])).value.reads[0]) as string[];
		expect(expected.length).toBeGreaterThan(1);

		await withMigrationHeld(partition, async (waitForAllChildRequests) => {
			const candidates = Array.from({ length: 32 }, (_, i) => `n${i}`);
			for (const hashKey of candidates) {
				await partition.put({ hashKey: kb(hashKey), sortKey: kb("s"), data: "x", kind: "text" });
			}
			await partition.requestSplit();
			await partition.awaitSplitStarted();
			await waitForAllChildRequests();
			const child = await partition.childOwning("alice");
			const owners = await Promise.all(candidates.map(async (hashKey) => (await partition.childOwning(hashKey)).doName));
			const near = candidates[owners.indexOf(child.doName)];
			expect(near, "a key in the same child").toBeDefined();

			const { value, routing } = await step(
				child,
				[query({ direction: "desc" }), query(), GET, query({ limit: 1 })],
				[
					{ op: 0, hashKey: "alice" },
					{ op: 1, hashKey: near },
					{ op: 2, hashKey: "alice", sortKey: expected[0] },
					{ op: 3, hashKey: "alice" },
				],
			);
			expect(value.reads.map(found)).toEqual([[...expected].reverse(), ["s"], expected[0], [expected[0]]]);
			expect(value.partitions.map((p) => p.actorId).sort()).toEqual([actorOf(partition), actorOf(rangeRoot)].sort());
			expect(routing.servedBy.find((node) => node.ref.doName === child.doName)?.role).toBe("read_through");
		});
	});
});
