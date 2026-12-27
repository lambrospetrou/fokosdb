// The rules of the operation descriptors: the checks of the constructor, the span kinds that each
// execution plans, the routingHash of an interval span, and the spans that admission and a local call
// get. An interval across routingHashes walks in ascending order only.
import { runInDurableObject } from "cloudflare:test";
import { describe, expect, it } from "vitest";
import { FokosShardingRuntime } from "../../src/sharding/runtime.js";
import { KeyCodec } from "../../src/sharding/key-codec.js";
import { routingHashOf, defaultRoutingHashSeedResolver } from "../../src/sharding/hash-primitives.js";
import { hashKeyInterval } from "../../src/sharding/storage-position.js";
import type { FokosOperations, FokosShardingHooks, FokosSpan } from "../../src/sharding/runtime-types.js";
import type { CounterPolicy } from "./counter-host.js";
import { makeCounterTable, stub } from "./counter-table.js";
import { fokosErrorWith } from "../errors-matchers.js";

type Ops = {
	tokenRead: { req: { token: string }; res: { spans: FokosSpan[] } };
	intervalAsOwner: { req: { token: string }; res: null };
	scan: { req: { routingHash: Uint8Array; end: Uint8Array | null; desc?: boolean }; res: { spans: FokosSpan[] } };
	/** A request with no list of parts: the footprint has one span for each distinct token of `csv`. */
	fromCsv: { req: { csv: string }; res: { csv: string; spans: FokosSpan[] }; span: TokenSpan };
	taggedScan: { req: { routingHash: Uint8Array; end: Uint8Array; tag: string }; res: null; span: TaggedInterval };
};

/** A `hash_key` span that carries its token, so `split` builds the sub-request from the spans alone. */
type TokenSpan = Extract<FokosSpan<{ token: string }>, { kind: "hash_key" }>;
type TaggedInterval = Extract<FokosSpan<{ tag: string }>, { kind: "interval" }>;

const hooks = (admitted: FokosSpan[][]): FokosShardingHooks<CounterPolicy> => ({
	evaluateSplit: () => false,
	migration: { buildPage: () => ({ page: [], nextCursor: null }), applyPage: () => {}, validatePage: () => {} },
	admit: ({ spans }) => {
		admitted.push([...spans]);
		return "allow";
	},
});

const validOps: FokosOperations<Ops> = {
	tokenRead: {
		footprint: (req) => [{ kind: "hash_key", hashKey: KeyCodec.encode(req.token) }],
		execution: { kind: "one_owner" },
		whileMigrating: "throw",
		local: (_req, call) => ({ spans: [...call.spans] }),
	},
	intervalAsOwner: {
		footprint: (req) => {
			const hashKey = KeyCodec.encode(req.token);
			return [{ kind: "interval", interval: hashKeyInterval(routingHashOf(hashKey, "x", defaultRoutingHashSeedResolver), hashKey) }];
		},
		execution: { kind: "one_owner" },
		whileMigrating: "throw",
		local: () => null,
	},
	scan: {
		footprint: (req) => [
			{ kind: "interval", interval: { start: { routingHash: req.routingHash }, end: req.end === null ? null : { routingHash: req.end } } },
		],
		execution: {
			kind: "walk",
			order: (req) => (req.desc === true ? "desc" : "asc"),
			split: (req) => req,
			walk: async ({ request, local }) => await local(request),
		},
		whileMigrating: "read_source",
		readOnly: true,
		local: (_req, call) => ({ spans: [...call.spans] }),
	},
	fromCsv: {
		footprint: (req) =>
			[...new Set(req.csv.split(","))].map((token) => ({ kind: "hash_key", hashKey: KeyCodec.encode(token), hostData: { token } })),
		execution: {
			kind: "fan_out",
			failurePolicy: "fail_fast",
			// The request has no list that a footprint index points into: the spans carry the tokens.
			split: (_req, spans) => ({ csv: spans.map((span) => span.hostData!.token).join(",") }),
			merge: (parts) => parts[0].result,
		},
		whileMigrating: "throw",
		local: (req, call) => ({ csv: req.csv, spans: [...call.spans] }),
	},
	taggedScan: {
		footprint: (req) => [
			{
				kind: "interval",
				interval: { start: { routingHash: req.routingHash }, end: { routingHash: req.end } },
				hostData: { tag: req.tag },
				first: "asc",
			},
		],
		execution: {
			kind: "walk",
			order: () => "asc",
			split: (req) => req,
			walk: async ({ request, local }) => await local(request),
		},
		whileMigrating: "read_source",
		readOnly: true,
		local: () => null,
	},
};

async function withRuntime(
	operations: FokosOperations<Ops>,
	fn: (
		runtime: FokosShardingRuntime<CounterPolicy, Ops>,
		root: ReturnType<typeof makeCounterTable>["root"],
		admitted: FokosSpan[][],
	) => Promise<void>,
): Promise<void> {
	const table = makeCounterTable(100);
	await runInDurableObject(stub(table.root.doName), async (_instance, state) => {
		const admitted: FokosSpan[][] = [];
		const runtime = new FokosShardingRuntime<CounterPolicy, Ops>({
			ctx: state,
			stub: (_ctx, doName) => stub(doName),
			operations,
			hooks: hooks(admitted),
		});
		await fn(runtime, table.root, admitted);
	});
}

describe("operation rules", () => {
	it("refuses an unknown execution kind, a walk that is not read-only, and a read_source write, at construction", async () => {
		const invalid = (op: unknown) => withRuntime({ ...validOps, tokenRead: op } as FokosOperations<Ops>, async () => {});
		await expect(invalid({ ...validOps.tokenRead, execution: { kind: "scatter" } })).rejects.toThrow(
			fokosErrorWith("sharding_operation_invalid", { operation: "tokenRead", execution: "scatter" }),
		);
		await expect(invalid({ ...validOps.scan, readOnly: false, whileMigrating: "throw" })).rejects.toThrow(
			fokosErrorWith("sharding_operation_invalid", { operation: "tokenRead", execution: "walk" }),
		);
		await expect(invalid({ ...validOps.tokenRead, whileMigrating: "read_source" })).rejects.toThrow(
			fokosErrorWith("sharding_operation_invalid", { operation: "tokenRead" }),
		);
	});

	it("routes a hash_key span as the start of its hash key, and gives admission and the local call the same spans", async () => {
		await withRuntime(validOps, async (runtime, root, admitted) => {
			const { value } = await runtime.dispatch("tokenRead", root, { token: "t-1" });
			const span: FokosSpan = { kind: "hash_key", hashKey: KeyCodec.encode("t-1") };
			expect(value.spans).toEqual([span]);
			expect(admitted).toEqual([[span]]);
		});
	});

	it("refuses a span kind that the execution does not plan", async () => {
		await withRuntime(validOps, async (runtime, root) => {
			await expect(runtime.dispatch("intervalAsOwner", root, { token: "t-1" })).rejects.toThrow(
				fokosErrorWith("sharding_operation_invalid", { operation: "intervalAsOwner", execution: "one_owner", span: "interval" }),
			);
		});
	});

	it("walks an interval inside one routingHash and one across routingHashes, and refuses a descending walk across routingHashes", async () => {
		await withRuntime(validOps, async (runtime, root, admitted) => {
			const routingHash = new Uint8Array(8).fill(0x11);
			const next = new Uint8Array(8).fill(0x11);
			next[7] = 0x12;
			const inside = await runtime.dispatch("scan", root, { routingHash, end: next });
			expect(inside.value.spans).toEqual([{ kind: "interval", interval: { start: { routingHash }, end: { routingHash: next } } }]);
			const further = new Uint8Array(8).fill(0x11);
			further[7] = 0x13;
			// The partition owns the whole interval and holds no promoted routingHash, so one local visit serves it.
			const across = await runtime.dispatch("scan", root, { routingHash, end: further });
			expect(across.value.spans).toHaveLength(1);
			// The walk admits the parts that run here: the same spans as its local call.
			expect(admitted.at(-1)).toEqual(across.value.spans);
			await expect(runtime.dispatch("scan", root, { routingHash, end: further, desc: true })).rejects.toThrow(
				fokosErrorWith("sharding_operation_invalid", { operation: "scan" }),
			);
		});
	});

	it("plans a fan_out interval inside one routingHash, and refuses one across routingHashes", async () => {
		const { execution: _walk, ...scan } = validOps.scan;
		const fanOut = {
			...validOps,
			scan: {
				...scan,
				execution: {
					kind: "fan_out",
					failurePolicy: "fail_fast",
					split: (req: unknown) => req,
					merge: (parts: { result: unknown }[]) => parts[0].result,
				},
			},
		} as FokosOperations<Ops>;
		await withRuntime(fanOut, async (runtime, root) => {
			const at = (last: number) => {
				const routingHash = new Uint8Array(8).fill(0x11);
				routingHash[7] = last;
				return routingHash;
			};
			const { value } = await runtime.dispatch("scan", root, { routingHash: at(0x11), end: at(0x12) });
			expect(value.spans).toEqual([{ kind: "interval", interval: { start: { routingHash: at(0x11) }, end: { routingHash: at(0x12) } } }]);
			await expect(runtime.dispatch("scan", root, { routingHash: at(0x11), end: at(0x13) })).rejects.toThrow(
				fokosErrorWith("sharding_operation_invalid", { operation: "scan" }),
			);
			await expect(runtime.dispatch("scan", root, { routingHash: at(0x11), end: null })).rejects.toThrow(
				fokosErrorWith("sharding_operation_invalid", { operation: "scan" }),
			);
		});
	});

	it("walks the last routingHash to the end of the table as an interval of one routingHash", async () => {
		await withRuntime(validOps, async (runtime, root) => {
			// The end of the table is the end of the last routingHash, so a descending walk is valid there.
			const last = new Uint8Array(8).fill(0xff);
			const { value } = await runtime.dispatch("scan", root, { routingHash: last, end: null, desc: true });
			expect(value.spans).toEqual([{ kind: "interval", interval: { start: { routingHash: last }, end: null } }]);
			// One routingHash before it, the interval crosses routingHashes, and a descending walk is refused.
			const before = new Uint8Array(8).fill(0xff);
			before[7] = 0xfe;
			await expect(runtime.dispatch("scan", root, { routingHash: before, end: null, desc: true })).rejects.toThrow(
				fokosErrorWith("sharding_operation_invalid", { operation: "scan" }),
			);
		});
	});

	it("gives the host data of each span back to split, the local call, and the admission, with the same reference", async () => {
		await withRuntime(validOps, async (runtime, root, admitted) => {
			const { value } = await runtime.dispatch("fromCsv", root, { csv: "t-1,t-2,t-1" });
			// One owner gets both spans, and `split` builds its sub-request from their host data.
			expect(value.csv).toBe("t-1,t-2");
			expect(value.spans.map((span) => span.hostData)).toEqual([{ token: "t-1" }, { token: "t-2" }]);
			// The admission and the local call of one partition get the same span objects.
			expect(admitted.at(-1)!.map((span) => span.hostData)).toEqual([{ token: "t-1" }, { token: "t-2" }]);
			expect(admitted.at(-1)![0].hostData).toBe(value.spans[0].hostData);
		});
	});

	it("keeps the host data and the `first` of an interval on the parts that the planner clips", async () => {
		await withRuntime(validOps, async (runtime, root, admitted) => {
			const routingHash = new Uint8Array(8).fill(0x11);
			const inside = new Uint8Array(8).fill(0x11);
			inside[7] = 0x12;
			const across = new Uint8Array(8).fill(0x11);
			across[7] = 0x13;
			// Inside one routingHash the composite frontier clips the interval, and across routingHashes the
			// plan of the hash owner does. The admission gets the clipped part.
			for (const end of [inside, across]) {
				await runtime.dispatch("taggedScan", root, { routingHash, end, tag: "tenant-7" });
				expect(admitted.at(-1)).toEqual([expect.objectContaining({ hostData: { tag: "tenant-7" }, first: "asc" })]);
			}
		});
	});
});
