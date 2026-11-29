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
};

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
});
