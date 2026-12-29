/**
 * `StatsDO`: in-memory counters of one topic, for tests and the benchmark. It is not part of the service:
 * the consumer stand-in and the log segments report to it about once per second. It writes nothing.
 */
import { DurableObject } from "cloudflare:workers";
import { bucketUpperMs } from "./consumer.js";

type SubStats = { delivered: number; redelivered: number; hist: number[]; ids: Set<number>; duplicates: number; maxInFlight: number };

/** A 52-bit FNV-1a hash of a message ID. A number takes less memory in a Set than the string. */
function idHash(id: string): number {
	let h = 0xcbf29ce484222325n;
	for (let i = 0; i < id.length; i++) h = BigInt.asUintN(64, (h ^ BigInt(id.charCodeAt(i))) * 0x100000001b3n);
	return Number(h & 0xfffffffffffffn);
}

function percentile(hist: number[], p: number): number | null {
	const total = hist.reduce((s, n) => s + n, 0);
	if (total === 0) return null;
	let seen = 0;
	for (let b = 0; b < hist.length; b++) {
		seen += hist[b]!;
		if (seen >= total * p) return Math.round(bucketUpperMs(b) * 10) / 10;
	}
	return null;
}

export class StatsDO extends DurableObject<Env> {
	#subs = new Map<string, SubStats>();
	#seg = { commits: 0, messages: 0, bytes: 0, tablesDropped: 0, seals: 0, shards: new Set<string>() };

	async consumer(r: {
		sub: string;
		count: number;
		redelivered: number;
		hist: number[];
		ids: string[];
		maxInFlight: number;
	}): Promise<void> {
		let s = this.#subs.get(r.sub);
		if (!s) {
			s = { delivered: 0, redelivered: 0, hist: new Array<number>(128).fill(0), ids: new Set(), duplicates: 0, maxInFlight: 0 };
			this.#subs.set(r.sub, s);
		}
		s.delivered += r.count;
		s.redelivered += r.redelivered;
		r.hist.forEach((n, b) => (s.hist[b]! += n));
		for (const id of r.ids) {
			const h = idHash(id);
			if (s.ids.has(h)) s.duplicates++;
			else s.ids.add(h);
		}
		s.maxInFlight = Math.max(s.maxInFlight, r.maxInFlight);
	}

	async segment(r: {
		commits?: number;
		messages?: number;
		bytes?: number;
		tablesDropped?: number;
		seals?: number;
		shard?: string;
	}): Promise<void> {
		this.#seg.commits += r.commits ?? 0;
		this.#seg.messages += r.messages ?? 0;
		this.#seg.bytes += r.bytes ?? 0;
		this.#seg.tablesDropped += r.tablesDropped ?? 0;
		this.#seg.seals += r.seals ?? 0;
		if (r.shard) this.#seg.shards.add(r.shard);
	}

	async snapshot() {
		const subs: Record<string, unknown> = {};
		for (const [name, s] of this.#subs) {
			subs[name] = {
				delivered: s.delivered,
				unique: s.ids.size,
				duplicates: s.duplicates,
				redelivered: s.redelivered,
				maxInFlight: s.maxInFlight,
				latencyMs: {
					p50: percentile(s.hist, 0.5),
					p90: percentile(s.hist, 0.9),
					p99: percentile(s.hist, 0.99),
					max: percentile(s.hist, 1),
				},
			};
		}
		const { shards, ...seg } = this.#seg;
		return {
			segments: {
				...seg,
				logShardsUsed: shards.size,
				messagesPerCommit: seg.commits ? Math.round((seg.messages / seg.commits) * 10) / 10 : 0,
			},
			subscriptions: subs,
		};
	}
}
