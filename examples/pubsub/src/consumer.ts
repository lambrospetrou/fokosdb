/**
 * `ConsumerEntrypoint`: a local stand-in for a consumer Worker in a dispatch namespace. A subscription
 * shard calls it with a batch, and it answers with one outcome for each message.
 *
 * It also measures for the benchmark: the time from publish (or from the due time of a delayed message)
 * to the call, the calls in flight for each subscription, and the IDs it got, to count duplicates. It
 * sends these to `StatsDO` with each call.
 */
import { WorkerEntrypoint } from "cloudflare:workers";
import { statsStub } from "./names.js";
import type { ConsumerBehavior, DeliveredMessage, PushOutcome } from "./types.js";

type Props = { topic: string; sub: string; behavior: ConsumerBehavior };

/** The bucket of a latency: four buckets for each doubling of milliseconds. */
const latencyBucket = (ms: number) => Math.min(127, Math.floor(Math.log2(Math.max(0, ms) + 1) * 4));
/** The upper bound of a bucket, in milliseconds. */
export const bucketUpperMs = (b: number) => 2 ** ((b + 1) / 4) - 1;

/** The consumer calls in flight for each subscription, in this isolate. */
const inFlight = new Map<string, number>();

export class ConsumerEntrypoint extends WorkerEntrypoint<Env, Props> {
	async deliver(messages: DeliveredMessage[]): Promise<PushOutcome[]> {
		const { topic, sub, behavior } = this.ctx.props;
		const key = `${topic}/${sub}`;
		const now = inFlight.get(key) ?? 0;
		inFlight.set(key, now + 1);
		const at = Date.now();
		const hist = new Array<number>(128).fill(0);
		let redelivered = 0;
		for (const m of messages) {
			if (m.deliveryAttempt > 1) redelivered++;
			hist[latencyBucket(at - (m.message.dueTime ?? m.message.publishTime))]!++;
		}
		const report = { sub, count: messages.length, redelivered, hist, ids: messages.map((m) => m.message.id), maxInFlight: now + 1 };
		this.ctx.waitUntil(
			statsStub(topic)
				.consumer(report)
				.catch(() => {}),
		);
		try {
			if (behavior.delayMs) await new Promise((r) => setTimeout(r, behavior.delayMs));
			const failRate = behavior.failRate ?? 0;
			return messages.map(() => (Math.random() < failRate ? "retry" : "ack"));
		} finally {
			inFlight.set(key, (inFlight.get(key) ?? 1) - 1);
		}
	}
}
