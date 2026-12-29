import { env, runInDurableObject } from "cloudflare:test";
import { describe, expect, it } from "vitest";
import { call, ok, newTopic, publishMany, stats, waitFor } from "./helpers.js";

type Pulled = { receivedMessages: { ackId: string; deliveryAttempt: number; message: { id: string; data: string } }[] };

describe("push delivery", () => {
	it("delivers every published message to each push subscription", async () => {
		const topic = newTopic();
		await ok("PUT", `/v1/topics/${topic}`, { n0: 2 });
		await ok("PUT", `/v1/topics/${topic}/subscriptions/a`, { cap: 4 });
		await ok("PUT", `/v1/topics/${topic}/subscriptions/b`, { cap: 4 });
		const ids = await publishMany(topic, 200, 20);
		expect(new Set(ids).size).toBe(200);
		const s = await waitFor(
			() => stats(topic),
			(s) => s.subscriptions.a?.unique === 200 && s.subscriptions.b?.unique === 200,
		);
		expect(s.subscriptions.a.unique).toBe(200);
		expect(s.subscriptions.b.unique).toBe(200);
	});

	it("grows the log when log shards are hot or reject work, and delivers every message", async () => {
		const topic = newTopic();
		// A log shard rejects above 3 requests per second, so 2 root shards cannot take the load.
		await ok("PUT", `/v1/topics/${topic}`, { n0: 2, maxShards: 16, overloadRps: 3 });
		await ok("PUT", `/v1/topics/${topic}/subscriptions/a`, { cap: 50 });
		// A client retries a 503: the first append to a new log shard opens it, and that can take longer
		// than the publish budget.
		let retries = 0;
		await Promise.all(
			Array.from({ length: 40 }, async (_, i) => {
				for (;;) {
					const r = await call("POST", `/v1/topics/${topic}/publish`, { messages: [{ data: `x${i}` }] });
					if (r.status === 200) return;
					expect(r.status).toBe(503);
					retries++;
					await new Promise((res) => setTimeout(res, 100));
				}
			}),
		);
		const s = await waitFor(
			() => stats(topic),
			(s) => s.subscriptions.a?.unique >= 40 && s.segments.logShardsUsed > 2,
		);
		expect(retries).toBeLessThan(400);
		expect(s.segments.logShardsUsed).toBeGreaterThan(2);
		// A publish that timed out can still commit later, so a retry can add a copy with a new message ID.
		expect(s.subscriptions.a.unique).toBeGreaterThanOrEqual(40);
		expect(s.subscriptions.a.unique).toBeLessThanOrEqual(40 + retries);
	});

	it("never has more consumer calls in flight than the cap, over many shards", async () => {
		const topic = newTopic();
		await ok("PUT", `/v1/topics/${topic}`, { n0: 8 });
		await ok("PUT", `/v1/topics/${topic}/subscriptions/slow`, { cap: 3, k: 2, consumer: { delayMs: 30 } });
		await publishMany(topic, 400, 1);
		const s = await waitFor(
			() => stats(topic),
			(s) => s.subscriptions.slow?.unique === 400,
			40_000,
		);
		expect(s.subscriptions.slow.unique).toBe(400);
		expect(s.subscriptions.slow.maxInFlight).toBeLessThanOrEqual(3);
		expect(s.subscriptions.slow.maxInFlight).toBeGreaterThan(1);
	});

	it("rotates the slots, so that no shard waits for the load to end when shards are more than slots", async () => {
		const topic = newTopic();
		await ok("PUT", `/v1/topics/${topic}`, { n0: 2 });
		await ok("PUT", `/v1/topics/${topic}/subscriptions/a`, { cap: 1, k: 1, consumer: { delayMs: 100 } });
		// Both shards get messages for 5 s, and one slot can carry all of them.
		const end = Date.now() + 5_000;
		let published = 0;
		while (Date.now() < end) {
			await publishMany(topic, 2, 2);
			published += 2;
			await new Promise((r) => setTimeout(r, 20));
		}
		const s = await waitFor(
			() => stats(topic),
			(s) => s.subscriptions.a?.unique === published,
		);
		expect(s.subscriptions.a.unique).toBe(published);
		expect(s.subscriptions.a.maxInFlight).toBe(1);
		// A shard with no slot gets the slot back after one call of the other shard, not after the load.
		expect(s.subscriptions.a.latencyMs.max).toBeLessThan(2_000);
	});

	it("loses no message when a subscription shard restarts during delivery", async () => {
		const topic = newTopic();
		await ok("PUT", `/v1/topics/${topic}`, { n0: 1 });
		await ok("PUT", `/v1/topics/${topic}/subscriptions/a`, { cap: 1, k: 1, consumer: { delayMs: 300 } });
		await publishMany(topic, 300, 10);
		const before = await waitFor(
			() => stats(topic),
			(s) => (s.subscriptions.a?.unique ?? 0) > 0,
		);
		expect(before.subscriptions.a.unique).toBeLessThan(300);
		const shard = env.SUB_SHARD_DO.getByName(`sub/${topic}/a/local/0`);
		await runInDurableObject(shard, (_instance, state) => state.abort("test restart")).catch(() => {});
		// A call through a new stub starts the shard again from its checkpoint.
		const restarted = await env.SUB_SHARD_DO.getByName(`sub/${topic}/a/local/0`).inspect();
		expect(restarted.reader).toBeDefined();
		const s = await waitFor(
			() => stats(topic),
			(s) => s.subscriptions.a?.unique === 300,
			40_000,
		);
		expect(s.subscriptions.a.unique).toBe(300);
	});

	it("retries failed messages and moves them to the dead-letter topic after maxAttempts", async () => {
		const topic = newTopic();
		const dlq = `${topic}-dlq`;
		await ok("PUT", `/v1/topics/${dlq}`, { n0: 1 });
		await ok("PUT", `/v1/topics/${dlq}/subscriptions/dead`, { type: "pull" });
		await ok("PUT", `/v1/topics/${topic}`, { n0: 1 });
		await ok("PUT", `/v1/topics/${topic}/subscriptions/failing`, { maxAttempts: 3, deadLetterTopic: dlq, consumer: { failRate: 1 } });
		const [id] = await publishMany(topic, 1, 1);
		const pulled = await waitFor(
			() => ok<Pulled>("POST", `/v1/topics/${dlq}/subscriptions/dead/pull`, { maxMessages: 10, waitMs: 1_000 }),
			(r) => r.receivedMessages.length > 0,
		);
		expect(pulled.receivedMessages[0]!.message.data).toBe("m0");
		const s = await stats(topic);
		// Three attempts, then the dead-letter topic.
		expect(s.subscriptions.failing.delivered).toBe(3);
		expect(s.subscriptions.failing.unique).toBe(1);
		expect(id).toBeTruthy();
	});
});

describe("pull delivery", () => {
	it("pulls, acks, and gives an unacked message again after its deadline", async () => {
		const topic = newTopic();
		await ok("PUT", `/v1/topics/${topic}`, { n0: 4 });
		await ok("PUT", `/v1/topics/${topic}/subscriptions/p`, { type: "pull", ackDeadlineS: 1 });
		const ids = await publishMany(topic, 30, 3);
		const got = new Map<string, number>();
		let first: Pulled["receivedMessages"][number] | undefined;
		await waitFor(
			async () => {
				const r = await ok<Pulled>("POST", `/v1/topics/${topic}/subscriptions/p/pull`, { maxMessages: 10, waitMs: 500 });
				for (const m of r.receivedMessages) {
					got.set(m.message.id, m.deliveryAttempt);
					// Keep the first message unacked, so its lease expires.
					if (!first) first = m;
					else if (m.message.id !== first.message.id)
						await ok("POST", `/v1/topics/${topic}/subscriptions/p/acknowledge`, { ackIds: [m.ackId] });
				}
				return got.size;
			},
			(n) => n === 30,
		);
		expect([...got.keys()].sort()).toEqual([...ids].sort());
		const again = await waitFor(
			() => ok<Pulled>("POST", `/v1/topics/${topic}/subscriptions/p/pull`, { maxMessages: 10, waitMs: 2_000 }),
			(r) => r.receivedMessages.length > 0,
		);
		expect(again.receivedMessages.map((m) => m.message.id)).toEqual([first!.message.id]);
		expect(again.receivedMessages[0]!.deliveryAttempt).toBeGreaterThanOrEqual(2);
		// A forged ack ID is refused.
		const bad = await ok<{ acked: number }>("POST", `/v1/topics/${topic}/subscriptions/p/acknowledge`, {
			ackIds: [first!.ackId.slice(0, -2) + "xx"],
		});
		expect(bad.acked).toBe(0);
	});

	it("a pull server gives back the messages that it did not hand out, before their ack deadline", async () => {
		const topic = newTopic();
		await ok("PUT", `/v1/topics/${topic}`, { n0: 2 });
		await ok("PUT", `/v1/topics/${topic}/subscriptions/p`, { type: "pull", ackDeadlineS: 60 });
		const ids = await publishMany(topic, 60, 3);
		const got = new Set<string>();
		const start = Date.now();
		// Small pulls. A pull server leases chunks of 100, so the other pull server gets messages only after
		// the first one gives back what it did not hand out.
		await waitFor(
			async () => {
				const r = await ok<Pulled>("POST", `/v1/topics/${topic}/subscriptions/p/pull`, { maxMessages: 5, waitMs: 500 });
				for (const m of r.receivedMessages) got.add(m.message.id);
				if (r.receivedMessages.length > 0)
					await ok("POST", `/v1/topics/${topic}/subscriptions/p/acknowledge`, { ackIds: r.receivedMessages.map((m) => m.ackId) });
				return got.size;
			},
			(n) => n === 60,
			15_000,
		);
		expect([...got].sort()).toEqual([...ids].sort());
		expect(Date.now() - start).toBeLessThan(15_000);
	});

	it("a waiting pull gets a message that is published during the wait", async () => {
		const topic = newTopic();
		await ok("PUT", `/v1/topics/${topic}`, { n0: 4 });
		await ok("PUT", `/v1/topics/${topic}/subscriptions/p`, { type: "pull" });
		// The first publish starts the shards. Drain it.
		await publishMany(topic, 1, 1);
		await waitFor(
			() => ok<Pulled>("POST", `/v1/topics/${topic}/subscriptions/p/pull`, { maxMessages: 10, waitMs: 500 }),
			(r) => r.receivedMessages.length > 0,
		);
		await new Promise((r) => setTimeout(r, 3_500));
		const start = Date.now();
		const waiting = ok<Pulled>("POST", `/v1/topics/${topic}/subscriptions/p/pull`, { maxMessages: 10, waitMs: 5_000 });
		await new Promise((r) => setTimeout(r, 300));
		await ok("POST", `/v1/topics/${topic}/publish`, { messages: [{ data: "late" }] });
		const r = await waiting;
		expect(r.receivedMessages.map((m) => m.message.data)).toEqual(["late"]);
		expect(Date.now() - start).toBeLessThan(2_000);
	});
});

describe("delays, rotation, and seals", () => {
	it("delivers a delayed message no earlier than its due time", async () => {
		const topic = newTopic();
		await ok("PUT", `/v1/topics/${topic}`, { n0: 2 });
		await ok("PUT", `/v1/topics/${topic}/subscriptions/p`, { type: "pull" });
		const start = Date.now();
		await ok("POST", `/v1/topics/${topic}/publish`, { messages: [{ data: "later", delaySeconds: 3 }, { data: "now" }] });
		const first = await waitFor(
			() => ok<Pulled>("POST", `/v1/topics/${topic}/subscriptions/p/pull`, { maxMessages: 10, waitMs: 500 }),
			(r) => r.receivedMessages.length > 0,
		);
		expect(first.receivedMessages.map((m) => m.message.data)).toEqual(["now"]);
		const later = await waitFor(
			() => ok<Pulled>("POST", `/v1/topics/${topic}/subscriptions/p/pull`, { maxMessages: 10, waitMs: 1_000 }),
			(r) => r.receivedMessages.length > 0,
		);
		expect(later.receivedMessages.map((m) => m.message.data)).toEqual(["later"]);
		expect(Date.now() - start).toBeGreaterThanOrEqual(3_000);
	});

	it("drops a rotated block table when every subscription has acked it, and keeps it with retainAcked", async () => {
		for (const retainAcked of [false, true]) {
			const topic = newTopic();
			await ok("PUT", `/v1/topics/${topic}`, { n0: 1, rotateMs: 500, retainAcked });
			await ok("PUT", `/v1/topics/${topic}/subscriptions/a`, {});
			await ok("PUT", `/v1/topics/${topic}/subscriptions/b`, { type: "pull" });
			await publishMany(topic, 20, 5);
			// Subscription a acks by push. Subscription b keeps its messages unacked for a while.
			await waitFor(
				() => stats(topic),
				(s) => s.subscriptions.a?.unique === 20,
			);
			const segment = env.LOG_SEGMENT_DO.getByName(`log/${topic}/local/0/0`);
			const block0 = () => segment.readBlock({ topic, region: "local", index: 0, epoch: 0 }, 0);
			// The idle segment rotates, but b did not ack, so the table stays.
			await new Promise((r) => setTimeout(r, 1_500));
			expect(await block0()).toBeDefined();
			const pulled = new Set<string>();
			await waitFor(
				async () => {
					const r = await ok<Pulled>("POST", `/v1/topics/${topic}/subscriptions/b/pull`, { maxMessages: 20, waitMs: 500 });
					for (const m of r.receivedMessages) pulled.add(m.message.id);
					if (r.receivedMessages.length > 0)
						await ok("POST", `/v1/topics/${topic}/subscriptions/b/acknowledge`, { ackIds: r.receivedMessages.map((m) => m.ackId) });
					return pulled.size;
				},
				(n) => n === 20,
			);
			const dropped = await waitFor(
				() => block0(),
				(b) => b === undefined,
				retainAcked ? 3_000 : 20_000,
			);
			expect(dropped === undefined).toBe(!retainAcked);
			if (!retainAcked) {
				const s = await waitFor(
					() => stats(topic),
					(s) => s.segments.tablesDropped > 0,
				);
				expect(s.segments.tablesDropped).toBeGreaterThan(0);
			}
		}
	});

	it("seals a full segment, hands off to the next epoch, and drops the sealed tables after the acks", async () => {
		const topic = newTopic();
		// Each block is about 400 bytes, so a segment seals after a few commits.
		await ok("PUT", `/v1/topics/${topic}`, { n0: 1, sealBytes: 1_000, rotateMs: 500 });
		await ok("PUT", `/v1/topics/${topic}/subscriptions/a`, {});
		const ids = await publishMany(topic, 60, 5);
		expect(new Set(ids).size).toBe(60);
		const s = await waitFor(
			() => stats(topic),
			(s) => s.subscriptions.a?.unique === 60 && s.segments.seals > 1,
		);
		expect(s.subscriptions.a.unique).toBe(60);
		expect(s.segments.seals).toBeGreaterThan(1);
		const anchor = env.LOG_SEGMENT_DO.getByName(`log/${topic}/local/0/0`);
		expect(await anchor.openEpoch()).toBeGreaterThan(1);
		// The first epoch is sealed and acked: its tables drop, and its state row stays.
		const dropped = await waitFor(
			() => anchor.readBlock({ topic, region: "local", index: 0, epoch: 0 }, 0),
			(b) => b === undefined,
		);
		expect(dropped).toBeUndefined();
	});
});
