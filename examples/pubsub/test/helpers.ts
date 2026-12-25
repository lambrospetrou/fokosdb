import { exports } from "cloudflare:workers";
import { expect } from "vitest";

export async function call<T = any>(method: string, path: string, body?: unknown): Promise<{ status: number; body: T }> {
	const res = await exports.default.fetch(`https://pubsub.test${path}`, {
		method,
		headers: { "content-type": "application/json" },
		body: body === undefined ? undefined : JSON.stringify(body),
	});
	return { status: res.status, body: (await res.json()) as T };
}

export async function ok<T = any>(method: string, path: string, body?: unknown): Promise<T> {
	const res = await call<T>(method, path, body);
	expect(res.status, JSON.stringify(res.body)).toBe(200);
	return res.body;
}

export const newTopic = () => `t${crypto.randomUUID().slice(0, 8)}`;

export async function publishMany(topic: string, count: number, batch = 10, extra: Record<string, unknown> = {}): Promise<string[]> {
	const ids: string[] = [];
	for (let i = 0; i < count; i += batch) {
		const messages = Array.from({ length: Math.min(batch, count - i) }, (_, j) => ({ data: `m${i + j}`, ...extra }));
		const res = await ok<{ messageIds: string[] }>("POST", `/v1/topics/${topic}/publish`, { messages });
		ids.push(...res.messageIds);
	}
	return ids;
}

export async function stats(topic: string): Promise<any> {
	return await ok("GET", `/v1/topics/${topic}/stats`);
}

export async function waitFor<T>(fn: () => Promise<T>, done: (v: T) => boolean, timeoutMs = 20_000): Promise<T> {
	const end = Date.now() + timeoutMs;
	for (;;) {
		const v = await fn();
		if (done(v) || Date.now() > end) return v;
		await new Promise((r) => setTimeout(r, 100));
	}
}
