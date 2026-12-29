#!/usr/bin/env node
/**
 * Local benchmark of the Pub/Sub example. It starts `wrangler dev` with empty storage, creates a topic
 * and its subscriptions, publishes for a fixed time, waits until every subscription got every message,
 * and prints the results.
 *
 * Usage: node bench/bench.mjs [--duration 10] [--concurrency 32] [--batch 1] [--sizes 1kb|mix]
 *        [--push 1] [--pull 0] [--pullers 4] [--n0 8] [--overload-rps 600] [--cap 200] [--consumer-delay 0]
 *        [--url http://127.0.0.1:8799] [--no-spawn] [--persist-dir /tmp] [--inspector-port 9230] [--json out.json]
 *
 * `--sizes mix` sends 99% messages of 1 KB and 1% of 100 KB: a 2 KB average, with 100 KB at p99.
 *
 * Locally, workerd runs every Worker and every Durable Object in one process, with no replication and no
 * network. So the numbers show the CPU cost of the design and its batching, not production latency.
 */
import { spawn, execSync, execFileSync } from "node:child_process";
import { appendFileSync, readFileSync, writeFileSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { basename, join, dirname } from "node:path";
import { fileURLToPath } from "node:url";

const args = Object.fromEntries(
	process.argv.slice(2).reduce((acc, a, i, all) => {
		if (a.startsWith("--")) acc.push([a.slice(2), all[i + 1] && !all[i + 1].startsWith("--") ? all[i + 1] : "true"]);
		return acc;
	}, []),
);
const opt = {
	duration: Number(args.duration ?? 10),
	concurrency: Number(args.concurrency ?? 32),
	batch: Number(args.batch ?? 1),
	sizes: args.sizes ?? "1kb",
	push: Number(args.push ?? 1),
	pull: Number(args.pull ?? 0),
	pullers: Number(args.pullers ?? 4),
	n0: Number(args.n0 ?? 8),
	overloadRps: Number(args["overload-rps"] ?? 600),
	cap: Number(args.cap ?? 200),
	consumerDelay: Number(args["consumer-delay"] ?? 0),
	url: args.url ?? "http://127.0.0.1:8799",
	persistDir: args["persist-dir"] ?? tmpdir(),
	inspectorPort: args["inspector-port"],
	spawn: args["no-spawn"] === undefined,
	json: args.json,
};

const KB = "x".repeat(1024);
const BIG = "y".repeat(100 * 1024);
const messageData = () => (opt.sizes === "mix" && Math.random() < 0.01 ? BIG : KB);

const pct = (sorted, p) => (sorted.length ? sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * p))] : null);
const summary = (values) => {
	const s = [...values].sort((a, b) => a - b);
	return { p50: pct(s, 0.5), p90: pct(s, 0.9), p99: pct(s, 0.99), max: s[s.length - 1] ?? null };
};

const serverPublishMs = [];

async function api(method, path, body) {
	const res = await fetch(`${opt.url}${path}`, {
		method,
		headers: { "content-type": "application/json" },
		body: body === undefined ? undefined : JSON.stringify(body),
		signal: AbortSignal.timeout(30_000),
	});
	const text = await res.text();
	const timing = res.headers.get("server-timing")?.match(/publish;dur=([\d.]+)/);
	if (timing) serverPublishMs.push(Number(timing[1]));
	if (!res.ok) throw new Error(`${method} ${path}: ${res.status} ${text}`);
	return JSON.parse(text);
}

/**
 * The CPU seconds of each workerd process, from /proc. Linux only. `wrangler dev` runs two: the dev proxy
 * in front, and the runtime of the Worker and its Durable Objects.
 */
function workerdCpuSeconds() {
	try {
		const pids = execSync("pgrep -x workerd").toString().trim().split("\n").filter(Boolean);
		return Object.fromEntries(
			pids.map((pid) => {
				const fields = readFileSync(`/proc/${pid}/stat`, "utf8").split(") ")[1].split(" ");
				return [pid, (Number(fields[11]) + Number(fields[12])) / 100];
			}),
		);
	} catch {
		return null;
	}
}

/** The largest resident memory of any workerd process, in MB. */
function workerdMaxRssMb() {
	try {
		const pids = execSync("pgrep -x workerd").toString().trim().split("\n").filter(Boolean);
		return Math.max(...pids.map((pid) => Number(readFileSync(`/proc/${pid}/status`, "utf8").match(/VmRSS:\s+(\d+)/)[1]) / 1024));
	} catch {
		return null;
	}
}

/** CPU µs per message of each workerd process, the busiest first. */
function cpuPerMessage(before, after, messages, seconds) {
	if (!before || !after) return null;
	return Object.keys(after)
		.map((pid) => (after[pid] ?? 0) - (before[pid] ?? 0))
		.sort((a, b) => b - a)
		.map((s) => ({ microsPerMessage: Math.round((s * 1e6) / messages), coresBusy: Math.round((s / seconds) * 100) / 100 }));
}

async function startWrangler() {
	const port = new URL(opt.url).port;
	const cwd = join(dirname(fileURLToPath(import.meta.url)), "..");
	const persist = mkdtempSync(join(opt.persistDir, "pubsub-bench-"));
	const inspector = opt.inspectorPort ? ["--inspector-port", opt.inspectorPort] : [];
	const child = spawn(
		"pnpm",
		["exec", "wrangler", "dev", "--port", port, "--ip", "127.0.0.1", "--persist-to", persist, "--log-level", "warn", ...inspector],
		{
			cwd,
			stdio: ["ignore", "pipe", "pipe"],
			detached: true,
		},
	);
	let log = "";
	const logFile = join(tmpdir(), `${basename(persist)}.log`);
	console.error(`wrangler dev log: ${logFile}`);
	const append = (d) => {
		log += d;
		appendFileSync(logFile, d);
	};
	child.stdout.on("data", append);
	child.stderr.on("data", append);
	const end = Date.now() + 60_000;
	while (Date.now() < end) {
		try {
			const res = await fetch(`${opt.url}/v1/topics/none/stats`);
			if (res.status < 500) return { child, persist };
		} catch {}
		await new Promise((r) => setTimeout(r, 300));
	}
	stopWrangler({ child, persist });
	throw new Error(`wrangler dev did not start:\n${log}`);
}

/** Stops `wrangler dev` and every process it started, and deletes its storage. */
function stopWrangler({ child, persist }) {
	try {
		process.kill(-child.pid, "SIGKILL");
	} catch {}
	try {
		// wrangler starts workerd in another process group, so find it by the storage path on its command line.
		execFileSync("pkill", ["-9", "-f", persist]);
	} catch {}
	rmSync(persist, { recursive: true, force: true });
}

async function main() {
	const server = opt.spawn ? await startWrangler() : undefined;
	process.on("SIGINT", () => {
		if (server) stopWrangler(server);
		process.exit(130);
	});
	try {
		const topic = `bench${Date.now().toString(36)}`;
		await api("PUT", `/v1/topics/${topic}`, { n0: opt.n0, overloadRps: opt.overloadRps });
		const push = Array.from({ length: opt.push }, (_, i) => `push${i}`);
		const pull = Array.from({ length: opt.pull }, (_, i) => `pull${i}`);
		for (const s of push)
			await api("PUT", `/v1/topics/${topic}/subscriptions/${s}`, { cap: opt.cap, k: 2, consumer: { delayMs: opt.consumerDelay } });
		for (const s of pull) await api("PUT", `/v1/topics/${topic}/subscriptions/${s}`, { type: "pull", ackDeadlineS: 60 });

		// Warm up: one publish starts the root shards.
		await api("POST", `/v1/topics/${topic}/publish`, { messages: [{ data: "warmup" }] });
		let published = 1;
		let publishedBytes = 0;
		let failed = 0;
		const pubLatency = [];
		const pullLatency = Object.fromEntries(pull.map((s) => [s, []]));
		const pulledIds = Object.fromEntries(pull.map((s) => [s, new Set()]));
		let stopPullers = false;
		const pullCalls = { calls: 0, empty: 0, errors: 0, lastError: undefined, messages: 0, ms: [] };

		const pullers = pull.flatMap((s) =>
			Array.from({ length: opt.pullers }, async () => {
				while (!stopPullers) {
					try {
						const started = performance.now();
						const r = await api("POST", `/v1/topics/${topic}/subscriptions/${s}/pull`, { maxMessages: 100, waitMs: 1_000 });
						const now = Date.now();
						pullCalls.calls++;
						pullCalls.ms.push(performance.now() - started);
						pullCalls.messages += r.receivedMessages.length;
						if (r.receivedMessages.length === 0) pullCalls.empty++;
						for (const m of r.receivedMessages) {
							pullLatency[s].push(now - m.message.publishTime);
							pulledIds[s].add(m.message.id);
						}
						if (r.receivedMessages.length > 0)
							await api("POST", `/v1/topics/${topic}/subscriptions/${s}/acknowledge`, { ackIds: r.receivedMessages.map((m) => m.ackId) });
					} catch (e) {
						pullCalls.errors++;
						pullCalls.lastError = String(e).slice(0, 300);
						await new Promise((r) => setTimeout(r, 100));
					}
				}
			}),
		);

		let peakRssMb = 0;
		const rssTimer = setInterval(() => (peakRssMb = Math.max(peakRssMb, workerdMaxRssMb() ?? 0)), 500);
		const cpu0 = workerdCpuSeconds();
		const t0 = Date.now();
		const deadline = t0 + opt.duration * 1_000;
		await Promise.all(
			Array.from({ length: opt.concurrency }, async () => {
				while (Date.now() < deadline) {
					const messages = Array.from({ length: opt.batch }, () => ({ data: messageData() }));
					const start = performance.now();
					try {
						await api("POST", `/v1/topics/${topic}/publish`, { messages });
						pubLatency.push(performance.now() - start);
						published += messages.length;
						publishedBytes += messages.reduce((s, m) => s + m.data.length, 0);
					} catch {
						failed++;
					}
				}
			}),
		);
		const publishSeconds = (Date.now() - t0) / 1_000;

		// Wait until every subscription has every message.
		let stats;
		const waitEnd = Date.now() + 120_000;
		for (;;) {
			stats = await api("GET", `/v1/topics/${topic}/stats`);
			const pushDone = push.every((s) => (stats.subscriptions[s]?.unique ?? 0) >= published);
			const pullDone = pull.every((s) => pulledIds[s].size >= published);
			if ((pushDone && pullDone) || Date.now() > waitEnd) break;
			await new Promise((r) => setTimeout(r, 250));
		}
		const drainSeconds = (Date.now() - t0) / 1_000;
		const cpu1 = workerdCpuSeconds();
		clearInterval(rssTimer);
		stopPullers = true;
		await Promise.all(pullers);
		await new Promise((r) => setTimeout(r, 1_200));
		stats = await api("GET", `/v1/topics/${topic}/stats`);

		const result = {
			options: opt,
			publish: {
				messages: published,
				failedCalls: failed,
				messagesPerSecond: Math.round(published / publishSeconds),
				mbPerSecond: Math.round((publishedBytes / publishSeconds / 1e6) * 10) / 10,
				serverLatencyMs: summary(serverPublishMs),
				callLatencyMs: Object.fromEntries(
					Object.entries(summary(pubLatency)).map(([k, v]) => [k, v === null ? null : Math.round(v * 10) / 10]),
				),
			},
			log: stats.segments,
			elastic: stats.elastic,
			push: Object.fromEntries(push.map((s) => [s, stats.subscriptions[s]])),
			pull: Object.fromEntries(pull.map((s) => [s, { unique: pulledIds[s].size, latencyMs: summary(pullLatency[s]) }])),
			pullCalls: pull.length
				? {
						calls: pullCalls.calls,
						empty: pullCalls.empty,
						errors: pullCalls.errors,
						lastError: pullCalls.lastError,
						messagesPerCall: Math.round(pullCalls.messages / Math.max(1, pullCalls.calls)),
						callMs: summary(pullCalls.ms),
					}
				: undefined,
			drainSeconds,
			workerdCpu: cpuPerMessage(cpu0, cpu1, published, drainSeconds),
			workerdPeakRssMb: Math.round(peakRssMb),
		};
		console.log(JSON.stringify(result, null, 2));
		if (opt.json) writeFileSync(opt.json, JSON.stringify(result, null, 2));
	} finally {
		if (server) stopWrangler(server);
	}
}

main().catch((err) => {
	console.error(err);
	process.exit(1);
});
