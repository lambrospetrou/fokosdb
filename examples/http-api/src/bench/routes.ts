import { Hono } from "hono";
import { HTTPException } from "hono/http-exception";
import { stream } from "hono/streaming";
import * as v from "valibot";
import type { AppEnv } from "../shared.js";
import { runRepartitionBench } from "./repartition.js";

const RepartitionBodySchema = v.object({
	sizeMb: v.pipe(v.number(), v.integer(), v.minValue(1), v.maxValue(4_000)),
	/** The copy methods to run, one after the other. */
	copies: v.optional(v.pipe(v.array(v.picklist(["pages", "snapshot"])), v.minLength(1)), ["pages", "snapshot"]),
	itemBytes: v.optional(v.pipe(v.number(), v.integer(), v.minValue(1_000), v.maxValue(1_000_000)), 950_000),
	hashSplitN: v.optional(v.pipe(v.number(), v.integer(), v.minValue(2), v.maxValue(16)), 4),
});

export const benchRoutes = new Hono<AppEnv>();

// A run takes minutes, so the response is a stream with one JSON object for each line. A connection with
// no data for a long time can close, and the Worker then stops the run.
benchRoutes.post("/repartition", async (c) => {
	const parsed = v.safeParse(RepartitionBodySchema, await c.req.json().catch(() => undefined));
	if (!parsed.success) {
		throw new HTTPException(400, { message: JSON.stringify({ error: "Validation failed", issues: v.flatten(parsed.issues) }) });
	}
	const { copies, ...options } = parsed.output;
	c.header("content-type", "application/x-ndjson");
	return stream(c, async (out) => {
		const log = async (event: object) => await out.write(`${JSON.stringify(event)}\n`);
		for (const copy of copies) {
			const heartbeat = setInterval(() => void log({ event: "running", copy }), 10_000);
			try {
				await log({ event: "result", ...options, ...(await runRepartitionBench(c.env, copy, options, log)) });
			} catch (error) {
				console.error({ message: "the repartition bench failed", copy, error: String(error), errorProps: error });
				await log({ event: "error", copy, error: String(error) });
			} finally {
				clearInterval(heartbeat);
			}
		}
	});
});
