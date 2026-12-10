import { Hono } from "hono";
import { HTTPException } from "hono/http-exception";
import * as v from "valibot";
import { makeFokosDB, type AppEnv } from "../shared.js";

const IncrementBodySchema = v.object({ by: v.pipe(v.number(), v.integer()) });

export const counterRoutes = new Hono<AppEnv>();

// One call to the partition that owns the counter. A read and a put from the Worker would need two
// calls, and a condition to stop a lost update.
counterRoutes.post("/:tableName/:name/increment", async (c) => {
	const parsed = v.safeParse(IncrementBodySchema, await c.req.json().catch(() => undefined));
	if (!parsed.success) {
		throw new HTTPException(400, { message: "the body must be { by: integer }" });
	}
	const db = makeFokosDB(c.env, c.req.param("tableName"));
	const { value, meta } = await db.callPartition({
		operation: "incrementCounter",
		hashKey: `counter#${c.req.param("name")}`,
		request: { by: parsed.output.by },
	});
	c.set("dbItemMeta", meta);
	return c.json(value);
});

counterRoutes.get("/:tableName/:name", async (c) => {
	const db = makeFokosDB(c.env, c.req.param("tableName"));
	const { value, meta } = await db.callPartition({ operation: "readCounter", hashKey: `counter#${c.req.param("name")}`, request: null });
	c.set("dbItemMeta", meta);
	return c.json(value);
});
