import { Hono } from "hono";
import { HTTPException } from "hono/http-exception";
import type { ContentfulStatusCode } from "hono/utils/http-status";
import { FokosConditionCheckError, FokosError, FokosTransactionCancelledError } from "fokosdb/client";
import {
	FokosDBAutoAdminDO,
	FokosDBMaterializationDO,
	FokosDBPartitionDO,
	FokosDBTransactionCoordinatorDO,
	type FokosTargetDefinition,
} from "fokosdb/server";
import { benchRoutes } from "./bench/routes.js";
import { counterOperations } from "./counters/operations.js";
import { counterRoutes } from "./counters/routes.js";
import { databasesRoutes } from "./databases/routes.js";
import { demo2Routes } from "./demo2/index.js";
import { helloRoutes } from "./hello/routes.js";
import { rpcRoutes } from "./rpc/routes.js";
import { serializeConditionFailedReason, serializeTransactWriteResults } from "./rpc/serialize.js";
import type { AppEnv } from "./shared.js";

// Wrangler resolves Durable Object bindings against this module, so the classes must be exported
// from the worker entry even though the implementations live in the library.
// Each binding uses a subclass of the FokosDB class. Thus hooks can be added to the subclass later,
// and the class name of the namespace does not change.
export class AppPartitionDO extends FokosDBPartitionDO {}
export class AppTransactionCoordinatorDO extends FokosDBTransactionCoordinatorDO {}
export class AppAutoAdminDO extends FokosDBAutoAdminDO {}
/** The GSI of the tables that set `captureChanges`. An item with no `gsiHashKey` in its data has no entry. */
export class AppMaterializationDO extends FokosDBMaterializationDO {
	protected override fokosTargets(): readonly FokosTargetDefinition[] {
		return [
			{
				kind: "gsi",
				targetId: "byGsiKey",
				hashKey: { ref: "data", path: "$.gsiHashKey" },
				sortKey: { ref: "data", path: "$.gsiSortKey" },
			},
		];
	}
}
export { FokosDBTopologyCache } from "fokosdb/server";
export { CounterPartitionDO, SearchPartitionDO } from "./demo2/index.js";

const api = new Hono<AppEnv>().basePath("/api");

let cachedValidTokens: Set<string> | null = null;

api.onError((err, c) => {
	if (err instanceof HTTPException) {
		return err.getResponse();
	}
	// Every error that FokosDB raises carries its category, its code, its error_id, an HTTP status hint,
	// and `retryable`: true when the cause can clear, so that a later attempt can succeed. The caller
	// decides if its request is safe to send again.
	if (FokosError.is(err)) {
		if (err.origin === "internal") {
			console.error({ message: "FokosDB internal error", error: String(err), errorProps: err });
		}
		return c.json(
			{
				error: err._tag,
				code: err.code,
				error_id: err.error_id,
				retryable: err.retryable,
				message: err.message,
				...(FokosTransactionCancelledError.is(err) ? { results: serializeTransactWriteResults(err.results) } : {}),
				...(FokosConditionCheckError.is(err) ? { reason: serializeConditionFailedReason(err.reason) } : {}),
			},
			err.httpStatusHint as ContentfulStatusCode,
		);
	}
	console.error({
		message: "Unexpected error in catch-all",
		error: String(err),
		errorProps: err,
	});
	return c.json({ error: "Internal Server Error" }, 500);
});

api.use(async (c, next) => {
	const token = c.req.header("x-fokos-secret-token");
	if (!token) {
		throw new HTTPException(401, { message: "Missing x-fokos-secret-token header" });
	}
	cachedValidTokens ??= new Set(
		c.env.FOKOS_API_TOKENS.split(",")
			.map((t) => t.trim())
			.filter(Boolean),
	);
	const validTokens = cachedValidTokens;
	if (!validTokens.has(token)) {
		throw new HTTPException(401, { message: "Invalid token" });
	}
	await next();
});

api.use(async (c, next) => {
	const start = Date.now();
	await next();
	const durationMs = Date.now() - start;
	c.header("Server-Timing", `worker;dur=${durationMs}`);
	console.log({
		message: `${c.req.method} ${c.req.path} - ${c.res.status}`,
		status: c.res.status,
		path: c.req.path,
		durationMs,
		dbItemMeta: c.get("dbItemMeta"),
	});
});

api.route("/hello", helloRoutes);
api.route("/databases", databasesRoutes);
api.route("/rpc", rpcRoutes);
api.route("/demo2", demo2Routes);
api.route("/counters", counterRoutes);
api.route("/bench", benchRoutes);

export default {
	async fetch(request, env, ctx): Promise<Response> {
		return api.fetch(request, env, ctx);
	},
} satisfies ExportedHandler<Env>;

// TESTING THE FokosDBPartitionDO override capabilities.

// The partition class of the tables of `makeFokosDB`. It adds the custom operations of the `/counters` routes.
export class CustomPartitionDO extends FokosDBPartitionDO {
	/**
	 * A repartition copies by Durable Object snapshot when each new partition gets at least 60 MiB and at least a
	 * quarter of the data. It copies by pages when it gets less, or when the Worker has no snapshots.
	 */
	protected override fokosRuntimeConfig() {
		return { ...super.fokosRuntimeConfig(), repartitionCopy: "auto" } as const;
	}

	protected fokosCustomOperations() {
		return counterOperations();
	}
}
