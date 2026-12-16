/**
 * The custom operations of the test partition classes `CustomPartitionDO` and `ControlledPartitionDO`.
 *
 * `script` and `readScript` run a list of local API calls in one handler call, so a test states the
 * calls in its request. A step with `catch` records its error and the script goes on. A step without
 * `catch` lets its error end the handler.
 */
import type { FokosCustomOperationContext, FokosCustomOperations, FokosLocalItemsReader } from "../src/shared/custom-operation-types.js";
import type { HashKey, SortKey } from "../src/protocol/fokosdb/items.js";

export type ScriptStep = {
	op: "getItem" | "batchGetItems" | "queryItems" | "putItem" | "deleteItem" | "updateItem" | "batchWriteItems" | "owns" | "ownedSortKeyEnd";
	args: unknown;
	catch?: boolean;
};

export type ScriptStepResult = { ok: unknown } | { error: { code?: string; message: string } };

export type ScriptRequest = { steps: ScriptStep[]; throwAfter?: string };
export type ScriptResponse = { results: ScriptStepResult[]; routeKey: { hashKey: HashKey; sortKey?: SortKey } };

export type TestCustomOps = {
	script: { req: ScriptRequest; res: ScriptResponse };
	readScript: { req: ScriptRequest; res: ScriptResponse };
	/** Puts the item, and then awaits: a handler that is not synchronous. */
	asyncPut: { req: { hashKey: string; data: string }; res: null };
	/** The counter of the route key at the sort key `counter`. */
	increment: { req: { by: number }; res: { value: number } };
};

type Counter = { value: number };

function runScript(req: ScriptRequest, opCtx: FokosCustomOperationContext<FokosLocalItemsReader>): ScriptResponse {
	const results: ScriptStepResult[] = [];
	for (const step of req.steps) {
		try {
			const call =
				step.op === "owns" || step.op === "ownedSortKeyEnd"
					? opCtx[step.op]
					: (opCtx.local as unknown as Record<string, (args: unknown) => unknown>)[step.op];
			results.push({ ok: call(step.args as never) });
		} catch (e) {
			if (!step.catch) {
				throw e;
			}
			results.push({ error: { code: (e as { code?: string }).code, message: String((e as Error).message) } });
		}
	}
	if (req.throwAfter !== undefined) {
		throw new Error(req.throwAfter);
	}
	return { results, routeKey: opCtx.routeKey };
}

export function testCustomOperations(): FokosCustomOperations<TestCustomOps> {
	return {
		script: { readOnly: false, handle: (req, opCtx) => runScript(req, opCtx) },
		readScript: { readOnly: true, handle: (req, opCtx) => runScript(req, opCtx) },
		asyncPut: {
			readOnly: false,
			handle: ((req: { hashKey: string; data: string }, opCtx: FokosCustomOperationContext<{ putItem(o: unknown): unknown }>) => {
				opCtx.local.putItem({ hashKey: req.hashKey, data: req.data });
				return Promise.resolve(null);
			}) as never,
		},
		increment: {
			readOnly: false,
			handle: (req, opCtx) => {
				// The counter is the item of the route key, so the scope of the call always holds it.
				const { item } = opCtx.local.getItem<Counter>(opCtx.routeKey);
				const value = (item?.kind === "json" ? item.data.value : 0) + req.by;
				opCtx.local.putItem({ ...opCtx.routeKey, data: { value } });
				return { value };
			},
		},
	};
}
