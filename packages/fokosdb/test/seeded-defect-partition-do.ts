/**
 * A `ControlledPartitionDO` with one defect, which the name of the table selects: a partition of the table
 * `defect-joined-read.<uuid>` has the defect `joined-read`. The name of each partition of a table contains
 * the table name, so every partition of the table has the defect, and a test makes no setup call.
 *
 * Each defect proves that one check of the property-based suites can fail. Do not use this class for a
 * different test. A table of this class with a name that selects no defect behaves as `ControlledPartitionDO`.
 */
import { ControlledPartitionDO, type TxRequest } from "./controlled-partition-do.js";
import type { FokosDBRouteContext } from "../src/protocol/fokosdb/policy.js";

/**
 * - `joined-read`: `apiGetItem` holds its answer until a second caller reads the same key, and gives
 *   both callers that answer. A write that completes between the two calls is missing from the second one.
 * - `dirty-read`: `txReadForTransaction` does not report the lock of a transaction that writes an item, so
 *   `transactGetItems` can return a part of that transaction.
 * - `lost-cancel`: `txCancel` does its work, and then always answers an error. The locks are gone, but the
 *   coordinator never gets an answer, so the transaction stays `CANCELLING`.
 */
export type SeededDefect = "joined-read" | "dirty-read" | "lost-cancel";

/** The name of a new table, whose partitions have `defect`. With `none`, they have no defect. */
export function seededDefectTableName(defect: SeededDefect | "none"): string {
	return `defect-${defect}.${crypto.randomUUID()}`;
}

export class SeededDefectPartitionDO extends ControlledPartitionDO {
	/** The first read of each key that waits for a second one. */
	#heldReads = new Map<string, { answer: ReturnType<ControlledPartitionDO["apiGetItem"]>; release: () => void }>();

	#has(defect: SeededDefect): boolean {
		return this.ctx.id.name!.includes(`defect-${defect}.`);
	}

	override async apiGetItem(ctx: FokosDBRouteContext, req: TxRequest<"apiGetItem">) {
		if (!this.#has("joined-read")) {
			return await super.apiGetItem(ctx, req);
		}
		const key = `${req.hashKey.toHex()}:${req.sortKey.toHex()}`;
		const held = this.#heldReads.get(key);
		if (held) {
			this.#heldReads.delete(key);
			held.release();
			return await held.answer;
		}
		const { promise: joined, resolve: release } = Promise.withResolvers<void>();
		const answer = super.apiGetItem(ctx, req);
		this.#heldReads.set(key, { answer, release });
		await joined;
		return await answer;
	}

	override async txReadForTransaction(ctx: FokosDBRouteContext, req: TxRequest<"txReadForTransaction">) {
		const response = await super.txReadForTransaction(ctx, req);
		if (!this.#has("dirty-read")) {
			return response;
		}
		const items = response.value.items.map((item) => ({ ...item, hasPendingWrite: false }));
		return { ...response, value: { ...response.value, items } };
	}

	override async txCancel(ctx: FokosDBRouteContext, req: TxRequest<"txCancel">) {
		const response = await super.txCancel(ctx, req);
		if (this.#has("lost-cancel")) {
			throw new Error("the answer of the cancel is lost");
		}
		return response;
	}
}
