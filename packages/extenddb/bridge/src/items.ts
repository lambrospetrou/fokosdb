import type { FokosCustomOperations } from "fokosdb/server";
import { evaluate } from "./evaluator.js";

/** One write of an item. With no `item`, a program with no update deletes the item, and so does no program. */
export type WriteRequest = {
	/** The envelope of the new item, for a put. */
	item?: string;
	/** The envelope of the program: a condition, an update, or the two. */
	program?: string;
	returnOld: boolean;
	returnNew: boolean;
};

export type WriteResult =
	| { result: "done"; old: string | null; new: string | null }
	| { result: "condition_failed"; old: string | null }
	| { result: "invalid"; message: string };

export type ItemOps = { writeItem: { req: WriteRequest; res: WriteResult } };

/** Each item is a text item, because the bridge does not read the envelope. */
export function envelopeOf(item: { kind: string; data?: unknown } | undefined | null): string | null {
	if (!item) {
		return null;
	}
	if (item.kind !== "text") {
		throw new Error(`the item has the kind ${item.kind}, not text`);
	}
	return item.data as string;
}

export const itemOperations: FokosCustomOperations<ItemOps> = {
	writeItem: {
		readOnly: false,
		handle({ item, program, returnOld, returnNew }, { routeKey, local }) {
			const old = envelopeOf(local.getItem(routeKey).item);
			const evaluation = program === undefined ? { tag: "holds" as const } : evaluate(old, program);
			let written: string | null = null;
			switch (evaluation.tag) {
				case "condition_failed":
					return { result: "condition_failed", old };
				case "invalid":
					return { result: "invalid", message: evaluation.text };
				case "nothing":
					break;
				case "write":
					written = evaluation.text;
					break;
				case "holds":
					written = item ?? null;
					if (written === null && old !== null) {
						local.deleteItem(routeKey);
					}
			}
			if (written !== null) {
				local.putItem({ ...routeKey, data: written });
			}
			return { result: "done", old: returnOld ? old : null, new: returnNew ? written : null };
		},
	},
};
