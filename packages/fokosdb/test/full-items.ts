import type { ProjectedWireRow } from "../src/shared/expression/projection.js";
import type { QueryWireItem } from "../src/shared/partition/partition-store.js";

/** One item of a query or scan answer as a full item. It fails for a projected row or no item. */
export function fullItem(item: QueryWireItem | ProjectedWireRow | null): QueryWireItem {
	if (item === null || Array.isArray(item)) {
		throw new Error(`expected a full item, got ${item === null ? "null" : "a projected row"}`);
	}
	return item;
}

/** The items of a query or scan answer as full items. It fails when an item is a projected row. */
export function fullItems(items: ReadonlyArray<QueryWireItem | ProjectedWireRow>): QueryWireItem[] {
	return items.map(fullItem);
}
