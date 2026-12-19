/**
 * The test calls of `fokosInspect`: one page, every page of one list, and the self-check. A test reads
 * the protocol state of a partition or a coordinator through these, and never through a table.
 */
import type { FokosInspectRequest, FokosInspectResponse, FokosInspectTransaction } from "../src/protocol/fokosdb/inspect.js";
import type { KeyBytes } from "../src/protocol/sharding/keys.js";
import { FOKOS_PROTOCOL_LEVEL } from "../src/protocol/sharding/level.js";
import invariant from "../src/shared/invariant.js";

/** A stub of a class with `fokosInspect`: a partition or a coordinator, of any test namespace. */
type InspectableStub = DurableObjectStub;

type Inspectable = { fokosInspect(req: FokosInspectRequest): Promise<FokosInspectResponse> };

export type InspectQuery = Omit<FokosInspectRequest, "protocol">;

/** One page of `fokosInspect`. */
export async function inspect(stub: InspectableStub, req: InspectQuery): Promise<FokosInspectResponse> {
	return await (stub as unknown as Inspectable).fokosInspect({ protocol: FOKOS_PROTOCOL_LEVEL, ...req });
}

type ListSection = "items" | "locks" | "transactions";

/** Every entry of one list, from each page in turn. */
export async function inspectAll<S extends ListSection>(
	stub: InspectableStub,
	section: S,
	filters: Omit<InspectQuery, "what" | "cursor"> = {},
): Promise<NonNullable<FokosInspectResponse[S]>> {
	const all: unknown[] = [];
	let cursor: string | undefined;
	for (let page = 0; ; page++) {
		invariant(page < 10_000, "fokosInspect gave more than 10,000 pages");
		const res = await inspect(stub, { ...filters, what: [section], cursor });
		all.push(...(res[section] ?? []));
		cursor = res.cursor;
		if (cursor === undefined) {
			return all as NonNullable<FokosInspectResponse[S]>;
		}
	}
}

/** The broken rules of the derived state of the object. */
export async function selfCheckViolations(stub: InspectableStub): Promise<string[]> {
	return (await inspect(stub, { what: ["selfCheck"] })).selfCheck!.violations;
}

/** The number of item rows of the object, as stored. With `hashKey`, only the rows of that hash key. */
export async function itemCount(stub: InspectableStub, hashKey?: KeyBytes): Promise<number> {
	return (await inspectAll(stub, "items", hashKey === undefined ? {} : { hashKey })).length;
}

/** The one transaction of a coordinator that matches the filters. It fails when no transaction or more than one matches. */
export async function oneTransaction(
	stub: InspectableStub,
	filters: Pick<InspectQuery, "transactionId" | "idempotencyToken">,
): Promise<FokosInspectTransaction> {
	const transactions = await inspectAll(stub, "transactions", filters);
	invariant(transactions.length === 1, `fokosInspect found ${transactions.length} transactions, not one`);
	return transactions[0];
}
