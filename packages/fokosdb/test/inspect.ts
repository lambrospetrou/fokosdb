/**
 * The test calls of `fokosInspect`. A test reads the protocol state of a partition or a coordinator
 * through these, and never through a table.
 */
import { expect } from "vitest";
import type { FokosInspectRequest, FokosInspectResponse, FokosInspectTransaction } from "../src/protocol/fokosdb/inspect.js";
import type { KeyBytes } from "../src/protocol/sharding/keys.js";
import { FOKOS_PROTOCOL_LEVEL } from "../src/protocol/sharding/level.js";

export type InspectQuery = Omit<FokosInspectRequest, "protocol">;

/** One page of `fokosInspect` from a partition or a coordinator. */
export async function inspect(stub: DurableObjectStub, req: InspectQuery): Promise<FokosInspectResponse> {
	const target = stub as unknown as { fokosInspect(req: FokosInspectRequest): Promise<FokosInspectResponse> };
	return await target.fokosInspect({ protocol: FOKOS_PROTOCOL_LEVEL, ...req });
}

/** Every entry of one list, from each page in turn. */
export async function inspectAll<S extends "items" | "locks" | "transactions">(
	stub: DurableObjectStub,
	section: S,
	filters: Omit<InspectQuery, "what" | "cursor"> = {},
): Promise<NonNullable<FokosInspectResponse[S]>> {
	const all: unknown[] = [];
	let cursor: string | undefined;
	do {
		const res = await inspect(stub, { ...filters, what: [section], cursor });
		all.push(...res[section]!);
		cursor = res.cursor;
	} while (cursor !== undefined);
	return all as NonNullable<FokosInspectResponse[S]>;
}

/** The broken rules of the derived state of the object. */
export async function selfCheckViolations(stub: DurableObjectStub): Promise<string[]> {
	return (await inspect(stub, { what: ["selfCheck"] })).selfCheck!.violations;
}

/** The number of item rows of the object, as stored. With `hashKey`, only the rows of that hash key. */
export async function itemCount(stub: DurableObjectStub, hashKey?: KeyBytes): Promise<number> {
	return (await inspectAll(stub, "items", { hashKey })).length;
}

/** The one transaction of a coordinator that matches the filters. */
export async function oneTransaction(
	stub: DurableObjectStub,
	filters: Pick<InspectQuery, "transactionId" | "idempotencyToken">,
): Promise<FokosInspectTransaction> {
	const transactions = await inspectAll(stub, "transactions", filters);
	expect(transactions).toHaveLength(1);
	return transactions[0];
}
