/**
 * The test calls of `fokosInspect`. A test reads the protocol state of a partition or a coordinator
 * through these, and never through a table.
 */
import type { FokosInspectRequest, FokosInspectResponse } from "../src/protocol/fokosdb/inspect.js";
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
