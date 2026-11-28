import { env } from "cloudflare:workers";
import type { SnapshotPartitionDO } from "./snapshot-partition-do.js";

export function snapshotStub(name: string): DurableObjectStub<SnapshotPartitionDO> {
	return env.SNAPSHOT_PARTITION_DO.getByName(name);
}

/** Restarts the DO and gives a new stub, because a stub of an aborted DO stays broken. */
export async function restart(name: string): Promise<DurableObjectStub<SnapshotPartitionDO>> {
	await snapshotStub(name)
		.debugRestart()
		.catch(() => {});
	return snapshotStub(name);
}

/** The message of the error of `p`, or null. An RPC rejection that `.rejects` reads is reported as unhandled. */
export async function errorOf(p: Promise<unknown>): Promise<string | null> {
	return await p.then(
		() => null,
		(e: Error) => e.message,
	);
}

/** The names of the user tables, without the `_cf_` tables of workerd and the `sqlite_` tables of SQLite. */
export function userTableNames(sql: SqlStorage): string[] {
	return sql
		.exec<{ name: string }>(
			`SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE '\\_cf\\_%' ESCAPE '\\' AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\' ORDER BY name`,
		)
		.toArray()
		.map((r) => r.name);
}
