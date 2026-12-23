# fokosdb

FokosDB is a globally strongly-consistent key-value database built on Cloudflare Durable Objects,
with an API and transaction model modelled on DynamoDB.

> [!CAUTION]
> **Do NOT use this in production, yet.** Breaking changes are still landing.

## Install

Every commit on `main` is published as an installable preview build. Pin one by its commit SHA:

```sh
npm install https://pkg.pr.new/lambrospetrou/fokosdb@afce6cb
```

`@main` always resolves to the newest build on `main`. It is convenient, but it is a moving pointer,
so an install is not reproducible:

```sh
npm install https://pkg.pr.new/fokosdb@main
```

A preview build reports its version as `0.0.0-preview-<sha>`. It is removed six months after it is
published, or one month after its last download.

If you want the manually published version on NPM:

```sh
npm install fokosdb@dev
```

## Subpath imports

The package publishes four entry points. There is no bare `fokosdb` import. To use FokosDB, you need
only `fokosdb/client` and `fokosdb/server`.

| Import                    | What it gives you                                                 | Where it runs              |
| ------------------------- | ----------------------------------------------------------------- | -------------------------- |
| `fokosdb/client`          | `FokosDB`, its option and error types                             | Your Worker's request path |
| `fokosdb/server`          | `FokosDBPartitionDO`, `FokosDBTransactionCoordinatorDO`           | The Durable Objects        |
| `fokosdb/sharding/client` | `FokosShardingClient`, routing types and errors                   | Your Worker's request path |
| `fokosdb/sharding/server` | `FokosShardingRuntime`, for your own sharded Durable Object class | Your Durable Objects       |

> [!WARNING]
> `fokosdb/sharding/client` and `fokosdb/sharding/server` are experimental. A minor version can change
> or remove a name that they export.

Every entry runs inside `workerd`. "Client" means the Worker-side caller that routes requests to the
partitions — not a browser. Only `fokosdb/server` carries the Durable Object implementations, so a
Worker that talks to an already-deployed FokosDB deployment can import `fokosdb/client` alone.

```ts
import { env } from "cloudflare:workers";
import { FokosDB } from "fokosdb/client";

const db = new FokosDB({
	// The identity of the table. Never change these values after the table has data.
	table: { name: "my-table", rootTreesN: 10, hashSplitN: 4 },
	// The Durable Object namespaces of the table.
	namespaces: { partitions: env.FOKOSDB_PARTITION_DO, transactionCoordinators: env.FOKOSDB_TRANSACTION_COORDINATOR_DO },
	// These options can change between deploys.
	hashSplitConditions: { maxSizeMb: 1000 },
});

await db.putItem({ hashKey: "user#1", sortKey: "profile", data: "hello" });
const result = await db.getItem({ hashKey: "user#1", sortKey: "profile" });
```

You can create the client one time at module scope or for each request.

### The identity of a table

The options in `table` select the Durable Objects of the table. Every client of the table must give
the same values, and the values must never change after the table has data.

| Option              | Required | What it selects                                                                         |
| ------------------- | -------- | --------------------------------------------------------------------------------------- |
| `name`              | Yes      | The names of the Durable Objects. It must not start with `fokos.`.                      |
| `rootTreesN`        | Yes      | The number of root partitions, from 1 to 65,000.                                        |
| `hashSplitN`        | Yes      | The number of children of each hash split, from 2 to 255.                               |
| `coordinatorRootsN` | No       | The number of root transaction coordinators. Default: `2 * rootTreesN`, at most 65,000. |
| `jurisdiction`      | No       | The jurisdiction of every Durable Object of the table. See the section below.           |

> [!WARNING]
> If you change `name` or `jurisdiction`, or give a namespace of another class in `namespaces`, the
> client connects to other, empty Durable Objects, and the library cannot detect it. If you change `rootTreesN`, `hashSplitN` or
> `coordinatorRootsN`, the existing partitions or coordinators reject each request with
> `partition_context_mismatch`.
> In both cases the data stays in the old Durable Objects.

### The namespaces of a table

The option `namespaces` gives the Durable Object namespaces of the table. Give the namespace objects,
for example from the `env` of `cloudflare:workers`, not the binding names.

Give the top-level namespace, not the result of `jurisdiction()`. The option `table.jurisdiction`
selects the jurisdiction, and FokosDB applies it:

```ts
// Correct
new FokosDB({ table: { name: "users", jurisdiction: "eu", ... }, namespaces: { partitions: env.PARTITION_DO, ... } });
// Incorrect: the Durable Objects do not find this namespace in their `env` or `ctx.exports`.
new FokosDB({ table: { name: "users", ... }, namespaces: { partitions: env.PARTITION_DO.jurisdiction("eu"), ... } });
```

| Option                    | Required | The namespace of                                                                |
| ------------------------- | -------- | ------------------------------------------------------------------------------- |
| `partitions`              | Yes      | Your `FokosDBPartitionDO` subclass.                                             |
| `transactionCoordinators` | Yes      | Your `FokosDBTransactionCoordinatorDO` subclass.                                |
| `materializations`        | No       | Your `FokosDBMaterializationDO` subclass. Required when `captureChanges` is on. |
| `admin`                   | No       | Your `FokosDBAutoAdminDO` subclass. Required with `topologyEntrypoint`.         |

The client sends an ID of each namespace to the Durable Objects, not the binding name. Each FokosDB
Durable Object finds the namespace with that ID in its own `env` or `ctx.exports`. Thus you can rename
a binding, and a Durable Object needs no binding with the same name as the client. To give the namespace
yourself, override `fokosNamespace()` in your subclass. When it returns `undefined`, the Durable Object
looks in `env` and `ctx.exports`. When it returns the namespace of another class, the request fails.

`routingHashBaseSeed` is outside `table`, but it must never change either. See
[A base seed for the routing of a deployment](#a-base-seed-for-the-routing-of-a-deployment).

All other options are outside `table` and can change: `rangeSplitN`, `hashSplitConditions`,
`rangeSplitConditions`, `rangeAncestorsConfig`, `locationHint`, `limits`, `singlePartitionFastPath`,
`retry` and `partitionMigratingRetryDeadlineMs`. A change to `rangeSplitN` applies only to the range
splits that start after it. `rangeSplitConditions` can also
[keep related sort keys together](#keep-related-sort-keys-together). Never decrease a key size limit in
`limits` after items with larger keys exist.

### Change the table options during a deploy

Each partition and coordinator stores `rangeSplitN`, `hashSplitConditions`, `rangeSplitConditions`,
`rangeAncestorsConfig`, `locationHint` and `limits` from the requests it receives. `policyVersion`
(default `0`) orders these changes:

- A request with a higher `policyVersion` replaces the stored options.
- A request with an equal or a lower `policyVersion` does not change them. The request runs with the
  stored options.

Thus you must increase `policyVersion` each time you change these options. If you change them and
keep the same version, the partitions and coordinators that have stored options keep them, and log
the warning `a request has the stored policyVersion and other options`:

```ts
const db = new FokosDB({
	table: { name: "my-table", rootTreesN: 10, hashSplitN: 4 },
	namespaces: { partitions: env.FOKOSDB_PARTITION_DO, transactionCoordinators: env.FOKOSDB_TRANSACTION_COORDINATOR_DO },
	hashSplitConditions: { maxSizeMb: 2000 },
	policyVersion: 1,
});
```

> [!WARNING]
> To go back to earlier options, deploy them with a higher `policyVersion`. If you roll back to a
> Worker version with a lower `policyVersion`, the partitions that received the higher version keep
> its options.

### Keep related sort keys together

When a hash key gets too large, FokosDB splits its items by sort key. By default, a split looks only at the size of the
items, so it can put an order and its lines on two partitions. A transaction on that order then needs two-phase commit,
and a custom operation cannot read the complete order.

The option `boundaryRestriction` tells FokosDB which sort keys belong together:

```ts
const db = new FokosDB({
	table: { name: "my-table", rootTreesN: 10, hashSplitN: 4 },
	namespaces: { partitions: env.FOKOSDB_PARTITION_DO, transactionCoordinators: env.FOKOSDB_TRANSACTION_COORDINATOR_DO },
	rangeSplitConditions: {
		maxSizeMb: 500,
		boundaryRestriction: { kind: "delimiter", delimiter: "#", depth: 2 },
	},
	policyVersion: 1,
});
```

The items of one hash key that have the same part before delimiter number `depth` are a family. With depth 2,
`order#7`, `order#7#line#1`, and `order#7#line#2` are the family `order#7`. A sort key with fewer delimiters is its own
family prefix, so the parent `order#7` is in the family of its lines.

| Field       | Value                                         |
| ----------- | --------------------------------------------- |
| `kind`      | `"delimiter"`.                                |
| `delimiter` | A string or a `Uint8Array`, of 1 to 16 bytes. |
| `depth`     | An integer from 1 to 255.                     |

- **`maxSizeMb` is required with it.** The value `0` selects no size limit, and the partition then does not split by size.
- **It is best effort.** A split keeps each family that is at most half of the size of one new partition. With
  `maxSizeMb: 500` and `rangeSplitN: 4`, that is about 62 MB. A split can cut a larger family, and the partition then
  logs the warning `a range split cuts a key family`. Do not use the option for correctness.
- **Use a delimiter that sorts before the other bytes of your keys.** With `#`, the key `order#7!x` sorts between
  `order#7` and `order#7#line#1`, because `!` is a lower byte. A split can then separate the order from its lines.
- **It applies to later splits only.** FokosDB does not merge partitions, so a family that is already on two partitions
  stays there. Set the option before the table has large hash keys. For an existing table, also increase `policyVersion`.
- **It does not apply to GSIs.**

### Deploy a new release: the protocol level

Each RPC between the parts of FokosDB carries the protocol level of the release that sends it. The
version of the package sets the level. You do not set it. A release reads the messages of one level
below its own level, of its own level, and of one level above its own level. It refuses a message of
a different level, before the message has an effect, with `protocol_version_unsupported`. This error
is a `FokosUnavailableError` with `retryable: true`.

| Release | Level |
| ------- | ----- |
| 1.0     | 1     |

The release notes give the level of each release. The rules of a deploy and a rollback:

- A deploy must go up one level at most.
- A rollback must go down one level at most.
- You can skip a release that keeps the level.
- When the FokosDB Durable Objects and the Worker that calls them are in different Worker scripts,
  the rules apply to each pair of scripts that call each other.

If you do not obey these rules:

- Each RPC between two releases with a level difference of more than one gets
  `protocol_version_unsupported`. The `FokosDB` client retries until `partitionMigratingRetryDeadlineMs`,
  and then it gives the error. A write transaction that a participant refuses before its commit is
  cancelled, and the caller gets `transaction_cancelled`. The data stays correct.
- After a rollback of more than one level, a Durable Object that holds data in the stored format of a
  newer release can also stop with `stored_record_schema_unknown`, until you deploy a newer release
  again. The data stays correct.
- A transaction that started its commit or its cancel stays incomplete. The coordinator retries the
  commit or the cancel with no deadline, and the keys of the transaction refuse writes. When you deploy
  releases that read the levels of each other, the transaction completes.

### Jurisdictions and identity hazard

A table can specify `jurisdiction: "eu" | "fedramp" | "us"` in the `table` option of `FokosDB`.
The jurisdiction restricts all partition and transaction coordinator objects of the table to that geographic or regulatory area.

- https://developers.cloudflare.com/durable-objects/reference/data-location/#supported-locations

> [!WARNING]
> **The jurisdiction is part of the identity of the table and is immutable.**
> Cloudflare gives different Durable Object IDs for different jurisdictions.
> If you add, change, or remove `jurisdiction` on an existing table:
>
> - The table connects to empty Durable Objects.
> - The previous data remains in the old Durable Objects and becomes unreachable.
> - The library cannot detect this change because the two sets of objects do not share context.

### A base seed for the routing of a deployment

FokosDB puts each key in a partition by a hash of the key. All tables, indexes, and internal shard
groups of a deployment use one seed for this hash, so one key has the same hash in each of them. By
default, every deployment uses the same public seed. Thus, a caller who can choose the keys of a
table can build one set of keys that makes a lopsided partition tree in the tables of every
deployment that uses the default.

`routingHashBaseSeed` gives a deployment its own seed. It is not a secret and it does not protect
data. Give the same value to every `FokosDB` client and to every Durable Object class of the deployment:

```ts
const db = new FokosDB({
	table: { name: "my-table", rootTreesN: 10, hashSplitN: 4 },
	namespaces: { partitions: env.FOKOSDB_PARTITION_DO, transactionCoordinators: env.FOKOSDB_TRANSACTION_COORDINATOR_DO },
	routingHashBaseSeed: env.FOKOSDB_ROUTING_HASH_BASE_SEED,
});

export class MyPartitionDO extends FokosDBPartitionDO {
	protected override fokosConfig() {
		return { routingHashBaseSeed: this.env.FOKOSDB_ROUTING_HASH_BASE_SEED };
	}
}
```

Do the same in `fokosConfig()` of your `FokosDBTransactionCoordinatorDO` and
`FokosDBMaterializationDO` subclasses.

> [!WARNING]
> Every stored partition depends on `routingHashBaseSeed`, so the value must never change. A
> deployment that wants another value starts on new Durable Object namespaces.
>
> - A client with another value than the Durable Objects gets `partition_misrouted` for most keys.
> - A Durable Object class with another value than the one its data was written with answers
>   `partition_init_failed` to all requests.

### Repartition a partition on demand

A partition splits automatically when it gets larger than its size cap. With `db.admin`, an operator
can start a repartition before that, for example before a known load spike. A split under load
imports data, and during the import the children answer writes with `partition_migrating`. The client
retries such a write until `partitionMigratingRetryDeadlineMs`. A split of an empty partition imports
nothing.

> [!WARNING]
> **A repartition is permanent.** FokosDB never merges partitions and never undoes a promotion. Each
> split adds partitions, and each partition adds work to each `scanItems`. Each promotion adds an
> entry to the topology.

| `kind`          | What it does                                                                                | Target                                          |
| --------------- | ------------------------------------------------------------------------------------------- | ----------------------------------------------- |
| `hash_split`    | Splits a hash partition into `hashSplitN` children.                                         | A hash partition, or the hash leaf of a key.    |
| `key_promotion` | Moves a hash key, and each hash key with the same routing hash, to a range tree of its own. | A hash key.                                     |
| `range_split`   | Splits a range partition into `rangeSplitN` children.                                       | A range partition, or the partition of an item. |

```ts
// Split the root partition 3.
const result = await db.admin.repartition({ kind: "hash_split", target: { partitionLogicalName: "h.3" } });

// The split continues in the background. Read its state until it is "completed" or "cleaned".
const status = await db.admin.repartitionStatus({ partitionId: result.partitionId });
if (status.exists) console.log(status.split?.state);

// Move a hot hash key to a range tree of its own.
await db.admin.repartition({ kind: "key_promotion", hashKey: "tenant#42" });
```

A target is one of these:

- `{ partitionId }`: the ID of a hash or a range partition.
- `{ partitionLogicalName }`: the name of a hash partition, for example `h.3.1` for child 1 of root 3.
- `{ hashKey, expectedPartitionId? }`: the hash leaf of the key. With `range_split`, add an optional
  `sortKey` to select the range partition of the item.

For a transaction coordinator, add `group: "coordinators"` to a `partitionId` or a
`partitionLogicalName` target. A coordinator accepts only `hash_split`.

A request does not check the size cap or the promotion threshold. The partition checks only that it
can do the repartition. When it cannot, the answer is `queued: false` with a `reason`, for example
`already_split`, `split_in_progress`, `max_depth`, or `partition_not_found`. An invalid target throws
`admin_repartition_invalid`.

`repartition` does not retry a transient fault. A key target of a split selects the partition of the
key at the time of the request, so a second request with the same key can split a child of the first
split. To make a retry safe, read the `partitionId` with `repartitionStatus` and the same key first,
and give it as `expectedPartitionId`. A second promotion of a key answers `already_promoted`.

`repartitionStatus` reads no items. It gives the role and the size of the partition, its import, its
split with the origin (`admin` or `auto`), the copy method and the children, and, for a `{ hashKey }`
target, the promotion of the key. For a partition that does not exist, it gives `{ exists: false }`.

Each Worker that can write to the table can call `db.admin`. FokosDB has no other access check.

#### The copy method of a repartition

A repartition copies the data in one of two ways:

- `pages`, the default: the new partitions take the keys first, and then import their data in pages.
  Their writes fail with `partition_migrating` during the import, so a large partition refuses writes
  for a longer time.
- `snapshot`: each new partition restores a Durable Object snapshot of its source, and takes its keys
  when its data is ready. The source continues to serve the reads. It refuses the writes of the data
  that moves with `partition_migrating` during the copy, for a time that grows with the size of the
  partition: about 5 to 20 seconds for each GB. Each new partition deletes the data of the other partitions
  in the background, so it uses more storage than its own data until this ends. `trim` of
  `repartitionStatus` is then `null`.

With both methods, the client sends a refused write again until `partitionMigratingRetryDeadlineMs`, 15 seconds by
default. Increase it when your partitions are large. While one hash key moves out of a partition by snapshot,
the partition refuses the whole part of a batch or a transaction that has this key.

`auto` selects one of the two for each repartition, from the data that each new partition gets. Set the
method of a Durable Object class, and the limits of `auto`, with `fokosRuntimeConfig()`:

```ts
export class MyPartitionDO extends FokosDBPartitionDO {
	protected override fokosRuntimeConfig() {
		return {
			...super.fokosRuntimeConfig(),
			repartitionCopy: "auto",
			// `auto` selects `snapshot` when each new partition gets at least this part of the source...
			snapshotMinShare: 0.25,
			// ...and at least this number of pages of `migrationPageBytes` (20 MiB). These two values are the defaults.
			snapshotMinPages: 3,
		} as const;
	}
}
```

A snapshot copy deletes the rows that each new partition does not own, and a delete counts as a row
written. A split into N partitions thus writes about N − 1 times the rows of the source. A page copy
writes each row one time.

The `copy` field of `db.admin.repartition` replaces the `repartitionCopy` setting for one repartition:

```ts
await db.admin.repartition({ kind: "hash_split", target: { partitionLogicalName: "h.3" }, copy: "snapshot" });
```

> [!NOTE]
> Snapshots of Durable Objects are experimental, and Cloudflare accepts a deploy with their
> compatibility flag from some users only. A partition that has no snapshots uses `pages` for each setting. Transaction
> coordinators and materialization Durable Objects have the same setting.

> [!IMPORTANT]
> You can change `repartitionCopy` at any time, also back to `pages`. A repartition that started keeps its method. Two
> limits apply to the release of FokosDB, and not to the setting:
>
> - When you upgrade from a release without the snapshot copy, select `snapshot` or `auto` in a later deploy. During a
>   deploy, a new partition can still run the older release. It cannot copy by snapshot, and the source then refuses
>   writes until that partition gets the new release, for up to 3 minutes.
> - After a snapshot copy, do not deploy a release without the snapshot copy again. It cannot read the state of the new
>   partitions, and their requests fail until you deploy the newer release again.

##### Tables of your own

A snapshot copies the whole database, and FokosDB cleans its own tables only. If your partition class
has tables of its own, override `fokosTrimStep()` to delete the rows that the new partition does not
own:

```ts
import { FokosDBPartitionDO, type FokosTrimStep } from "fokosdb/server";

export class MyPartitionDO extends FokosDBPartitionDO {
	constructor(ctx: DurableObjectState, env: Env) {
		super(ctx, env);
		// The route key of the operation that wrote the row.
		ctx.storage.sql.exec(`CREATE TABLE IF NOT EXISTS audit (id INTEGER PRIMARY KEY, hash_key TEXT NOT NULL, sort_key TEXT, entry TEXT)`);
	}

	protected override fokosTrimStep({ cursor, maxRows, owns }: FokosTrimStep<number>) {
		const sql = this.ctx.storage.sql;
		const rows = sql
			.exec<{
				id: number;
				hash_key: string;
				sort_key: string | null;
			}>(`SELECT id, hash_key, sort_key FROM audit WHERE id > ? ORDER BY id LIMIT ?`, cursor ?? 0, maxRows)
			.toArray();
		for (const row of rows) {
			if (!owns({ hashKey: row.hash_key, sortKey: row.sort_key ?? undefined })) {
				sql.exec(`DELETE FROM audit WHERE id = ?`, row.id);
			}
		}
		return rows.length < maxRows ? null : { cursor: rows[rows.length - 1].id };
	}
}
```

- Create the tables in the constructor, because FokosDB can call this method on a partition that ran none
  of your operations.
- Give `owns` the route key of the operation that wrote the row, with the sort key when the operation had
  one. A very large hash key gets partitions that each own a range of its sort keys. With no sort key,
  only the first of them owns the row, and the others delete it.
- FokosDB calls the method in the background, after the new partition takes its keys. It calls it again
  with the cursor that you returned, until you return `null`.
- Each step must be synchronous and small. Its writes and its cursor commit together. When a step throws,
  its writes roll back and it runs again later.
- The partition cannot split or promote a key until you return `null`, and the rows of your tables count
  for its size limit. A step that always throws can thus also stop the writes. The log shows its error.
- Your tables can have rows of other partitions at any time: a new partition has them until its cleanup
  ends, and the source of a promotion keeps the rows of the promoted key. Always check `opCtx.owns`
  before you use a row.
- A `pages` copy moves no row of your tables, and FokosDB can use `pages` for each repartition. Keep in
  these tables only data that you can make again, and keep all other data in items.

## Getting started with FokosDB

### Export your own subclass of each Durable Object class

Wrangler resolves a Durable Object binding against your Worker's own entry module. Importing the
classes is not enough — export them, or the deploy fails with an unresolved class name.

Always export your own subclass of each FokosDB Durable Object class, also when the subclass is
empty. The class name identifies the Durable Object namespace. With your own class, you can add
hooks to it later without a change to the class name. If you export the FokosDB classes directly, a
later subclass needs a `renamed_classes` migration.

```ts
// src/index.ts
import { FokosDBPartitionDO, FokosDBTransactionCoordinatorDO } from "fokosdb/server";

export class MyPartitionDO extends FokosDBPartitionDO {}
export class MyTransactionCoordinatorDO extends FokosDBTransactionCoordinatorDO {}

export default {
	async fetch(request, env, ctx) {
		/* ... */
	},
} satisfies ExportedHandler<Env>;
```

Then declare the bindings and the migration:

```jsonc
{
	"durable_objects": {
		"bindings": [
			{ "name": "FOKOSDB_PARTITION_DO", "class_name": "MyPartitionDO" },
			{ "name": "FOKOSDB_TRANSACTION_COORDINATOR_DO", "class_name": "MyTransactionCoordinatorDO" },
		],
	},
	"migrations": [{ "tag": "v1", "new_sqlite_classes": ["MyPartitionDO", "MyTransactionCoordinatorDO"] }],
}
```

Each subclass needs its own binding, its own entry in `new_sqlite_classes`, and its own export.

### Cache the topology with Workers Cache

These steps apply to `FokosDB` only.

Without the topology cache, each request from a `FokosDB` client goes to a root partition, and the
root forwards it to the partition that owns the key. With the topology cache, the client, the
partitions, and the coordinators read the topology of the table, and send each request to the
deepest known partition.

`FokosDBAutoAdminDO` records each completed split of the table. The `FokosDBTopologyCache` entrypoint
serves this topology, and [Workers Cache](https://developers.cloudflare.com/workers/cache/) keeps each
answer for 10 seconds. After that, Workers Cache serves the stale answer for up to 600 seconds while it
gets a new one. A stale topology is safe: a partition forwards a request that it does not own.

You need Wrangler 4.107.0 or later, and a compatibility date of 2025-11-17 or later (or the
`enable_ctx_exports` compatibility flag).

1. Export a subclass of `FokosDBAutoAdminDO`, and re-export the `FokosDBTopologyCache` entrypoint,
   from the main module of your Worker:

   ```ts
   // src/index.ts
   import { FokosDBAutoAdminDO, FokosDBPartitionDO, FokosDBTransactionCoordinatorDO } from "fokosdb/server";

   export { FokosDBTopologyCache } from "fokosdb/server";

   export class MyPartitionDO extends FokosDBPartitionDO {}
   export class MyTransactionCoordinatorDO extends FokosDBTransactionCoordinatorDO {}
   export class MyAutoAdminDO extends FokosDBAutoAdminDO {}
   ```

2. Bind the admin Durable Object, add its migration, and enable Workers Cache for the topology
   entrypoint only. The other entrypoints of your Worker keep the cache off, so their requests do not
   pay a cache lookup.

   ```jsonc
   {
   	"durable_objects": {
   		"bindings": [
   			{ "name": "FOKOSDB_PARTITION_DO", "class_name": "MyPartitionDO" },
   			{ "name": "FOKOSDB_TRANSACTION_COORDINATOR_DO", "class_name": "MyTransactionCoordinatorDO" },
   			{ "name": "FOKOSDB_ADMIN_DO", "class_name": "MyAutoAdminDO" },
   		],
   	},
   	"migrations": [
   		{ "tag": "v1", "new_sqlite_classes": ["MyPartitionDO", "MyTransactionCoordinatorDO"] },
   		{ "tag": "v2", "new_sqlite_classes": ["MyAutoAdminDO"] },
   	],
   	"exports": {
   		"FokosDBTopologyCache": { "type": "worker", "cache": { "enabled": true } },
   	},
   }
   ```

3. Give the namespace of the admin Durable Object in `namespaces.admin`, and the export name of the
   entrypoint in `topologyEntrypoint`:

   ```ts
   const db = new FokosDB({
   	table: { name: "my-table", rootTreesN: 10, hashSplitN: 4 },
   	namespaces: {
   		partitions: env.FOKOSDB_PARTITION_DO,
   		transactionCoordinators: env.FOKOSDB_TRANSACTION_COORDINATOR_DO,
   		admin: env.FOKOSDB_ADMIN_DO,
   	},
   	topologyEntrypoint: "FokosDBTopologyCache",
   });
   ```

`topologyEntrypoint` needs `namespaces.admin`. Keep the same admin namespace for the life of the table.

> [!NOTE]
> `wrangler dev` and the vitest pool accept the `exports` map, but they do not cache. Each call runs
> the entrypoint again.

### Global secondary indexes (GSIs)

A GSI is a second view of the items of a table, with a different hash key and sort key. FokosDB
updates each GSI in the background after each write. Thus a GSI read is eventually consistent: a
query of a GSI can miss a recent write.

> [!WARNING]
> As of 2026-10-26, you can add GSIs only when you create a FokosDB table. You cannot add or
> remove a GSI after that. Support to add and remove a GSI on the fly will come later.
>
> Each materialization partition stores the GSI list of its first request, and uses only the stored
> list. If you change `fokosTargets()` later, the partitions log an error and keep the stored list.
> If you turn on `captureChanges` on a table that has data, the GSIs never get the older items.

1. Make a subclass of `FokosDBMaterializationDO`, and declare the GSIs in `fokosTargets()`. The `targetId`
   is the name of the GSI. This example declares two GSIs on a table of orders:

   ```ts
   // src/index.ts
   import {
   	FokosDBMaterializationDO,
   	FokosDBPartitionDO,
   	FokosDBTransactionCoordinatorDO,
   	type FokosTargetDefinition,
   } from "fokosdb/server";

   export class MyPartitionDO extends FokosDBPartitionDO {}
   export class MyTransactionCoordinatorDO extends FokosDBTransactionCoordinatorDO {}

   export class OrdersMaterializationDO extends FokosDBMaterializationDO {
   	protected override fokosTargets(): readonly FokosTargetDefinition[] {
   		return [
   			// The orders of a customer, sorted by `createdAt`. Each entry holds the full item.
   			{
   				kind: "gsi",
   				targetId: "byCustomer",
   				hashKey: { ref: "data", path: "$.customerId" },
   				sortKey: { ref: "data", path: "$.createdAt" },
   			},
   			// The orders of a status, with no sort key. Each entry holds only `customerId` and `total`.
   			{
   				kind: "gsi",
   				targetId: "byStatus",
   				hashKey: { ref: "data", path: "$.status" },
   				projection: [
   					{ expr: { ref: "data", path: "$.customerId" }, as: "customerId" },
   					{ expr: { ref: "data", path: "$.total" }, as: "total" },
   				],
   			},
   		];
   	}
   }
   ```

2. Bind the subclass, and add it to a migration:

   ```jsonc
   {
   	"durable_objects": {
   		"bindings": [
   			{ "name": "FOKOSDB_PARTITION_DO", "class_name": "MyPartitionDO" },
   			{ "name": "FOKOSDB_TRANSACTION_COORDINATOR_DO", "class_name": "MyTransactionCoordinatorDO" },
   			{ "name": "FOKOSDB_ORDERS_MATERIALIZATION_DO", "class_name": "OrdersMaterializationDO" },
   		],
   	},
   	"migrations": [{ "tag": "v1", "new_sqlite_classes": ["MyPartitionDO", "MyTransactionCoordinatorDO", "OrdersMaterializationDO"] }],
   }
   ```

3. Give the namespace in `namespaces.materializations`, and set `captureChanges: true` when you
   create the table:

   ```ts
   const db = new FokosDB({
   	table: { name: "orders", rootTreesN: 10, hashSplitN: 4 },
   	namespaces: {
   		partitions: env.FOKOSDB_PARTITION_DO,
   		transactionCoordinators: env.FOKOSDB_TRANSACTION_COORDINATOR_DO,
   		materializations: env.FOKOSDB_ORDERS_MATERIALIZATION_DO,
   	},
   	captureChanges: true,
   });
   ```

4. Write to the table, and query each GSI with `db.gsi(targetId).queryItems`. It takes the same
   options as `db.queryItems`, and the key conditions apply to the GSI keys:

   ```ts
   await db.putItem({
   	hashKey: "order#1",
   	data: { customerId: "customer#7", status: "OPEN", createdAt: "2026-10-26T10:00:00Z", total: 42 },
   });

   // The orders of customer#7 in October 2026, newest first.
   const orders = await db.gsi("byCustomer").queryItems({
   	queries: [{ hashKey: "customer#7", sortKeyCondition: { op: "begins_with", prefix: "2026-10" }, scanIndexForward: false }],
   });
   // orders.items[0]: { hashKey: "customer#7", sortKey: "2026-10-26T10:00:00Z", baseHashKey: "order#1", data: { ... }, ... }

   // The open orders.
   const open = await db.gsi("byStatus").queryItems({ queries: [{ hashKey: "OPEN" }] });
   // open.items[0].data: { customerId: "customer#7", total: 42 }
   ```

The rules of a GSI:

- A table has at most 10 GSIs. A `targetId` is not empty, has no `~`, and is unique.
- `hashKey` and `sortKey` are expressions on the base item. Each must give a non-empty string or a
  non-empty `Uint8Array`.
- When the `hashKey` value is missing or `null`, the item has no entry in the GSI. When the GSI has
  a `sortKey` and its value is missing or `null`, the item has no entry in the GSI.
- When a key value has a different type, for example a number, the item has no entry in the GSI until
  a later write of the item gives a valid key. The materialization partition logs the failure.
- Without `projection`, an entry holds the full item. With `projection`, an entry holds a JSON object
  of the projected values. A projected value must not be a `Uint8Array`.
- Each entry has the GSI keys in `hashKey` and `sortKey`, and the keys of the base item in
  `baseHashKey` and `baseSortKey`. `version` is the version of the entry, not of the base item.
- In a `filter` or a `projection` of a GSI query, `{ ref: "sortKey" }` reads the GSI sort key.
- More than one item can have the same GSI keys. A GSI does not make a key unique.
- When the GSI key of an item changes, a query can return the old entry and the new entry for a short time.
- The GSI entries are in the partition namespace of the table (`namespaces.partitions`). `db.destroy()` also deletes each GSI.

### Custom partition operations

A custom operation is a function of your partition class that runs on the one partition that owns a
key. It reads and writes items of that partition in one storage transaction, so a read-modify-write
is one round trip and one atomic step. The client calls it with `db.callPartition()`.

1. Declare the operations in one type. The Worker and the partition class import it as a type only:

   ```ts
   // src/ops.ts
   export type AppOps = {
   	incrementCounter: { req: { by: number }; res: { value: number } };
   };
   ```

2. Return a handler for each operation from `fokosCustomOperations()` of your partition subclass:

   ```ts
   // src/index.ts
   import { FokosDBPartitionDO, type FokosCustomOperations } from "fokosdb/server";
   import type { AppOps } from "./ops.js";

   export class MyPartitionDO extends FokosDBPartitionDO {
   	protected fokosCustomOperations(): FokosCustomOperations<AppOps> {
   		return {
   			incrementCounter: {
   				readOnly: false,
   				handle: (req, opCtx) => {
   					// The counter is the item of the route key.
   					const { item } = opCtx.local.getItem<{ value: number }>(opCtx.routeKey);
   					const value = (item?.kind === "json" ? item.data.value : 0) + req.by;
   					opCtx.local.putItem({ ...opCtx.routeKey, data: { value } });
   					return { value };
   				},
   			},
   		};
   	}
   }
   ```

3. Call it with the client. The type parameter of `FokosDB` checks the name, the request, and the value:

   ```ts
   const db = new FokosDB<AppOps>(options);
   const { value, meta } = await db.callPartition({
   	operation: "incrementCounter",
   	hashKey: "user#1",
   	request: { by: 1 },
   });
   ```

The client routes the call as `getItem` routes `{ hashKey, sortKey }`. `opCtx.local` has `getItem`,
`batchGetItems`, `queryItems`, `putItem`, `deleteItem`, `updateItem`, and `batchWriteItems`. Each has the options of the
client method, runs synchronously, and returns the result of the client method without `meta`. A
read-only operation (`readOnly: true`) gets only the read methods, and runs on the source of a split
while its partition imports. A write operation waits for the import: the client sends it again after
`partition_migrating`.

Rules:

- The request and the value of the handler travel over Workers RPC, so each must be data that structured
  clone can copy.
- The handler must be synchronous. A handler that returns a promise fails with
  `sharding_local_must_be_sync`, and applies nothing.
- When the handler throws, none of its writes apply. An error that the handler makes becomes
  `custom_operation_failed`. A FokosDB error, for example a failed condition, keeps its code.
- Each key of `opCtx.local` must be in the scope of the call, else the method throws
  `custom_operation_key_not_owned`. A partition can hold a part of the sort keys of a large hash key.
  The scope always holds the route key. Use the route key as the key of the items that one call must
  change, or check another key with `opCtx.owns(key)`, and clip a query with `opCtx.ownedSortKeyEnd(key)`.
- A write that throws writes nothing, for example after a failed condition or a lock of a transaction.
  The handler can catch the error and go on, and its other writes commit when it returns. To roll back
  the whole call, throw.
- Read and write items only through `opCtx.local`. A direct write to `this.ctx.storage` skips the lock
  check, the GSIs, the size checks, and the TTL, and a split does not move a
  [table of your own](#tables-of-your-own).
- A call has no limit on its reads and writes. All its writes are one storage transaction, and a large
  transaction makes the other requests of the partition wait. Keep each call small.
- The client does not send a custom operation again after an error other than `partition_migrating` or
  `protocol_version_unsupported`. The partition answers both before the handler runs.
  A handler that must be safe to repeat stores its own idempotency key in an item.
- The partition answers `custom_operation_unknown` for a name that its class does not have, for
  example during a deploy. Add a version field to a request when you change its shape.

## Package layout

`src/` splits four ways. `client/` and `server/` are the FokosDB build entries. `sharding/` is the
sharding library, which uses no FokosDB module, and has the two sharding entries. `shared/` holds
everything both FokosDB sides use and is not published on its own — tsdown compiles it into whichever
entry reaches it, so a consumer never sees it.

```
src/
  client/     FokosDB and its public types
  server/     the Durable Object classes
  sharding/   the sharding library: index-client.ts and index-server.ts
  shared/     key codec, expressions, partition topology, transaction types, …
```

`xxhash-wasm`, `durable-utils` and `cloudflare:workers` stay external in the build. Resolving
`xxhash-wasm` at build time would bake in its Node loader instead of the `workerd` one it ships a
package export condition for.

## Scripts

| Command                         | Purpose                                                                                                        |
| ------------------------------- | -------------------------------------------------------------------------------------------------------------- |
| `pnpm build`                    | Build `dist/client` and `dist/server` with tsdown, which also reports entry sizes and guards the client bundle |
| `pnpm test`                     | Typecheck, key invariants, then vitest inside real `workerd`                                                   |
| `pnpm lint:pkg`                 | `publint` on the packaged output                                                                               |
| `pnpm cf-typegen`               | Regenerate `worker-configuration.d.ts`                                                                         |
| `pnpm bench:expression`         | Expression engine benchmarks                                                                                   |
| `pnpm bench:workerd expression` | Expression compile and SQLite statement times inside a `FokosDBPartitionDO`                                    |
| `pnpm bench:alloc:expression`   | Heap bytes of the expression compile, in Node                                                                  |

`wrangler.jsonc` here is never deployed. It gives vitest and `wrangler types` an entry point
(`test/worker-entry.ts`) that exports the library Durable Objects.
