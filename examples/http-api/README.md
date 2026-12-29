# Example — HTTP API worker

A deployable Worker that exposes any number of FokosDB tables through a REST API, built with Hono
and validated with valibot. It imports **both** entry points: `fokosdb/client` for the request path
and `fokosdb/server` for the Durable Object classes.

## Running it inside this repo

```sh
pnpm install          # from the repo root
pnpm build            # build the library first — the example imports dist/, not src/
pnpm --filter "@fokosdb-example/http-api" dev
pnpm --filter "@fokosdb-example/http-api" test
```

`pnpm dev` needs a `FOKOS_API_TOKENS` secret. Copy `.dev.vars.example` to `.dev.vars` and set a
comma-separated token list. The vitest suite supplies its own token through the miniflare bindings in
`vitest.config.ts`, so `pnpm test` runs without a `.dev.vars` file.

## Running it outside this repo

`package.json` declares the library as `"fokosdb": "workspace:*"`. That specifier only resolves
inside this pnpm workspace. To lift this example into its own repository, replace it with a real
published range:

```jsonc
{
	"dependencies": {
		"fokosdb": "^0.1.0",
	},
}
```

## Source layout

`src/index.ts` is the Worker entry. It holds the error handler and the middleware, and it mounts one
route module for each top-level path under `/api`. `src/<path>/` holds the code of `/api/<path>`.
`src/shared.ts` holds the table setup that `rpc` and `databases` both use.

## Durable Objects

`src/index.ts` exports a subclass of each FokosDB Durable Object class, because wrangler resolves
bindings against the Worker's own entry module. Each binding uses a subclass, so you can add hooks to
it later without a change to the class name of the namespace:

```ts
export class AppPartitionDO extends FokosDBPartitionDO {}
export class AppTransactionCoordinatorDO extends FokosDBTransactionCoordinatorDO {}
export class AppAutoAdminDO extends FokosDBAutoAdminDO {}
```

`CustomPartitionDO` is a `FokosDBPartitionDO` subclass, declared here to exercise the subclassing path. It
carries its own binding and its own entry in the `new_sqlite_classes` migration, exactly as any
subclass must. It sets `repartitionCopy: "auto"`. A repartition thus copies by Durable Object snapshot when each
new partition gets at least 60 MiB and at least a quarter of the data. This needs the experimental compatibility
flag `durable_object_snapshots`, which Cloudflare accepts from some accounts only. `wrangler.jsonc` does not set it,
and each repartition then copies by pages. To deploy with the flag:

```sh
pnpm run deploy --compatibility-flags nodejs_compat durable_object_snapshots
```

`AppMaterializationDO` keeps the `byGsiKey` GSI of a table that sets `captureChanges`. The routes create
no such table: make a `FokosDB` client with `namespaces.materializations: env.MATERIALIZATION_DO` for it.

`CounterPartitionDO` and `SearchPartitionDO` are the two custom hosts of `FokosShardingRuntime` that
the sharding demo uses. `src/demo2/` holds them.

## HTTP surface

| Method   | Path                             | Purpose                                                                                                                                      |
| -------- | -------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------- |
| `GET`    | `/api/hello/:name`               | Health check behind the auth middleware                                                                                                      |
| `POST`   | `/api/rpc/:tableName/:rpcAction` | `putItem`, `getItem`, `deleteItem`, `updateItem`, `queryItems`, `batchGetItems`, `batchWriteItems`, `transactWriteItems`, `transactGetItems` |
| `DELETE` | `/api/databases/:tableName`      | Destroy every partition of a table                                                                                                           |
| `GET`    | `/api/demo2/:demo/topology`      | The partition tree of one sharding demo (`demo1` or `demo2`)                                                                                 |
| `POST`   | `/api/demo2/:demo/:action`       | One control-panel action of one sharding demo                                                                                                |
| `POST`   | `/api/bench/repartition`         | Splits a partition by pages and by snapshot, and compares the times                                                                          |

`public/demo/` and `public/demo2/` are the two demo UIs. Wrangler serves them as static assets at
`/demo/` and `/demo2/`.

The body of an `/api/rpc` request can have `partitionOptions`, with `rootTreesN`, `hashSplitN`, `rangeSplitN`,
`hashSplitConditions`, and `rangeSplitConditions` of the table. For example, this one keeps an order and its lines on one
partition when it can:

```json
{
	"hashKey": "customer#1",
	"sortKey": "order#7#line#1",
	"data": "2 rockets",
	"partitionOptions": {
		"rangeSplitConditions": {
			"maxSizeMb": 500,
			"boundaryRestriction": { "kind": "delimiter", "delimiter": "#", "depth": 2 }
		}
	}
}
```

Send the same `partitionOptions` with each request of a table. The example gives no `policyVersion`, so a partition keeps
the split options that it already stores. Thus give `boundaryRestriction` from the first request of a table.

`/api/bench/repartition` fills a new table of one partition for each copy method, splits the partition while 16
keys get reads and writes, and deletes the table. For example:

```json
{ "sizeMb": 100, "copies": ["pages", "snapshot"], "hashSplitN": 4 }
```

The response has one JSON object for each line, and a `result` line for each copy method:

- `copiesUsed` is the method that each new partition used. It is `pages` when the partition has no snapshots.
- `splitMs` has the times from the request of the split:
  - `cutover`: the new partitions own the keys. With a page copy, they do not have the data yet.
  - `completed`: each new partition has its data and accepts writes.
  - `cleaned`: the split has no more work. After a snapshot copy, each new partition first deletes the data that it does
    not own. A page copy has nothing to delete. The source keeps its data with both methods.
- `during.writes.maxMs` is the longest time that a write waited for the split. `before` has the latencies with no split.

Keep the connection open until the end. When it closes, the run stops, and you must delete the table of the last
`started` line with `DELETE /api/databases/:tableName` and the same `partitionOptions`.

Every request needs an `x-fokos-secret-token` header matching one of `FOKOS_API_TOKENS`.

`test/hurl/` holds end-to-end suites that run against a live deployment; see the `test:hurl` scripts
in `package.json`.
