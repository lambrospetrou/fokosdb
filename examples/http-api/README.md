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
subclass must.

`CounterPartitionDO` and `SearchPartitionDO` are the two custom hosts of `FokosShardingRuntime` that
the sharding demo uses. `src/demo2/` holds them.

## HTTP surface

| Method   | Path                             | Purpose                                                                                                                                                            |
| -------- | -------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `GET`    | `/api/hello/:name`               | Health check behind the auth middleware                                                                                                                            |
| `POST`   | `/api/rpc/:tableName/:rpcAction` | `putItem`, `getItem`, `deleteItem`, `updateItem`, `queryItems`, `deleteItemsByQuery`, `batchGetItems`, `batchWriteItems`, `transactWriteItems`, `transactGetItems` |
| `DELETE` | `/api/databases/:tableName`      | Destroy every partition of a table                                                                                                                                 |
| `GET`    | `/api/demo2/:demo/topology`      | The partition tree of one sharding demo (`demo1` or `demo2`)                                                                                                       |
| `POST`   | `/api/demo2/:demo/:action`       | One control-panel action of one sharding demo                                                                                                                      |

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

One `deleteItemsByQuery` request deletes one page:

```json
{
	"queries": [{ "hashKey": "user#1", "sortKeyCondition": { "op": "begins_with", "prefix": "event#" } }],
	"filter": { "op": "eq", "args": [{ "ref": "data" }, { "val": "done" }] },
	"limit": 1000
}
```

- While a `200` response has a `cursor`, send the same body again with that `cursor`. The job is complete only when a
  `200` response has no `cursor`. When an error response has `retryable: true`, wait and send the same body again.
- Without a `filter`, the request deletes each item that `queries` select. A body with an unknown field gets a `400`, so
  that a misspelled `filter` deletes nothing.
- A `path` of a filter reads JSON items only. The puts of this API store `data` as text, so each `path` of such an item is
  absent. A comparison with an absent `path` is false, but a `not` or a `not_exists` then accepts the item.

Every request needs an `x-fokos-secret-token` header matching one of `FOKOS_API_TOKENS`.

`test/hurl/` holds end-to-end suites that run against a live deployment; see the `test:hurl` scripts
in `package.json`.
