# ExtendDB on FokosDB

[ExtendDB](https://github.com/ExtendDB/extenddb) is a server with the DynamoDB API. This package is an ExtendDB server
that keeps the items in FokosDB. A DynamoDB client uses it with no change.

```
DynamoDB SDK ──> ExtendDB server (Rust) ──HTTPS──> bridge Worker ──> FokosDB partitions
                 SQLite file: tables, users
```

This package is not published. It will move to a repository of its own.

## What works

|     | Feature                                                                                                                                              |
| --- | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| Yes | Tables, tags, users, and policies                                                                                                                    |
| Yes | `GetItem`, `PutItem`, `UpdateItem`, `DeleteItem`, `Query`, `Scan` with segments, and the batch operations                                            |
| Yes | Condition, update, filter, and projection expressions. The code of ExtendDB evaluates them                                                           |
| No  | Global and local secondary indexes, vector indexes, streams, transactions, time to live, and backups. A request for one gets a `ValidationException` |

`DescribeTable` reports 0 for `ItemCount` and `TableSizeBytes`.

## Parts

- `bridge/` — the Worker, with the FokosDB client and the Durable Object classes.
- `evaluator/` — the evaluator of ExtendDB for conditions and updates. It runs as WebAssembly in the partition.
- `server/` — the ExtendDB server, with the storage engine that calls the bridge.
- `wire/` — the formats that the server and the evaluator share.
- `conformance/` — the test suite of ExtendDB, against this server.

## Run it on your computer

You need Rust 1.94 or later with the target `wasm32-unknown-unknown`, and pnpm. Build FokosDB first, with `pnpm install`
and `pnpm build` in the root of the repository. Then, in this directory:

```sh
echo 'BRIDGE_SECRET=local-secret' > .dev.vars
pnpm dev # The bridge, on port 8787.
```

In a second terminal:

```sh
export FOKOSDB_BRIDGE_SECRET=local-secret
cargo run -p extenddb-fokosdb -- init --backend fokosdb --sqlite-path ./catalog.sqlite
cargo run -p extenddb-fokosdb -- serve --foreground
```

`init` writes `extenddb.toml` and shows the password of the administrator. The server listens on
`https://127.0.0.1:18443` with a certificate that `init` makes. `extenddb-fokosdb manage` creates the users and their
access keys. For development, a build with `--features dev-mode` serves plain HTTP and has a user already.

The section of this backend is:

```toml
[storage.fokosdb]
path = "/data/catalog.sqlite"
bridge_url = "http://127.0.0.1:8787"
# The environment variable that holds the secret of the bridge.
secret_env = "FOKOSDB_BRIDGE_SECRET"
# The time from DeleteTable to the delete of the items. It must be longer than the time for which ExtendDB caches the
# data of a table, which is 60 seconds by default.
delete_delay_seconds = 120
```

## Rules for operation

- **Back up the catalog file.** It has the tables and the users. The items stay in FokosDB, but without the catalog no
  table names them.
- Use one server for each catalog file. Servers with different catalogs can use one bridge.
- `extenddb destroy` removes the catalog only. Delete the tables first to delete their items.
- A write that gets HTTP 503 can have an effect, because only its answer was lost. Read the item before you repeat an
  update such as `ADD`.

## Tests

- `pnpm test:rust` — the unit and property tests of the crates.
- `pnpm test:bridge` — the bridge in the Workers runtime.
- `conformance/run.sh <checkout of ExtendDB v1.3.0>` — the Python suite of ExtendDB. A test can fail only when it uses a
  feature that this backend refuses, or when `conformance/expected-failures.txt` names it.

## A new version of ExtendDB

The crates pin one version, because ExtendDB changes its storage traits in minor releases. After a change of the
version, compare the lists in `server/src/delegate.rs` with the traits, and run the conformance suite of that version.
