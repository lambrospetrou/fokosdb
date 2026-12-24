# RFC — An ExtendDB storage provider on FokosDB

**State:** Draft
**Date:** 2026-12-24
**Author:** Lambros
**Status:** Milestone 1 is built, in `packages/extenddb`. Section 1.4 has the results of the experiment before it.

## Table of contents

1. [Overview and context](#1-overview-and-context)
2. [Goals and requirements](#2-goals-and-requirements)
3. [Milestones](#3-milestones)
4. [Proposed solution](#4-proposed-solution)
5. [Alternative options](#5-alternative-options)
6. [Frequently asked questions](#6-frequently-asked-questions)
7. [References](#7-references)

## 1. Overview and context

### 1.1 The problem

ExtendDB is an open source server, in Rust, that speaks the DynamoDB API. It keeps its data in a storage backend, for
example PostgreSQL or SQLite. An application that uses a DynamoDB SDK can use ExtendDB with no code change.

FokosDB has the data model of DynamoDB, but it has its own API. An application that uses DynamoDB must change its code
to use FokosDB.

A FokosDB backend for ExtendDB removes that change. The DynamoDB SDK talks to ExtendDB, and FokosDB holds the items.

### 1.2 Glossary

- **Provider** — the Rust crate that implements the storage traits of ExtendDB on FokosDB.
- **Bridge** — the Cloudflare Worker that receives the requests of the provider and calls the FokosDB client.
- **Evaluator** — a WebAssembly module, built from the crate `extenddb-core`, that evaluates a condition expression and
  applies an update expression.
- **Catalog** — the data of ExtendDB that is not items: table definitions, tags, users, and policies.
- **Envelope** — the JSON object that FokosDB stores for one DynamoDB item.
- **Slot** — one of the 10 GSI definitions that each FokosDB table of the bridge has.

### 1.3 Facts of the current systems

The facts are about ExtendDB 1.3.0.

- One ExtendDB binary has one backend. `main` calls `extenddb_storage::set_backend` and then `extenddb_app::run`, so a
  backend can live outside the ExtendDB repository.
- The server factory of a backend returns `ServerComponents`: the storage engine, the catalog store, the credential
  store, and the background workers. The storage engine is `Arc<dyn StorageEngine>`, and each component can be replaced.
- `StorageEngine` joins 9 traits. Only `DataEngine`, with 13 methods, reads and writes items.
- The engine of ExtendDB parses each expression. The backend gets a syntax tree, and it must evaluate the condition and
  apply the update in one atomic step. The engine applies filters and projections itself.
- The SQLite backend gives its file to one server process at a time.
- The `callPartition` method of FokosDB runs a custom operation on the partition that owns a key, in one storage
  transaction and one round trip.
- FokosDB adds a one-byte tag to a binary key, and the tag counts against the key size limits.
- FokosDB refuses an item above 1 MiB (`MAX_ITEM_BYTES`).
- A FokosDB table cannot add or remove a GSI. The limit is 10. The option `captureChanges` turns on the export of the
  changes to the GSIs, and FokosDB supports it only on a new table.
- A partition stores the options of a table, and changes them only for a request with a higher `policyVersion`.
- The `version` of an item grows with each write. An item that is deleted and created again gets a higher `version`.

### 1.4 Results of the experiment

The experiment had a provider with the SQLite catalog, and a bridge under local `wrangler dev`. It served tables,
single-item operations, batches, Query, and Scan. It refused GSIs, LSIs, streams, and transactions.

| Check                                                                    | Result                                       |
| ------------------------------------------------------------------------ | -------------------------------------------- |
| A crate outside the ExtendDB repository wraps the SQLite backend         | Works, with no change to ExtendDB            |
| The evaluator runs in a custom partition operation                       | Works                                        |
| Size of the evaluator before `wasm-bindgen` removes its unused exports   | 851 KB, 244 KB with gzip                     |
| Time of one evaluation, 1 KB item, a condition and an `ADD`              | 18 µs                                        |
| Time of one evaluation, item with one 400 KB string                      | 0.7 ms                                       |
| 500 `ADD` updates of one item, 32 at a time                              | Final value 500, no error                    |
| ExtendDB suite `tests/python`, stock SQLite backend, dev mode            | 1379 passed, 32 failed                       |
| ExtendDB suite `tests/python`, FokosDB provider, dev mode                | 885 passed, 524 failed or had a setup error  |
| 10 GSI slots, with an empty slot, a binary key, and a slot filled later  | Works                                        |
| `captureChanges` turned on later, with a higher `policyVersion`          | New writes and rewritten items reach the GSI |

The failures of the provider have these causes:

| Cause                                                             | Tests |
| ----------------------------------------------------------------- | ----- |
| The test or its shared table uses a GSI                           | 330   |
| The test uses streams                                             | 141   |
| The same test fails on the stock SQLite backend                   | 32    |
| The test uses a transaction                                       | 13    |
| A key of the maximum DynamoDB size, which the limits then refused | 8     |

The key size failures passed after the limits changed to the values of section 4.2.2. The complete suite did not run
again after that change.

The experiment also found that a legal DynamoDB item can be larger than the item limit of FokosDB. A list of 120,000
one-digit numbers is below 400 KB in the size rules of DynamoDB, and is 1.2 MB as DynamoDB JSON. Section 4.2.3 has the
solution.

The times are from a local run. TODO: measure the latency of a deployed bridge.

## 2. Goals and requirements

### 2.1 In scope

- Tables: create, describe, list, update, and delete.
- `GetItem`, `PutItem`, `UpdateItem`, `DeleteItem`, `BatchGetItem`, `BatchWriteItem`, `Query`, and `Scan`.
- `TransactGetItems` and `TransactWriteItems` on the items of one table.
- TTL.
- GSIs, at most 10 for each table, also when `UpdateTable` adds or removes one.
- The users, the policies, and the authentication of ExtendDB, with no change.

### 2.2 Out of scope

- **Streams.** A push target of FokosDB sends only the latest state of an item, and a stream needs each change.
- **A transaction across tables.** A FokosDB transaction covers one table.
- **Backup and restore.** FokosDB has no consistent backup yet.
- **LSIs.** FokosDB has none. An LSI needs index rows that change with the item in one transaction.
- **Vector search.** It is an optional trait of ExtendDB.
- **Acceptance into the ExtendDB repository.** Its draft criteria need every feature. This is a later decision.
- **More than one ExtendDB server for one catalog.** The SQLite catalog permits one.
- **`ItemCount` and `TableSizeBytes` of `DescribeTable`.** The provider reports 0.

### 2.3 Requirements

- A request for a feature that is out of scope must fail with a clear error. It must never succeed in part.
- Each single-item write must be atomic, and must not need a retry when many clients write one item.
- A number must keep its 38 digits, and a sort key of type `N` must have numeric order.
- Each item that DynamoDB accepts must fit.
- The provider must not send a write again when it does not know if the first one was applied.
- The bridge must refuse a request that does not have its secret.
- ExtendDB must need no change.

## 3. Milestones

1. **Items.** The provider crate, the bridge, the evaluator, and the operations on tables and items, with the envelope
   of section 4.2.3 and the table cleanup of section 4.2.8. Done when each failure of the `tests/python` suite is a
   feature of a later milestone, is out of scope, or also occurs on the stock SQLite backend. Result, with ExtendDB
   v1.3.0: 821 tests pass, 489 need a refused feature, and 14 also fail on the stock SQLite backend. The suite uses GSIs
   in many shared tables, so milestone 3 also enables tests of the features of this milestone.
2. **Transactions and TTL.** Sections 4.2.5 and 4.2.6.
3. **GSIs.** Section 4.2.7. It waits for the work of sections 4.3.2 and 4.3.3 in FokosDB.
4. **Deployment.** The latency and cost of a deployed bridge, and a guide.

LSIs, transactions across tables, and streams each need their own specification.

## 4. Proposed solution

### 4.1 High-level overview

```
 DynamoDB SDK
      |  DynamoDB API
      v
+-------------------------- ExtendDB server ---------------------------+
|  ExtendDB engine: parse, validate, authorize, filter, project        |
|        |                                        |                    |
|        v                                        v                    |
|  Provider: items                     SQLite backend: catalog, users  |
+--------|-------------------------------------------------------------+
         |  HTTPS, JSON, secret
         v
+--------------------------- Cloudflare -------------------------------+
|  Bridge Worker: FokosDB client, evaluator for transactions           |
|        |                                                             |
|        v                                                             |
|  Partition DO: custom operation = read item + evaluator + write item |
+----------------------------------------------------------------------+
```

The provider wraps the SQLite backend of ExtendDB. SQLite keeps the catalog, and the provider sends each item operation
to the bridge. Each DynamoDB table is one FokosDB table.

A write goes to the partition that owns the item. There, a custom operation reads the item, runs the evaluator, and
writes the result, in one storage transaction. The evaluator is the code of ExtendDB, so a condition and an update
behave as they do on every other backend. No other write can come between the read and the write.

### 4.2 Technical details

#### 4.2.1 The provider crate

- `components` calls the server factory of the SQLite backend, and replaces `ServerComponents.engine` with
  `FokosEngine`. `FokosEngine` holds the SQLite engine.
- `FokosEngine` implements `DataEngine` itself. It passes the methods of the other traits to the SQLite engine, except
  the methods that sections 4.2.6 to 4.2.8 name.
- `create_table` and `update_table` answer `StorageError::Unsupported` for an LSI, a stream, and a vector index. The
  engine gives the client a `ValidationException` with the message.
- The backup, restore, and snapshot methods that a client can reach also answer `Unsupported`. The SQLite engine has no
  items, so a call that reached it would make an empty backup and report success.
- `create_table` also refuses a GSI until milestone 3, and `update_ttl` refuses to enable TTL until milestone 2.
- The configuration section is `[storage.fokosdb]`: the path of the catalog file, the URL of the bridge, the name of
  the environment variable that holds the secret, and the delay of the table cleanup.

#### 4.2.2 Tables and keys

The name of the FokosDB table is the `table_id` of ExtendDB. It is unique, so a new table with the name of a deleted
table never sees old items.

Each key is a `Uint8Array`:

| DynamoDB type | Bytes                                                                         |
| ------------- | ----------------------------------------------------------------------------- |
| `S`           | The UTF-8 bytes. DynamoDB sorts strings in this order.                        |
| `B`           | The bytes.                                                                    |
| `N`           | A sign, a biased exponent, and the digits, in an encoding that keeps the order |

The encoding of `N` is the one of the SQLite backend of ExtendDB. It gives `5` and `5.0` the same bytes.

A FokosDB string key and a FokosDB binary key are never equal. Thus the bridge uses string hash keys for its own
records, and no item of a user can have the same key. A Scan drops the records, and reads on until the page is full.

Each table has `rootTreesN: 10` and `hashSplitN: 4`. These values must never change, because they decide where an item is.

The key limits of the table are 2,049 bytes for the hash key and 1,025 bytes for the sort key. These are the limits of
DynamoDB plus the tag. FokosDB logs a warning for a limit above 2,048 bytes, and the warning is harmless here.

#### 4.2.3 The envelope

```ts
type Envelope =
	| ({ i: DynamoDbJson } & IndexKeys) // The item as DynamoDB JSON.
	| ({ z: string } & IndexKeys); // Base64 of the deflated DynamoDB JSON.
// One member for each slot that the item is in. Each value is a hex string.
type IndexKeys = { [slot in `g${0 | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9}`]?: { h: string; s: string } };
```

- DynamoDB JSON keeps each number as a string, so no digit is lost, and it keeps the type of each set.
- The evaluator writes `z` when the JSON text is larger than 512 KiB. A smaller item has no cost for compression.
- In a transaction, the limit for `z` is 8 KiB. FokosDB permits 16 MiB for one transaction, and DynamoDB permits 4 MB of
  items, which can be more than 16 MiB of DynamoDB JSON.
- `g0` to `g9` hold the GSI keys (section 4.2.7).

DynamoDB JSON can be many times larger than the DynamoDB size of an item. The experiment measured these values:

| Item                              | DynamoDB JSON | Deflate and base64 |
| --------------------------------- | ------------- | ------------------ |
| List of 120,000 one-digit numbers | 1,200,007     | 120,040            |
| List of 80,000 five-digit numbers | 1,120,007     | 345,772            |
| List of 190,000 `NULL` values     | 2,660,007     | 6,940              |
| 390,000 random text characters    | 398,302       | 440,896            |
| 390,000 control characters        | 2,340,008     | 228,072            |

Each compressed value is below 1 MiB, which is a constant in FokosDB (`MAX_ITEM_BYTES`). A test fills an item of 400 KB
with nine shapes of values, and checks that each envelope fits. A higher limit in FokosDB cannot replace the
compression: 190,000 `NULL` values are 2.66 MB, and the provider needs no change in FokosDB as it is.

#### 4.2.4 Operations of the bridge

Each request is one HTTPS `POST` to `/v1/<request>`, with a JSON body and the secret in the `Authorization` header. The
bridge compares the secret in constant time, and it refuses each other protocol version.

| Request    | FokosDB call                                | Notes                                              |
| ---------- | ------------------------------------------- | -------------------------------------------------- |
| `write`    | `callPartition` with the operation `writeItem` | Put, update, and delete, with an optional condition |
| `get`      | `getItem`                                   |                                                    |
| `query`    | `queryItems`                                | The start key becomes a bound of the sort key range |
| `scan`     | `scanItems`                                 | `exclusiveStartKey`, `segment`, `totalSegments`    |
| `transact` | `transactGetItems` and `transactWriteItems` | Section 4.2.5                                      |
| `in-segment` | `scanItems` with the limit 1              | Tells if a start key is in a scan segment          |
| `cleanup-add`, `cleanup-list` | `putItem`, `queryItems`  | Section 4.2.8                                      |
| `destroy`  | `destroy`                                   | Section 4.2.8                                      |

`writeItem` returns one of three results: done, condition failed, and validation error. It returns the old item and the
new item when the request asks for them, and the old item after a failed condition. A failed condition is a normal
result, not an exception. A put or a delete with no condition does not run the evaluator.

The syntax trees of ExtendDB cannot be serialized. A small crate, which the provider and the evaluator share, has a copy
of the trees that can. A new kind of node in ExtendDB is then a compile error in that crate, not a wrong result.

`query` and `scan` read one item more than the limit, so `LastEvaluatedKey` is absent on the last page.

ExtendDB asks if a start key is in a scan segment (`scan_key_in_segment`). The bridge answers `in-segment` from the
FokosDB error `scan_start_key_outside_segment`.

The provider maps the errors:

| Answer of the bridge                                       | Error of the provider | What the client gets      |
| ---------------------------------------------------------- | --------------------- | ------------------------- |
| Condition failed                                           | `ConditionFailed`     | `ConditionalCheckFailedException` |
| `item_locked_by_transaction`                               | `TransactionConflict` | `TransactionConflictException` |
| Another FokosDB error with `retryable: true`, or no answer | `Transient`           | HTTP 503                  |
| Any other error                                            | `Internal`            | HTTP 500                  |

The provider does not repeat a write after a lost answer, because an `ADD` could then apply two times. The client gets
503 and decides, as with DynamoDB.

#### 4.2.5 Transactions

The provider refuses a transaction on more than one table before it sends anything.

`TransactGetItems` is one `transactGetItems` call. A `read_conflict` becomes `TransactionConflict`.

`TransactWriteItems` runs in the bridge:

1. Read all items, and the idempotency record when the request has a token, with one `transactGetItems` call.
2. If the record exists and is not expired, answer a replay when its fingerprint is equal, else a mismatch. Stop.
3. Run the evaluator for each operation. If one fails, answer the reason of each operation. Stop.
4. Call `transactWriteItems`. Each operation has a condition: the `version` of step 1, or that the item does not exist.
   Add the idempotency record, with the same kind of condition, because an expired record can still exist.
5. If a condition or a lock refuses the transaction, start again at step 1. After 5 attempts, answer
   `TransactionConflict`.

This is correct for these reasons:

- Step 1 is a consistent read, so an answer of step 2 or step 3 is correct for the moment of that read.
- The `version` of an item never returns to an earlier value. Thus step 4 commits only when no item changed.
- The record commits with the items. After an unknown result, a retry with the same token finds the record, or finds
  that nothing was written.

The record has a string hash key made from a hash of the account and the token. It holds the fingerprint and the
creation time, and it expires after 10 minutes. The bridge compares the creation time itself, because FokosDB can show
an expired item until it deletes it.

`transactGetItems` refuses an answer above 16 MiB. The bridge then answers the DynamoDB error for a transaction
above 4 MB.

The FokosDB `clientRequestToken` is new for each attempt. FokosDB refuses a token that it saw with another payload, and
a second attempt can have another payload.

#### 4.2.6 TTL

When a table has a TTL attribute, each write sets `ttlAt` of the FokosDB item from the attribute. A value that is not a
number, or that DynamoDB ignores, sets no `ttlAt`. FokosDB deletes the expired items.

`update_ttl` changes the setting in the catalog, and then rewrites the existing items (section 4.2.7, backfill).

The TTL worker of the SQLite backend reads only its own empty tables, so it does nothing.

#### 4.2.7 GSIs

FokosDB cannot add a GSI to a table that exists, and DynamoDB can. Thus the materialization class of the bridge declares
10 generic GSIs, and each table has the same 10. Slot `n` has these keys:

```ts
{ kind: "gsi", targetId: `s${n}`,
  hashKey: { fn: "sqlite.unhex", args: [{ ref: "data", path: `$.g${n}.h` }] },
  sortKey: { fn: "sqlite.unhex", args: [{ ref: "data", path: `$.g${n}.s` }] } }
```

- The evaluator computes the index keys for each write, from the item and the key schema of each index. An item that has
  no value for an index key gets no entry in the slot, and FokosDB then keeps it out of the GSI.
- An index with no sort key gets a constant `s`.
- `limits.max_gsis_per_table` of ExtendDB must be 10. The provider refuses to start with a larger value.
- An entry holds the complete envelope. The provider applies the projection of the index to the result.
- The evaluator checks the types of the index keys with the functions of `extenddb-core`, before it writes.

A table with no index has `captureChanges` off, so it does not pay for the export. The first index turns it on, with a
higher `policyVersion`.

The provider keeps the slots of each table in the bridge, as one control record in a FokosDB table of its own. The state
of a slot is `free`, `filling`, `active`, or `clearing`:

```
free --(UpdateTable adds an index)--> filling --(backfill done)--> active
active --(UpdateTable removes the index)--> clearing --(backfill done)--> free
```

**Backfill.** The provider scans the table, and calls a custom operation for each item. The operation reads the item,
computes the envelope again, and writes it if it changed. It is safe to repeat. After a restart, the provider starts the
backfill of each `filling` and `clearing` slot again. A slot in `clearing` cannot be used, so an entry of a removed
index never shows in a new index.

**Concurrent writes.** One process serves the catalog, so a lock in memory is sufficient. Each table has a read-write
lock around its slots and its TTL attribute. A write holds the read side until the bridge answers. A change of a slot
takes the write side, stores the new state, and then starts the backfill. Thus each write that the backfill can miss
already uses the new state.

A write whose answer is lost can still run later. Thus each write carries a deadline, 30 seconds after the provider
sends it, and `writeItem` and the transactions refuse a write after its deadline. A change of a slot also waits for the
deadline of each write that got no answer.

`DescribeTable` reports `CREATING` for an index in `filling`, and `DELETING` for an index in `clearing`.

#### 4.2.8 Table cleanup

`delete_table` must delete the items in FokosDB, also when the server stops in the middle.

1. Write a cleanup record to the control table, with the identity of the catalog, the `table_id`, the account, and the
   name of the table.
2. Delete the table from the catalog.
3. After 2 minutes, call `destroy`, and then delete the record. A request with cached table data can write until then:
   ExtendDB caches the table data for 60 seconds by default. The delay is the option `delete_delay_seconds`. It must be
   longer than the configured cache time and the 30 seconds for which the provider waits for an answer.

A background task reads the records at the start and each minute. It destroys a table only when the catalog does not
have its `table_id`. Thus a failure between step 1 and step 2 deletes no data. It reads only the records of its own
catalog, so servers with different catalogs can use one bridge.

#### 4.2.9 Performance

- A single-item operation is one HTTPS request to the bridge and one RPC to a partition.
- A transaction is one HTTPS request, and at least two FokosDB transactions.
- Each write of a table with GSIs also writes to the materialization and to each GSI that the item is in.
- The evaluator runs in the partition, and a partition runs one operation at a time. TODO: measure the evaluation of a
  400 KB item with many attributes.

#### 4.2.10 Testing

- The `tests/python` suite of ExtendDB runs against the provider, with the version that the crates pin. A test can fail
  only when its message has a refusal of the provider, or when `conformance/expected-failures.txt` names it.
- A property test compares the byte order of the key encoding with the order of the values.
- A property test writes and reads items of at most 400 KB, with each type and with control characters.
- A concurrency test runs `ADD` updates and transactions on the same items, and checks the sum.
- A test stops the provider during a backfill and during a table delete, starts it again, and checks the result.

### 4.3 Decisions and dependencies

#### 4.3.1 Where the code lives

Decided: in this repository for now, as the package `packages/extenddb`. It moves to a repository of its own later. The
root commands `pnpm build` and `pnpm test` do not include it, so work on FokosDB needs no Rust toolchain.

#### 4.3.2 The start key of a GSI Query

A DynamoDB client can continue a GSI Query from any `ExclusiveStartKey`. `scanItems` of a FokosDB GSI has
`exclusiveStartKey`, but `queryItems` has only an opaque cursor. Many items can have the same GSI keys, so a bound of
the sort key is not sufficient.

Decided: FokosDB adds `exclusiveStartKey` to `queryItems` of a GSI. That is separate work, and milestone 3 needs it.

#### 4.3.3 GSIs on a table that exists

FokosDB will support a change of the GSIs of a table that has items. That is separate work, and milestone 3 waits for
it. Then review section 4.2.7 again: the generic slots, the backfill, and the late start of `captureChanges` are
probably not necessary.

## 5. Alternative options

- **The ExtendDB engine in a Worker.** The engine compiles to WebAssembly, and this removes the server. It also needs a
  new catalog on Durable Objects. The evaluator and the bridge operations stay useful for it, so it can come later.
- **Translate the expressions of DynamoDB to the expressions of FokosDB.** The numbers of DynamoDB have 38 digits, and
  its sets and its error messages have their own rules. A translation would have small differences, and each one is a
  silent error.
- **Read the item, evaluate in the provider, and write with a `version` condition.** This needs two round trips, and it
  must retry when many clients write one item.
- **The catalog in FokosDB from the start.** This permits more than one server, but it is about 180 methods of work
  before the first item. The SQLite backend already has them.

## 6. Frequently asked questions

**Is a read consistent?** A read of a table is always consistent. A read of a GSI is eventually consistent, as in
DynamoDB.

**What is lost when the machine of the server is lost?** The catalog file: the table definitions and the users. The
items stay in FokosDB, but the names of their tables are in the catalog. The operator must back up the file.

**Does the first milestone need a change in FokosDB?** No. Only the GSIs need changes (sections 4.3.2 and 4.3.3).

## 7. References

- [ExtendDB](https://github.com/ExtendDB/extenddb): `docs/manuals/12-extending-extenddb-storage.md`,
  `docs/rfcs/0002-backend-plugin-policy.md`, `docs/rfcs/0003-backend-acceptance-criteria.md`
- `docs/agent-plans/2026-12-10-custom-partition-operations.md`
- `docs/agent-plans/2026-10-17-coalesced-materialization-and-gsis.md`
- `docs/ideas/2026-11-17-consistent-backup-and-restore.md`
