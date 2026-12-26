# Run with:
#   npm run test:hurl:run -- test/hurl/sanity.hurl
#
# Target the remote deployment (see test/hurl/vars_remote.env for configuration):
#   npm run test:hurl:remote -- test/hurl/sanity.hurl

# ── Put an already-expired item ────────────────────────────────────────────────
# This item will be deleted by the TTL sweeper during the test suite run, and is asserted further down.

POST {{base_url}}/api/rpc/{{database_name}}/putItem
Content-Type: application/json
{
  "hashKey": "ttl#expired",
  "data": "expired",
  "ttlAt": 1
}
HTTP 200

# ── Hello ──────────────────────────────────────────────────────────────────────

GET {{base_url}}/api/hello/world
HTTP 200
[Asserts]
jsonpath "$.message" == "Hello, world!"

GET {{base_url}}/api/hello/fokos
HTTP 200
[Asserts]
jsonpath "$.message" == "Hello, fokos!"

# ── putItem ────────────────────────────────────────────────────────────────────

POST {{base_url}}/api/rpc/{{database_name}}/putItem
Content-Type: application/json
{
  "hashKey": "user#001",
  "data": "Alice"
}
HTTP 200

# ── getItem (found) ────────────────────────────────────────────────────────────

POST {{base_url}}/api/rpc/{{database_name}}/getItem
Content-Type: application/json
{
  "hashKey": "user#001"
}
HTTP 200
[Asserts]
jsonpath "$.item" exists
jsonpath "$.item.data" == "Alice"
jsonpath "$.item.dataEncoding" == "utf8"

# ── getItem (not found) ────────────────────────────────────────────────────────

POST {{base_url}}/api/rpc/{{database_name}}/getItem
Content-Type: application/json
{
  "hashKey": "nonexistent#key"
}
HTTP 200
[Asserts]
jsonpath "$.item" not exists

# ── putItem with sortKey ───────────────────────────────────────────────────────

POST {{base_url}}/api/rpc/{{database_name}}/putItem
Content-Type: application/json
{
  "hashKey": "user#001",
  "sortKey": "profile",
  "data": "profile-data"
}
HTTP 200

POST {{base_url}}/api/rpc/{{database_name}}/getItem
Content-Type: application/json
{
  "hashKey": "user#001",
  "sortKey": "profile"
}
HTTP 200
[Asserts]
jsonpath "$.item" exists
jsonpath "$.item.data" == "profile-data"
jsonpath "$.item.dataEncoding" == "utf8"

# ── putItem with conditions ────────────────────────────────────────────────────

POST {{base_url}}/api/rpc/{{database_name}}/putItem
Content-Type: application/json
{
  "hashKey": "cond#item",
  "data": "v1",
  "condition": { "op": "not_exists", "args": [{ "ref": "hashKey" }] }
}
HTTP 200

# overwrite fails if item_not_exists condition is applied again
POST {{base_url}}/api/rpc/{{database_name}}/putItem
Content-Type: application/json
{
  "hashKey": "cond#item",
  "data": "v2",
  "condition": { "op": "not_exists", "args": [{ "ref": "hashKey" }] }
}
HTTP *
[Asserts]
status >= 400
status < 600

# ── deleteItem ─────────────────────────────────────────────────────────────────

POST {{base_url}}/api/rpc/{{database_name}}/deleteItem
Content-Type: application/json
{
  "hashKey": "user#001"
}
HTTP 200

POST {{base_url}}/api/rpc/{{database_name}}/getItem
Content-Type: application/json
{
  "hashKey": "user#001"
}
HTTP 200
[Asserts]
jsonpath "$.item" not exists

# item with sortKey is unaffected by deleting the bare hashKey
POST {{base_url}}/api/rpc/{{database_name}}/getItem
Content-Type: application/json
{
  "hashKey": "user#001",
  "sortKey": "profile"
}
HTTP 200
[Asserts]
jsonpath "$.item" exists

# ── deleteItem with conditions ─────────────────────────────────────────────────

POST {{base_url}}/api/rpc/{{database_name}}/deleteItem
Content-Type: application/json
{
  "hashKey": "cond#item",
  "condition": { "op": "exists", "args": [{ "ref": "hashKey" }] }
}
HTTP 200

# ── queryItems: two hash keys, different scanIndexForward ─────────────────────

POST {{base_url}}/api/rpc/{{database_name}}/transactWriteItems
Content-Type: application/json
{
  "items": [
    { "hashKey": "qi#asc", "sortKey": "s1", "operation": "put", "data": "asc-1" },
    { "hashKey": "qi#asc", "sortKey": "s2", "operation": "put", "data": "asc-2" },
    { "hashKey": "qi#asc", "sortKey": "s3", "operation": "put", "data": "asc-3" },
    { "hashKey": "qi#desc", "sortKey": "s1", "operation": "put", "data": "desc-1" },
    { "hashKey": "qi#desc", "sortKey": "s2", "operation": "put", "data": "desc-2" },
    { "hashKey": "qi#desc", "sortKey": "s3", "operation": "put", "data": "desc-3" }
  ]
}
HTTP 200

# query both hash keys: qi#asc ascending (default), qi#desc descending
POST {{base_url}}/api/rpc/{{database_name}}/queryItems
Content-Type: application/json
{
  "queries": [
    { "hashKey": "qi#asc", "scanIndexForward": true },
    { "hashKey": "qi#desc", "scanIndexForward": false }
  ]
}
HTTP 200
[Asserts]
jsonpath "$.count" == 6
jsonpath "$.items[0].hashKey" == "qi#asc"
jsonpath "$.items[0].sortKey" == "s1"
jsonpath "$.items[0].data" == "asc-1"
jsonpath "$.items[1].hashKey" == "qi#asc"
jsonpath "$.items[1].sortKey" == "s2"
jsonpath "$.items[1].data" == "asc-2"
jsonpath "$.items[2].hashKey" == "qi#asc"
jsonpath "$.items[2].sortKey" == "s3"
jsonpath "$.items[2].data" == "asc-3"
jsonpath "$.items[3].hashKey" == "qi#desc"
jsonpath "$.items[3].sortKey" == "s3"
jsonpath "$.items[3].data" == "desc-3"
jsonpath "$.items[4].hashKey" == "qi#desc"
jsonpath "$.items[4].sortKey" == "s2"
jsonpath "$.items[4].data" == "desc-2"
jsonpath "$.items[5].hashKey" == "qi#desc"
jsonpath "$.items[5].sortKey" == "s1"
jsonpath "$.items[5].data" == "desc-1"

# count the same two hash keys: no items on the wire, only the page counters
POST {{base_url}}/api/rpc/{{database_name}}/queryItems
Content-Type: application/json
{
  "queries": [
    { "hashKey": "qi#asc", "scanIndexForward": true },
    { "hashKey": "qi#desc", "scanIndexForward": false }
  ],
  "select": "count"
}
HTTP 200
[Asserts]
jsonpath "$.count" == 6
jsonpath "$.scannedCount" == 6
jsonpath "$.items" count == 0

# ── deleteItemsByQuery ─────────────────────────────────────────────────────────

# a page with a limit gives a cursor
POST {{base_url}}/api/rpc/{{database_name}}/deleteItemsByQuery
Content-Type: application/json
{
  "queries": [{ "hashKey": "qi#asc" }, { "hashKey": "qi#desc" }],
  "limit": 4
}
HTTP 200
[Captures]
delete_cursor: jsonpath "$.cursor"
[Asserts]
jsonpath "$.deletedCount" == 4

POST {{base_url}}/api/rpc/{{database_name}}/deleteItemsByQuery
Content-Type: application/json
{
  "queries": [{ "hashKey": "qi#asc" }, { "hashKey": "qi#desc" }],
  "cursor": "{{delete_cursor}}"
}
HTTP 200
[Asserts]
jsonpath "$.deletedCount" == 2
jsonpath "$.cursor" not exists

# ── transactWriteItems ─────────────────────────────────────────────────────────

POST {{base_url}}/api/rpc/{{database_name}}/transactWriteItems
Content-Type: application/json
{
  "items": [
    { "hashKey": "tx#item1", "operation": "put", "data": "value1" },
    { "hashKey": "tx#item2", "operation": "put", "data": "value2" },
    { "hashKey": "tx#item3", "sortKey": "sk", "operation": "put", "data": "value3" }
  ]
}
HTTP 200

# ── transactGetItems ───────────────────────────────────────────────────────────

POST {{base_url}}/api/rpc/{{database_name}}/transactGetItems
Content-Type: application/json
{
  "items": [
    { "hashKey": "tx#item1" },
    { "hashKey": "tx#item2" },
    { "hashKey": "tx#item3", "sortKey": "sk" }
  ]
}
HTTP 200
[Asserts]
jsonpath "$.items" count == 3
jsonpath "$.items[0].item" exists
jsonpath "$.items[0].item.data" == "value1"
jsonpath "$.items[0].item.dataEncoding" == "utf8"
jsonpath "$.items[1].item" exists
jsonpath "$.items[1].item.data" == "value2"
jsonpath "$.items[2].item" exists
jsonpath "$.items[2].item.data" == "value3"

# transactGetItems for a missing key reports not found within a committed result
POST {{base_url}}/api/rpc/{{database_name}}/transactGetItems
Content-Type: application/json
{
  "items": [
    { "hashKey": "tx#item1" },
    { "hashKey": "does-not-exist#999" }
  ]
}
HTTP 200
[Asserts]
jsonpath "$.items" count == 2
jsonpath "$.items[0].item" exists
jsonpath "$.items[1].item" not exists

# transactWriteItems with check operation
POST {{base_url}}/api/rpc/{{database_name}}/transactWriteItems
Content-Type: application/json
{
  "items": [
    { "hashKey": "tx#item1", "operation": "check", "condition": { "op": "exists", "args": [{ "ref": "hashKey" }] } },
    { "hashKey": "tx#item2", "operation": "delete" }
  ]
}
HTTP 200

# ── batchWriteItems / batchGetItems ───────────────────────────────────────────

POST {{base_url}}/api/rpc/{{database_name}}/batchWriteItems
Content-Type: application/json
{
  "items": [
    { "hashKey": "batch#item1", "operation": "put", "data": "batch-value1" },
    { "hashKey": "batch#item2", "sortKey": "sk", "operation": "put", "data": "batch-value2" },
    { "hashKey": "batch#never-written", "operation": "delete" }
  ]
}
HTTP 200
[Asserts]
jsonpath "$.results" count == 3
jsonpath "$.results[0].outcome" == "ok"
jsonpath "$.results[1].outcome" == "ok"
jsonpath "$.results[2].outcome" == "ok"
jsonpath "$.results[2].deleted" == false
jsonpath "$.unprocessedItems" count == 0

POST {{base_url}}/api/rpc/{{database_name}}/batchGetItems
Content-Type: application/json
{
  "items": [
    { "hashKey": "batch#item1" },
    { "hashKey": "batch#item2", "sortKey": "sk" },
    { "hashKey": "batch#never-written" }
  ]
}
HTTP 200
[Asserts]
jsonpath "$.items" count == 3
jsonpath "$.items[0].outcome" == "ok"
jsonpath "$.items[0].item" exists
jsonpath "$.items[0].item.data" == "batch-value1"
jsonpath "$.items[0].item.dataEncoding" == "utf8"
jsonpath "$.items[1].outcome" == "ok"
jsonpath "$.items[1].item" exists
jsonpath "$.items[1].item.data" == "batch-value2"
jsonpath "$.items[2].outcome" == "ok"
jsonpath "$.items[2].item" not exists
jsonpath "$.unprocessedKeys" count == 0

# ── putItem: same hashKey, multiple sortKeys ──────────────────────────────────

POST {{base_url}}/api/rpc/{{database_name}}/putItem
Content-Type: application/json
{
  "hashKey": "range#001",
  "sortKey": "sk#a",
  "data": "range-value-a"
}
HTTP 200

POST {{base_url}}/api/rpc/{{database_name}}/putItem
Content-Type: application/json
{
  "hashKey": "range#001",
  "sortKey": "sk#b",
  "data": "range-value-b"
}
HTTP 200

# each sort key is independently retrievable
POST {{base_url}}/api/rpc/{{database_name}}/getItem
Content-Type: application/json
{
  "hashKey": "range#001",
  "sortKey": "sk#a"
}
HTTP 200
[Asserts]
jsonpath "$.item" exists
jsonpath "$.item.data" == "range-value-a"

POST {{base_url}}/api/rpc/{{database_name}}/getItem
Content-Type: application/json
{
  "hashKey": "range#001",
  "sortKey": "sk#b"
}
HTTP 200
[Asserts]
jsonpath "$.item" exists
jsonpath "$.item.data" == "range-value-b"

# bare hashKey lookup misses when only sort-keyed entries exist
POST {{base_url}}/api/rpc/{{database_name}}/getItem
Content-Type: application/json
{
  "hashKey": "range#001"
}
HTTP 200
[Asserts]
jsonpath "$.item" not exists

# ── updateItem ─────────────────────────────────────────────────────────────────
# The database keeps its items between runs, so each run uses a new key. A created item starts at a version
# that depends on the earlier deletes of its partition, so the requests below capture it.

# an update of an absent item creates it
POST {{base_url}}/api/rpc/{{database_name}}/updateItem
Content-Type: application/json
{
  "hashKey": "upd#{{newUuid}}",
  "update": [{ "action": "set", "target": { "ref": "data", "path": "$.n" }, "value": { "val": 1 } }],
  "returnValues": "all_new"
}
HTTP 200
[Captures]
upd_key: jsonpath "$.item.hashKey"
upd_version: jsonpath "$.version"
[Asserts]
jsonpath "$.item.data" == "{\"n\":1}"
jsonpath "$.item.dataEncoding" == "json"

# an increment with a condition on the version returns the new item
POST {{base_url}}/api/rpc/{{database_name}}/updateItem
Content-Type: application/json
{
  "hashKey": "{{upd_key}}",
  "update": [
    {
      "action": "set",
      "target": { "ref": "data", "path": "$.n" },
      "value": { "fn": "+", "args": [{ "ref": "data", "path": "$.n" }, { "val": 1 }] }
    }
  ],
  "condition": { "op": "eq", "args": [{ "ref": "version" }, { "val": {{upd_version}} }] },
  "returnValues": "all_new"
}
HTTP 200
[Asserts]
jsonpath "$.item.data" == "{\"n\":2}"

# the same request again fails its condition, because the version moved
POST {{base_url}}/api/rpc/{{database_name}}/updateItem
Content-Type: application/json
{
  "hashKey": "{{upd_key}}",
  "update": [
    {
      "action": "set",
      "target": { "ref": "data", "path": "$.n" },
      "value": { "fn": "+", "args": [{ "ref": "data", "path": "$.n" }, { "val": 1 }] }
    }
  ],
  "condition": { "op": "eq", "args": [{ "ref": "version" }, { "val": {{upd_version}} }] }
}
HTTP 409
[Asserts]
jsonpath "$.code" == "condition_failed"

# ── Custom operations: a counter ──────────────────────────────────────────────
# The counter routes call the custom operations incrementCounter and readCounter of the partition that owns
# the counter. The database keeps its items between runs, so each run uses a new counter name.

# a counter that was never incremented reads as 0
GET {{base_url}}/api/counters/{{database_name}}/{{newUuid}}
HTTP 200
[Captures]
counter_name: url regex "/([^/]+)$"
[Asserts]
jsonpath "$.value" == 0

# each increment reads and writes the counter in one call, and returns the new value
POST {{base_url}}/api/counters/{{database_name}}/{{counter_name}}/increment
Content-Type: application/json
{
  "by": 5
}
HTTP 200
[Asserts]
jsonpath "$.value" == 5

POST {{base_url}}/api/counters/{{database_name}}/{{counter_name}}/increment
Content-Type: application/json
{
  "by": -2
}
HTTP 200
[Asserts]
jsonpath "$.value" == 3

GET {{base_url}}/api/counters/{{database_name}}/{{counter_name}}
HTTP 200
[Asserts]
jsonpath "$.value" == 3

# the handler writes an ordinary item, so getItem reads it
POST {{base_url}}/api/rpc/{{database_name}}/getItem
Content-Type: application/json
{
  "hashKey": "counter#{{counter_name}}"
}
HTTP 200
[Asserts]
jsonpath "$.item.data" == "{\"value\":3}"
jsonpath "$.item.dataEncoding" == "json"

# the route refuses a body that is not { by: integer }, and the counter does not change
POST {{base_url}}/api/counters/{{database_name}}/{{counter_name}}/increment
Content-Type: application/json
{
  "by": 1.5
}
HTTP 400

GET {{base_url}}/api/counters/{{database_name}}/{{counter_name}}
HTTP 200
[Asserts]
jsonpath "$.value" == 3

# ── Error: unknown rpcAction ───────────────────────────────────────────────────

POST {{base_url}}/api/rpc/{{database_name}}/unknownAction
Content-Type: application/json
{}
HTTP 404

# ── Error: invalid JSON body ───────────────────────────────────────────────────

POST {{base_url}}/api/rpc/{{database_name}}/putItem
Content-Type: application/json
```
invalid-json
```
HTTP 400

# ── Error: validation failure (missing hashKey) ────────────────────────────────

POST {{base_url}}/api/rpc/{{database_name}}/putItem
Content-Type: application/json
{
  "sortKey": "only-sort-no-hash"
}
HTTP 400
[Asserts]
jsonpath "$.error" == "Validation failed"

# ── Error: validation failure (missing data in putItem) ────────────────────────

POST {{base_url}}/api/rpc/{{database_name}}/putItem
Content-Type: application/json
{
  "hashKey": "some-key"
}
HTTP 400
[Asserts]
jsonpath "$.error" == "Validation failed"

# ── Error: retired TTL fields are rejected ────────────────────────────────────

POST {{base_url}}/api/rpc/{{database_name}}/putItem
Content-Type: application/json
{
  "hashKey": "ttl-conflict",
  "data": "test",
  "ttlSeconds": 60,
  "ttlEpochUTCSeconds": 9999999999
}
HTTP 400
[Asserts]
jsonpath "$.error" == "Validation failed"

# ── The expired item was deleted ───────────────────────────────────────────────
# The TTL sweep runs `ttlSweepDelayMs` (500 ms by default) after the write, and the suite can end before
# that, so the request retries until the sweep deleted the item: up to 30 times, 100 ms apart.

POST {{base_url}}/api/rpc/{{database_name}}/getItem
Content-Type: application/json
[Options]
retry: 30
retry-interval: 100
{
  "hashKey": "ttl#expired"
}
HTTP 200
[Asserts]
jsonpath "$.item" not exists
