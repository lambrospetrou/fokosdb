# RFC — A wire protocol level for safe gradual deploys and rollbacks

**State:** Implemented
**Date:** 2026-12-09
**Author:** Lambros

## Table of contents

1. [Overview and context](#1-overview-and-context)
2. [Goals and requirements](#2-goals-and-requirements)
3. [Milestones](#3-milestones)
4. [Proposed solution](#4-proposed-solution)
5. [Alternative options](#5-alternative-options)
6. [Frequently asked questions](#6-frequently-asked-questions)
7. [References](#7-references)

## 1. Overview and context

FokosDB runs as Workers and Durable Objects. Cloudflare deploys a new version of a Worker gradually.
During a gradual deploy, two versions of the code run at the same time:

- A deployment splits the traffic between at most two versions.
- Each Durable Object stays on the version that it started on until the next deployment.
- A Worker on the new version can call a Durable Object on the old version, and the opposite.
  Durable Objects on different versions call each other.
- A rollback moves the Durable Objects back to the old code, also after the new code wrote data.
  Cloudflare can roll back to any of the 100 most recent versions.

So each RPC between two FokosDB components can cross two releases.
A release must be able to change the format of an RPC and still work with the release before it, during a deploy and
after a rollback.

Today no RPC names the format that it uses:

- Each routed RPC carries `FokosRouteContext.schema: 2` (`sharding/route-context.ts`), but no receiver reads it.
- The `fokosRpc` control actions, the materialization calls, the coordinator recovery call, and the admin Durable
  Object methods carry no version.
- The topology fetch has `/internal/v1/` in its path and a `schema` in the header of its body
  (`sharding/topology-codec.ts`, `readHeader`). This is the only surface with a version.

When a release gets a request that a newer release wrote in a new format, one of these things occurs:

- It refuses the request with a validation error. The caller cannot retry a validation error.
- It ignores a new field and runs the request with the wrong behavior. This is the dangerous case.

The version field and its rules must be fixed before the first stable release.
After that release, a change to the version field itself is a breaking change.

### 1.1 Glossary

- **Protocol level** (`L`) — one integer in the code of a release. It names the wire format that the release sends.
- **Sender** — the component that sends an RPC request.
- **Receiver** — the component that runs the request and sends the answer.
- **Window** — the levels that a receiver accepts, `[min, L+1]`.
- **Level step** — one code module that converts a request up from level k-1 to level k, and an answer and an error
  down from level k to level k-1.
- **Answer level** — the level of the answer that a receiver sends.

## 2. Goals and requirements

### 2.1 In scope

- Each RPC between FokosDB components carries the protocol level of the sender, in a field whose name and place
  never change.
- A deploy from level `L` to level `L+1` causes no wrong behavior and no error that the caller cannot retry.
- A rollback from level `L+1` to level `L` causes no wrong behavior and no refused RPC.
- A receiver refuses a level outside its window with one frozen error, before the request has an effect.
- A later release can accept callers that are more than one level older. It adds code and lowers a private constant,
  with no change to the wire format.
- Tests prove that each release reads the formats of its window.
- Each type that crosses an RPC boundary is in one directory, `src/protocol/`, so that each wire change is a change
  in that directory.

### 2.2 Out of scope

- **The format of stored data.** Items, the identity, the import records, and other stored records live for years.
  A wire format lives for one deploy. A later RFC defines the stored-format rule, after this RFC is built.
  Section 4.2.12 gives the link between the two rules.
- **A deploy from a release before level 1.** The code before level 1 sends no `protocol`, and no stable release
  exists before level 1. So the first release with the protocol needs no rule for a deploy from an older release.
- **Push sinks.** A push target is user code. The semver of the package covers its format, not this protocol.
- **The format of the encoded topology body.** The keeper builds a body once, stores it, and serves the stored bytes
  to readers of every version. So the body has the lifetime of stored data, and it has its own format version.
  Section 4.2.10 gives the rules that it must follow.
- **A host of the sharding library that is not FokosDB.** The sharding library is also published on its own.
  The level of this RFC covers the sharding layer and FokosDB together. A different host needs its own rules for
  its own operations.
- **Callers more than one level older than the Durable Objects.** An example is a `FokosDB` client in a separate
  Worker script that deploys on its own schedule. Release 1.0 has `min = L-1`. Section 4.2.6 gives the rules to
  lower `min` later.
- **A deploy or a rollback of more than one level.** Section 4.2.11 gives the result.
- **An option to choose the level.** The library version controls the level. No user option, no host option, and no
  hold exist.

### 2.3 Requirements

- The protocol must add no network round trip.
- A sender must keep no state about the level of a receiver.
- The receiver check must run before the request has an effect, so a refused request applied nothing.
- The format of the refusal error must never change, because every later release must read it.

## 3. Milestones

0. **M0 — The `src/protocol` directory.** Move each request, answer, and error type of the RPC boundaries, and each
   type that they use, into `src/protocol/` (section 4.2.15). Add the two lint rules of that section. Update the
   package layout in `AGENTS.md`. M0 changes no behavior and no wire format, and the tests do not change.
   After M0, each later wire change is a change in `src/protocol/`, and M1 changes each boundary type in one place.
1. **M1 — The level, the check, and the error.**
   - The code has the level constant, with `L = 1`.
   - Each surface of section 4.2.2 carries `protocol`. It replaces `FokosRouteContext.schema`.
   - Each receiver checks the level first and refuses with `protocol_version_unsupported`.
   - The step runner of section 4.2.5 exists, with an empty list of steps.
   - A router relays the level of the sender (section 4.2.5).

   After M1, a request with an unknown level fails cleanly, and the 1.0 wire format is fixed.
2. **M2 — Retries of the refusal.** The `FokosDB` client, the coordinator, the repartition jobs, the admin outbox,
   and the materialization export retry the refusal as section 4.2.9 gives.
   After M2, a deploy that a user does wrong causes an error that the caller can retry, not a failed job.
3. **M3 — Tests and documentation.**
   - The tests of section 4.2.13 run, including the frozen fixtures and a test level step.
   - The user documentation has the table of levels and the deploy and rollback rules of section 4.2.11.

   After M3, the first release that raises the level can prove that it reads the level before it.

## 4. Proposed solution

### 4.1 High-level overview

Each release has one integer, the protocol level `L`. Each message carries the level of its sender.
Each release makes the same promise:

1. It sends only the format of its own level `L`.
2. It reads the formats of the levels `L-1`, `L`, and `L+1`.

A receiver checks one thing first: the level of the sender is inside its window `[min, L+1]`.
`min` starts at `L-1`. When the level is outside the window, the receiver answers the frozen error
`protocol_version_unsupported` before any effect. The caller can retry it.

The promise holds because of one rule for the maintainers: **the reader comes first.**
A release can send a new format only when the level before it already reads that format.
So a format change takes two releases that each raise the level by 1: first the reader, then the sender.
A release that does not change the wire code keeps its level.

Example: feature F needs a new format of the `putItem` request.

| Release | Level | Change | Sends | Reads |
| --- | --- | --- | --- | --- |
| 1.0 | 1 | | f1 | f1 |
| 1.0.1 | 1 | a fix with no wire change | f1 | f1 |
| 1.1 | 2 | adds the reader of the F format | f1 | f1, F |
| 1.2 | 3 | starts to send the F format | F | f1, F |
| 1.3 | 3 | a feature with no wire change | F | f1, F |
| 1.4 | 4 | removes the f1 code | F | F |

Each pair of levels next to each other works in both directions:

- **Deploy 1.1 → 1.2.** 1.1 reads the F format that 1.2 sends. 1.2 reads the f1 format that 1.1 sends.
- **Rollback 1.2 → 1.1.** 1.1 reads the F format. When the stored data of F follows the stored-format rule, nothing
  stops.
- **A user who deploys 1.0 → 1.2.** The levels 1 and 3 differ by 2, so each side refuses the other before any
  effect. The caller retries until a deadline, and then gets a clean error.

The receiver code uses level steps, in the same way as Stripe uses version change modules.
The receiver converts a request up to its current shape, and the handler runs only on that shape.
Then the receiver converts the answer down to the answer level.
Release 1.0 has no steps. The steps let a later release accept older callers with no wire change.

```
 sender, level 3                                receiver, level 2, window [1, 3]
 ───────────────                                ────────────────────────────────
 send at own level ──────── protocol: 3 ──────► check 3 in [1, 3]: yes
                                                 up steps: none (level 2 reads level 3)
                                                 run the handler on the current shape
                                                 answer level = min(2, 3 + 1) = 2
                    ◄──────── level 2 answer ─── (level 3 reads level 2)

 sender, level 4 ─────────── protocol: 4 ──────► check 4 in [1, 3]: no, nothing runs
                    ◄── protocol_version_unsupported {senderLevel: 4, receiverLevel: 2, min: 1, max: 3}
 retry with backoff until the deadline
```

### 4.2 Technical details

#### 4.2.1 The protocol level

There is one protocol level for the whole package, not one for each RPC method. The sharding runtime is an internal
part of FokosDB, so one level covers the routed operations and the sharding control actions.

The level and `min` are constants in `protocol/sharding/` (section 4.2.15). The sharding library cannot import a
FokosDB module, but both layers can import `protocol/sharding/`. So both layers read the same constants.
No layer gets the level as an option.

The level is separate from the package version. Release 1.0 has `L = 1`.

The rules for the level:

- A release that changes the wire code of either layer in any way raises `L` by exactly 1. This includes a release
  that only adds a reader.
- Every other release keeps `L`.
- Two releases with the same level have the same wire behavior.
- The release notes give the level of each release.

#### 4.2.2 The `protocol` field

Each RPC carries `protocol`, the level of the sender, as a top-level integer in a fixed argument of the method.
The name and the place never change, also when the rest of the argument changes.

| Surface | Methods | Where `protocol` goes |
| --- | --- | --- |
| Routed operations | each public method of `FokosDBPartitionDO` and `FokosDBTransactionCoordinatorDO` that calls `dispatch`, and `applyLatestImages` | the route context, in place of `schema` |
| Calls with a route context that are not routed | `gsiWriteEntries`, `adminForceResolveTransaction` | the route context |
| Sharding control actions | `fokosRpc(action, req)`: `init`, `startImport`, `migrationPull`, `migrationAck`, `executeLocal`, `requestPromotion`, `status`, `prepareDestroy`, `destroy`, and the others | `req` |
| Calls with one argument | `recoverTransactionForParticipant(req)` | `req` |
| Calls with no object argument | `fokosGsiTargetIds()`, and the admin Durable Object methods `registerRepartition`, `resetShardGroup`, `getTopology`, `getRangeTopology` | a new first argument `{ protocol }` |

M1 adds the field to each method of this table. A method that is added before release 1.0 must also carry the field.

The answer of `getTopology` and `getRangeTopology` follows the level. The encoded body inside the answer is opaque
bytes with its own format (section 4.2.10). The topology fetch over HTTP keeps the path `/internal/v1/`. The path
names the endpoint, not the level.

#### 4.2.3 The receiver check

The receiver has a window `[min, L+1]`:

- `L+1` is fixed by the promise of section 4.1.
- `min` is a private constant of the receiver. It starts at `L-1`. It is not part of the wire format, so a later
  release can lower it with no wire change (section 4.2.6).

The receiver reads `protocol` first. The check runs before any other parse, before `#ensureIdentity`, before a gate,
and before the operation runs. So a refused request applied nothing, and it read no storage.

The check runs in these places:

- `dispatch` of the sharding runtime, for each routed operation.
- `fokosRpc` of the sharding runtime, for each control action.
- The start of each method that is not routed.

When `protocol` is missing, is not an integer, or is outside the window, the receiver refuses the request.

A Durable Object can also call `dispatch` or `fokosRpc` of its own runtime in-process, with no RPC. An example is
`statusView` of `FokosDBPartitionDO`, which calls `this.fokos.fokosRpc("status", {})`. An in-process call must
pass its own level `L`, so the check accepts it.

#### 4.2.4 The refusal error

`protocol_version_unsupported` is a `FokosUnavailableError` in the sharding codes, because the sharding runtime does
the check. Its attributes are:

```ts
{ senderLevel: number | null; receiverLevel: number; min: number; max: number }
```

- `senderLevel` is the level of the request. It is `null` when the request has no valid level.
- `receiverLevel` is `L` of the receiver.
- `min` and `max` are the window of the receiver.

The category, the code, and these attributes are frozen from release 1.0. Every later release must read them.
A later release can add an attribute. It must not remove or rename one.

#### 4.2.5 Level steps and the step runner

Each message type has one current shape. The handlers see only the current shape.

Each level change that changes a shape is one level step module. A step from level k-1 to level k has:

- `up`: converts a request at level k-1 to a request at level k;
- `down`: converts an answer and an error at level k to level k-1.

A step that changes no shape of a message type does nothing for that type.

**Receive.** The receiver does these steps for each request that it runs itself:

1. It checks the level (section 4.2.3).
2. It decodes the request.
3. It applies the `up` steps from the level of the sender to `L`.
   A request at level `L+1` needs no step, because the rule of section 4.2.6 makes sure that level `L` reads it.
4. It runs the handler on the current shape.
5. It builds the answer in the current shape.
6. It applies the `down` steps from `L` to the answer level.

The level steps of the FokosDB operations belong to FokosDB. The host gives them to the runtime in the descriptor of
each operation (`FokosOperation` in `sharding/runtime-types.ts`). The level steps of the runtime's own shapes, for
example the `fokosRpc` actions and the envelope, belong to the sharding library.

**The answer level** is `min(L, senderLevel + 1)`:

- Inside the window `[L-1, L+1]` of release 1.0, the answer level is always `L`, so no `down` step runs.
  The sender reads `L`, because its own window includes `L`.
- When a later release lowers `min`, an older sender gets its answer at its own level + 1, which it reads.

**Send.** A component that builds a request sends it at its own level `L`. A receiver at level `L+1` converts the
request up. A receiver at level `L-1` reads it because of the rule of section 4.2.6.

**Relay.** A router that forwards a `one_owner` or a `walk` request does not build a new body. It relays the request:

1. It reads only the keys of the request, through the footprint of the operation, and runs no level step.
2. It forwards the request body unchanged, with the level of the original sender, not with its own level.
3. It reads only the routing part of the answer envelope (`servedBy`), adds its own hop, and passes the answer value
   through unchanged.

So the last receiver sees the real level of the body. It runs the right `up` steps, and it answers at the answer
level of the original sender. Today `#forwardTo` builds the route context of the next hop from the router's own
route context, so M1 must keep the level of the incoming request there.

A router reads the keys of a body at another level of its window. So a level step must not move or rename the key
fields of a request. A change to the key fields follows the rule "the reader comes first" (section 4.2.6).

**Fan-out.** A router that runs a `fan_out` operation builds new sub-requests with the host function `split`, and it
builds the answer with `merge`. So it is a sender:

1. It converts the request up to its own level `L`. A request at level `L+1` needs no step.
2. It runs `split`. Each sub-request carries the higher of `L` and the level of the original sender. A sub-request
   from a sender at level `L+1` can hold a field that only level `L+1` sends, and level `L` reads that field because
   of the rule of section 4.2.6. So the router keeps the field, and the next hop reads it as level `L+1`.
3. It runs `merge` on the answers of the parts, at its own level.
4. It converts the merged answer down to the answer level of the original sender.

**A call that re-enters `dispatch`.** `recoverTransactionForParticipant(req)` calls the routed `recoverTransaction`
with the coordinator's own route context. It must remove `protocol` from `req`, and it must pass the level of the
participant in the route context of the inner call. Then the inner call relays like any routed request.

Release 1.0 has an empty list of steps. The step runner and its tests ship in 1.0.

#### 4.2.6 Rules for the maintainers

1. **A wire change raises the level by 1** (section 4.2.1).
2. **The reader comes first.** A level can send a new shape only when the level before it already reads that shape.
   This also applies to a change in the protocol behavior, for example a new 2PC step or a new migration step,
   because a level step converts a shape and not a behavior.
3. **To remove old code,** a release can drop the steps and the readers below its `min`.
4. **To lower `min`,** a release adds the `up` and `down` steps for the older levels, then lowers the constant.
   Each `down` step must express every answer of its message type. When a `down` step cannot express an answer,
   the receiver must find this out and refuse the request before it has an effect. Otherwise a write applies, and
   the old caller cannot read its answer.
5. **Stored formats follow the same rule.** A release writes only the stored formats that level `L-1` reads
   (section 4.2.12).

#### 4.2.7 What needs a new level

A change needs a new level when an older reader would read the message wrong:

- a field is removed or renamed;
- a field gets a new meaning or a new unit;
- an enum gets a new value, also in an answer or in an error;
- a request gets a new optional field that changes the behavior. An older receiver ignores the field with no error,
  so it runs the request with the wrong behavior;
- a field changes its type, for example from a number to an object;
- a step of the protocol behavior changes.

A change needs no new level when an older reader can safely ignore it:

- a new optional field that the receiver can ignore with the same result, for example a hint;
- a new error attribute;
- a new error code in an existing category, because error codes are open
  (`docs/agent-plans/2026-11-27-open-error-codes.md`).

When a reviewer is not sure, the change gets a new level.

#### 4.2.8 Messages stored and sent later

Some messages are stored and sent later. Examples:

- the events of the admin outbox (`server/admin-outbox.ts`), which `registerRepartition` receives;
- the operations that a coordinator stores for its participants;
- the changes that a partition exports to its materialization Durable Object.

The sender must store each such message in a storage format, never as a finished wire message. It encodes the wire
message at the time of the send, at its own level. The storage format follows the stored-format rule, because a
release can read a row that an older release wrote.

The topology event has `schema: 1` today (`sharding/topology-encode.ts`, `topologyEventFromWire`). M1 keeps that
value as the storage schema of the event, and the `registerRepartition` call carries `protocol` beside it.

**Tokens that the user holds.** A query cursor or a scan cursor goes to the user and comes back later, also after a
deploy or a rollback. So a cursor has the lifetime of stored data. Today the decoder refuses each cursor version
except `CURSOR_VERSION` with a validation error, which the caller cannot retry (`shared/query/cursor.ts`).
A cursor format must follow the rule "the reader comes first": a release can give out a new cursor version only when
the level before it reads that version. A release keeps the reader of a cursor version for as long as the
stored-format rule keeps readers.

#### 4.2.9 Retries of the refusal

The refusal comes before the request has an effect, so a retry is safe for a read and for a write.
This is the same property as `partition_migrating`.
In a supported deploy the refusal does not occur. It occurs only when a deploy or a rollback goes more than one level.

| Sender | Behavior |
| --- | --- |
| `FokosDB` client | It retries `protocol_version_unsupported` like `partition_migrating`: with backoff, until `partitionMigratingRetryDeadlineMs` (default 15,000 ms). After the deadline it gives the error to the user. A multi-partition write to a coordinator follows the same rule, because the coordinator refused before it stored the transaction. |
| Coordinator, `PREPARING` | The refusal is a transient prepare error. `isFatalPrepare` already returns true only for `FokosValidationError` and `FokosUnprocessableError`, so it returns false for the refusal, and also for a refusal that a router wraps in `partition_fanout_failed`. A test must keep this. The first drive retries the prepare `prepareMaxAttempts` times, and then the coordinator cancels the transaction. The caller gets `transaction_cancelled`, and the failed participant has the code `protocol_version_unsupported`. The refusal comes only from a deploy of more than one level, which does not clear inside the hold deadline, so a wait in `PREPARING` only holds the locks of the other participants longer. A `tx_recovery` drive of a transaction that is already `PREPARING` keeps it `PREPARING` until the hold deadline, as for each other error that is not fatal. |
| Coordinator, `COMMITTING` and `CANCELLING` | The coordinator retries the commit or the cancel until every participant accepts it. The coordinator never goes from `COMMITTING` to `CANCELLING`. |
| Repartition jobs (`init`, `startImport`, `migrationPull`, `migrationAck`) | The job retries, as it does for other errors that the caller can retry. |
| Admin outbox, materialization export | The job keeps the row and retries it later, as it does for other errors that the caller can retry. |

#### 4.2.10 The encoded topology body

The encoded topology body is not part of the level. It is a stored format that other components read:

- The keeper builds a body once, stores it in `fokos_topo_bodies`, and serves the stored bytes
  (`sharding/topology-keeper.ts`). A read never encodes.
- A body can stay unchanged for months, until the next repartition of its shard group.
- Workers Cache keys an entry by its path and its props (`server/topology-entrypoint.ts`), and all the versions of
  the Worker share the cache. A `stale-while-revalidate` of 600 s can serve a cached body for 10 minutes.

So the body has its own format version, the `schema` of its header (`sharding/topology-codec.ts`, `readHeader`).
The topology fetch keeps the path `/internal/v1/`. The admin Durable Object methods that give the body carry
`protocol` like every RPC (section 4.2.2), and the body inside their answer is opaque bytes.

The body format must follow two rules. The encoded topology spec owns them:

1. **The reader comes first.** The keeper builds a body in a new format only when the level before it reads that
   format.
2. **A stored body never becomes unreadable.** A release keeps the reader of each body format that a stored body can
   still have, or the keeper builds the body again when its format is older than the format that the keeper writes.

When a reader cannot read a body, the cache keeps the entry that it has, and a caller with no entry enters at a root
(`sharding/topology-cache.ts`, `refresh`). So a mistake in these rules makes routing slower, not wrong. Without rule
2, a shard group with no repartition keeps an old body that new readers refuse, and each request enters at a root.

#### 4.2.11 Deploy and rollback rules for users

The library version controls the level. The user does not set it.

- Each release states its level in the release notes, and the documentation has a table of levels.
- A deploy must go up at most one level.
- A rollback must go back at most one level.
- A user can skip any release that keeps the level.
- When the FokosDB Durable Objects and the Worker that calls them are in different Worker scripts, the rules apply to
  each pair of scripts that call each other.

When a user breaks a rule:

- A deploy of more than one level: each RPC between the two levels gets the refusal, before any effect. The callers
  retry until their deadline, and then the user gets the error. The data stays correct.
- A rollback of more than one level: the RPCs get the refusal in the same way. A Durable Object that holds stored
  data of a newer level also stops with `stored_record_schema_unknown`, or a check like it, until the user deploys
  a newer level again. The data stays correct.
- A transaction in `COMMITTING` or `CANCELLING` during such a deploy or rollback: a participant refuses `txCommit`
  or `txCancel`. The coordinator cannot leave `COMMITTING`, so the `tx_recovery` job retries with no deadline.
  The participant keeps the locks of the transaction, and the stale-lock recovery of the participant gets the answer
  `driving` from the coordinator. The keys of the transaction refuse writes until the user deploys a level that the
  two sides both accept. Then the transaction completes. This is correct, because `COMMITTING` is the point of no
  return, but the documentation must state it.

#### 4.2.12 The link to the stored-format rule

The two rules have different lifetimes:

- A wire format lives for one deploy. After a deploy is complete, no code of the older level runs, so a later level
  can drop its steps and readers.
- A stored format lives as long as the data. A release must read every stored schema that an older release wrote,
  until a migration rewrites the data.

The later RFC for stored formats uses the same structure:

- each stored record has a schema;
- the code converts an older record up when it reads it;
- a release writes only the stored formats that level `L-1` reads.

A stored message of section 4.2.8 follows the stored-format rule, not this RFC.

#### 4.2.13 Testing

- **Frozen fixtures.** Each level has sample requests, answers, and errors in files such as
  `test/wire-fixtures/level-1/`.
  - A release must decode the fixtures of each level in its window.
  - A release must send messages that are equal to the fixtures of its own level. The fixtures and the test use fixed
    values for IDs, tokens, and timestamps, so that equal means the same shape and the same values.
  - A reader release adds the fixtures of the new shape, so the next level must send exactly that shape.
- **Relay.** A router at one level forwards a request from a sender at another level. The test checks that the next
  hop gets the level of the sender, and that the answer value passes through unchanged. A second test does the same
  for a `fan_out` operation, and checks the level of each sub-request.
- **In-process calls.** `statusView` and each other in-process call of `dispatch` or `fokosRpc` pass the check.
- **Refusal.** A test sends a request with `protocol: 99`, and a request with no `protocol`, to each surface of
  section 4.2.2. Each answer is `protocol_version_unsupported` with the right attributes. The test checks that the
  request applied nothing and read no storage.
- **Step runner.** A test level step converts a request up and an answer down. The test checks the order of the
  steps and the answer level formula. So the scaffolding is tested before the first real step exists.
- **Retries.** A test subclass, like `ControlledPartitionDO` (`test/controlled-partition-do.ts`), answers the refusal
  for a time.
  - The client retries, and the call succeeds when the refusal stops. A second test checks that the client gives the
    error after the deadline.
  - A participant refuses the prepare: the coordinator retries the prepare, and then it cancels the transaction. The
    caller gets `transaction_cancelled` with the code of the refusal. A participant refuses the commit: the coordinator retries, and the transaction commits when the
    participant accepts.
- **Stability of the error.** A test fixes the category, the code, and the attribute names of
  `protocol_version_unsupported`, so that a change fails the test.
- **Mixed versions, later.** A test that installs the previous package as a dev dependency alias, for example
  `"fokosdb-prev": "npm:fokosdb@<previous>"`, and binds old and new Durable Object classes in one test Worker. It is
  not part of M1–M3.

#### 4.2.14 Performance

- The receiver check is one integer compare for each RPC.
- The `protocol` field adds about 12 bytes to each request.
- The protocol adds no round trip.
- With an empty list of steps, the step runner does no work. With steps, only a request from an older level runs
  them.
- A router that relays runs no level step.

#### 4.2.15 The `src/protocol` directory

Each type that crosses an RPC boundary is in `packages/fokosdb/src/protocol/`. Today the request and answer types
are in more than 15 files in `shared/`, `server/`, and `sharding/`, so a reviewer can miss a wire change.
With one directory, a change in `src/protocol/` tells the reviewer to check section 4.2.7.

The directory has two parts:

- `protocol/sharding/`: the shapes that the sharding library owns. Examples are the route context, the `fokosRpc`
  actions, the envelope with `servedBy`, and the migration pages.
- `protocol/fokosdb/`: the shapes of the FokosDB operations. Examples are `PutItemRpcRequest` and `PrepareRequest`.

The rules:

1. **`protocol/` imports nothing from outside `protocol/`.** A request type uses other types, for example the
   expression trees, the item data, the keys, and `FokosErrorWire`. Their wire shapes also move into `protocol/`.
   Otherwise a change to such a type changes the wire, and nothing in `protocol/` changes. A lint rule in
   `packages/fokosdb/oxlint.config.ts` enforces this rule.
2. **`sharding/` imports only from `protocol/sharding/`.** The sharding library uses no FokosDB module (`AGENTS.md`).
   `protocol/sharding/` imports nothing from `protocol/fokosdb/`. A lint rule enforces both.
3. **`client/`, `server/`, and `shared/` can import from both parts.** The client imports the types with
   `import type`, so its bundle does not grow.
4. **Old shapes only where a level step needs them.** The current shapes are the normal types. A level step module,
   for example `protocol/fokosdb/levels/level-2.ts`, holds the frozen older shapes that it converts, and its `up` and
   `down` functions. No type is copied for each level.
5. **The level constants are in `protocol/sharding/`**, so that both layers can import them (section 4.2.1).

The fixtures of section 4.2.13 live next to the shapes that they test.

## 5. Alternative options

### 5.1 A handshake or negotiation for each peer

Kafka asks each broker for the versions of each API (`ApiVersions`). Cassandra agrees on a messaging version for each
peer connection.

Not chosen. FokosDB has no long connections: each RPC is a new call to a stub. A handshake costs an extra round trip,
or it needs a cache of the version of each peer. That cache needs a size limit and an expiry, and a rollback makes a
peer older again.

### 5.2 A version range in each release, "send the lowest version", and an `accept` field

Each release has a range `[min, max]`. A sender uses the lowest version that can express the message, and each
request names the highest version that the sender reads, like the HTTP `Accept` header.

Not chosen. It needs three values (a range, a send version, and `accept`) where one level is enough. When every
release makes the same promise, the level of the sender tells the receiver what the sender reads.

### 5.3 A version gate for the whole system, raised after all nodes are upgraded

CockroachDB has a cluster version, MongoDB has `featureCompatibilityVersion`, and Kafka has `metadata.version`.
The new binary acts like the old one until the gate is raised.

Not chosen. The library cannot list all Durable Objects at low cost, so it cannot know when all of them run the new
code. A gate that the user raises is an operator step that is easy to forget or to do wrong. The rule "the reader
comes first" is the static form of this gate: the next release raises it, not the user.

### 5.4 A wide window from release 1.0

Zero accepts a wide window of client versions, for example clients from protocol 30 to 51, because a browser tab can
run old code for days.

Not chosen for 1.0. All FokosDB components ship in one package and deploy together, so `[L-1, L+1]` is enough.
The step runner and the private `min` let a later release widen the window with no wire change.

### 5.5 One version for each RPC method, or two numbers

Not chosen. Many numbers must stay in step, and the deploy rule must then hold for each one. The sharding runtime is
an internal part of FokosDB, so a change to it is a change to FokosDB.

### 5.6 The refusal goes to the user at once, or the caller retries with no limit

Not chosen. The refusal applied nothing, so a retry until the deadline hides a short mixed state from the user.
A retry with no limit blocks a request with no error when a user deploys more than one level.

## 6. Frequently asked questions

**Why not ignore an unknown field, like many JSON APIs do?**
An old receiver that ignores a field that changes the behavior runs the request wrong, and nobody sees an error.
Section 4.2.7 makes each such change a new level, and the rule of section 4.2.6 makes sure that the old receiver
reads it.

**Does release 1.0 pay a cost for this?**
One integer compare and about 12 bytes for each RPC. There is no extra round trip.

**Why does a format change take two releases?**
Because the release before the sender must already read the new format. Otherwise a rollback, or a mixed deploy,
gives the new format to code that cannot read it.

**Can a user skip releases?**
Yes, when the releases keep the level. A deploy must not go up more than one level.

**What happens to a transaction that runs during a deploy of more than one level?**
When a participant refuses the prepare, the coordinator retries the prepare and then cancels the transaction. The
caller gets `transaction_cancelled`, and nothing applied. When a participant refuses the commit, the coordinator retries until it accepts. Section 4.2.9 has the
detail.

**How does a later release support a `FokosDB` client in a separate Worker script that is many levels older?**
It adds the level steps for the older levels and lowers `min` (section 4.2.6). The wire format does not change.

## 7. References

- `docs/ideas/2026-11-24-public-api-and-wire-protocol-audit.md` (finding 24)
- `docs/ideas/2026-11-24-stored-state-audit-before-stable.md`
- `docs/agent-plans/2026-11-27-open-error-codes.md`
- `packages/fokosdb/oxlint.config.ts`
- `packages/fokosdb/src/sharding/route-context.ts`
- `packages/fokosdb/src/sharding/topology-codec.ts`
- `packages/fokosdb/src/sharding/topology-cache.ts`
- `packages/fokosdb/src/server/topology-entrypoint.ts`
- `packages/fokosdb/src/client/db.ts`
- [Gradual deployments with Durable Objects](https://developers.cloudflare.com/workers/versions-and-deployments/gradual-deployments/with-durable-objects/)
- [Cloudflare Workers rollbacks](https://developers.cloudflare.com/workers/versions-and-deployments/rollbacks/)
- [APIs as infrastructure: future-proofing Stripe with versioning](https://stripe.com/blog/api-versioning)
- [Zero 1.6 release notes](https://zero.rocicorp.dev/docs/release-notes/1.6)
