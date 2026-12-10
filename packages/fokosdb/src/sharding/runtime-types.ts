/**
 * The public types of `FokosShardingRuntime`: the operation descriptors a host registers, the hooks it
 * implements, the envelope every operation returns, and the facts the primitive API reports.
 *
 * Nothing here is FokosDB code. A host declares its operations once as a spec type, and every other
 * signature of the runtime derives from it, so a call that names one operation and passes the request
 * of another does not compile.
 */
import type { FokosCompositeKey, KeyBytes } from "./key-codec.js";
import type { RoutingHash, RoutingHashSeedResolver } from "./hash-primitives.js";
import type { FokosPartitionIdentity, FokosPartitionRef, FokosRouteContext } from "./route-context.js";
import type { FokosSlice } from "./repartition-slice.js";
import type { FokosImportState, MigrationHost, RouteKey } from "./repartition-types.js";
import type { RepartitionKind, RepartitionState } from "./sharding-store.js";
import type { FokosRuntimeConfigOverrides } from "./runtime-config.js";
import type { RangeAncestorInfo } from "./types.js";
import type { FokosTopologyCacheOptions } from "./topology-cache.js";
import type { FokosPlatform } from "../shared/platform.js";

export type { RouteKey };

// ─── runtime options ─────────────────────────────────────────────────────────

export type FokosRuntimeOptions<TPolicy> = {
	/**
	 * A stub for one partition of the host's own class. Host code: it applies the host binding, the
	 * topology jurisdiction, and the policy location hint. The runtime never creates a stub itself. When
	 * the runtime needs a stub outside a request, it calls this with its own stored route context.
	 * The `this: void` annotation states that this callback does not use a receiver. TypeScript removes it from JavaScript output.
	 */
	stub(this: void, ctx: FokosRouteContext<TPolicy>, doName: string): DurableObjectStub;
	/**
	 * The runtime settings that the host overrides. The runtime merges them with
	 * `DEFAULT_RUNTIME_CONFIG`, validates the result, and throws on a value that is not valid. The
	 * runtime calls this at each use of a setting, so the callback must return valid values at any
	 * time. A throw degrades the object: every entry point except the `status`, `prepareDestroy`, and
	 * `destroy` actions answers `partition_init_failed`. The identity and the policy of a new
	 * partition do not exist before its first request. Absent: every setting takes its default.
	 */
	config?(this: void): FokosRuntimeConfigOverrides;
	/**
	 * Host code. The error of the host initialization, or undefined when it succeeded. The runtime
	 * calls this at each entry point and degrades the object the same way as for its own failed
	 * initialization. Absent: the host initialization cannot fail.
	 */
	hostInitError?(this: void): unknown;
	/**
	 * Host code. The admin outbox, or undefined when it is off. The runtime calls this at each use, after
	 * the partition has its identity, so the answer can depend on the policy. With an outbox, the
	 * transaction that completes a repartition also writes one outbox row, and the `admin_outbox` job
	 * sends each row through `send` until `send` resolves. Without one, the runtime writes no outbox row,
	 * and the job deletes the rows that remain.
	 */
	adminOutbox?(this: void): FokosAdminOutbox | undefined;
	/**
	 * Host code. The topology cache options, or undefined when the cache is off. The runtime calls this
	 * at each forward of a hash key, after the partition has its identity, so the answer can depend on
	 * the policy. Return the same object while the options do not change. With a cache, a router
	 * forwards a hash key to the deepest known hash partition of the topology, also for a key that its
	 * own forwards never showed. The host gives the `waitUntil` of its `DurableObjectState`. Without
	 * one, a router uses its hash arena only.
	 */
	topologyCache?(this: void): FokosTopologyCacheOptions | undefined;
	/**
	 * Host code. The seed of the routingHashes of a shard group, as 16 lowercase hex characters. The
	 * runtime stores it in the identity of a new partition and refuses a stored identity with another
	 * seed. Every client and every runtime of the shard group must use the same function. Default:
	 * `defaultRoutingHashSeedResolver`.
	 */
	routingHashSeedResolver?: RoutingHashSeedResolver;
	/** The clock, the timers, and the random values of the host. Absent: `systemPlatform`. */
	platform?: FokosPlatform;
};

export type FokosAdminOutbox = {
	/** Host code. Sends one entry to an admin DO, chosen from `eventType`. A throw means "retry later". */
	send(this: void, entry: { eventType: string; id: string; event: unknown }): Promise<void>;
};

// ─── the primitive API ───────────────────────────────────────────────────────

/** Each field reads its storage when a caller first reads it. Do not keep a value across an `await`. */
export type FokosLifecycle = {
	/** A router forwards every key after a split cutover; an owner serves its keys locally. */
	role: "owner" | "router";
	/** The import this partition was created by, or null for a root. `source` is the partition it imports from. */
	import: null | { state: FokosImportState; source: FokosPartitionRef; slice: FokosSlice };
	activeRepartition: null | { id: string; kind: RepartitionKind; state: "queued" | "planned" | "cutover" };
	/** True after the `prepareDestroy` action. Every operation is refused, and a host job or timer must make no transition. */
	destroying: boolean;
};

export type FokosOwner =
	| { kind: "local" }
	/** A speculative owner comes from a cache hint and is not a fact: the caller falls back on a miss. */
	| { kind: "remote"; target: FokosPartitionRef; speculative: boolean }
	| { kind: "out_of_range" };

/** One direct target of a router, in `target_index` order. Range children carry their composite interval. */
export type FokosChild = { ref: FokosPartitionRef; start: FokosCompositeKey | null; end: FokosCompositeKey | null };

/**
 * A position in the storage order `(routingHash, hk, sk)`, in its public form. An absent `hk` or `sk` is the
 * empty key, the minimum. The value comes from a host or over RPC, and an RPC does not keep the brand of a
 * `RoutingHash`, so `routingHash` is plain bytes here. The runtime checks it one time, when it normalizes the
 * position. The host treats it as opaque bytes: the first primary-key column of its rows.
 */
export type FokosStoragePosition = { routingHash: Uint8Array; hk?: KeyBytes; sk?: KeyBytes };

/**
 * Internal. A `FokosStoragePosition` after normalization: `routingHash` is a checked 8-byte `RoutingHash`,
 * and an absent `hk` or `sk` is the empty key. The range lookups use it as their composite key, so they
 * make no copy of it.
 */
export type NormalizedPosition = FokosCompositeKey & { routingHash: RoutingHash };

/** A half-open storage interval. A null end has no upper bound. */
export type FokosStorageInterval = { start: FokosStoragePosition; end: FokosStoragePosition | null };

// ─── the footprint ───────────────────────────────────────────────────────────

/**
 * One element of the footprint of a request. A host finds the part of its request that a span stands for
 * in one of two ways. The runtime gives each span its position in the footprint (the footprint index),
 * which is enough when the footprint has one span for each element of a list of the request. For any
 * other footprint, the host puts what it needs in `hostData`. {@link FokosRoutedOperation.footprint} has
 * an example of each way.
 *
 * A consumer of a value of this type must have a default branch: a later version can add a kind.
 */
export type FokosSpan<D = unknown> =
	/** An item. The runtime hashes `key.hashKey`. */
	(
		| { kind: "item"; key: RouteKey }
		/**
		 * Every position of one hash key, for a host that routes by a hash key with no sort key. It routes as
		 * the start of the hash key does. It cannot route inside a range tree: the runtime refuses it there.
		 */
		| { kind: "hash_key"; hashKey: KeyBytes }
		/** A position that names no item, for example the start of a slice read. */
		| { kind: "position"; position: FokosStoragePosition }
		/**
		 * A half-open storage interval. `hashKeyInterval` builds the interval of one hash key. A `walk` plans
		 * an interval across routingHashes in ascending order only.
		 */
		| { kind: "interval"; interval: FokosStorageInterval }
	) & {
		/**
		 * Data of the host, for example the part of the request that the span stands for. The runtime never
		 * reads it, and it does not cross an RPC: each partition calls `footprint(req)` again, so the value
		 * comes from the request at each hop. The runtime gives the span back with the same reference in
		 * `split`, `merge`, `walk`, `FokosLocalCall.spans`, and `hooks.admit`. A part of a clipped interval
		 * keeps the reference of the span it came from. The runtime can give one span to more than one call,
		 * so the host must not change it. Declare its type with the `span` type of the operation spec:
		 * `span: FokosSpan<MyData>`. {@link FokosRoutedOperation.footprint} has an example.
		 */
		hostData?: D;
	};

/** The spans of one request, in the order of the request. */
export type FokosFootprint<S extends FokosSpan = FokosSpan> = readonly S[];

/**
 * One planned visit of a request: one target partition, or this partition, with the spans that it
 * serves. An interval span is clipped to the part that the target serves, so two visits never serve
 * one position twice.
 */
export type FokosVisit<S extends FokosSpan = FokosSpan> = {
	target: FokosPartitionRef | "local";
	spans: readonly S[];
	speculative: boolean;
};

// ─── the envelope ────────────────────────────────────────────────────────────

/** What a partition did for the request. A partition that only forwarded is not in the list. */
export type FokosServedRole =
	/** Ran the local handler for its scope. */
	| "executed"
	/** Ran `merge` or `walk` over parts from other partitions. A router. */
	| "merged"
	/** Owns the scope but still imports it: its source ran the handler on its behalf. */
	| "read_through";

/**
 * One partition that served a scope of the request. Its identity is its scope: a hash `partitionId`
 * decodes to the root index and the child path, and a range `partitionId` to the hash key and the
 * interval it owns, so a router tests the keys of its own request against the node and needs no scope list.
 */
export type FokosRouteNode = {
	ref: FokosPartitionRef;
	actorId: string;
	/**
	 * The hash depth of this partition, or, for a range partition, of the hash partition that entered
	 * its tree. A range partition has no hash depth of its own, so the hash partition that forwards
	 * into its tree supplies the value, and a hash router above learns the depth of that partition.
	 */
	hashDepth: number;
	rangeDepth: number;
	role: FokosServedRole;
	/** Internal. The bounded ancestor boundaries of a range partition. A consumer must drop it. */
	_rangeAncestors?: RangeAncestorInfo[];
};

export type FokosRouting = {
	/** Every partition that served a scope of this request, once each, keyed by `ref.partitionId`. */
	servedBy: FokosRouteNode[];
	/** Total outbound partition RPCs in this response tree, forwards and read-throughs alike. */
	forwardCount: number;
	/** True when the byte cap dropped one or more nodes from `servedBy`. */
	servedByTruncated: boolean;
};

export type FokosEnvelope<T> = { value: T; routing: FokosRouting };

/** The routing without its internal hints, as `FokosRouter.unwrap` hands it to a Worker. */
export type FokosPublicRoute = Omit<FokosRouteNode, "_rangeAncestors">;
export type FokosPublicRouting = { servedBy: FokosPublicRoute[]; forwardCount: number };

// ─── signals and operations ──────────────────────────────────────────────────

export type FokosSignals = {
	/** Ask `hooks.evaluateSplit` whether this partition must split now. */
	evaluateSplit?: boolean;
	/** Keys that have grown past the host's own threshold. Each becomes a promotion request to its owner. */
	promotionCandidates?: Array<{ hashKey: KeyBytes; data?: unknown }>;
	/** Host jobs that must run by a deadline because of this result. */
	jobs?: Array<{ name: string; runAt: number }>;
};

/**
 * Handed to every `local` and `beforeForward` call. A handler reports signals through it, because it
 * knows facts its response does not carry. The runtime applies the signals after the handler returns
 * without throwing. The `executeLocal` action passes one whose `signal` is a no-op.
 */
export type FokosLocalCall = {
	signal(signals: FokosSignals): void;
	/**
	 * The end of the slice of the scope of this call that holds `pos`. The next slice starts at this end.
	 * Null is the end of the table. The scope is the owned interval of this partition, or the caller slice
	 * during a read-through. The slice of a hash scope ends at the first routingHash after `pos` whose
	 * promotion has cut over. It throws on a router, which owns no slice.
	 */
	ownedSliceEnd(pos: FokosStoragePosition): FokosStoragePosition | null;
	/**
	 * True when the scope of this call holds the key: the owned interval of this partition, or the caller
	 * slice during a read-through. A key of a promoted routingHash belongs to its range tree, and a router
	 * owns no key. It throws in `beforeForward`, which serves no scope.
	 */
	owns(key: RouteKey): boolean;
	/**
	 * The spans of the footprint that this call serves: the spans of its sub-request, with each interval
	 * clipped to the part that this partition serves. Empty for a `local` operation and for `beforeForward`.
	 */
	readonly spans: readonly FokosSpan[];
};

export type FokosOperationWhileMigrating = "throw" | "read_source";

/**
 * What an operation does while its partition is behind the destroy fence. A consumer of a value of this
 * type must have a default branch: a later version can add a value.
 */
export type FokosOperationWhileDestroying = "throw" | "allow";

/** The gates of a routed operation: what the runtime does around its handler. */
export type FokosOperationGates<Req, Res> = {
	/**
	 * "throw": while this partition imports, throw `partition_migrating`.
	 * "read_source": while this partition imports, run the same operation on the source partition.
	 */
	whileMigrating: FokosOperationWhileMigrating;
	/** The operation never writes partitioned data. Required for `whileMigrating: "read_source"` and for a `walk`. */
	readOnly?: boolean;
	/** Opaque to the runtime. Passed to `hooks.admit`. */
	admissionTag?: string;
	/**
	 * "sync" (default): `local` must return a value; a thenable throws `sharding_local_must_be_sync`.
	 * "async": `local` can await, and the host closes the cutover race itself with `dispatch` or `owns`.
	 */
	localMode?: "sync" | "async";
	local(req: Req, call: FokosLocalCall): Res | Promise<Res>;
	/**
	 * Runs on every partition the request passes through, owner or router, after admission and before
	 * the first remote call. For host work that is keyed by something other than a span. It must not
	 * write partitioned data by key. Its result is discarded.
	 */
	beforeForward?(req: Req, call: FokosLocalCall): void;
	/**
	 * Default: the runtime calls the method named after the operation on the target stub with the
	 * derived route context and the request. A host overrides it only when the remote method has another name.
	 */
	forward?(stub: DurableObjectStub, target: FokosRouteContext<unknown>, req: Req): Promise<FokosEnvelope<Res>>;
};

/** One remote or local part of a `fan_out` operation, as `merge` receives it. */
export type FokosPart<Req, Res> = { target: FokosPartitionRef | "local"; request: Req; result: Res };

/**
 * One part of a `fan_out` operation with the failure policy `collect` that failed: its admission or its
 * local handler threw, or its forward still failed after the cache-miss fallbacks. `error` takes the
 * place of the result. A remote error keeps the routing of the partition that raised it, with that
 * partition at the head of `servedBy`.
 */
export type FokosPartFailure<Req> = { target: FokosPartitionRef | "local"; request: Req; error: unknown };

type FokosFanOutBase<Req, S extends FokosSpan> = {
	/**
	 * Each owner gets one sub-request with all its spans, and one owner can apply before another fails.
	 * The runtime or the caller can then retry a sub-request, so the local effect of each span must be
	 * safe to repeat. A request whose footprint has no spans names no owner: the partition that gets it
	 * runs the handler.
	 */
	kind: "fan_out";
	/**
	 * Builds the sub-request of one owner: `req` with only the parts that `spans` came from. `spans` are
	 * the spans of that owner, in input order. `footprintIndexes[i]` is the position of `spans[i]` in
	 * `footprint(req)`. For a footprint built from `req.items`: `footprintIndexes.map((i) => req.items[i])`.
	 * For any other footprint, read the part from `spans[i].hostData`. {@link FokosRoutedOperation.footprint}
	 * has an example of each way.
	 *
	 * The footprint of the result must give exactly `spans`: the owner derives its spans from the
	 * sub-request again, so an extra part goes on to another owner, and a missing part breaks the one call
	 * for each owner. Keep the fields of `req` that are the same for each span, for example a transaction
	 * id. The runtime calls it for the local part, for each remote owner, and for the sub-request of a
	 * failed part that it gives to `merge`. Each call must give a new object, and must not change `req`.
	 */
	split(req: Req, spans: readonly S[], footprintIndexes: readonly number[]): Req;
};

/**
 * How the runtime runs the owners of the spans. A consumer of a value of this type must have a default
 * branch: a later version can add a kind.
 */
export type FokosExecution<Req, Res, S extends FokosSpan = FokosSpan> =
	/** All spans must have one owner, which gets the whole request. */
	| {
			kind: "one_owner";
			/** The answer when the spans have more than one owner. Returned, never thrown. Absent: `partition_misrouted`. */
			onManyOwners?: { answer: Res };
	  }
	| (FokosFanOutBase<Req, S> & {
			/** Each part carries the sub-request it was given, so a merge can answer for every span. */
			merge(parts: Array<FokosPart<Req, Res>>): Res;
			/** "fail_fast": stop at the first failure. "attempt_all": run every part, then throw if any failed. */
			failurePolicy: "fail_fast" | "attempt_all";
	  })
	| (FokosFanOutBase<Req, S> & {
			/**
			 * Gets every part, the failed parts included, and must not throw: `dispatch` returns its
			 * result. A part that fails does not stop the other parts.
			 */
			merge(parts: Array<FokosPart<Req, Res> | FokosPartFailure<Req>>): Res;
			/**
			 * "collect": run every part, and give each failed part to `merge` in place of its result.
			 * An error that `dispatch` throws then means that no handler ran on this partition or below it.
			 */
			failurePolicy: "collect";
	  })
	/**
	 * The host visits the owners of one interval span in storage order, and owns the budget, the early
	 * exit, and the folding of the answers. Read-only.
	 */
	| {
			kind: "walk";
			order(req: Req): "asc" | "desc";
			/**
			 * Cuts the request to the part of its interval in `spans`. The runtime calls it only in a
			 * read-through, for the part inside the caller slice. The footprint of the result must give
			 * exactly `spans`. `walk` builds the sub-request of each visit itself, and can use the same
			 * function. The footprint of a walk is one interval span, so `footprintIndexes` is `[0]`. The
			 * span carries its `hostData` ({@link FokosRoutedOperation.footprint}).
			 */
			split(req: Req, spans: readonly S[], footprintIndexes: readonly number[]): Req;
			walk(input: FokosWalkInput<Req, Res, S>): Promise<Res>;
	  };

export type FokosWalkInput<Req, Res, S extends FokosSpan = FokosSpan> = {
	request: Req;
	visits: readonly FokosVisit<S>[];
	/**
	 * The first position of the interval that `visits` does not cover, or null when the visits cover the
	 * whole interval. A plan stops at its limit of promoted routingHashes. A walk that serves every visit
	 * resumes at this position, for example with a cursor.
	 */
	resume: FokosStoragePosition | null;
	/** This callback does not use a receiver. TypeScript removes `this: void` from JavaScript output. */
	local(this: void, req: Req): Res | Promise<Res>;
	/**
	 * The part this visit answered. The runtime collects the route evidence of the visit into the
	 * routing of the whole walk, which `dispatch` returns, so the host folds a forwarded part exactly as
	 * it folds a local one. This callback does not use a receiver.
	 */
	forward(this: void, visit: FokosVisit<S>, req: Req): Promise<Res>;
};

/** An operation that the runtime routes: its footprint, its execution, and its gates. */
export type FokosRoutedOperation<Req, Res, S extends FokosSpan = FokosSpan> = FokosOperationGates<Req, Res> & {
	/**
	 * The spans of the request. The runtime calls it at each hop, so it must be pure and deterministic.
	 *
	 * `split` gets the spans of one owner, and must find the parts of the request that they came from. A
	 * footprint gives one of two ways to find them.
	 *
	 * The footprint index, when the footprint has one span for each element of a list of the request.
	 * `footprintIndexes[i]` is the position of `spans[i]` in the footprint, so it is also the position of
	 * its element in the list:
	 *
	 * ```ts
	 * // spec: commit: { req: { txId: string; items: Item[] }; res: CommitResult }
	 * footprint: (req) => req.items.map((item) => ({ kind: "item", key: keyOf(item) })),
	 * execution: {
	 *   kind: "fan_out",
	 *   split: (req, _spans, footprintIndexes) => ({ ...req, items: footprintIndexes.map((i) => req.items[i]) }),
	 *   // ...
	 * },
	 * ```
	 *
	 * `hostData`, for every other footprint: a request with no list, one span for each group of elements,
	 * or spans that a computation gives. Declare its type with the `span` type of the spec. Here the
	 * footprint has one span for each distinct tenant, so a position in it is not a position in
	 * `req.tenants`:
	 *
	 * ```ts
	 * // spec: purge: { req: { tenants: string[]; before: number }; res: PurgeResult;
	 * //                span: FokosSpan<{ tenant: string }> }
	 * footprint: (req) =>
	 *   [...new Set(req.tenants)].map((tenant) => ({
	 *     kind: "hash_key", hashKey: KeyCodec.encode(tenant), hostData: { tenant },
	 *   })),
	 * execution: {
	 *   kind: "fan_out",
	 *   split: (req, spans) => ({ ...req, tenants: spans.map((span) => span.hostData!.tenant) }),
	 *   // ...
	 * },
	 * ```
	 *
	 * In both ways, the footprint of the result of `split` gives exactly the spans that `split` got.
	 */
	footprint(req: Req): FokosFootprint<S>;
	execution: FokosExecution<Req, Res, S>;
};

/** An operation that runs on this partition only. It has no footprint. */
export type FokosLocalOperation<Req, Res> = {
	execution: { kind: "local" };
	/** Can be async: a `local` operation has no owner resolution to race against. */
	local(req: Req, call: FokosLocalCall): Res | Promise<Res>;
	/**
	 * "throw" (the default): behind the destroy fence, throw `partition_migrating`. "allow": answer
	 * behind the fence. Only a `local` operation can allow it: it runs no remote work, so it cannot add a
	 * repartition target after the fence.
	 */
	whileDestroying?: FokosOperationWhileDestroying;
	/**
	 * "throw": while this partition imports, throw `partition_migrating`. Unset: a `local`
	 * operation runs during an import, which only a handler that touches no imported rows can do.
	 */
	whileMigrating?: Extract<FokosOperationWhileMigrating, "throw">;
};

export type FokosOperation<Req, Res, S extends FokosSpan = FokosSpan> = FokosRoutedOperation<Req, Res, S> | FokosLocalOperation<Req, Res>;

/** The host's own declaration of its operations. Every other signature derives from it. */
export type FokosOperationSpec = Record<
	string,
	{
		req: unknown;
		res: unknown;
		/**
		 * A type, never a value: the span type of the footprint of this operation. The runtime does not
		 * read it. `FokosOperations` gives the operation that type, so `footprint` must return it, and
		 * `split`, `merge`, and `walk` get it. Absent, the operation has `FokosSpan`: any kind, with
		 * untyped `hostData`. A mapped type cannot infer it from the footprint function, so the spec
		 * declares it.
		 *
		 * ```ts
		 * // Absent: enough when `split` reads the request by `footprintIndexes`.
		 * txCommit: { req: CommitRequest; res: CommitResponse };
		 *
		 * // One kind: the callbacks read `span.interval` with no check of `kind`.
		 * apiQueryItems: { req: QueryItemsRpcRequest; res: QueryItemsRpcResponse;
		 *                  span: Extract<FokosSpan, { kind: "interval" }> };
		 *
		 * // One kind, and the type of `hostData`. `hostData` stays optional, so `split` reads
		 * // `span.hostData!.tenant`.
		 * purge: { req: PurgeRequest; res: PurgeResult;
		 *          span: Extract<FokosSpan<{ tenant: string }>, { kind: "hash_key" }> };
		 *
		 * // `hostData` required: `split` reads `span.hostData.tenant`, and a footprint that leaves
		 * // `hostData` out does not compile.
		 * purge: { req: PurgeRequest; res: PurgeResult;
		 *          span: Extract<FokosSpan<{ tenant: string }>, { kind: "hash_key" }> & { hostData: { tenant: string } } };
		 * ```
		 *
		 * It is a promise to the type checker only. At run time the runtime checks that each span has a
		 * kind that the execution plans (`EXECUTION_RULES`), not that it has this type. The return type
		 * of `footprint` keeps the two the same.
		 */
		span?: FokosSpan;
	}
>;
type SpanOf<E> = E extends { span: infer S extends FokosSpan } ? S : FokosSpan;
export type FokosOperations<Ops extends FokosOperationSpec> = {
	[K in keyof Ops]: FokosOperation<Ops[K]["req"], Ops[K]["res"], SpanOf<Ops[K]>>;
};

// ─── hooks ───────────────────────────────────────────────────────────────────

export type FokosRepartitionPlan<TPolicy = unknown> = {
	id: string;
	kind: RepartitionKind;
	source: FokosPartitionRef;
	targets: Array<{ ref: FokosPartitionRef; slice: FokosSlice }>;
	/** "router": the source owns nothing after cutover. "retains_others": it owns all non-selected keys. */
	sourceAfterCutover: "router" | "retains_others";
	/** The host policy at queue time. Every hook that receives the plan reads this copy. */
	policy: TPolicy;
	/** Opaque host data from `evaluateSplit` or `requestPromotion`. */
	data?: unknown;
};

export type FokosJob = {
	/**
	 * The stored key of the scheduled run of the job. Each pass deletes the stored run of a name that
	 * is not registered, so a rename, a removal, or a rollback loses at most one scheduled run. A job
	 * that must not lose a run must also give `deadline()`.
	 */
	name: string;
	/**
	 * False skips the job in this pass, and keeps its `deadline()` out of the alarm. Synchronous. All
	 * jobs of one check get the same `lifecycle`, and it reads only the fields that a job reads. Do not
	 * keep it after the call.
	 */
	canRun(lifecycle: FokosLifecycle): boolean;
	/** One bounded, idempotent step. Can be async: it runs outside any transaction. */
	runStep(): { nextRunAt: number | null } | Promise<{ nextRunAt: number | null }>;
	/** The earliest time this job has durable work, read from the host's own storage, or null. Synchronous. */
	deadline?(): number | null;
};

/**
 * Every hook is synchronous. Five of them run inside a `transactionSync`, and an `await` there is a
 * defect. A hook returns its policy result and does not throw to express one: a thrown error is a
 * defect that the runtime logs, and the durable state stays unchanged until the next pass.
 */
export interface FokosShardingHooks<TPolicy> {
	/**
	 * Called after a local success that signals `evaluateSplit`, by `requestSplitEvaluation`, and when
	 * admission refuses a request. Returns `false`, `{ data }` when the host wants this partition to
	 * split now, or `{ promote, data }` when the host wants these hash keys promoted, largest first.
	 * `promote` is never empty, and the runtime queues no split from that answer. `data` is opaque and
	 * travels in the plan.
	 *
	 * Return `false` when no repartition can make this partition smaller. A host that returns a split
	 * for a partition at its floor makes each child split again at its first refused write.
	 */
	evaluateSplit(input: {
		identity: FokosPartitionIdentity;
		policy: TPolicy;
	}): false | { data?: unknown } | { promote: KeyBytes[]; data?: unknown };
	/**
	 * Range partitions only. Returns `childCount - 1` strictly increasing composite boundaries inside
	 * (start, end) of the routingHash, or null when the host cannot produce valid boundaries yet.
	 */
	computeRangeBoundaries?(input: {
		routingHash: RoutingHash;
		start: FokosCompositeKey | null;
		end: FokosCompositeKey | null;
		childCount: number;
		policy: TPolicy;
	}): FokosCompositeKey[] | null;
	/** The host phase of the migration. */
	migration: MigrationHost;
	/**
	 * Source side. Consulted before the runtime initializes the first target of the plan, and inside the
	 * cutover transaction. Return false to hold the plan at its current state.
	 */
	beforeCutover?(plan: FokosRepartitionPlan<TPolicy>): boolean;
	/**
	 * Source side. Runs inside the cutover transaction, after `beforeCutover` allowed the cutover and
	 * before the state moves to `cutover`. It runs one time for each repartition: a write here commits
	 * with the change of ownership, so no operation of this partition runs between the two.
	 */
	onRepartitionCutover?(plan: FokosRepartitionPlan<TPolicy>): void;
	/** Source side. Runs inside the completion transaction, after the last acknowledgement. */
	beforeComplete?(plan: FokosRepartitionPlan<TPolicy>): void;
	/**
	 * Source side. One bounded step of source cleanup after completion. Returns whether the source rows
	 * of the plan are all gone. Undefined means the source keeps its data.
	 */
	cleanupSourceStep?(plan: FokosRepartitionPlan<TPolicy>): boolean;
	/** Called by the local admission step. Default: allow. */
	admit?(input: {
		op: string;
		admissionTag?: string;
		/** The spans of the part of the request that runs here. A walk gives its whole interval span. */
		spans: readonly FokosSpan[];
		/** Read on demand: it costs several storage reads, and a hook that ignores it pays nothing. */
		lifecycle: FokosLifecycle;
		policy: TPolicy;
	}): "allow" | { reject: Error };
	/** Host background jobs. They run after the built-in jobs, in registration order. */
	jobs?: FokosJob[];
}

export type FokosRequestPromotionResult = { owner: FokosPartitionRef } & (
	| { queued: true; state: RepartitionState }
	/** The owner already tracks the key. `state` is the state of that promotion. */
	| { queued: false; reason: "already_promoted"; state: RepartitionState }
	/** A split row exists on the owner, so the key moves soon. */
	| { queued: false; reason: "split_in_progress" }
);
