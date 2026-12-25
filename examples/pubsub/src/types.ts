/** The types that cross an RPC boundary between the parts of the Pub/Sub service. */

/** One message, as a log segment stores it in a block. */
export type Message = {
	/** The message ID. The ingress Worker gives it, so it is known before the message is in the log. */
	id: string;
	data: string;
	attributes?: Record<string, string>;
	/** Epoch milliseconds of the publish call. */
	publishTime: number;
	/** Epoch milliseconds of the earliest delivery. Only a delayed message has it. */
	dueTime?: number;
};

/** One block of a segment: the messages of one group commit. `body` is the JSON array of the messages. */
export type WireBlock = { n: number; commitTime: number; count: number; body: string };

/** The settings of a topic. They are fixed when the topic is created. */
export type TopicConfig = {
	name: string;
	/** The smallest number of shards of each elastic tier in each region, and the number of roots. It never changes. */
	n0: number;
	/** The largest number of shards of each elastic tier in each region. */
	maxShards: number;
	retentionS: number;
	/** Keep acked messages until retention ends. */
	retainAcked: boolean;
	/** A segment seals when the block tables that it holds reach this size. */
	sealBytes: number;
	/** A segment starts a new block table after this time. */
	rotateMs: number;
	/** A log shard or a pull server rejects the requests above this many requests per second. */
	overloadRps: number;
	createdAt: number;
};

/** The behavior of the local stand-in for a consumer Worker in a dispatch namespace. */
export type ConsumerBehavior = {
	/** The time each call takes. */
	delayMs?: number;
	/** The part of the messages that the consumer answers with `retry`, from 0 to 1. */
	failRate?: number;
};

export type SubscriptionConfig = {
	topic: string;
	name: string;
	type: "push" | "pull";
	ackDeadlineS: number;
	/** After this many failed attempts, the message goes to the dead-letter topic. */
	maxAttempts: number;
	deadLetterTopic?: string;
	/** The global concurrency cap of a push subscription: consumer calls in flight. */
	cap: number;
	/** The number of slot allocators. */
	k: number;
	/** The version of `cap` and `k`. A change of either increments it. */
	capVersion: number;
	consumer: ConsumerBehavior;
	createdAt: number;
};

/** The catalog view of a topic that the data plane reads through the cache. */
export type TopicView = { topic: TopicConfig; subscriptions: SubscriptionConfig[] };

/** The answer of `LogSegmentDO.append`, when the segment did not reject the request. */
export type AppendResult =
	| { ok: true; block: number }
	| { ok: false; error: "sealed"; nextEpoch: number }
	| { ok: false; error: "unavailable"; reason: string };

/** The answer of `LogSegmentDO.poll`. */
export type TailResult = {
	blocks: WireBlock[];
	/** Present when the segment is sealed and no block after `blocks` remains. */
	sealed?: { lastBlock: number; nextEpoch: number };
};

/** One outcome of a push consumer for one message. */
export type PushOutcome = "ack" | "retry" | "ackLater";

/** One message in a push call or a pull answer. */
export type DeliveredMessage = { ackId: string; deliveryAttempt: number; message: Message };

/** The address of one message in a log shard, and its lease generation. */
export type MessageAddress = { epoch: number; block: number; idx: number; gen: number };

/** One message that a subscription shard leased to a pull server. */
export type LeasedMessage = MessageAddress & { attempts: number; message: Message };

/** The identity of a log segment. It travels in every call, because a Durable Object cannot read its own name. */
export type SegmentId = { topic: string; region: string; index: number; epoch: number };

/** The identity of a subscription shard, and of a pull server: both have one index for each subscription and region. */
export type ShardId = { topic: string; sub: string; region: string; index: number };
