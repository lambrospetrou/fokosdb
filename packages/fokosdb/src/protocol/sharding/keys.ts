/** The encoded keys, the routingHash, and the positions in the storage order, as each request carries them. */
declare const KEY_BRAND: unique symbol;

export type KeyBytes = Uint8Array & { readonly [KEY_BRAND]: true };

/** A position inside one routingHash, in the order (hk, sk): a boundary of a range partition. */
export type FokosCompositeKey = { hk: KeyBytes; sk: KeyBytes };

declare const ROUTING_HASH_BRAND: unique symbol;

/**
 * A routingHash: the xxHash64 of an encoded hash key, seeded per shard group, as 8 bytes,
 * most significant byte first. The brand separates it from `KeyBytes` and from the interval bounds
 * of `FokosStoragePosition`, which are positions in the storage order and can be shorter.
 */
export type RoutingHash = Uint8Array & { readonly [ROUTING_HASH_BRAND]: true };

/**
 * A position in the storage order `(routingHash, hk, sk)`, in its public form. An absent `hk` or `sk` is the
 * empty key, the minimum. The value comes from a host or over RPC, and an RPC does not keep the brand of a
 * `RoutingHash`, so `routingHash` is plain bytes here. The runtime checks it one time, when it normalizes the
 * position. The host treats it as opaque bytes: the first primary-key column of its rows.
 */
export type FokosStoragePosition = { routingHash: Uint8Array; hk?: KeyBytes; sk?: KeyBytes };
