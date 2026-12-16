/** The plain record of an error, as an error crosses an RPC and as a store keeps it. */
export type FokosErrorOrigin = "caller" | "service" | "internal";

/**
 * The plain record of an error, for storage. It survives `JSON.stringify` and any RPC hop, and
 * `FokosError.fromWire` builds the error again from it with all its fields.
 */
export type FokosErrorWire = {
	name: string;
	message: string;
	code: string;
	error_id: string;
	origin: FokosErrorOrigin;
	httpStatusHint: number;
	/** `fromWire` of a record with no `retryable` gives `false`. */
	retryable: boolean;
	attributes: Record<string, unknown>;
	/** The own fields that a category adds to the base fields, for example `reason` and `meta`. */
	fields?: Record<string, unknown>;
	cause?: FokosCauseWire;
	/**
	 * Each Uint8Array of the record: its path from the root of the record, and its bytes in base64url.
	 * The value at the path is `null`. Only the root record has this field.
	 */
	bytes?: Array<[path: Array<string | number>, data: string]>;
};

/**
 * The record of a cause. Its key tells its kind, so `fromWire` gives back a value of the same kind,
 * and no value of the caller can look like a record of another kind.
 *
 * - `fokos`: a FokosError, which comes back as a FokosError.
 * - `error`: any other Error, which comes back as an Error with the same name, message and own fields.
 *   An Error stores as `{}` in JSON, so the record holds each part.
 * - `value`: any other value, as plain data.
 */
export type FokosCauseWire =
	| { fokos: FokosErrorWire }
	| { error: { name: string; message: string; fields: Record<string, unknown>; cause?: FokosCauseWire } }
	| { value: unknown };
