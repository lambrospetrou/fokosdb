/**
 * JSON text for values that hold Uint8Array.
 *
 * JSON.stringify writes a Uint8Array as an object with one field for each byte, so the type is lost.
 * This codec writes `null` in place of each Uint8Array, and keeps the path and the base64url bytes of
 * each one in a separate list. The decoder changes only the values at those paths, so no other value
 * can become bytes, whatever fields it has.
 */
import { CORE_INTERNAL_CODES, FokosInternalError } from "./errors.js";
import invariant from "./invariant.js";

/** Each Uint8Array of a value: its path from the root, and its bytes in base64url. The value at the path is `null`. */
export type JsonBytes = Array<[path: Array<string | number>, data: string]>;

/**
 * A copy of `value` with `null` in place of each Uint8Array, and the path and the bytes of each one
 * in `out`. `Object.fromEntries` makes own properties, so a key `__proto__` stays data.
 */
export function extractBytes(value: unknown, path: Array<string | number>, out: JsonBytes): unknown {
	if (value instanceof Uint8Array) {
		out.push([path, value.toBase64({ alphabet: "base64url", omitPadding: true })]);
		return null;
	}
	if (Array.isArray(value)) {
		return value.map((item, i) => extractBytes(item, [...path, i], out));
	}
	if (typeof value === "object" && value !== null) {
		return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, extractBytes(item, [...path, key], out)]));
	}
	return value;
}

/**
 * Puts each Uint8Array of `bytes` back into `root`, at its path. It changes `root`, so `root` must be
 * a value that the caller owns, for example the result of JSON.parse.
 */
export function restoreBytes(root: object, bytes: JsonBytes): void {
	for (const [path, data] of bytes) {
		invariant(path.length > 0, "bytes path must not be empty");
		let parent: unknown;
		let node: unknown = root;
		for (const key of path) {
			parent = node;
			node = ownValue(node, key, path);
		}
		setOwn(parent as object, path.at(-1)!, Uint8Array.fromBase64(data, { alphabet: "base64url" }));
	}
}

/** The JSON text of `value`: `{"value": ...}`, and `"bytes"` when the value holds a Uint8Array. */
export function stringifyWithBytes(value: unknown): string {
	const bytes: JsonBytes = [];
	const plain = extractBytes(value, ["value"], bytes);
	return JSON.stringify(bytes.length === 0 ? { value: plain } : { value: plain, bytes });
}

/** The value of a text that `stringifyWithBytes` wrote. JSON.parse makes a new value, so the bytes go back into it with no copy. */
export function parseWithBytes<T>(text: string): T {
	const record = JSON.parse(text) as { value?: unknown; bytes?: JsonBytes } | null;
	invariant(
		typeof record === "object" && record !== null && !Array.isArray(record) && Object.hasOwn(record, "value"),
		"a JSON text with bytes must be an object with a value",
	);
	if (record.bytes !== undefined) {
		restoreBytes(record, record.bytes);
	}
	return record.value as T;
}

/** Writes an own data property, as an assignment does. An assignment to `__proto__` would change the prototype instead. */
export function setOwn(target: object, key: string | number, value: unknown): void {
	Object.defineProperty(target, key, { value, writable: true, enumerable: true, configurable: true });
}

/**
 * The own property `key` of `node`. A path that does not end at an own property is a record that
 * `extractBytes` did not make, and a path through an inherited property would write outside the record.
 */
function ownValue(node: unknown, key: string | number, path: Array<string | number>): unknown {
	if (typeof node !== "object" || node === null || !Object.hasOwn(node, key)) {
		throw new FokosInternalError(CORE_INTERNAL_CODES.invariant_failed, {
			message: "a JSON record has a bytes path with no value",
			attributes: { path },
		});
	}
	return (node as Record<string | number, unknown>)[key];
}
