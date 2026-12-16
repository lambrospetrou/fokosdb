/**
 * The protocol level. Each RPC carries the level of its sender in the field `protocol`, and each
 * receiver refuses a level outside its window `[FOKOS_PROTOCOL_MIN, FOKOS_PROTOCOL_LEVEL + 1]`.
 *
 * A release that changes the wire format of either layer in any way raises the level by exactly 1.
 * Every other release keeps it. The level is separate from the package version.
 */

/** The level of this release. Both layers send it. */
export const FOKOS_PROTOCOL_LEVEL = 1;

/**
 * The lowest level that this release reads. It is not part of the wire format: a later release can
 * lower it when it adds the level steps of the older levels.
 */
export const FOKOS_PROTOCOL_MIN = FOKOS_PROTOCOL_LEVEL - 1;

/** The field that carries the level of the sender. Its name and its place never change. */
export type FokosProtocolField = { protocol: number };

/**
 * One level step of one message type: the change from level `level - 1` to level `level`. A step that
 * changes no shape of the request, the answer, or the error leaves out its function for it.
 */
export type FokosLevelStep = {
	/** The level that `up` converts to, and that `down` and `downError` convert from. */
	level: number;
	/** Converts a request at level `level - 1` to a request at level `level`. */
	up?(req: unknown): unknown;
	/** Converts an answer at level `level` to an answer at level `level - 1`. */
	down?(res: unknown): unknown;
	/** Converts an error at level `level` to an error at level `level - 1`. */
	downError?(error: unknown): unknown;
};
