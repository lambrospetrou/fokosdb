/**
 * The receiver check of the protocol level, and the step runner that converts a request up to the level
 * of this release and its answer down to the answer level of its sender.
 */
import { FokosUnavailableError } from "../shared/errors.js";
import { FOKOS_PROTOCOL_LEVEL, FOKOS_PROTOCOL_MIN, type FokosLevelStep } from "../protocol/sharding/level.js";
import { SHARDING_UNAVAILABLE_CODES } from "./errors.js";

/** The highest level that this release reads. */
const FOKOS_PROTOCOL_MAX = FOKOS_PROTOCOL_LEVEL + 1;

/**
 * The level of the sender, read from the `protocol` field of `carrier`: the route context, the request,
 * or the first argument `{ protocol }`. It throws `protocol_version_unsupported` when the field is
 * missing, is not an integer, or is outside the window. A receiver calls it before it reads anything
 * else of the request.
 */
export function checkProtocolLevel(carrier: unknown): number {
	const level = typeof carrier === "object" && carrier !== null ? (carrier as { protocol?: unknown }).protocol : undefined;
	if (typeof level === "number" && Number.isInteger(level) && level >= FOKOS_PROTOCOL_MIN && level <= FOKOS_PROTOCOL_MAX) {
		return level;
	}
	throw new FokosUnavailableError(SHARDING_UNAVAILABLE_CODES.protocol_version_unsupported, {
		message: "the protocol level of the request is not supported, please retry later",
		attributes: {
			senderLevel: typeof level === "number" && Number.isInteger(level) ? level : null,
			receiverLevel: FOKOS_PROTOCOL_LEVEL,
			min: FOKOS_PROTOCOL_MIN,
			max: FOKOS_PROTOCOL_MAX,
		},
	});
}

/** The level of the answer to a sender at `senderLevel`: a level that the sender reads. */
export function answerLevel(senderLevel: number): number {
	return Math.min(FOKOS_PROTOCOL_LEVEL, senderLevel + 1);
}

/**
 * Applies `convert` of each step above `toLevel`: up to `FOKOS_PROTOCOL_LEVEL` in ascending order for
 * `up`, or down from it in descending order for `down` and `downError`.
 */
function applySteps(steps: readonly FokosLevelStep[], toLevel: number, value: unknown, convert: "up" | "down" | "downError"): unknown {
	const order = convert === "up" ? 1 : -1;
	let out = value;
	for (const step of [...steps].sort((a, b) => order * (a.level - b.level))) {
		const fn = step[convert];
		if (step.level > toLevel && step.level <= FOKOS_PROTOCOL_LEVEL && fn) {
			out = fn(out);
		}
	}
	return out;
}

/** Converts `req` from `fromLevel` up to the level of this release. */
export function levelUp(steps: readonly FokosLevelStep[], fromLevel: number, req: unknown): unknown {
	return applySteps(steps, fromLevel, req, "up");
}

/** Converts `res` from the level of this release down to `toLevel`. */
export function levelDown(steps: readonly FokosLevelStep[], toLevel: number, res: unknown): unknown {
	return applySteps(steps, toLevel, res, "down");
}

/** Converts `error` from the level of this release down to `toLevel`. */
export function levelDownError(steps: readonly FokosLevelStep[], toLevel: number, error: unknown): unknown {
	return applySteps(steps, toLevel, error, "downError");
}

/**
 * Runs `run` on a request from a sender at `senderLevel`: it converts the request up, runs `run`, and
 * converts the answer or the error down to the answer level. A synchronous `run` stays synchronous, so
 * a local handler keeps its place in the synchronous block of its plan. With no step to run, the
 * request, the answer, and the error pass unchanged.
 */
export function runAtLevel<T>(steps: readonly FokosLevelStep[], senderLevel: number, req: unknown, run: (req: unknown) => T): T {
	if (steps.length === 0) {
		return run(req);
	}
	const converted = levelUp(steps, senderLevel, req);
	const to = answerLevel(senderLevel);
	if (to >= FOKOS_PROTOCOL_LEVEL) {
		return run(converted);
	}
	let out: T;
	try {
		out = run(converted);
	} catch (error) {
		throw levelDownError(steps, to, error);
	}
	if (typeof (out as { then?: unknown } | null)?.then === "function") {
		return (out as PromiseLike<unknown>).then(
			(value) => levelDown(steps, to, value),
			(error: unknown) => {
				throw levelDownError(steps, to, error);
			},
		) as T;
	}
	return levelDown(steps, to, out) as T;
}
