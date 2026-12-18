import { describe, expect, it } from "vitest";
import { FokosError, FokosUnavailableError } from "../shared/errors.js";
import { FOKOS_PROTOCOL_LEVEL, FOKOS_PROTOCOL_MIN, type FokosLevelStep } from "../protocol/sharding/level.js";
import { answerLevel, checkProtocolLevel, levelDown, levelDownError, levelUp, runAtLevel } from "./protocol-level.js";
import { SHARDING_UNAVAILABLE_CODES } from "./errors.js";

/** Each step adds its name to the trace of the value, so a test sees which steps ran and in which order. */
type Traced = { trace: string[] };

function step(level: number): FokosLevelStep {
	const add = (name: string) => (value: unknown) => ({ trace: [...(value as Traced).trace, `${name}${level}`] });
	return { level, up: add("up"), down: add("down"), downError: add("err") };
}

/** Steps at the levels below, at, and above the level of this release, given out of order. */
const STEPS = [step(FOKOS_PROTOCOL_LEVEL + 1), step(FOKOS_PROTOCOL_LEVEL - 1), step(FOKOS_PROTOCOL_LEVEL)];
const L = FOKOS_PROTOCOL_LEVEL;

function refusalOf(carrier: unknown): FokosError {
	try {
		checkProtocolLevel(carrier);
	} catch (error) {
		return error as FokosError;
	}
	throw new Error("the carrier was not refused");
}

describe("checkProtocolLevel", () => {
	it("accepts each level from the minimum to one above the level of this release", () => {
		for (let level = FOKOS_PROTOCOL_MIN; level <= L + 1; level++) {
			expect(checkProtocolLevel({ protocol: level })).toBe(level);
		}
	});

	it("refuses a level outside the window and gives the level of the sender", () => {
		for (const level of [FOKOS_PROTOCOL_MIN - 1, L + 2, 99]) {
			expect(refusalOf({ protocol: level }).attributes).toEqual({
				senderLevel: level,
				receiverLevel: L,
				min: FOKOS_PROTOCOL_MIN,
				max: L + 1,
			});
		}
	});

	it("refuses a carrier with no valid level and gives a null level of the sender", () => {
		for (const carrier of [{}, { protocol: 1.5 }, { protocol: "1" }, { protocol: Number.NaN }, null, undefined, 1]) {
			expect(refusalOf(carrier).attributes).toEqual({ senderLevel: null, receiverLevel: L, min: FOKOS_PROTOCOL_MIN, max: L + 1 });
		}
	});

	// A sender of another release reads the category, the code and the attributes of the refusal. They never change.
	it("gives the frozen shape of protocol_version_unsupported", () => {
		const error = refusalOf({ protocol: 99 });
		expect(error).toBeInstanceOf(FokosUnavailableError);
		expect(SHARDING_UNAVAILABLE_CODES.protocol_version_unsupported.segment).toBe("hd3uu8");
		expect(error.error_id).toMatch(/^e_hd3uu8_[0-9a-f]{32}$/);
		const wire = FokosError.toWire(error);
		expect({ ...wire, error_id: undefined }).toEqual({
			name: "FokosUnavailableError",
			message: "fokos/protocol_version_unsupported: the protocol level of the request is not supported, please retry later",
			code: "protocol_version_unsupported",
			error_id: undefined,
			origin: "service",
			httpStatusHint: 503,
			retryable: true,
			attributes: { senderLevel: 99, receiverLevel: L, min: FOKOS_PROTOCOL_MIN, max: L + 1 },
		});
		expect(FokosError.fromWire(wire)).toBeInstanceOf(FokosUnavailableError);
	});
});

describe("answerLevel", () => {
	it("answers at one level above the sender, and never above the level of this release", () => {
		expect(answerLevel(L - 2)).toBe(L - 1);
		expect(answerLevel(L - 1)).toBe(L);
		expect(answerLevel(L)).toBe(L);
		expect(answerLevel(L + 1)).toBe(L);
	});
});

describe("level steps", () => {
	const start: Traced = { trace: [] };

	it("converts up in ascending order, only with the steps above the sender and not above this release", () => {
		expect(levelUp(STEPS, L - 2, start)).toEqual({ trace: [`up${L - 1}`, `up${L}`] });
		expect(levelUp(STEPS, L - 1, start)).toEqual({ trace: [`up${L}`] });
		expect(levelUp(STEPS, L, start)).toEqual(start);
		expect(levelUp(STEPS, L + 1, start)).toEqual(start);
	});

	it("converts an answer and an error down in descending order", () => {
		expect(levelDown(STEPS, L - 2, start)).toEqual({ trace: [`down${L}`, `down${L - 1}`] });
		expect(levelDown(STEPS, L - 1, start)).toEqual({ trace: [`down${L}`] });
		expect(levelDown(STEPS, L, start)).toEqual(start);
		expect(levelDownError(STEPS, L - 2, start)).toEqual({ trace: [`err${L}`, `err${L - 1}`] });
	});

	it("skips a step with no function for the conversion", () => {
		expect(levelUp([{ level: L }], L - 1, start)).toBe(start);
	});
});

describe("runAtLevel", () => {
	const start: Traced = { trace: [] };
	const echo = (req: unknown) => ({ trace: [...(req as Traced).trace, "run"] });

	it("passes the request and the answer unchanged with no steps", () => {
		const answer = {};
		expect(runAtLevel([], L - 1, start, (req) => (req === start ? answer : null))).toBe(answer);
	});

	it("converts the request up and keeps the answer at the level of this release for a sender one level below", () => {
		expect(runAtLevel(STEPS, L - 1, start, echo)).toEqual({ trace: [`up${L}`, "run"] });
	});

	it("runs with no conversion for a sender at or above the level of this release", () => {
		expect(runAtLevel(STEPS, L, start, echo)).toEqual({ trace: ["run"] });
		expect(runAtLevel(STEPS, L + 1, start, echo)).toEqual({ trace: ["run"] });
	});

	it("converts a synchronous answer down and keeps it synchronous", () => {
		const answer = runAtLevel(STEPS, L - 2, start, echo);
		expect(answer).not.toBeInstanceOf(Promise);
		expect(answer).toEqual({ trace: [`up${L - 1}`, `up${L}`, "run", `down${L}`] });
	});

	it("converts a synchronous error down", () => {
		let thrown: unknown;
		try {
			runAtLevel(STEPS, L - 2, start, () => {
				throw start;
			});
		} catch (error) {
			thrown = error;
		}
		expect(thrown).toEqual({ trace: [`err${L}`] });
	});

	it("converts an asynchronous answer and an asynchronous error down", async () => {
		await expect(runAtLevel(STEPS, L - 2, start, async (req) => echo(req))).resolves.toEqual({
			trace: [`up${L - 1}`, `up${L}`, "run", `down${L}`],
		});
		await expect(runAtLevel(STEPS, L - 2, start, () => Promise.reject(start))).rejects.toEqual({ trace: [`err${L}`] });
	});
});
