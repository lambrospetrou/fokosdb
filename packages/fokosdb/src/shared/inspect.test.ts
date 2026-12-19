import { describe, expect, it } from "vitest";
import { capViolations, INSPECT_MAX_VIOLATIONS } from "./inspect.js";

describe("fokosInspect selfCheck", () => {
	it("keeps the first violations, and counts the others", () => {
		const list = capViolations(Array.from({ length: INSPECT_MAX_VIOLATIONS + 5 }, (_, i) => `v${i}`));
		expect(list).toHaveLength(INSPECT_MAX_VIOLATIONS + 1);
		expect(list.at(-1)).toBe("selfCheck: 5 more violations are not shown");
	});
});
