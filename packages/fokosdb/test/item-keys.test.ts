import { describe, expect, it } from "vitest";
import { makeDB } from "./transactions/tx-helpers.js";

describe("item keys", () => {
	it("keeps a byte order mark at the start of a key, so a getItem finds the key that a query returns", async () => {
		const db = makeDB();
		const key = { hashKey: `h-${crypto.randomUUID()}`, sortKey: "\uFEFFabc" };
		await db.putItem({ ...key, data: "with the mark" });
		expect((await db.getItem(key)).item).toMatchObject({ ...key, data: "with the mark" });

		const { items } = await db.queryItems({ queries: [{ hashKey: key.hashKey }] });
		const { item } = await db.getItem({ hashKey: key.hashKey, sortKey: items[0].sortKey });
		expect(item).toMatchObject({ ...key, data: "with the mark" });
	});
});
