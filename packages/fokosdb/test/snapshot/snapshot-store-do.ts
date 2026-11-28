/**
 * The `do` backend of `fake-snapshots.ts`: it keeps the pages of each copy in its SQLite storage.
 * One instance serves all the copies of a test file.
 */
import { DurableObject } from "cloudflare:workers";

/**
 * A row of DO SQLite holds at most 2 MB. A page can be larger when one row of the copy is large,
 * thus the store keeps the UTF-8 bytes of a page in parts of this many bytes. A split of the bytes
 * is safe. A split of the string can cut a surrogate pair, and SQLite then stores U+FFFD in place
 * of each half.
 */
const PART_BYTES = 1024 * 1024;

export class SnapshotStoreDO extends DurableObject<Env> {
	constructor(ctx: DurableObjectState, env: Env) {
		super(ctx, env);
		ctx.storage.sql.exec(`CREATE TABLE IF NOT EXISTS pages (
			id TEXT NOT NULL,
			seq INTEGER NOT NULL,
			part INTEGER NOT NULL,
			bytes BLOB NOT NULL,
			PRIMARY KEY (id, seq, part)
		) WITHOUT ROWID, STRICT`);
		// A copy is complete when it has a row here.
		ctx.storage.sql.exec(`CREATE TABLE IF NOT EXISTS copies (id TEXT PRIMARY KEY, pages INTEGER NOT NULL) STRICT`);
	}

	async putPage(id: string, seq: number, text: string): Promise<void> {
		const bytes = new TextEncoder().encode(text);
		this.ctx.storage.sql.exec(`DELETE FROM pages WHERE id = ? AND seq = ?`, id, seq);
		for (let part = 0; part * PART_BYTES < bytes.length || part === 0; part++) {
			this.ctx.storage.sql.exec(
				`INSERT INTO pages (id, seq, part, bytes) VALUES (?, ?, ?, ?)`,
				id,
				seq,
				part,
				bytes.subarray(part * PART_BYTES, (part + 1) * PART_BYTES),
			);
		}
	}

	async finish(id: string, pages: number): Promise<void> {
		this.ctx.storage.sql.exec(`INSERT OR REPLACE INTO copies (id, pages) VALUES (?, ?)`, id, pages);
	}

	/** The number of pages of a complete copy, or null when the store has no complete copy. */
	async pageCount(id: string): Promise<number | null> {
		return this.ctx.storage.sql.exec<{ pages: number }>(`SELECT pages FROM copies WHERE id = ?`, id).toArray()[0]?.pages ?? null;
	}

	async getPage(id: string, seq: number): Promise<string> {
		const parts = this.ctx.storage.sql
			.exec<{ bytes: ArrayBuffer }>(`SELECT bytes FROM pages WHERE id = ? AND seq = ? ORDER BY part`, id, seq)
			.toArray()
			.map((r) => new Uint8Array(r.bytes));
		const bytes = new Uint8Array(parts.reduce((n, p) => n + p.length, 0));
		let offset = 0;
		for (const p of parts) {
			bytes.set(p, offset);
			offset += p.length;
		}
		return new TextDecoder().decode(bytes);
	}

	async deleteCopies(ids: string[]): Promise<void> {
		for (const id of ids) {
			this.ctx.storage.sql.exec(`DELETE FROM copies WHERE id = ?`, id);
			this.ctx.storage.sql.exec(`DELETE FROM pages WHERE id = ?`, id);
		}
	}
}
