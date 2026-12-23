import { systemPlatform, type FokosPlatform, type FokosTimer } from "../platform.js";
import type { PartitionStore, TtlScanPosition } from "./partition-store.js";
import type { KeyBytes } from "../../protocol/sharding/keys.js";
import invariant from "../invariant.js";

export type TtlSweepConfig = {
	/** Maximum rows deleted by one storage transaction. */
	chunkSize: number;
	/** Delay after a row or byte budget is reached. */
	sleepMs: number;
	/** Deleted rows between two sleep delays. */
	maxRowsBeforeSleep: number;
	/** Estimated deleted bytes between two sleep delays. */
	maxBytesBeforeSleep: number;
	/** Maximum rows deleted by one sweep cycle. */
	maxRowsPerCycle: number;
	/** The delay between the arming of the sweep timer and the start of the sweep. Read at each arming. */
	ttlSweepDelayMs: number;
};

export type TtlExpiryOptions = {
	store: PartitionStore;
	/** False before the partition has an identity, during an import, on a router, and behind the destroy fence. */
	canSweep: () => boolean;
	/** Returns a check of the rows that this partition owns now, and whose writes no repartition stopped. The sweep gets a new check for each chunk. */
	ownerCheck: () => (row: { hk: KeyBytes; sk: KeyBytes }) => boolean;
	logParams: () => Record<string, unknown>;
	/** Read when work starts so subclasses can override the values. */
	config: () => TtlSweepConfig;
	/** Returns the current epoch time in seconds. */
	nowSec?: () => number;
	wait?: (ms: number) => Promise<void>;
	/** The clock and the timers. Default `systemPlatform`. */
	platform?: FokosPlatform;
};

export type TtlSweepResult = { deletedRows: number; deletedBytes: number; more: boolean };

export class TtlExpiry {
	#timer: FokosTimer | null = null;
	readonly #platform: FokosPlatform;
	#running = false;
	readonly #store: PartitionStore;
	readonly #canSweep: () => boolean;
	readonly #ownerCheck: () => (row: { hk: KeyBytes; sk: KeyBytes }) => boolean;
	readonly #logParams: () => Record<string, unknown>;
	readonly #config: () => TtlSweepConfig;
	readonly #nowSec: () => number;
	readonly #wait: (ms: number) => Promise<void>;

	constructor(deps: TtlExpiryOptions) {
		this.#store = deps.store;
		this.#canSweep = deps.canSweep;
		this.#ownerCheck = deps.ownerCheck;
		this.#logParams = deps.logParams;
		this.#config = deps.config;
		this.#platform = deps.platform ?? systemPlatform;
		const platform = this.#platform;
		this.#nowSec = deps.nowSec ?? (() => Math.floor(platform.now() / 1000));
		this.#wait = deps.wait ?? (async (ms) => await platform.wait(ms));
	}

	get armed(): boolean {
		return this.#timer !== null;
	}

	arm(delayMs?: number): void {
		if (this.#timer !== null) {
			return;
		}
		const delay = delayMs ?? this.#config().ttlSweepDelayMs;
		this.#timer = this.#platform.setTimeout(() => {
			this.#timer = null;
			void this.runCycle()
				.then((result) => {
					if (result.more) {
						this.arm();
					}
				})
				.catch((error: unknown) => {
					let logParams: Record<string, unknown> = {};
					try {
						logParams = this.#logParams();
					} catch (logError) {
						logParams = { logParamsError: String(logError) };
					}
					console.error({
						...logParams,
						message: "fokos/partition: TTL expiry cycle failed.",
						error: String(error),
						errorProps: error,
					});
				});
		}, delay);
	}

	disarm(): void {
		if (this.#timer === null) {
			return;
		}
		this.#platform.clearTimeout(this.#timer);
		this.#timer = null;
	}

	async runCycle(): Promise<TtlSweepResult> {
		if (this.#running) {
			return { deletedRows: 0, deletedBytes: 0, more: false };
		}
		this.#running = true;
		try {
			const config = this.#config();
			validateTtlSweepConfig(config);

			let deletedRows = 0;
			let deletedBytes = 0;
			let rowsSinceSleep = 0;
			let bytesSinceSleep = 0;
			// The position stays for one cycle only. The next cycle starts again at the first expired row,
			// because the cleanup of a moved key can delete its copies in the meantime.
			let after: TtlScanPosition | null = null;

			for (;;) {
				if (!this.#canSweep()) {
					return { deletedRows, deletedBytes, more: false };
				}
				if (deletedRows >= config.maxRowsPerCycle) {
					return { deletedRows, deletedBytes, more: true };
				}

				const limit = Math.min(config.chunkSize, config.maxRowsPerCycle - deletedRows);
				const result = this.#store.deleteExpiredItems(this.#nowSec(), limit, this.#ownerCheck(), after);
				deletedRows += result.deletedRows;
				deletedBytes += result.deletedBytes;
				rowsSinceSleep += result.deletedRows;
				bytesSinceSleep += result.deletedBytes;

				if (deletedRows >= config.maxRowsPerCycle) {
					return { deletedRows, deletedBytes, more: true };
				}
				if (result.resumeAfter === null) {
					return { deletedRows, deletedBytes, more: false };
				}
				after = result.resumeAfter;

				if (rowsSinceSleep >= config.maxRowsBeforeSleep || bytesSinceSleep >= config.maxBytesBeforeSleep) {
					await this.#wait(config.sleepMs);
					rowsSinceSleep = 0;
					bytesSinceSleep = 0;
				} else {
					await this.#wait(0);
				}
			}
		} finally {
			this.#running = false;
		}
	}
}

export function validateTtlSweepConfig(config: TtlSweepConfig): void {
	for (const name of ["chunkSize", "maxRowsBeforeSleep", "maxBytesBeforeSleep", "maxRowsPerCycle"] as const) {
		invariant(Number.isInteger(config[name]) && config[name] > 0, `ttl-expiry: ${name} must be an integer greater than zero`);
	}
	for (const name of ["sleepMs", "ttlSweepDelayMs"] as const) {
		invariant(Number.isInteger(config[name]) && config[name] >= 0, `ttl-expiry: ${name} must be an integer greater than or equal to zero`);
	}
}
