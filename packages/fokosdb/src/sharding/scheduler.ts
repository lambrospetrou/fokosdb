/**
 * The one scheduler of a partition. It owns the Durable Object alarm and drives every background job
 * through it: the built-in import, acknowledgement, repartition and cleanup steps first, then the host
 * jobs in registration order.
 *
 * A job runs one bounded, idempotent step and reports when it wants to run next. The scheduler writes
 * that deadline to `__fokos/jobs` right after the step, arms the alarm at the earliest durable deadline
 * it knows, and runs at most one pass at a time: a request or an alarm that arrives during a pass waits
 * for it and then gets one more pass.
 */
import type { FokosJobView } from "../protocol/sharding/control.js";
import type { FokosPlatform, FokosTimer } from "../shared/platform.js";
import type { FokosJob, FokosLifecycle } from "./runtime-types.js";
import type { FokosJobsRecord, FokosShardingStore } from "./sharding-store.js";

/**
 * The alarm interval of a Durable Object whose initialization failed. It is a fixed constant and
 * not a setting, so the arm does not read the config that can be the failure.
 */
export const INIT_RETRY_ALARM_MS = 300_000;

export type FokosSchedulerDeps = {
	storage: DurableObjectStorage;
	platform: FokosPlatform;
	store: FokosShardingStore;
	/** How far ahead a pass arms its fallback before its first transition. Read at each use. */
	fallbackAlarmMs: () => number;
	/** The delay of the in-memory fast path. Read at each use. */
	fastPathDelayMs: () => number;
	/** True after the destroy fence. A fenced pass runs nothing and arms nothing. */
	isFenced: () => boolean;
	/** A new lazy lifecycle result. The scheduler makes one for each check of `canRun`, and gives it to each job. */
	lifecycle: () => FokosLifecycle;
	/** Built-in jobs first, then host jobs. Read at the start of every pass, and again at its end. */
	jobs: () => readonly FokosJob[];
	logParams: () => Record<string, unknown>;
};

export class FokosScheduler {
	readonly #deps: FokosSchedulerDeps;
	#inFlight: Promise<void> | null = null;
	#queued: Promise<void> | null = null;
	#fastPath: FokosTimer | null = null;

	constructor(deps: FokosSchedulerDeps) {
		this.#deps = deps;
	}

	/** The pass in flight, so a destroy can wait for it before it deletes the alarm. */
	inFlight(): Promise<void> {
		return this.#inFlight?.catch(() => {}) ?? Promise.resolve();
	}

	/**
	 * Runs one pass, or joins the pass in flight and runs one more after it. Two passes never
	 * interleave: two steps over one import would each hold a page the other has moved past.
	 */
	runDueWork(): Promise<void> {
		if (!this.#inFlight) {
			this.#inFlight = this.#run().finally(() => {
				this.#inFlight = null;
			});
			return this.#inFlight;
		}
		this.#queued ??= this.#inFlight
			.catch(() => {})
			.then(() => {
				this.#queued = null;
				return this.runDueWork();
			});
		return this.#queued;
	}

	/** Runs a pass in this isolate soon, without an alarm. A pending timer absorbs a second call. */
	wake(): void {
		if (this.#fastPath !== null) {
			return;
		}
		this.#fastPath = this.#deps.platform.setTimeout(() => {
			this.#fastPath = null;
			void this.runDueWork().catch((error: unknown) => {
				console.error({
					...this.#deps.logParams(),
					message: "fokos/scheduler: the fast-path pass failed.",
					error: String(error),
					errorProps: error,
				});
			});
		}, this.#deps.fastPathDelayMs());
	}

	/** Stops the fast path. The alarm is the caller's to delete. */
	stop(): void {
		if (this.#fastPath !== null) {
			this.#deps.platform.clearTimeout(this.#fastPath);
		}
		this.#fastPath = null;
	}

	/**
	 * Moves the next run of one job earlier, never later, and arms the alarm for it when the current
	 * alarm is missing or later. One transaction reads the record first, so a write from a pass that
	 * runs at the same time cannot be lost.
	 */
	async scheduleJob(name: string, runAt: number): Promise<void> {
		if (!this.scheduleJobSyncNoAlarm(name, runAt)) {
			return;
		}
		await this.ensureAlarmAtMost(runAt);
		if (runAt <= this.#deps.platform.now()) {
			this.wake();
		}
	}

	/**
	 * Moves the next run of one job earlier, never later, and does not arm the alarm. Returns true when
	 * it wrote the record. It is synchronous, so it can run inside the transaction of the caller. Call it
	 * only from a job step: the end of the pass arms the alarm at the new deadline.
	 */
	scheduleJobSyncNoAlarm(name: string, runAt: number): boolean {
		return this.#deps.store.transactionSync(() => {
			const record = this.#deps.store.getJobs();
			const current = record[name]?.nextRunAt;
			if (current !== undefined && current <= runAt) {
				return false;
			}
			record[name] = { nextRunAt: runAt };
			this.#deps.store.putJobs(record);
			return true;
		});
	}

	/**
	 * Each registered job, with its deadline now: the earlier of its scheduled run and its own
	 * `deadline()`, by the rule of a pass. Unlike a pass, it also reads the deadline of a job that cannot
	 * run, and it writes nothing: a `canRun` or a `deadline` that throws goes into `error`, and the job
	 * is not marked.
	 */
	view(): FokosJobView[] {
		const lifecycle = this.#deps.lifecycle();
		const record = this.#deps.store.getJobs();
		return this.#deps.jobs().map((job) => {
			const entry = record[job.name];
			const failed = entry?.failed === true;
			let canRun = false;
			let own: number | null = null;
			let error: string | undefined;
			try {
				canRun = job.canRun(lifecycle);
			} catch (e) {
				error = String(e);
			}
			// The same rule as `#deadlines`: while the `failed` flag stands, only the scheduled run counts.
			if (!failed) {
				try {
					own = job.deadline?.() ?? null;
				} catch (e) {
					error ??= String(e);
				}
			}
			const at = Math.min(entry?.nextRunAt ?? Infinity, own ?? Infinity);
			return { name: job.name, dueAt: Number.isFinite(at) ? at : null, canRun, failed, ...(error === undefined ? {} : { error }) };
		});
	}

	/** Sets the alarm to `at` when no alarm exists or the existing one is later. */
	async ensureAlarmAtMost(at: number): Promise<void> {
		const existing = await this.#deps.storage.getAlarm();
		if (existing === null || at < existing) {
			await this.#deps.storage.setAlarm(at);
		}
	}

	/**
	 * One pass whose error never reaches the caller. The platform retries a failed alarm a bounded
	 * number of times and then drops it until the next `setAlarm`, so an uncaught pass error can leave
	 * the object without any armed alarm. The catch logs the error and arms the fallback alarm.
	 */
	async #run(): Promise<void> {
		try {
			await this.#pass();
		} catch (error) {
			console.error({
				...this.#deps.logParams(),
				message: "fokos/scheduler: the pass failed.",
				error: String(error),
				errorProps: error,
			});
			try {
				if (!this.#deps.isFenced()) {
					await this.ensureAlarmAtMost(this.#deps.platform.now() + this.#deps.fallbackAlarmMs());
				}
			} catch {
				// The storage the alarm needs is the same storage the pass just failed on.
			}
		}
	}

	/**
	 * One pass. Job errors are caught and logged, so one failing job never stops another. Everything
	 * else — the deadline reads, the lifecycle check, and the alarm writes — propagates to `#run`,
	 * which logs it and arms the fallback alarm.
	 */
	async #pass(): Promise<void> {
		if (this.#deps.isFenced()) {
			return;
		}
		const now = this.#deps.platform.now();
		// One read of the deadlines before the steps. A deadline can cost a storage query, so the pass
		// reads them again only after the steps, which can change them.
		const deadlines = this.#deadlines(this.#runnable());
		const earliest = earliestOf(deadlines);
		if (earliest === null) {
			return;
		}
		const due = deadlines.filter(({ at }) => at <= now);
		if (due.length === 0) {
			await this.ensureAlarmAtMost(earliest);
			return;
		}

		// Armed BEFORE the pass changes state or calls an RPC. A crash inside the pass then leaves an
		// alarm that can read the new durable state. The end of the pass replaces it with the earliest
		// real deadline.
		await this.ensureAlarmAtMost(now + this.#deps.fallbackAlarmMs());

		for (const { job } of due) {
			if (this.#deps.isFenced()) {
				return;
			}
			// An earlier step of the pass can stop this job. For example, a job that starts in a write pause does
			// useless work, and the source cannot end the pause before the step ends.
			if (!this.#runnable().some(({ name }) => name === job.name)) {
				continue;
			}
			let nextRunAt: number | null;
			let failed = false;
			try {
				nextRunAt = (await job.runStep()).nextRunAt;
			} catch (error) {
				console.error({
					...this.#deps.logParams(),
					message: `fokos/scheduler: the ${job.name} job failed.`,
					error: String(error),
					errorProps: error,
				});
				nextRunAt = this.#deps.platform.now() + this.#deps.fallbackAlarmMs();
				failed = true;
			}
			// Written right after the step, and from a fresh read: a request can call `scheduleJob` for
			// another job while the step awaits, and a batch write at the end would put stale values over it.
			this.#deps.store.transactionSync(() => {
				const record = this.#deps.store.getJobs();
				if (nextRunAt === null) {
					if (!(job.name in record)) {
						return;
					}
					delete record[job.name];
				} else {
					const entry = record[job.name];
					if (entry?.nextRunAt === nextRunAt && (entry.failed === true) === failed) {
						return;
					}
					record[job.name] = failed ? { nextRunAt, failed: true } : { nextRunAt };
				}
				this.#deps.store.putJobs(record);
			});
		}

		if (this.#deps.isFenced()) {
			return;
		}
		// This write REPLACES the fallback the pass armed, and it can move the alarm later. The pass is
		// over here, so the earlier fallback protects nothing.
		//
		// `canRun` is asked again, and never read from the list this pass started with: a step can make
		// another job runnable, and a job left out here loses its deadline and the alarm with it.
		const next = earliestOf(this.#deadlines(this.#runnable()));
		if (next === null) {
			await this.#deps.storage.deleteAlarm();
			return;
		}
		await this.#deps.storage.setAlarm(next);
		if (next <= this.#deps.platform.now()) {
			this.wake();
		}
	}

	/**
	 * Deletes from `record`, and from storage, the entry of each job name that is not registered: a job
	 * that this version removed or renamed, or a name that `scheduleJob` received in error. The
	 * comparison uses all registered jobs, not only the runnable jobs, so a job that cannot run now
	 * keeps its scheduled run. It writes only when it deletes an entry. The caller read `record` in the
	 * same synchronous block, so no other write can come between the read and this write.
	 */
	#deleteUnregisteredJobs(record: FokosJobsRecord): void {
		const registered = new Set(this.#deps.jobs().map((job) => job.name));
		const deleted = Object.keys(record).filter((name) => !registered.has(name));
		if (deleted.length > 0) {
			for (const name of deleted) {
				delete record[name];
			}
			this.#deps.store.putJobs(record);
			console.warn({
				...this.#deps.logParams(),
				message: "fokos/scheduler: deleted the scheduled runs of jobs that are not registered.",
				jobs: deleted,
			});
		}
	}

	/**
	 * The jobs that can run now, built-ins first. Asked again whenever the answer can have changed.
	 * All jobs get the same lifecycle result, so each fact is read at most one time for each call. The
	 * filter is synchronous, so the facts cannot change while it runs.
	 */
	#runnable(): FokosJob[] {
		const lifecycle = this.#deps.lifecycle();
		return this.#deps.jobs().filter((job) => {
			try {
				return job.canRun(lifecycle);
			} catch (error) {
				console.error({
					...this.#deps.logParams(),
					message: `fokos/scheduler: the ${job.name} canRun check failed.`,
					error: String(error),
					errorProps: error,
				});
				return false;
			}
		});
	}

	/** The earliest durable deadline of each runnable job: its scheduled run, or its own durable work. */
	#deadlines(runnable: readonly FokosJob[]): Array<{ job: FokosJob; at: number }> {
		const record = this.#deps.store.getJobs();
		this.#deleteUnregisteredJobs(record);
		const out: Array<{ job: FokosJob; at: number }> = [];
		for (const job of runnable) {
			const entry = record[job.name];
			let own: number | null = null;
			// A failed step leaves its durable deadline where it was, often in the past. Counting it
			// here would rerun the same failing step at once instead of after the backoff the failure
			// entry sets, so only the scheduled run counts while the `failed` flag stands. A deadline
			// read that throws marks the job failed the same way: without the mark, one bad job would
			// end every pass before any step runs.
			if (entry?.failed !== true) {
				try {
					own = job.deadline?.() ?? null;
				} catch (error) {
					console.error({
						...this.#deps.logParams(),
						message: `fokos/scheduler: the ${job.name} deadline read failed.`,
						error: String(error),
						errorProps: error,
					});
					this.#failJob(job.name);
				}
			}
			const at = Math.min(entry?.nextRunAt ?? Infinity, own ?? Infinity);
			if (Number.isFinite(at)) {
				out.push({ job, at });
			}
		}
		return out;
	}

	/**
	 * Marks one job as failed at the fallback, like a thrown step. An earlier scheduled run stays,
	 * because `scheduleJob` promises to move the run earlier and never later.
	 */
	#failJob(name: string): void {
		this.#deps.store.transactionSync(() => {
			const record = this.#deps.store.getJobs();
			const nextRunAt = this.#deps.platform.now() + this.#deps.fallbackAlarmMs();
			record[name] = { nextRunAt: Math.min(record[name]?.nextRunAt ?? nextRunAt, nextRunAt), failed: true };
			this.#deps.store.putJobs(record);
		});
	}
}

/** The earliest of `deadlines`, or null when there is none. */
function earliestOf(deadlines: readonly { at: number }[]): number | null {
	// FIXME: Index the jobs in a smarter way to avoid scanning all deadlines every time.
	let earliest: number | null = null;
	for (const { at } of deadlines) {
		if (earliest === null || at < earliest) {
			earliest = at;
		}
	}
	return earliest;
}
