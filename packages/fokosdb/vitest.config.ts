import { cloudflareTest } from "@cloudflare/vitest-plugin";
import { defineConfig } from "vitest/config";
import { snapshotHost } from "./test/snapshot/snapshot-host.js";

export default defineConfig({
	define: {
		// The suites run inside the Workers runtime and cannot read the shell environment. This
		// substitutes the settings of the property-based suites into the test modules at build time.
		// `propertyRuns` in test/property-based/harness.ts reads the run count and falls back to its
		// default. test/property-based/README.md says how the other three replay a failure.
		__FOKOS_PROPERTY_RUNS__: JSON.stringify(process.env.FOKOS_PROPERTY_RUNS ?? ""),
		__FOKOS_PROPERTY_SEED__: JSON.stringify(process.env.FOKOS_PROPERTY_SEED ?? ""),
		__FOKOS_PROPERTY_PATH__: JSON.stringify(process.env.FOKOS_PROPERTY_PATH ?? ""),
		__FOKOS_PROPERTY_REPLAY_PATH__: JSON.stringify(process.env.FOKOS_PROPERTY_REPLAY_PATH ?? ""),
		// FOKOS_ROUTING_TRACE=1 makes test/routing/routing-trace.test.ts print the route of each request.
		__FOKOS_ROUTING_TRACE__: JSON.stringify(process.env.FOKOS_ROUTING_TRACE ?? ""),
		// `all` runs test/snapshot/snapshot-sizes.test.ts with every size in every backend.
		__FOKOS_SNAPSHOT_SIZES__: JSON.stringify(process.env.FOKOS_SNAPSHOT_SIZES ?? ""),
	},
	test: {
		// The first applies the replay settings to fast-check and adds the replay commands to a failure.
		// The second deletes the fake snapshot copies of a file after it.
		setupFiles: ["./test/property-based/replay-setup.ts", "./test/snapshot/cleanup-setup.ts"],
		// Several suites spy on Date.now, console.error and PartitionStore.prototype. Restoring
		// globally keeps a spy from leaking out of the test that installed it.
		restoreMocks: true,
		// The Durable Object suites do real splits, migrations, alarms and 2PC fan-out. Their duration
		// comes from the schedule and the parallel load, and not from the code under test. One test
		// operated in 1.5 s alone, and in 5.9 s in the full suite. The `vi.waitFor` deadlines in
		// test/partition-do/partition-harness.ts find a split that stopped, and they report the state of
		// the partition. This limit stops only a run that is slow and correct.
		// Thus this limit must be more than the longest deadline (30 s, the migration hold) plus the
		// setup time of a test. If it is not more, the timeout occurs first. The report of the state is
		// then lost, and the `finally` that releases the hold does not operate. A test that needs more
		// time sets its own limit.
		testTimeout: 45_000,
		// The hooks get the same limit. The suites build their shared split trees in `beforeAll`. Thus a
		// hook does the same waits as a test, and it needs the same time. The default limit is 10 s,
		// and a split under load can need more. That limit stops the setup of a full file before the
		// file can report a state.
		hookTimeout: 45_000,
		// A Durable Object can continue its background work after the last test of a file. It can then write a log, or
		// start another object, which asks Vitest for the module of its class. When Vitest closes the file at that
		// moment, it reports the call that has no answer as an unhandled error, and the run fails although each test
		// passed. No test waits for these two calls. Every other unhandled error must still fail the run.
		onUnhandledError(error) {
			if (/^\[vitest-worker\]: Closing rpc while "(onUserConsoleLog|resolve)" was pending$/.test(error.message)) {
				return false;
			}
		},
	},
	plugins: [
		cloudflareTest({
			wrangler: {
				configPath: "./wrangler.jsonc",
			},
			miniflare: {
				bindings: {
					FOKOS_SHOULD_FETCH_COLO_INFO: false,
					// The default backend of the fake snapshot API: memory, do or host.
					// test/snapshot/fake-snapshots.ts describes them.
					FOKOS_SNAPSHOT_BACKEND: process.env.FOKOS_SNAPSHOT_BACKEND || "memory",
				},
				serviceBindings: {
					// The `host` backend of the fake snapshot API. It runs in this Node process, and it
					// writes each copy to a file. FOKOS_KEEP_SNAPSHOTS=1 keeps the files after the run.
					FOKOS_SNAPSHOT_HOST: snapshotHost({
						dir: process.env.FOKOS_SNAPSHOT_DIR,
						keep: process.env.FOKOS_KEEP_SNAPSHOTS === "1",
					}),
				},
			},
		}),
	],
});
