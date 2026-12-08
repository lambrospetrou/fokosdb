import { gzipSync } from "node:zlib";
import { transformSync } from "esbuild";
import { defineConfig } from "tsdown";

/**
 * Sources that the client entry must never reach: the Durable Object classes, and the expression
 * compiler. Only a partition compiles an expression, so the limits of the compiled SQL come from the
 * partition and never from the package version of a client.
 */
const CLIENT_FORBIDDEN_SRC = ["src/server/", "src/shared/expression/compiler.ts", "src/shared/expression/request-plans.ts"];

/** Bare specifiers that the client is allowed to import at runtime. */
const CLIENT_ALLOWED_EXTERNALS = [/^cloudflare:workers$/, /^xxhash-wasm$/, /^durable-utils\//];

/**
 * Source directories and files that the two sharding entries must never reach: the FokosDB data model.
 * The sharding layer moves ownership between partitions and knows nothing about items, expressions, or
 * transactions.
 */
const SHARDING_FORBIDDEN_SRC = [
	"src/server/",
	"src/client/",
	"src/shared/expression/",
	"src/shared/partition/",
	"src/shared/query/",
	/src\/shared\/transaction-[^/]*\.ts$/,
];

/**
 * Sharding modules that the sharding client entry must never reach: the runtime and its parts. A
 * Worker that only calls partitions ships none of them.
 */
const SHARDING_CLIENT_FORBIDDEN_SRC = [
	"src/sharding/runtime.ts",
	"src/sharding/repartition-flow.ts",
	"src/sharding/sharding-store.ts",
	"src/sharding/scheduler.ts",
	"src/sharding/batch-scan.ts",
];

/**
 * The generic `src/shared/` modules that the sharding entries may reach. Every other `src/shared/`
 * module is FokosDB code. Keep this list equal to `SHARDING_ALLOWED_SHARED` in `oxlint.config.ts`.
 */
const SHARDING_ALLOWED_SHARED = [
	"src/shared/errors.ts",
	"src/shared/json-bytes.ts",
	"src/shared/invariant.ts",
	"src/shared/tsutils.ts",
	"src/shared/cache-lru.ts",
	"src/shared/sql-cursor.ts",
	"src/shared/cf-utils.ts",
	"src/shared/bloom-filter.ts",
	"src/shared/platform.ts",
];

/** A `src/shared/` module that is not on the allow list. */
function isUnlistedShared(id: string): boolean {
	return id.includes("src/shared/") && !SHARDING_ALLOWED_SHARED.some((allowed) => id.endsWith(allowed));
}

/**
 * Upper bound for the client entry and every chunk that it imports, in MINIFIED bytes.
 *
 * Minified, because that is the size a consumer ships: their bundler merges the entry with its chunks
 * and minifies the result. Gating the unminified size instead makes a doc comment cost the same as
 * code, so writing down why something works competes with the budget meant to catch a Durable Object
 * class reaching the client — and that mistake is tens of kB minified, which this still catches.
 */
const CLIENT_MAX_BYTES = 140 * 1024;

/** Upper bound for the sharding client entry and every chunk that it imports, in MINIFIED bytes. */
const SHARDING_CLIENT_MAX_BYTES = 50 * 1024;

export default defineConfig({
	entry: {
		"client/index": "src/client/index.ts",
		"server/index": "src/server/index.ts",
		"sharding/client/index": "src/sharding/index-client.ts",
		"sharding/server/index": "src/sharding/index-server.ts",
	},
	format: ["esm"],
	dts: true,
	sourcemap: true,
	// Resolving these here (in Node) instead of in the consumer's wrangler/esbuild build silently
	// ships broken code, e.g. xxhash-wasm's ArrayBuffer-based Node loader instead of its
	// workerd-safe variant. Keep them external.
	external: ["cloudflare:workers", "cloudflare:test", "xxhash-wasm", /^durable-utils\//],
	plugins: [
		{
			// Fails the build if the client bundle grows past its budget or contains server code.
			//
			// The client is made for Workers that have no Durable Object bindings, so its bundle must never
			// contain a Durable Object implementation. Nothing else catches that: the client and the server
			// entries share chunks, and one accidental value import (instead of `import type`) silently moves
			// a whole DO class into the client graph. Rolldown reports the real module graph, so the check
			// walks the chunks that each entry imports and inspects the modules behind them.
			name: "check-client-bundle",
			generateBundle(_options, bundle) {
				const graphs = Object.values(bundle).flatMap((entry) => {
					// The declaration build emits its own bundle, which holds no JavaScript entry.
					if (entry.type !== "chunk" || !entry.isEntry || !entry.fileName.endsWith(".js")) {
						return [];
					}

					const chunks = new Set([entry]);
					const externals = new Set<string>();
					const pending = [entry];
					while (pending.length > 0) {
						const chunk = pending.pop()!;
						for (const imported of [...chunk.imports, ...chunk.dynamicImports]) {
							const target = bundle[imported];
							if (target?.type !== "chunk") {
								externals.add(imported);
							} else if (!chunks.has(target)) {
								chunks.add(target);
								pending.push(target);
							}
						}
					}
					return [{ entry, chunks: [...chunks], externals: [...externals] }];
				});
				if (graphs.length === 0) {
					return;
				}

				for (const { entry, chunks, externals } of graphs) {
					if (entry.name === "sharding/client/index" || entry.name === "sharding/server/index") {
						const moduleIds = chunks.flatMap((chunk) => chunk.moduleIds);
						const fokosModules = moduleIds
							.filter(
								(id) =>
									SHARDING_FORBIDDEN_SRC.some((rule) => (typeof rule === "string" ? id.includes(rule) : rule.test(id))) ||
									isUnlistedShared(id),
							)
							.sort();
						if (fokosModules.length > 0) {
							this.error(
								`The ${entry.name} bundle contains FokosDB modules. Import them with \`import type\` only, or move the generic part behind a hook:\n  ${fokosModules.join("\n  ")}`,
							);
						}
						if (entry.name === "sharding/server/index") {
							continue;
						}
						const runtimeModules = moduleIds.filter((id) => SHARDING_CLIENT_FORBIDDEN_SRC.some((rule) => id.endsWith(rule))).sort();
						if (runtimeModules.length > 0) {
							this.error(
								`The sharding client bundle contains runtime modules. Import them with \`import type\` only:\n  ${runtimeModules.join("\n  ")}`,
							);
						}
						const bytes = minifiedBytes(chunks);
						if (bytes > SHARDING_CLIENT_MAX_BYTES) {
							this.error(
								`The sharding client bundle is ${(bytes / 1024).toFixed(1)} kB minified, over the ${SHARDING_CLIENT_MAX_BYTES / 1024} kB budget.`,
							);
						}
						continue;
					}
					if (entry.name !== "client/index") {
						continue;
					}

					const serverModules = chunks
						.flatMap((chunk) => chunk.moduleIds)
						.filter((id) => CLIENT_FORBIDDEN_SRC.some((rule) => id.includes(rule)))
						.sort();
					if (serverModules.length > 0) {
						this.error(
							`The client bundle contains server modules or the expression compiler. Import them with \`import type\` only, or move the shared part to src/shared/:\n  ${serverModules.join("\n  ")}`,
						);
					}

					const unexpected = externals.filter((id) => !CLIENT_ALLOWED_EXTERNALS.some((allowed) => allowed.test(id))).sort();
					if (unexpected.length > 0) {
						this.error(
							`The client bundle imports packages that are not on the allow list. Add them to tsdown.config.ts if they belong there:\n  ${unexpected.join("\n  ")}`,
						);
					}

					const bytes = minifiedBytes(chunks);
					if (bytes > CLIENT_MAX_BYTES) {
						this.error(`The client bundle is ${(bytes / 1024).toFixed(1)} kB minified, over the ${CLIENT_MAX_BYTES / 1024} kB budget.`);
					}
				}

				console.info(bundleSizeReport(graphs));
			},
		},
	],
});

/**
 * Minifies each chunk on its own, because the chunks share symbol names and joining them first gives
 * invalid code. The budget check and the report both measure these.
 */
function minifyChunks(chunks: Array<{ code: string }>): string[] {
	return chunks.map((chunk) => transformSync(chunk.code, { minify: true, target: "esnext" }).code);
}

function minifiedBytes(chunks: Array<{ code: string }>): number {
	return minifyChunks(chunks).reduce((total, code) => total + Buffer.byteLength(code), 0);
}

/**
 * Formats the size of each entry together with the chunks that it imports.
 *
 * tsdown reports each emitted file on its own, unminified. This reports what a consumer really
 * ships, because the consumer's bundler merges an entry with its chunks and then minifies them.
 *
 * The report is informational. Comment out its one call in the plugin below to switch it off, or
 * delete this function, that call and the two imports at the top of this file to remove it.
 */
function bundleSizeReport(graphs: Array<{ entry: { fileName: string }; chunks: Array<{ code: string }> }>): string {
	const kB = (bytes: number) => `${(bytes / 1024).toFixed(1)} kB`.padStart(9);
	const lines = graphs.map(({ entry, chunks }) => {
		// The chunks are compressed together, because the consumer's bundler merges them into the one
		// file that the network then compresses.
		const minified = minifyChunks(chunks);
		const rawBytes = chunks.reduce((total, chunk) => total + Buffer.byteLength(chunk.code), 0);
		const minBytes = minified.reduce((total, code) => total + Buffer.byteLength(code), 0);
		const gzipBytes = gzipSync(minified.join("\n")).byteLength;
		return `  ${entry.fileName.padEnd(26)}${kB(rawBytes)} raw${kB(minBytes)} min${kB(gzipBytes)} min+gzip`;
	});
	return `Bundle sizes (entry and imported chunks):\n${lines.join("\n")}`;
}
